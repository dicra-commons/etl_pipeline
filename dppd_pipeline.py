"""
DPPD (Degradation / Productivity Pixel-wise Trend Score) Raster & Vector Pipeline

Computes pixel-wise seasonal-trend (STL) linear slope (DPPD) across monthly
time series for:
- evi   -> evidppd
- lai   -> laidppd
- ndvi  -> ndvidppd
- ndwi  -> ndwidppd
- soilm -> soilmdppd (also accepts 'ssm' alias)

Features
- Reads monthly raster stacks from Cloud Zarr stores, S3 RASTER_4326 GeoTIFFs, or local folders
- Pixel-wise STL decomposition (period=12, seasonal=13) and OLS trend slope
- Clips to state boundary GeoJSON and normalizes DPPD values to [-1, 1]
- Saves EPSG:4326 GeoTIFF (nodata=-9999) and EPSG:3857 Cloud-Optimized GeoTIFF (COG)
- Computes District & Subdistrict zonal statistics (count, min, mean, max, median, sum, histogram, rank)
- Optional PMTiles generation via tippecanoe
- Uploads 4326 rasters, 3857 COGs, GeoJSONs, and PMTiles to S3 / Azure via s3_utils
"""

# IMPORTS

import os
import sys
import re
import gc
import glob
import json
import shutil
import calendar
import argparse
import subprocess
import logging
from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

from dotenv import load_dotenv
load_dotenv()

import s3_utils
s3_utils.setup_proj_env()

import numpy as np
import pandas as pd
import xarray as xr
import rioxarray as rxr
import geopandas as gpd
import rasterio
from rasterio.mask import mask
from shapely.geometry import shape
from rasterstats import zonal_stats, point_query
from statsmodels.tsa.seasonal import STL

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s"
)
logger = logging.getLogger("dppd-pipeline")

# SETTINGS & MAPPINGS

TARGET_CRS = "EPSG:3857"
GDAL_RESAMPLING = "bilinear"
NODATA_VALUE = -9999.0
MIN_OBSERVATIONS = 24
MIN_TREND_POINTS = 10

COG_OPTIONS = [
    "-of", "COG",
    "-co", "COMPRESS=LZW",
    "-co", "BLOCKSIZE=256",
    "-ot", "Float32",
    "-co", "OVERVIEWS=2,4,8,16,32",
    "-co", "OVERVIEW_COMPRESS=DEFLATE",
    "-co", "BIGTIFF=IF_SAFER",
]

STATE_CODE_MAP = {
    "an": "andamannicobar",
    "ap": "andhrapradesh",
    "ar": "arunachalpradesh",
    "as": "assam",
    "br": "bihar",
    "ch": "chandigarh",
    "ct": "chhattisgarh",
    "dl": "delhi",
    "dn": "dadranagarhavelidamandiu",
    "ga": "goa",
    "gj": "gujarat",
    "hp": "himachalpradesh",
    "hr": "haryana",
    "jh": "jharkhand",
    "jk": "jammukashmir",
    "ka": "karnataka",
    "kl": "kerala",
    "la": "ladakh",
    "ld": "lakshadweep",
    "mh": "maharashtra",
    "ml": "meghalaya",
    "mn": "manipur",
    "mp": "madhyapradesh",
    "mz": "mizoram",
    "nl": "nagaland",
    "od": "odisha",
    "pb": "punjab",
    "py": "puducherry",
    "rj": "rajasthan",
    "sk": "sikkim",
    "tn": "tamilnadu",
    "tr": "tripura",
    "ts": "telangana",
    "up": "uttarpradesh",
    "ut": "uttarakhand",
    "wb": "westbengal",
}

# Input parameter name -> output DPPD layer name
DPPD_PARAM_MAP = {
    "evi": "evidppd",
    "lai": "laidppd",
    "ndvi": "ndvidppd",
    "ndwi": "ndwidppd",
    "soilm": "soilmdppd",
}

PARAM_ALIASES = {
    "ssm": "soilm",
}

DEFAULT_INDICES = ["evi", "lai", "ndvi", "ndwi", "soilm"]

BAND_WORKERS = int(os.getenv("BAND_WORKERS", "2"))

# DATE & PATH HELPERS

def month_end_datestr(year: int, month: int) -> str:
    """Return YYYYMMDD for the last day of the given year and month."""
    last_day = calendar.monthrange(year, month)[1]
    return f"{year}{month:02d}{last_day:02d}"


def default_halfyear_target(ref_date=None):
    """Return (year, month) for the most recently completed half-year (Jun 30 or Dec 31).

    - Runs in Jan-Jun -> previous year Dec 31 (year - 1, 12)
    - Runs in Jul-Dec -> current year Jun 30 (year, 6)
    """
    ref = ref_date or datetime.now()
    if ref.month <= 6:
        return ref.year - 1, 12
    return ref.year, 6


def resolve_boundary_path(base_dir, subfolder, state_code):
    """Search for the boundary GeoJSON matching state_code across candidate directories."""
    script_geojsons = Path(__file__).resolve().parent / "geojsons"
    candidates = [
        os.path.join(str(script_geojsons), subfolder),
        os.path.join(str(script_geojsons), f"{subfolder}s"),
        os.path.join(str(base_dir), "geojsons", subfolder),
        os.path.join(str(base_dir), "geojsons", f"{subfolder}s"),
    ]

    filenames = [
        f"{state_code}_{subfolder}.geojson",
        f"{state_code}_{subfolder[:-9]}_boundary.geojson" if subfolder.endswith("_boundary") else f"{state_code}_{subfolder}.geojson",
        f"{state_code}_{subfolder}s.geojson",
        f"{state_code}.geojson",
    ]

    for candidate_dir in candidates:
        if not os.path.exists(candidate_dir):
            continue
        for fname in filenames:
            p = os.path.join(candidate_dir, fname)
            if os.path.exists(p):
                return p
        for f in os.listdir(candidate_dir):
            if f.startswith(f"{state_code}_") and f.endswith(".geojson"):
                return os.path.join(candidate_dir, f)

    return None


def extract_date_from_filename(filepath: str):
    """Extract YYYY-MM-DD from {state}_{param}_{YYYYMMDD}.tif."""
    match = re.search(r"_(\d{8})\.tif$", os.path.basename(filepath), re.IGNORECASE)
    if not match:
        return None
    raw = match.group(1)
    try:
        return pd.to_datetime(raw, format="%Y%m%d")
    except Exception:
        return None

# DATA LOADING (ZARR / S3 RASTER_4326 / LOCAL)

def _load_stack_from_zarr(state: str, param: str, end_date: pd.Timestamp):
    """Load monthly (time, y, x) stack from Cloud Zarr store."""
    fs = s3_utils.get_s3fs()
    bucket = s3_utils.get_s3_bucket()
    prefix = s3_utils.get_s3_prefix().strip("/")
    zarr_path = f"{bucket}/{prefix}/zarr/{state}_{param}.zarr"

    if not fs.exists(zarr_path):
        return None

    logger.info(f"Loading Zarr store: s3://{zarr_path}")
    mapper = fs.get_mapper(zarr_path)
    ds = xr.open_zarr(mapper, consolidated=True)

    if param not in ds:
        logger.warning(f"Variable '{param}' not found in {zarr_path}")
        return None

    da = ds[param].sortby("time")
    if "band" in da.dims:
        # The soil moisture stores carry a one-band axis: (time, band, y, x).
        da = da.isel(band=0, drop=True)
    # One value per date. The stores hold repeated dates (soil moisture has three
    # entries for most months), and STL below reads the series as one step a month.
    da = da.isel(time=~da.get_index("time").duplicated(keep="last"))
    if end_date is not None:
        da = da.sel(time=da["time"] <= np.datetime64(end_date))

    if da.sizes.get("time", 0) < MIN_OBSERVATIONS:
        logger.warning(
            f"Zarr {state}_{param} has only {da.sizes.get('time', 0)} time steps "
            f"(need >= {MIN_OBSERVATIONS})"
        )
        return None

    crs = s3_utils.get_dataset_crs(ds) or s3_utils.get_dataset_crs(da) or rasterio.crs.CRS.from_epsg(4326)
    xs = np.asarray(da["x"].values, dtype=np.float64)
    ys = np.asarray(da["y"].values, dtype=np.float64)
    dx = float(xs[1] - xs[0]) if len(xs) > 1 else 0.001
    dy = float(ys[1] - ys[0]) if len(ys) > 1 else -0.001
    transform = rasterio.transform.from_origin(xs[0] - dx / 2.0, ys[0] - dy / 2.0, abs(dx), abs(dy))
    if dy > 0:
        # Ensure north-up orientation
        da = da.isel(y=slice(None, None, -1))
        ys = np.asarray(da["y"].values, dtype=np.float64)
        dy = float(ys[1] - ys[0]) if len(ys) > 1 else -0.001
        transform = rasterio.transform.from_origin(xs[0] - dx / 2.0, ys[0] - dy / 2.0, abs(dx), abs(dy))

    # A time step at a time, straight into float32. Some stores are float64, and
    # loading one whole before the cast peaks at three times the size of the result.
    stack = np.empty(da.shape, dtype=np.float32)
    for i in range(da.sizes["time"]):
        stack[i] = da.isel(time=i).values
    dates = pd.to_datetime(da["time"].values)

    meta = {
        "driver": "GTiff",
        "height": stack.shape[1],
        "width": stack.shape[2],
        "count": 1,
        "dtype": "float32",
        "crs": crs,
        "transform": transform,
        "nodata": NODATA_VALUE,
    }
    return stack, dates, meta


def _load_stack_from_tif_paths(paths_and_dates, state_geojson: str, fs=None):
    """Clip and stack a list of (path_or_s3, pd.Timestamp) GeoTIFFs to state_geojson."""
    state_gdf = gpd.read_file(state_geojson)
    stack_list = []
    valid_dates = []
    ref_meta = None
    ref_shape = None

    for path_str, dt in paths_and_dates:
        try:
            if fs is not None:
                s3_clean = path_str.replace("s3://", "").lstrip("/")
                with fs.open(s3_clean, "rb") as f:
                    rds = rxr.open_rasterio(f, masked=True).load()
            else:
                rds = rxr.open_rasterio(path_str, masked=True).load()

            if rds.rio.crs is None:
                rds = rds.rio.write_crs(SOURCE_CRS)

            state_proj = state_gdf.to_crs(rds.rio.crs)
            clipped = rds.rio.clip(state_proj.geometry, state_proj.crs, all_touched=True)
            arr = np.asarray(clipped.values[0], dtype=np.float32)

            if ref_shape is None:
                ref_shape = arr.shape
                ref_meta = {
                    "driver": "GTiff",
                    "height": arr.shape[0],
                    "width": arr.shape[1],
                    "count": 1,
                    "dtype": "float32",
                    "crs": clipped.rio.crs,
                    "transform": clipped.rio.transform(),
                    "nodata": NODATA_VALUE,
                }
            elif arr.shape != ref_shape:
                logger.warning(f"Skipping {os.path.basename(path_str)}: shape {arr.shape} != {ref_shape}")
                continue

            arr[arr == NODATA_VALUE] = np.nan
            stack_list.append(arr)
            valid_dates.append(dt)
        except Exception as e:
            logger.warning(f"Failed reading {os.path.basename(path_str)}: {e}")

    if len(stack_list) < MIN_OBSERVATIONS:
        return None

    stack = np.stack(stack_list, axis=0)
    dates = pd.DatetimeIndex(valid_dates)
    return stack, dates, ref_meta


def _load_stack_from_s3_raster(state: str, param: str, state_geojson: str, start_date: pd.Timestamp, end_date: pd.Timestamp):
    """List and load monthly EPSG:3857 GeoTIFFs from S3 {prefix}/raster/."""
    client = s3_utils.get_s3_client()
    bucket = s3_utils.get_s3_bucket()
    s3_prefix = s3_utils.build_s3_key("raster", f"{state}_{param}_")

    paginator = client.get_paginator("list_objects_v2")
    items = []
    for page in paginator.paginate(Bucket=bucket, Prefix=s3_prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.lower().endswith(".tif"):
                continue
            dt = extract_date_from_filename(key)
            if dt is None:
                continue
            if start_date is not None and dt < start_date:
                continue
            if end_date is not None and dt > end_date:
                continue
            items.append((f"{bucket}/{key}", dt))

    items.sort(key=lambda x: x[1])
    if len(items) < MIN_OBSERVATIONS:
        logger.warning(
            f"S3 raster/ for {state}_{param} has only {len(items)} rasters "
            f"(need >= {MIN_OBSERVATIONS})"
        )
        return None

    logger.info(
        f"Loading {len(items)} EPSG:3857 rasters from S3 raster/ for {state}_{param} "
        f"({items[0][1].strftime('%Y-%m-%d')} to {items[-1][1].strftime('%Y-%m-%d')})..."
    )
    fs = s3_utils.get_s3fs()
    return _load_stack_from_tif_paths(items, state_geojson, fs=fs)


def _load_stack_from_local(input_dir: str, state: str, param: str, state_geojson: str, start_date: pd.Timestamp, end_date: pd.Timestamp):
    """Load monthly GeoTIFFs from a local directory."""
    search_dirs = [input_dir, os.path.join(input_dir, param.upper()), os.path.join(input_dir, param)]
    if param == "soilm":
        search_dirs.extend([os.path.join(input_dir, "SSM"), os.path.join(input_dir, "ssm")])

    patterns = [f"{state}_{param}_*.tif", f"{state}_{param.upper()}_*.tif"]
    if param == "soilm":
        patterns.extend([f"{state}_ssm_*.tif", f"{state}_SSM_*.tif"])

    found = set()
    for d in search_dirs:
        if os.path.isdir(d):
            for pat in patterns:
                found.update(glob.glob(os.path.join(d, pat)))

    items = []
    for fpath in sorted(found):
        dt = extract_date_from_filename(fpath)
        if dt is None:
            continue
        if start_date is not None and dt < start_date:
            continue
        if end_date is not None and dt > end_date:
            continue
        items.append((fpath, dt))

    items.sort(key=lambda x: x[1])
    if len(items) < MIN_OBSERVATIONS:
        logger.warning(
            f"Local folder has only {len(items)} rasters for {state}_{param} "
            f"(need >= {MIN_OBSERVATIONS})"
        )
        return None

    logger.info(f"Loading {len(items)} local rasters for {state}_{param}...")
    return _load_stack_from_tif_paths(items, state_geojson, fs=None)


def load_monthly_stack(source: str, state: str, param: str, state_geojson: str, start_date: pd.Timestamp, end_date: pd.Timestamp, input_dir: str = None):
    """Load monthly (T, H, W) raster stack from S3 raster/ (or local directory)."""
    if source == "local":
        if not input_dir:
            logger.error("--input-dir is required when --source local")
            return None
        return _load_stack_from_local(input_dir, state, param, state_geojson, start_date, end_date)

    return _load_stack_from_s3_raster(state, param, state_geojson, start_date, end_date)

# DPPD COMPUTATION & NORMALIZATION

def _pixel_trend_slope(ts: np.ndarray, dates: pd.DatetimeIndex, ordinals: np.ndarray) -> float:
    """
    Compute STL seasonal-trend linear slope for a single pixel time series.
    Matches the Trend_score logic: STL(period=12, seasonal=13) + OLS slope on trend.
    """
    valid = np.isfinite(ts)
    if int(np.sum(valid)) < MIN_OBSERVATIONS:
        return np.nan

    try:
        sdf = pd.Series(ts[valid], index=dates[valid])
        res = STL(sdf, period=12, seasonal=13).fit()
        trend = np.asarray(res.trend, dtype=np.float64)
        t_mask = np.isfinite(trend)
        if int(np.sum(t_mask)) < MIN_TREND_POINTS:
            return np.nan

        x_v = ordinals[valid][t_mask]
        y_v = trend[t_mask]
        dx = x_v - x_v.mean()
        denom = float(np.dot(dx, dx))
        if denom == 0.0:
            return np.nan
        return float(np.dot(dx, y_v - y_v.mean()) / denom)
    except Exception:
        return np.nan


def compute_dppd_array(stack: np.ndarray, dates: pd.DatetimeIndex) -> np.ndarray:
    """Compute pixel-wise DPPD slope across a (T, H, W) monthly stack."""
    _, rows, cols = stack.shape
    ordinals = np.array([d.toordinal() for d in dates], dtype=np.float64)

    # Mask nodata sentinel if present
    # In place: the caller drops the stack as soon as this returns, and a second
    # copy of the largest state does not fit beside the first.
    work = stack.astype(np.float32, copy=False)
    work[work == NODATA_VALUE] = np.nan

    # Pre-filter pixels that have at least MIN_OBSERVATIONS finite values
    valid_counts = np.sum(np.isfinite(work), axis=0)
    candidate_rc = np.argwhere(valid_counts >= MIN_OBSERVATIONS)

    dppd = np.full((rows, cols), np.nan, dtype=np.float32)
    total = len(candidate_rc)
    logger.info(f"Computing STL DPPD slopes for {total} valid pixels (grid {rows}x{cols})...")

    log_step = max(1, total // 10)
    for idx, (r, c) in enumerate(candidate_rc):
        dppd[r, c] = _pixel_trend_slope(work[:, r, c], dates, ordinals)
        if (idx + 1) % log_step == 0:
            logger.info(f"  DPPD progress: {idx + 1}/{total} ({100 * (idx + 1) // total}%)")

    return dppd


def normalize_minus1_to_1(arr: np.ndarray) -> np.ndarray:
    """Normalize finite values in arr to [-1, 1], preserving NaNs."""
    out = arr.astype(np.float32, copy=True)
    valid_mask = np.isfinite(out)
    if not np.any(valid_mask):
        return out

    valid = out[valid_mask]
    min_val = float(valid.min())
    max_val = float(valid.max())
    if max_val == min_val:
        return out

    out[valid_mask] = 2.0 * ((valid - min_val) / (max_val - min_val)) - 1.0
    return out

# CLIPPING & COG CREATION

def save_and_clip_normalized(dppd_arr: np.ndarray, meta: dict, state_geojson: str, raw_path: str, clipped_path: str):
    """Write raw DPPD, clip to state boundary, normalize to [-1, 1], and save clipped GeoTIFF."""
    raw_meta = meta.copy()
    raw_meta.update({"count": 1, "dtype": "float32", "nodata": NODATA_VALUE})

    raw_write = np.where(np.isfinite(dppd_arr), dppd_arr, NODATA_VALUE).astype(np.float32)
    with rasterio.open(raw_path, "w", **raw_meta) as dst:
        dst.write(raw_write, 1)

    state_gdf = gpd.read_file(state_geojson)
    with rasterio.open(raw_path) as src:
        gdf_proj = state_gdf.to_crs(src.crs)
        clipped, out_transform = mask(
            src,
            gdf_proj.geometry,
            crop=True,
            all_touched=True,
            nodata=NODATA_VALUE,
        )
        data = clipped[0].astype(np.float32)
        out_meta = src.meta.copy()

    data[data == NODATA_VALUE] = np.nan
    normalized = normalize_minus1_to_1(data)
    out_write = np.where(np.isfinite(normalized), normalized, NODATA_VALUE).astype(np.float32)

    out_meta.update({
        "driver": "GTiff",
        "height": out_write.shape[0],
        "width": out_write.shape[1],
        "transform": out_transform,
        "nodata": NODATA_VALUE,
        "compress": "lzw",
        "tiled": True,
        "dtype": "float32",
        "count": 1,
    })

    with rasterio.open(clipped_path, "w", **out_meta) as dst:
        dst.write(out_write, 1)


def create_cog_3857(input_raster: str, output_raster: str):
    """Write/reproject raster to EPSG:3857 Cloud-Optimized GeoTIFF."""
    command = [
        "gdalwarp",
        "-t_srs", TARGET_CRS,
        "-r", GDAL_RESAMPLING,
        "-srcnodata", str(NODATA_VALUE),
        "-dstnodata", str(NODATA_VALUE),
        "-multi",
        "-wo", "NUM_THREADS=ALL_CPUS",
        "-overwrite",
        str(input_raster),
        str(output_raster),
    ] + COG_OPTIONS

    subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def create_raster_4326(input_raster: str, output_raster: str):
    """Reproject EPSG:3857 COG raster to EPSG:4326 GeoTIFF."""
    command = [
        "gdalwarp",
        "-t_srs", RASTER_4326_CRS,
        "-r", GDAL_RESAMPLING,
        "-srcnodata", str(NODATA_VALUE),
        "-dstnodata", str(NODATA_VALUE),
        "-multi",
        "-wo", "NUM_THREADS=ALL_CPUS",
        "-of", "GTiff",
        "-ot", "Float32",
        "-co", "COMPRESS=LZW",
        "-co", "TILED=YES",
        "-co", "BIGTIFF=IF_SAFER",
        "-overwrite",
        str(input_raster),
        str(output_raster),
    ]

    subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

# ZONAL STATISTICS & PMTILES

def process_zonal(raster_file: str, geojson_path: str, output_path: str) -> bool:
    """
    Calculate zonal statistics (count, min, mean, max, median, sum, histogram, rank)
    for polygons in geojson_path against raster_file, and save output GeoJSON.
    """
    if not os.path.exists(raster_file) or not os.path.exists(geojson_path):
        return False

    def centroid(geom):
        return shape(geom).centroid

    def fallback(v):
        val = v[0] if isinstance(v, (list, tuple)) else v
        if val is None or np.isnan(val):
            return {"count": 0, "min": None, "max": None, "mean": None, "median": None, "sum": None}
        v_flt = float(val)
        return {"count": 1, "min": v_flt, "max": v_flt, "mean": v_flt, "median": v_flt, "sum": v_flt}

    def compute_histogram(vals):
        arr = np.array(vals)
        arr = arr[~np.isnan(arr)]
        if len(arr) == 0:
            return {}
        counts, edges = np.histogram(arr, bins=20)
        return {f"{edges[i]:.2f}-{edges[i+1]:.2f}": int(counts[i]) for i in range(len(counts))}

    with open(geojson_path, "r", encoding="utf-8") as f:
        gj = json.load(f)

    rank_list = []
    for idx, ft in enumerate(gj.get("features", [])):
        geometry = ft["geometry"]
        z_stats = zonal_stats(
            geometry,
            str(raster_file),
            stats="count min mean max median sum",
            raster_out=True,
            nodata=NODATA_VALUE,
            all_touched=True,
        )

        if not z_stats or z_stats[0]["count"] == 0:
            pq = point_query(centroid(geometry), str(raster_file), nodata=NODATA_VALUE)
            zs = fallback(pq)
            hist = {}
        else:
            zone = z_stats[0]
            zs = {}
            for k in ["count", "min", "mean", "max", "median", "sum"]:
                val = zone.get(k)
                if val is not None:
                    if isinstance(val, (np.integer, int)):
                        zs[k] = int(val)
                    elif isinstance(val, (np.floating, float)):
                        zs[k] = None if np.isnan(val) else float(val)
                    else:
                        zs[k] = val
                else:
                    zs[k] = None

            arr = zone.get("mini_raster_array")
            if arr is not None:
                try:
                    hist = compute_histogram(arr.compressed().tolist())
                except Exception:
                    hist = {}
            else:
                hist = {}

        for k, v in zs.items():
            ft["properties"][k] = v
        ft["properties"]["histogram"] = hist

        uid = (
            ft["properties"].get("uid")
            or ft["properties"].get("dist_name")
            or ft["properties"].get("Mandal_Nam")
            or idx
        )
        rank_list.append((uid, zs.get("mean")))

    rank_list_sorted = sorted(
        rank_list,
        key=lambda x: (x[1] is not None, x[1] if x[1] is not None else -999999),
        reverse=True,
    )
    rank_map = {u: i + 1 for i, (u, m) in enumerate(rank_list_sorted) if m is not None}

    for idx, ft in enumerate(gj.get("features", [])):
        uid = (
            ft["properties"].get("uid")
            or ft["properties"].get("dist_name")
            or ft["properties"].get("Mandal_Nam")
            or idx
        )
        ft["properties"]["rank"] = rank_map.get(uid)

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(gj, f)

    return True


def shutil_which_tippecanoe():
    """Find tippecanoe binary in PATH or common directories."""
    candidates = [
        "tippecanoe",
        os.path.join(str(s3_utils.get_base_dir()), "tippecanoe", "tippecanoe"),
        os.path.join(str(s3_utils.get_base_dir()), "tippecanoe", "tippecanoe.exe"),
        "./tippecanoe/tippecanoe",
    ]
    for c in candidates:
        if os.path.exists(c) or (sys.platform == "win32" and os.path.exists(c + ".exe")):
            return c
    return shutil.which("tippecanoe")


def convert_to_pmtiles(geojson_path: str, pmtiles_path: str) -> bool:
    """Generate a PMTiles archive from a GeoJSON file using tippecanoe if available."""
    tippecanoe_cmd = shutil_which_tippecanoe()
    if not tippecanoe_cmd:
        return False

    try:
        cmd = [
            tippecanoe_cmd,
            "-zg",
            "--projection=EPSG:4326",
            "--no-feature-limit",
            "--no-tile-size-limit",
            "-l", "zcta",
            "-o", str(pmtiles_path),
            str(geojson_path),
        ]
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        return True
    except Exception as e:
        logger.debug(f"PMTiles conversion notice for {geojson_path}: {e}")
        return False

# MAIN PIPELINE LOGIC

def main():
    default_year, default_month = default_halfyear_target()

    parser = argparse.ArgumentParser(
        description="DPPD Pipeline (S3 3857 Raster -> STL Trend Slope -> 3857 COG -> 4326 GeoTIFF -> Vector & Cloud Uploads)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--start-year", type=int, default=DEFAULT_START_YEAR, help="Start year for monthly input stack")
    parser.add_argument("--year", type=int, default=default_year, help="Target year for output date tag")
    parser.add_argument("--month", type=int, default=default_month, help="Target month (6 for Jun 30, 12 for Dec 31)")
    parser.add_argument("--date", type=str, default=None, help="Explicit output date YYYYMMDD (overrides --year/--month)")
    parser.add_argument("--state", type=str, default=None, help="Specific state code or name (e.g. 'up', 'ts') or 'all'")
    parser.add_argument(
        "--indices", type=str, default=None,
        help="Comma-separated list of indices: evi,lai,ndvi,ndwi,soilm (or ssm)"
    )
    parser.add_argument(
        "--source", type=str, default="s3_raster",
        choices=["s3_raster", "local"],
        help="Input monthly raster source (S3 raster/ EPSG:3857 folder by default)",
    )
    parser.add_argument("--input-dir", type=str, default=None, help="Local directory containing monthly rasters")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip district/subdistrict zonal statistics")
    parser.add_argument("--shard-index", type=int, default=0, help="0-based index of this shard")
    parser.add_argument("--shard-count", type=int, default=1, help="Total shards; states are split round-robin")

    args = parser.parse_args()

    start_date = pd.Timestamp(f"{args.start_year}-01-01")
    if args.date:
        datestr = args.date.strip()
        end_date = pd.to_datetime(datestr, format="%Y%m%d")
    else:
        month = max(1, min(12, args.month))
        datestr = month_end_datestr(args.year, month)
        end_date = pd.to_datetime(datestr, format="%Y%m%d")

    # Resolve indices
    if args.indices:
        selected_indices = []
        for raw_idx in args.indices.split(","):
            idx = PARAM_ALIASES.get(raw_idx.strip().lower(), raw_idx.strip().lower())
            if idx in DPPD_PARAM_MAP and idx not in selected_indices:
                selected_indices.append(idx)
        if not selected_indices:
            logger.error(f"No valid indices in '{args.indices}'. Available: {list(DPPD_PARAM_MAP.keys())} (alias: ssm)")
            return False
    else:
        selected_indices = list(DEFAULT_INDICES)

    # Resolve states
    if args.state and args.state.lower() != "all":
        state_lower = args.state.lower().strip()
        if state_lower in STATE_CODE_MAP:
            target_states = {state_lower: STATE_CODE_MAP[state_lower]}
        else:
            matching = {k: v for k, v in STATE_CODE_MAP.items() if v == state_lower or v == state_lower.replace(" ", "")}
            if matching:
                target_states = matching
            else:
                logger.error(f"Unknown state code or name: '{args.state}'")
                return False
    else:
        target_states = STATE_CODE_MAP

    if args.shard_count > 1:
        target_states = dict(list(target_states.items())[args.shard_index::args.shard_count])
        logger.info(f"Shard {args.shard_index}/{args.shard_count}: {len(target_states)} states")

    logger.info("==================================================")
    logger.info("DICRA DPPD PIPELINE")
    logger.info(f"Window: {start_date.strftime('%Y-%m-%d')} -> {end_date.strftime('%Y-%m-%d')} (Tag: {datestr}) | Source: {args.source}")
    logger.info(f"Indices: {[f'{i}->{DPPD_PARAM_MAP[i]}' for i in selected_indices]}")
    logger.info(f"States Count: {len(target_states)}")
    logger.info("==================================================")

    s3_utils.validate_env()
    base_dir = str(s3_utils.get_base_dir())

    raw_raster_dir = os.path.join(base_dir, "DPPD", "raster_raw")
    clipped_3857_dir = os.path.join(base_dir, "DPPD", "raster_3857_tmp")
    raster_3857_dir = os.path.join(base_dir, "DPPD", "raster")
    raster_4326_dir = os.path.join(base_dir, "DPPD", "raster_4326")
    district_out_dir = os.path.join(base_dir, "DPPD", "vector", "district")
    subdistrict_out_dir = os.path.join(base_dir, "DPPD", "vector", "subdistrict")

    for d in [raw_raster_dir, clipped_3857_dir, raster_3857_dir, raster_4326_dir, district_out_dir, subdistrict_out_dir]:
        os.makedirs(d, exist_ok=True)

    success_overall = True

    for code, state in target_states.items():
        logger.info("--------------------------------------------------")
        logger.info(f"STATE: {state.upper()} ({code.upper()}) | Date: {datestr}")
        logger.info("--------------------------------------------------")

        state_geojson = resolve_boundary_path(base_dir, "state_boundary", code)
        district_geojson = resolve_boundary_path(base_dir, "district_boundary", code)
        subdistrict_geojson = resolve_boundary_path(base_dir, "subdistrict_boundary", code)

        if not state_geojson or not os.path.exists(state_geojson):
            logger.warning(f"State boundary missing for {state} ({code}), skipping.")
            continue

        def _process_index(param: str) -> bool:
            dppd_param = DPPD_PARAM_MAP[param]
            filename = f"{state}_{dppd_param}_{datestr}.tif"
            raw_output = os.path.join(raw_raster_dir, filename)
            clipped_3857_output = os.path.join(clipped_3857_dir, filename)
            cog_3857_output = os.path.join(raster_3857_dir, filename)
            raster_4326_output = os.path.join(raster_4326_dir, filename)

            logger.info(f"Processing {param.upper()} -> {dppd_param.upper()} ({filename})")

            try:
                if not os.path.exists(cog_3857_output):
                    loaded = load_monthly_stack(
                        source=args.source,
                        state=state,
                        param=param,
                        state_geojson=state_geojson,
                        start_date=start_date,
                        end_date=end_date,
                        input_dir=args.input_dir,
                    )
                    if loaded is None:
                        logger.warning(f"Skipping {state} {dppd_param}: insufficient monthly data.")
                        return True

                    stack, dates, meta = loaded
                    dppd_arr = compute_dppd_array(stack, dates)
                    del stack
                    gc.collect()

                    save_and_clip_normalized(dppd_arr, meta, state_geojson, raw_output, clipped_3857_output)
                    if os.path.exists(raw_output):
                        os.remove(raw_output)

                    logger.info(f"Creating 3857 COG: {cog_3857_output}")
                    create_cog_3857(clipped_3857_output, cog_3857_output)
                    if os.path.exists(clipped_3857_output):
                        os.remove(clipped_3857_output)

                if os.path.exists(cog_3857_output) and not os.path.exists(raster_4326_output):
                    logger.info(f"Converting 3857 COG -> EPSG:4326: {raster_4326_output}")
                    create_raster_4326(cog_3857_output, raster_4326_output)

            except Exception as e:
                logger.error(f"Failed DPPD raster generation for {state} {dppd_param}: {e}", exc_info=True)
                for tmp_f in (raw_output, clipped_3857_output):
                    if os.path.exists(tmp_f):
                        try:
                            os.remove(tmp_f)
                        except Exception:
                            pass
                return False

            # Upload 3857 COG to S3 raster/ & 4326 raster to S3 {dppd_param}/RASTER_4326/
            if os.path.exists(cog_3857_output):
                s3_key_3857 = s3_utils.build_s3_key("raster", filename)
                logger.info(f"Uploading EPSG:3857 COG: {s3_key_3857}")
                s3_utils.upload_to_cloud(cog_3857_output, s3_key_3857)

            if os.path.exists(raster_4326_output):
                s3_key_4326 = s3_utils.build_s3_key(dppd_param, "RASTER_4326", filename)
                logger.info(f"Uploading EPSG:4326 raster: {s3_key_4326}")
                s3_utils.upload_to_cloud(raster_4326_output, s3_key_4326)

            # Zonal Statistics & PMTiles from EPSG:4326 raster
            if not args.skip_zonal and os.path.exists(raster_4326_output):
                vec_basename = filename.replace(".tif", ".geojson")

                if district_geojson and os.path.exists(district_geojson):
                    dist_geojson_out = os.path.join(district_out_dir, vec_basename)
                    logger.info(f"Calculating District Zonal Stats -> {vec_basename}")
                    if process_zonal(raster_4326_output, district_geojson, dist_geojson_out):
                        s3_utils.upload_to_cloud(
                            dist_geojson_out,
                            s3_utils.build_s3_key("vector", "district", vec_basename),
                        )
                        pmtiles_out = dist_geojson_out.replace(".geojson", ".pmtiles")
                        if convert_to_pmtiles(dist_geojson_out, pmtiles_out):
                            s3_utils.upload_to_cloud(
                                pmtiles_out,
                                s3_utils.build_s3_key("vector", "district", os.path.basename(pmtiles_out)),
                            )

                if subdistrict_geojson and os.path.exists(subdistrict_geojson):
                    subdist_geojson_out = os.path.join(subdistrict_out_dir, vec_basename)
                    logger.info(f"Calculating Subdistrict Zonal Stats -> {vec_basename}")
                    if process_zonal(raster_4326_output, subdistrict_geojson, subdist_geojson_out):
                        s3_utils.upload_to_cloud(
                            subdist_geojson_out,
                            s3_utils.build_s3_key("vector", "subdistrict", vec_basename),
                        )
                        pmtiles_out = subdist_geojson_out.replace(".geojson", ".pmtiles")
                        if convert_to_pmtiles(subdist_geojson_out, pmtiles_out):
                            s3_utils.upload_to_cloud(
                                pmtiles_out,
                                s3_utils.build_s3_key("vector", "subdistrict", os.path.basename(pmtiles_out)),
                            )

            gc.collect()
            return True

        with ThreadPoolExecutor(max_workers=BAND_WORKERS) as pool:
            results = list(pool.map(_process_index, selected_indices))
        if not all(results):
            success_overall = False

    if success_overall:
        logger.info("--- Cleaning up local raster folders ---")
        for raster_dir in [raw_raster_dir, clipped_3857_dir, raster_4326_dir, raster_3857_dir]:
            if os.path.exists(raster_dir):
                try:
                    shutil.rmtree(raster_dir)
                    logger.info(f"Cleaned up raster folder: {raster_dir}")
                except Exception as e:
                    logger.warning(f"Could not clean {raster_dir}: {e}")

    logger.info("==================================================")
    logger.info("DPPD PIPELINE EXECUTION COMPLETED")
    logger.info("==================================================")
    return success_overall


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
