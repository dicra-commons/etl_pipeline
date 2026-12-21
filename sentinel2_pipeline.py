"""
Sentinel-2 Monthly Raster & Vector Pipeline

Features
- Monthly Sentinel-2 Surface Reflectance (Harmonized) downloads via Google Earth Engine
- Automatic current month detection when month arguments are not provided
- Cloud and shadow masking using Scene Classification Layer (SCL)
- Optical band scaling (x0.0001)
- Computes 9 spectral indices: NDVI, NDWI, NDRE, NDMI, MNDWI, SAVI, BSI, EVI, LAI
- Dynamic value clamping per index specification
- Direct GeoTIFF export via geemap / GEE
- Local clipping using Rasterio with state boundary GeoJSONs
- EPSG:3857 COG creation using GDAL
- Automatic temporary raster cleanup
- Zonal statistics computation for District and Subdistrict boundaries (mean, min, max, median, count, sum, histogram, rank)
- Optional PMTiles generation via tippecanoe
- S3 & optional Azure Blob Storage uploads (4326 rasters, 3857 COGs, vector GeoJSONs, PMTiles)
- Cloud Zarr append support via s3_utils
"""

# IMPORTS

import os
import sys
import gc
import json
import shutil
import calendar
import argparse
import subprocess
import logging
from datetime import datetime
from pathlib import Path

import ee
import geemap
import numpy as np
import pandas as pd
import rasterio
from rasterio.mask import mask
from shapely.geometry import shape
from rasterstats import zonal_stats, point_query

import random
import re
import time
import threading
from concurrent.futures import ThreadPoolExecutor

import s3_utils

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s"
)
logger = logging.getLogger("sentinel2-pipeline")

# EXPORT & COG SETTINGS

COLLECTION_ID = "COPERNICUS/S2_SR_HARMONIZED"
EXPORT_SCALE = 100
# Bands processed at once within a state. geedim already threads its tile
# downloads, so this multiplies concurrent Earth Engine requests; 4 keeps that
# in hand while saturating a 4-vCPU shard.
BAND_WORKERS = int(os.getenv("BAND_WORKERS", "2"))   # matches the sentinel2 task definition (2 vCPU)
# geedim 2.x drives its tile fetches through asyncio, and two threads entering it
# collide with "This event loop is already running" / "cannot schedule new futures
# after shutdown". Downloads take turns; the clip, COG, zonal stats and uploads of
# other bands carry on around them, which is where most of the wall clock is.
_DOWNLOAD_LOCK = threading.Lock()

# Earth Engine rejects exports when too many are in flight. It is transient, but
# unhandled it costs a whole state-index for the month: the 30 September run lost
# maharashtra/ndmi and kerala/ndre this way while every other index completed.
# lst and sentinel5p already retry their exports; sentinel2 did not.
_GEE_THROTTLE = re.compile(
    r"too many requests|concurrency limit|rate limit|quota exceeded|\b429\b", re.I)


def _download_with_retry(image, filename, region, scale, attempts=4):
    """Download one band, retrying only the throttles.

    The lock is re-taken per attempt rather than held across the backoff -
    geedim is not thread-safe, but sleeping inside the lock would stall every
    other band behind one throttled download. The backoff is jittered because
    the workers that get rejected together would otherwise retry together and
    collide again.
    """
    for attempt in range(1, attempts + 1):
        try:
            with _DOWNLOAD_LOCK:
                geemap.download_ee_image(
                    image=image, filename=filename, region=region,
                    crs="EPSG:4326", scale=scale, dtype="float32",
                    unmask_value=0, overwrite=True,
                )
            return
        except Exception as exc:
            if attempt == attempts or not _GEE_THROTTLE.search(str(exc)):
                raise
            delay = min(90, 10 * 2 ** (attempt - 1)) + random.uniform(0, 8)
            logger.warning(
                f"Earth Engine throttled {os.path.basename(filename)} "
                f"(attempt {attempt}/{attempts}), retrying in {delay:.0f}s: {exc}"
            )
            time.sleep(delay)
TARGET_CRS = "EPSG:3857"
GDAL_RESAMPLING = "bilinear"

COG_OPTIONS = [
    "-of", "COG",
    "-co", "COMPRESS=LZW",
    "-co", "BLOCKSIZE=256",
    "-ot", "Float32",
    "-co", "OVERVIEWS=2,4,8,16,32",
    "-co", "OVERVIEW_COMPRESS=DEFLATE"
]

# STATE CODE MAP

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
    "wb": "westbengal"
}

# SPECTRAL INDICES

ALL_INDICES = [
    "ndvi", "ndwi", "ndre", "ndmi", "mndwi", "savi", "bsi", "evi", "lai"
]

# DATE RANGE HELPER

def month_range(year: int, month: int):
    """
    Generate ee.Date start, end and standard date string (YYYYMMDD)
    corresponding to the last day of the given month.
    """
    start = ee.Date.fromYMD(year, month, 1)
    end = start.advance(1, "month")
    last_day = calendar.monthrange(year, month)[1]
    datestr = f"{year}{month:02d}{last_day:02d}"
    return start, end, datestr

# SENTINEL-2 TRANSFORMATIONS & INDICES

def scale_s2(img):
    """Scale optical bands by 0.0001."""
    optical = img.select(["B2", "B3", "B4", "B5", "B8", "B11"]).multiply(0.0001)
    return img.addBands(optical, overwrite=True)

def mask_s2_scl(img):
    """
    Mask pixels using Scene Classification Layer (SCL).
    Values 4 (Vegetation), 5 (Bare Soils), 6 (Water) are kept.
    """
    scl = img.select("SCL")
    mask_val = (
        scl.eq(4)
        .Or(scl.eq(5))
        .Or(scl.eq(6))
    )
    return img.updateMask(mask_val)

def add_indices(img):
    """Calculate 9 Sentinel-2 spectral indices."""
    ndvi = img.normalizedDifference(["B8", "B4"]).rename("ndvi")
    ndwi = img.normalizedDifference(["B3", "B8"]).rename("ndwi")
    ndre = img.normalizedDifference(["B8", "B5"]).rename("ndre")
    ndmi = img.normalizedDifference(["B8", "B11"]).rename("ndmi")
    mndwi = img.normalizedDifference(["B3", "B11"]).rename("mndwi")

    savi = img.expression(
        "1.5 * (NIR - RED) / (NIR + RED + 0.5)", {
            "NIR": img.select("B8"),
            "RED": img.select("B4")
        }
    ).rename("savi")

    bsi = img.expression(
        "((SWIR + RED) - (NIR + BLUE)) / ((SWIR + RED) + (NIR + BLUE))", {
            "SWIR": img.select("B11"),
            "RED": img.select("B4"),
            "NIR": img.select("B8"),
            "BLUE": img.select("B2")
        }
    ).rename("bsi")

    evi = img.expression(
        "2.5 * (NIR - RED) / (NIR + 6 * RED - 7.5 * BLUE + 1)", {
            "NIR": img.select("B8"),
            "RED": img.select("B4"),
            "BLUE": img.select("B2")
        }
    ).rename("evi")

    lai = evi.expression(
        "3.618 * EVI - 0.118", {"EVI": evi}
    ).rename("lai")

    return img.addBands([ndvi, ndwi, ndre, ndmi, mndwi, savi, bsi, evi, lai])

def clamp_indices(img):
    """Clamp calculated spectral indices to valid physical bounds."""
    return img.addBands([
        img.select("ndvi").clamp(-1, 1),
        img.select("ndwi").clamp(-1, 1),
        img.select("ndre").clamp(-1, 1),
        img.select("ndmi").clamp(-1, 1),
        img.select("mndwi").clamp(-1, 1),
        img.select("savi").clamp(-1, 1),
        img.select("bsi").clamp(-1, 1),
        img.select("evi").clamp(-1, 1.2),
        img.select("lai").clamp(0, 8)
    ], overwrite=True)

# LOCAL RASTER CLIPPING & COG CREATION

def local_clip_raster(input_raster, output_raster, geojson_path):
    """Clip a raster to the exact polygon boundary defined in geojson_path."""
    with open(geojson_path, "r", encoding="utf-8") as f:
        geojson_data = json.load(f)

    shapes = []
    if geojson_data.get("type") == "FeatureCollection":
        for feature in geojson_data.get("features", []):
            shapes.append(feature["geometry"])
    elif geojson_data.get("type") == "Feature":
        shapes.append(geojson_data["geometry"])
    else:
        shapes.append(geojson_data)

    with rasterio.open(input_raster) as src:
        out_image, out_transform = mask(
            src,
            shapes,
            crop=True,
            nodata=-9999
        )
        out_meta = src.meta.copy()
        out_meta.update({
            "driver": "GTiff",
            "height": out_image.shape[1],
            "width": out_image.shape[2],
            "transform": out_transform,
            "nodata": -9999,
            "compress": "lzw",
            "tiled": True,
            "dtype": "float32"
        })
        with rasterio.open(output_raster, "w", **out_meta) as dest:
            dest.write(out_image.astype("float32"))

def create_cog_3857(input_raster, output_raster):
    """Reproject raster to EPSG:3857 and convert to Cloud-Optimized GeoTIFF."""
    command = [
        "gdalwarp",
        "-t_srs", TARGET_CRS,
        "-r", GDAL_RESAMPLING,
        "-multi",
        "-wo", "NUM_THREADS=ALL_CPUS",
        str(input_raster),
        str(output_raster)
    ] + COG_OPTIONS

    subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

# ZONAL STATISTICS & VECTOR PROCESSING

def process_zonal(raster_file, geojson_path, output_path):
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
            nodata=-9999,
            all_touched=True
        )

        if not z_stats or z_stats[0]["count"] == 0:
            pq = point_query(centroid(geometry), str(raster_file), nodata=-9999)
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

        # Extract identifier for ranking
        uid = (
            ft["properties"].get("uid")
            or ft["properties"].get("dist_name")
            or ft["properties"].get("Mandal_Nam")
            or idx
        )
        rank_list.append((uid, zs.get("mean")))

    # Rank features by mean (descending order)
    rank_list_sorted = sorted(
        rank_list,
        key=lambda x: (x[1] is not None, x[1] if x[1] is not None else -999999),
        reverse=True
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

# PMTILES CONVERSION (OPTIONAL)

def convert_to_pmtiles(geojson_path, pmtiles_path):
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
            str(geojson_path)
        ]
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        return True
    except Exception as e:
        logger.debug(f"PMTiles conversion notice for {geojson_path}: {e}")
        return False

def shutil_which_tippecanoe():
    """Find tippecanoe binary in PATH or common directories."""
    candidates = [
        "tippecanoe",
        os.path.join(str(s3_utils.get_base_dir()), "tippecanoe", "tippecanoe"),
        os.path.join(str(s3_utils.get_base_dir()), "tippecanoe", "tippecanoe.exe"),
        "./tippecanoe/tippecanoe"
    ]
    for c in candidates:
        if os.path.exists(c) or (sys.platform == "win32" and os.path.exists(c + ".exe")):
            return c
    import shutil
    return shutil.which("tippecanoe")

# MAIN PIPELINE LOGIC

def resolve_boundary_path(base_dir, subfolder, state_code):
    """
    Search for the appropriate boundary GeoJSON matching state_code across candidate directories.
    """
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
        f"{state_code}.geojson"
    ]

    for candidate_dir in candidates:
        if not os.path.exists(candidate_dir):
            continue
        for fname in filenames:
            p = os.path.join(candidate_dir, fname)
            if os.path.exists(p):
                return p
        # Scan for matching files in directory
        for f in os.listdir(candidate_dir):
            if f.startswith(f"{state_code}_") and f.endswith(".geojson"):
                return os.path.join(candidate_dir, f)

    return None

def main():
    now = datetime.now()

    parser = argparse.ArgumentParser(
        description="Sentinel-2 Automation Pipeline (Indices, Clipping, Zonal Stats, Cloud Uploads)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument("--year", type=int, default=now.year, help="Year to process (default: current year)")
    parser.add_argument("--month", type=int, default=None, help="Single month (1-12) to process (default: current month)")
    parser.add_argument("--start-month", type=int, default=None, help="Start month (1-12, default: current month)")
    parser.add_argument("--end-month", type=int, default=None, help="End month (1-12, default: current month)")
    parser.add_argument("--state", type=str, default=None, help="Specific state code to process (e.g. 'up', 'ts') or 'all'")
    parser.add_argument("--indices", type=str, default=None, help="Comma-separated list of indices (default: all 9)")
    parser.add_argument("--scale", type=int, default=EXPORT_SCALE, help="GEE export scale in meters")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip district/subdistrict zonal statistics calculation")
    # Cloud upload target is now controlled via CLOUD_TARGET in .env

    parser.add_argument("--shard-index", type=int, default=0,
                        help="0-based index of this shard")
    parser.add_argument("--shard-count", type=int, default=1,
                        help="Total shards; states are split round-robin across them")

    args = parser.parse_args()

    # Automatically fetch current month if month is not given
    if args.month is not None:
        start_month = args.month
        end_month = args.month
    else:
        start_month = args.start_month if args.start_month is not None else now.month
        end_month = args.end_month if args.end_month is not None else start_month

    year = args.year

    # Validate month bounds
    start_month = max(1, min(12, start_month))
    end_month = max(1, min(12, end_month))
    if start_month > end_month:
        end_month = start_month

    # Determine indices to process
    if args.indices:
        selected_indices = [idx.strip().lower() for idx in args.indices.split(",") if idx.strip().lower() in ALL_INDICES]
        if not selected_indices:
            logger.error(f"No valid indices specified in '{args.indices}'. Available: {ALL_INDICES}")
            return False
    else:
        selected_indices = list(ALL_INDICES)

    # Determine states to process
    if args.state and args.state.lower() != "all":
        state_code_lower = args.state.lower().strip()
        if state_code_lower in STATE_CODE_MAP:
            target_states = {state_code_lower: STATE_CODE_MAP[state_code_lower]}
        else:
            # Check if full state name was passed
            matching = {k: v for k, v in STATE_CODE_MAP.items() if v == state_code_lower or v == state_code_lower.replace(" ", "")}
            if matching:
                target_states = matching
            else:
                logger.error(f"Unknown state code or name: '{args.state}'.")
                return False
    else:
        target_states = STATE_CODE_MAP

    # Round-robin rather than contiguous, so the big states spread evenly.
    if args.shard_count > 1:
        target_states = dict(list(target_states.items())[args.shard_index::args.shard_count])
        logger.info(f"Shard {args.shard_index}/{args.shard_count}: {len(target_states)} states")

    logger.info("==================================================")
    logger.info("DICRA SENTINEL-2 PIPELINE")
    logger.info(f"Year: {year} | Months: {start_month} -> {end_month}")
    logger.info(f"Indices: {selected_indices}")
    logger.info(f"States Count: {len(target_states)}")
    logger.info("==================================================")

    # Initialize environment and Google Earth Engine
    try:
        s3_utils.validate_env()
        s3_utils.initialize_gee()
    except Exception as e:
        logger.error(f"Failed to initialize GEE or validate environment: {e}")
        return False

    base_dir = str(s3_utils.get_base_dir())

    # Output directory paths
    raw_raster_dir = os.path.join(base_dir, "SENTINEL2", "raster_raw")
    clipped_raster_dir = os.path.join(base_dir, "SENTINEL2", "raster_4326")
    raster_3857_dir = os.path.join(base_dir, "SENTINEL2", "raster")
    district_out_dir = os.path.join(base_dir, "SENTINEL2", "vector", "district")
    subdistrict_out_dir = os.path.join(base_dir, "SENTINEL2", "vector", "subdistrict")

    os.makedirs(raw_raster_dir, exist_ok=True)
    os.makedirs(clipped_raster_dir, exist_ok=True)
    os.makedirs(raster_3857_dir, exist_ok=True)
    os.makedirs(district_out_dir, exist_ok=True)
    os.makedirs(subdistrict_out_dir, exist_ok=True)

    success_overall = True

    for month in range(start_month, end_month + 1):
        ee_start, ee_end, datestr = month_range(year, month)
        logger.info(f"\n>>>>>>>> Processing Period: {year}-{month:02d} (Date Identifier: {datestr}) <<<<<<<<")

        for code, state in target_states.items():
            logger.info("--------------------------------------------------")
            logger.info(f"STATE: {state.upper()} ({code.upper()}) | Month: {month:02d}")
            logger.info("--------------------------------------------------")

            state_geojson = resolve_boundary_path(base_dir, "state_boundary", code)
            district_geojson = resolve_boundary_path(base_dir, "district_boundary", code)
            subdistrict_geojson = resolve_boundary_path(base_dir, "subdistrict_boundary", code)

            if not state_geojson or not os.path.exists(state_geojson):
                logger.warning(f"State boundary missing for {state} ({code}), skipping.")
                continue

            try:
                with open(state_geojson, "r", encoding="utf-8") as f:
                    aoi = geemap.coreutils.geojson_to_ee(json.load(f))
            except Exception as e:
                logger.error(f"Failed to load state boundary for {state}: {e}")
                continue

            # Query and composite Sentinel-2 collection
            try:
                s2_collection = (
                    ee.ImageCollection(COLLECTION_ID)
                    .filterBounds(aoi)
                    .filterDate(ee_start, ee_end)
                    .filter(ee.Filter.lt("CLOUDY_PIXEL_PERCENTAGE", 80))
                    .map(mask_s2_scl)
                    .map(scale_s2)
                    .map(add_indices)
                    .map(clamp_indices)
                )

                count = s2_collection.size().getInfo()
                logger.info(f"Sentinel-2 images found: {count}")

                if count == 0:
                    logger.warning(f"No Sentinel-2 data found for {state} in {year}-{month:02d}")
                    continue

                monthly_composite = s2_collection.select(selected_indices).mean().clip(aoi)

            except Exception as e:
                logger.error(f"Error querying GEE Sentinel-2 collection for {state}: {e}")
                success_overall = False
                continue

            # Process each spectral index
            # Each band is independent - its own filenames and S3 keys - and the
            # work is a mix of GEE downloads, gdalwarp subprocesses and rasterio,
            # all of which release the GIL. Threads, not processes: the ee.Image
            # captured per band is not picklable.
            def _process_band(band):
                    band_ok = True
                    filename = f"{state}_{band}_{datestr}.tif"
                    raw_output = os.path.join(raw_raster_dir, filename)
                    clipped_output = os.path.join(clipped_raster_dir, filename)
                    cog_3857_output = os.path.join(raster_3857_dir, filename)

                    logger.info(f"Processing index: {band.upper()} -> {filename}")

                    # 1. Export Raw GeoTIFF from Earth Engine
                    try:
                        if not os.path.exists(clipped_output) and not os.path.exists(cog_3857_output):
                            logger.info(f"Downloading raw raster: {filename}")
                            _download_with_retry(
                                image=monthly_composite.select(band),
                                filename=raw_output,
                                region=aoi.geometry(),
                                scale=args.scale,
                            )
                            logger.info(f"Raw raster saved: {raw_output}")

                            # 2. Local Clip to State Boundary (EPSG:4326)
                            logger.info(f"Clipping to state boundary: {clipped_output}")
                            local_clip_raster(raw_output, clipped_output, state_geojson)

                            # Clean up raw temporary file
                            if os.path.exists(raw_output):
                                os.remove(raw_output)

                        # 3. Create EPSG:3857 COG
                        if os.path.exists(clipped_output) and not os.path.exists(cog_3857_output):
                            logger.info(f"Creating 3857 COG: {cog_3857_output}")
                            create_cog_3857(clipped_output, cog_3857_output)

                    except Exception as e:
                        logger.error(f"Failed to export/clip raster for {state} {band}: {e}")
                        if os.path.exists(raw_output):
                            try:
                                os.remove(raw_output)
                            except Exception:
                                pass
                        band_ok = False
                        return

                    # 4. Upload Rasters to S3 / Azure
                    if os.path.exists(clipped_output):
                        s3_key_4326 = s3_utils.build_s3_key(band, "RASTER_4326", filename)
                        logger.info(f"Uploading EPSG:4326 raster to cloud: {s3_key_4326}")
                        s3_utils.upload_to_cloud(clipped_output, s3_key_4326)

                    if os.path.exists(cog_3857_output):
                        s3_key_3857 = s3_utils.build_s3_key("raster", filename)
                        logger.info(f"Uploading EPSG:3857 COG to cloud: {s3_key_3857}")
                        s3_utils.upload_to_cloud(cog_3857_output, s3_key_3857)

                    # 5. Append EPSG:4326 raster to Cloud Zarr Store
                    if os.path.exists(clipped_output):
                        logger.info(f"Appending {filename} to Cloud Zarr store ({state}_{band}.zarr)...")
                        try:
                            s3_utils.append_raster_to_zarr(
                                tif_path_or_da=clipped_output,
                                state_name=state,
                                parameter=band,
                                date=pd.to_datetime(datestr, format="%Y%m%d"),
                            )
                        except Exception as e:
                            logger.warning(f"Zarr append notice for {filename}: {e}")

                    # 6. Zonal Statistics on Boundaries
                    if not args.skip_zonal and os.path.exists(clipped_output):
                        vec_basename = filename.replace(".tif", ".geojson")

                        # District Zonal Stats
                        if district_geojson and os.path.exists(district_geojson):
                            dist_geojson_out = os.path.join(district_out_dir, vec_basename)
                            logger.info(f"Calculating District Zonal Stats -> {vec_basename}")
                            if process_zonal(clipped_output, district_geojson, dist_geojson_out):
                                # Upload District GeoJSON
                                s3_key_dist = s3_utils.build_s3_key("vector", "district", vec_basename)
                                s3_utils.upload_to_cloud(dist_geojson_out, s3_key_dist)

                                # Convert to PMTiles & Upload
                                pmtiles_out = dist_geojson_out.replace(".geojson", ".pmtiles")
                                if convert_to_pmtiles(dist_geojson_out, pmtiles_out):
                                    s3_key_dist_pm = s3_utils.build_s3_key("vector", "district", os.path.basename(pmtiles_out))
                                    s3_utils.upload_to_cloud(pmtiles_out, s3_key_dist_pm)

                        # Subdistrict Zonal Stats
                        if subdistrict_geojson and os.path.exists(subdistrict_geojson):
                            subdist_geojson_out = os.path.join(subdistrict_out_dir, vec_basename)
                            logger.info(f"Calculating Subdistrict Zonal Stats -> {vec_basename}")
                            if process_zonal(clipped_output, subdistrict_geojson, subdist_geojson_out):
                                # Upload Subdistrict GeoJSON
                                s3_key_sub = s3_utils.build_s3_key("vector", "subdistrict", vec_basename)
                                s3_utils.upload_to_cloud(subdist_geojson_out, s3_key_sub)

                                # Convert to PMTiles & Upload
                                pmtiles_out = subdist_geojson_out.replace(".geojson", ".pmtiles")
                                if convert_to_pmtiles(subdist_geojson_out, pmtiles_out):
                                    s3_key_sub_pm = s3_utils.build_s3_key("vector", "subdistrict", os.path.basename(pmtiles_out))
                                    s3_utils.upload_to_cloud(pmtiles_out, s3_key_sub_pm)

                    # Clean memory between index iterations
                    gc.collect()
                    return band_ok

            with ThreadPoolExecutor(max_workers=BAND_WORKERS) as pool:
                results = list(pool.map(_process_band, selected_indices))
            if not all(results):
                success_overall = False

            del monthly_composite
            del s2_collection
            gc.collect()

    # Clean up local raster directories upon successful execution
    if success_overall:
        logger.info("--- Cleaning up local raster folders ---")
        for raster_dir in [raw_raster_dir, clipped_raster_dir, raster_3857_dir]:
            if os.path.exists(raster_dir):
                try:
                    shutil.rmtree(raster_dir)
                    logger.info(f"Cleaned up raster folder: {raster_dir}")
                except Exception as e:
                    logger.warning(f"Could not clean {raster_dir}: {e}")

    logger.info("==================================================")
    logger.info("SENTINEL-2 PIPELINE EXECUTION COMPLETED")
    logger.info("==================================================")
    return success_overall

if __name__ == "__main__":
    sys.exit(0 if main() else 1)
