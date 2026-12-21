# ERA5 DAILY STATISTICS PIPELINE
# Uses: Google Earth Engine (ECMWF/ERA5/HOURLY) aggregated to IST (UTC+05:30)
# Variables: Pressure, Humidity (RH), Temperature, Precipitation, Wind Speed
# Statistics: avg/min/max per variable + total precipitation
# Downloads: First day of each month in date range

import os
import sys

from dotenv import load_dotenv
load_dotenv()

import s3_utils

# Optional PROJ data directory setup (only if PROJ_LIB is defined in .env)
s3_utils.setup_proj_env()

import argparse
import re
import json
import ee
import requests
import xarray as xr
import rioxarray as rxr
import shutil
import numpy as np
import pandas as pd
from datetime import datetime
from pathlib import Path
from rasterio.enums import Resampling
import geopandas as gpd
from rasterstats import zonal_stats
from tqdm import tqdm
import subprocess
import logging
import warnings
import zipfile
import time
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
import gc

warnings.filterwarnings("ignore")

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("era5-stats-pipeline")

# STATE MAPPING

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

# VARIABLE DEFINITIONS

ERA5_VARIABLES = [
    "2m_dewpoint_temperature",
    "2m_temperature",
    "surface_pressure",
    "total_precipitation",
    "10m_u_component_of_wind",
    "10m_v_component_of_wind",
]

LAYER_CONFIG = [
    ("daily_mean",    "surface_pressure",           "avgpressure"),
    ("daily_minimum", "surface_pressure",           "minpressure"),
    ("daily_maximum", "surface_pressure",           "maxpressure"),
    ("daily_mean",    "2m_dewpoint_temperature",    "_d2m_mean"),
    ("daily_minimum", "2m_dewpoint_temperature",    "_d2m_min"),
    ("daily_maximum", "2m_dewpoint_temperature",    "_d2m_max"),
    ("daily_mean",    "2m_temperature",             "_t2m_mean"),
    ("daily_minimum", "2m_temperature",             "_t2m_min"),
    ("daily_maximum", "2m_temperature",             "_t2m_max"),
    ("daily_mean",    "2m_temperature",             "avgtemperature"),
    ("daily_minimum", "2m_temperature",             "mintemperature"),
    ("daily_maximum", "2m_temperature",             "maxtemperature"),
    ("daily_sum",     "total_precipitation",        "totprecipitation"),
    ("daily_mean",    "10m_u_component_of_wind",    "_u10_mean"),
    ("daily_mean",    "10m_v_component_of_wind",    "_v10_mean"),
    ("daily_minimum", "10m_u_component_of_wind",    "_u10_min"),
    ("daily_minimum", "10m_v_component_of_wind",    "_v10_min"),
    ("daily_maximum", "10m_u_component_of_wind",    "_u10_max"),
    ("daily_maximum", "10m_v_component_of_wind",    "_v10_max"),
]

DOWNLOAD_REQUESTS = list({(stat, var) for stat, var, _ in LAYER_CONFIG})

# DATE HELPERS

# Concurrency. GEE fetches all daily bands for a date in a single GeoTIFF request.
# The local pool is bounded by the task's vCPU count.
ZONAL_WORKERS = int(os.getenv("ZONAL_WORKERS", "8"))   # era5 task is 8 vCPU
# Uploads and zarr appends were 37% of the measured run and are network-bound,
# so they get far more workers than there are cores.
ZARR_WORKERS = int(os.getenv("ZARR_WORKERS", "24"))
UPLOAD_WORKERS = int(os.getenv("UPLOAD_WORKERS", "32"))

TARGET_DAY = 1

def get_monthly_target_days(start_date_str: str, end_date_str: str):
    start = pd.to_datetime(start_date_str)
    end   = pd.to_datetime(end_date_str)
    month_starts = pd.date_range(
        start=start.replace(day=1),
        end=end.replace(day=1),
        freq="MS"
    )
    results = []
    for ms in month_starts:
        try:
            target = ms.replace(day=TARGET_DAY)
        except ValueError:
            continue
        if target >= start and target <= end:
            results.append(target)
    return results

# CLI ARGUMENTS

def get_current_month_range():
    """Return (start_date, end_date) strings for the current month in YYYY-MM-DD format."""
    now = datetime.now()
    import calendar
    last_day = calendar.monthrange(now.year, now.month)[1]
    return (
        f"{now.year}-{now.month:02d}-01",
        f"{now.year}-{now.month:02d}-{last_day:02d}",
    )

def parse_args():
    default_start, default_end = get_current_month_range()
    parser = argparse.ArgumentParser(
        description=f"ERA5 Daily Statistics Pipeline - Multi State (Monthly Day {TARGET_DAY})",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument("--base-dir",    default=str(s3_utils.get_base_dir()),   help="Base directory for inputs/outputs")
    parser.add_argument("--start-date",  default=default_start, help="Start date (YYYY-MM-DD)")
    parser.add_argument("--end-date",    default=default_end,   help="End date (YYYY-MM-DD)")
    # Cloud upload target is now controlled via CLOUD_TARGET in .env
    
    return parser.parse_args()

# UTILITY FUNCTIONS

def kelvin_to_celsius(da):
    return da - 273.15

def compute_rh(t2m_k, d2m_k):
    t_c  = kelvin_to_celsius(t2m_k)
    d_c  = kelvin_to_celsius(d2m_k)
    alpha, beta = 17.625, 243.04
    es_t = 6.112 * np.exp(alpha * t_c  / (beta + t_c))
    e_d  = 6.112 * np.exp(alpha * d_c  / (beta + d_c))
    rh   = 100.0 * (e_d / es_t)
    return rh.clip(0, 100)

def align_da_to_template(da, template_da):
    da = da.astype("float32")
    da = da.rio.reproject_match(template_da, resampling=Resampling.bilinear)
    da.attrs = {}
    da.encoding = {}
    return da

def safe_append_to_zarr(da, zarr_path, date, var_name="data"):
    zarr_path = Path(zarr_path)
    da = da.expand_dims(time=[pd.to_datetime(date)])
    da.name = var_name

    if not zarr_path.exists():
        ds = da.to_dataset()
        ds.to_zarr(zarr_path, mode="w", consolidated=True)
        return

    ds_existing = xr.open_zarr(zarr_path, consolidated=True)
    existing_times = pd.to_datetime(ds_existing.time.values)
    if pd.to_datetime(date) in existing_times:
        return

    template = ds_existing[var_name].isel(time=0)
    da = align_da_to_template(da, template)
    ds = da.to_dataset()
    ds.to_zarr(zarr_path, mode="a", append_dim="time", consolidated=True)
    ds_existing.close()

def process_zarrs(raster_folder, output_dir, file_prefix_filter=None):
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    tif_files = list(Path(raster_folder).glob(f"{file_prefix_filter}*.tif"))
    if not tif_files:
        return

    groups = {}
    for tif in tif_files:
        parts = tif.stem.split("_")
        if len(parts) < 3: continue
        group_key = "_".join(parts[:-1]) 
        date_str = parts[-1]
        groups.setdefault(group_key, []).append((tif, date_str))

    for group_key, files in tqdm(groups.items(), desc=f"Zarr {file_prefix_filter}", leave=False):
        try:
            zarr_path = output_dir / f"{group_key}.zarr"
            files = sorted(files, key=lambda x: x[1])
            template_da = None
            
            if file_prefix_filter and group_key.startswith(file_prefix_filter):
                 correct_var_name = group_key[len(file_prefix_filter):]
            else:
                parts = group_key.split("_")
                if len(parts) >= 2:
                    correct_var_name = "_".join(parts[1:])
                else:
                    correct_var_name = "data"

            var_name = correct_var_name
            
            if zarr_path.exists():
                ds_existing = xr.open_zarr(zarr_path, consolidated=True)
                existing_vars = list(ds_existing.data_vars)
                if existing_vars:
                    var_name = existing_vars[0]
                template_da = ds_existing[var_name].isel(time=0)

            for tif, date_str in files:
                date = datetime.strptime(date_str, "%Y%m%d")
                da = rxr.open_rasterio(tif, masked=True).squeeze()
                
                if "x" not in da.dims:
                    if "longitude" in da.coords: da = da.rename({"longitude": "x", "latitude": "y"})
                    elif "lon" in da.coords: da = da.rename({"lon": "x", "lat": "y"})
                
                if da.rio.crs is None:
                    da = da.rio.write_crs("EPSG:4326")

                if template_da is None:
                    da = da.astype("float32")
                    da.name = var_name
                    da.attrs = {}
                    da.encoding = {}
                    template_da = da
                else:
                    da = align_da_to_template(da, template_da)

                safe_append_to_zarr(da, zarr_path, date, var_name=var_name)
                da.close()
                del da

            if template_da is not None:
                if hasattr(template_da, 'close'):
                    template_da.close()
            
            if 'ds_existing' in locals():
                ds_existing.close()

        except Exception as e:
            log.error(f"Zarr failed for {group_key}: {e}")

def clean_state_name(full_name):
    return full_name.lower().replace(" ", "")

def write_cog_safe(da, path, target_crs="EPSG:3857"):
    dims = set(da.dims)
    if {"longitude", "latitude"} <= dims:
        da = da.rename({"longitude": "x", "latitude": "y"})
    elif {"lon", "lat"} <= dims:
        da = da.rename({"lon": "x", "lat": "y"})

    if "x" not in da.dims and "longitude" in da.dims:
        da = da.swap_dims({"longitude": "x"})
    if "y" not in da.dims and "latitude" in da.dims:
        da = da.swap_dims({"latitude": "y"})

    if not {"x", "y"} <= set(da.dims):
        raise ValueError(f"Raster has no spatial dims: {da.dims}")

    da.rio.set_spatial_dims(x_dim="x", y_dim="y", inplace=True)

    if da.rio.crs is None:
        da = da.rio.write_crs("EPSG:4326")

    if str(da.rio.crs) != target_crs:
        da = da.rio.reproject(target_crs, resampling=Resampling.bilinear)

    path = Path(path)
    if path.exists():
        path.unlink()

    da = da.astype("float32")
    da.attrs    = {}
    da.encoding = {}

    da.rio.to_raster(
        path,
        driver="COG",
        compress="DEFLATE",
        predictor=2,
        blocksize=512,
        nodata=np.nan,
        overview_resampling="nearest"
    )

GEE_COLLECTION = "ECMWF/ERA5/HOURLY"
HOURS_PER_DAY = 24

GEE_BAND_MAP = {
    "2m_temperature":          "temperature_2m",
    "2m_dewpoint_temperature": "dewpoint_temperature_2m",
    "surface_pressure":        "surface_pressure",
    "total_precipitation":     "total_precipitation",
    "10m_u_component_of_wind": "u_component_of_wind_10m",
    "10m_v_component_of_wind": "v_component_of_wind_10m",
}

def download_era5_gee_daily(date_obj, wanted, out_dir, area, max_retries=5):
    """Aggregate ECMWF/ERA5/HOURLY over the IST (UTC+05:30) day and download one multi-band GeoTIFF."""
    os.makedirs(out_dir, exist_ok=True)
    date_ymd = date_obj.strftime("%Y%m%d")
    out_tif = Path(out_dir) / f"era5stats_{date_ymd}_gee.tif"

    if out_tif.exists():
        log.info(f"⏭ Already exists: {out_tif.name}")
        return str(out_tif), list(wanted)

    # Convert IST day [00:00, 24:00) to UTC window [prev 18:30Z, curr 18:30Z)
    ist_start = pd.Timestamp(date_obj).tz_localize("Asia/Kolkata")
    utc_start = ist_start.tz_convert("UTC")
    utc_end = utc_start + pd.Timedelta(days=1)

    # area is [north, west, south, east] -> GEE Rectangle [west, south, east, north]
    north, west, south, east = area
    region = ee.Geometry.Rectangle([west, south, east, north], proj="EPSG:4326", geodesic=False)

    col = ee.ImageCollection(GEE_COLLECTION).filterDate(
        utc_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        utc_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
    )

    count = col.size().getInfo()
    # A day Earth Engine holds only part of would still reduce to a mean, a
    # minimum, a maximum and a rain total, and be published as the whole day.
    # The archive runs about six days behind, so an early run lands here.
    if count != HOURS_PER_DAY:
        raise RuntimeError(
            f"{GEE_COLLECTION} has {count} of {HOURS_PER_DAY} hourly images for {date_obj:%Y-%m-%d} IST "
            f"({utc_start:%Y-%m-%d %H:%M}Z to {utc_end:%Y-%m-%d %H:%M}Z); not publishing a partial day"
        )

    # Download on the collection's own grid: 0.25 degree cells centred on
    # multiples of 0.25. A bare scale puts the cell edges there instead, and
    # every value lands half a cell, about 14 km, from where it belongs.
    native = col.first().select(0).projection().getInfo()

    reducers = {
        "daily_mean":    lambda img_col: img_col.mean(),
        "daily_minimum": lambda img_col: img_col.min(),
        "daily_maximum": lambda img_col: img_col.max(),
        "daily_sum":     lambda img_col: img_col.sum(),
    }

    band_images = []
    for stat, var in wanted:
        gee_band = GEE_BAND_MAP[var]
        reducer = reducers[stat]
        band_name = f"{stat}__{var}"
        reduced = reducer(col.select([gee_band])).rename([band_name])
        band_images.append(reduced)

    combined = ee.Image.cat(band_images).toFloat()

    log.info(f"Downloading GEE ERA5 Stats ({len(wanted)} bands, {count} hourly images) for {date_obj:%Y-%m-%d} (IST)...")
    for attempt in range(1, max_retries + 1):
        try:
            url = combined.getDownloadURL({
                "region": region,
                "crs": native["crs"],
                "crs_transform": native["transform"],
                "format": "GEO_TIFF",
            })
            resp = requests.get(url, stream=True, timeout=300)
            resp.raise_for_status()
            tmp_tif = out_tif.with_suffix(".tif.part")
            with open(tmp_tif, "wb") as f:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)
            if out_tif.exists():
                out_tif.unlink()
            tmp_tif.rename(out_tif)
            log.info(f"Saved: {out_tif.name}")
            return str(out_tif), list(wanted)
        except Exception as e:
            err_msg = str(e).lower()
            is_transient = (
                "429" in err_msg
                or "too many requests" in err_msg
                or "500" in err_msg
                or "502" in err_msg
                or "503" in err_msg
                or "504" in err_msg
                or "timed out" in err_msg
            )
            if is_transient and attempt < max_retries:
                wait_s = min(15 * (2 ** (attempt - 1)), 180)
                log.warning(f"GEE transient error (attempt {attempt}/{max_retries}); retrying in {wait_s}s: {e}")
                time.sleep(wait_s)
                continue
            log.error(f"GEE download failed for {date_obj:%Y-%m-%d}: {e}")
            raise

def process_and_clip(gee_tif_path, band_keys, date_obj, gj_state_dir, output_base):
    raster_4326_dir = Path(output_base) / "RASTER_4326"
    raster_3857_dir = Path(output_base) / "RASTER"
    raster_4326_dir.mkdir(parents=True, exist_ok=True)
    raster_3857_dir.mkdir(parents=True, exist_ok=True)

    date_str = date_obj.strftime("%Y%m%d")

    state_files = list(Path(gj_state_dir).glob("*_state_boundary.geojson"))
    if not state_files:
        log.warning(f"No state boundary files in {gj_state_dir}")
        return []

    states_cache = []
    for state_gj in state_files:
        code = state_gj.name.split("_")[0]
        if code not in STATE_CODE_MAP:
            continue
        full_name  = STATE_CODE_MAP[code]
        clean_name = clean_state_name(full_name)
        try:
            gdf = gpd.read_file(state_gj).to_crs("EPSG:3857")
            states_cache.append((code, clean_name, gdf.geometry))
        except Exception as e:
            log.warning(f"Skipping {state_gj.name}: {e}")

    src_da = rxr.open_rasterio(gee_tif_path, masked=True)
    if src_da.rio.crs is None:
        src_da = src_da.rio.write_crs("EPSG:4326")

    bands_by_key = {}
    for idx, key in enumerate(band_keys):
        da_band = src_da.isel(band=idx).drop_vars("band")
        bands_by_key[key] = da_band

    export_layers = {}

    def get_var(stat, varname):
        return bands_by_key.get((stat, varname))

    for stat, var, layer in [
        ("daily_mean",    "surface_pressure", "avgpressure"),
        ("daily_minimum", "surface_pressure", "minpressure"),
        ("daily_maximum", "surface_pressure", "maxpressure"),
    ]:
        da = get_var(stat, var)
        if da is not None:
            export_layers[layer] = da / 100.0

    for stat, var, layer in [
        ("daily_mean",    "2m_temperature", "avgtemperature"),
        ("daily_minimum", "2m_temperature", "mintemperature"),
        ("daily_maximum", "2m_temperature", "maxtemperature"),
    ]:
        da = get_var(stat, var)
        if da is not None:
            export_layers[layer] = kelvin_to_celsius(da)

    for stat, t_layer, d_layer, rh_layer in [
        ("daily_mean",    "avgtemperature", "_d2m_mean", "avgrelhumidity"),
        ("daily_minimum", "mintemperature", "_d2m_min",  "minrelhumidity"),
        ("daily_maximum", "maxtemperature", "_d2m_max",  "maxrelhumidity"),
    ]:
        t2m_da = get_var(stat, "2m_temperature")
        d2m_da = get_var(stat, "2m_dewpoint_temperature")
        if t2m_da is not None and d2m_da is not None:
            export_layers[rh_layer] = compute_rh(t2m_da, d2m_da)

    da = get_var("daily_sum", "total_precipitation")
    if da is not None:
        export_layers["totprecipitation"] = da * 1000.0

    for stat, layer in [
        ("daily_mean",    "avgwindspeed"),
        ("daily_minimum", "minwindspeed"),
        ("daily_maximum", "maxwindspeed"),
    ]:
        u_da = get_var(stat, "10m_u_component_of_wind")
        v_da = get_var(stat, "10m_v_component_of_wind")
        if u_da is not None and v_da is not None:
            export_layers[layer] = np.sqrt(u_da**2 + v_da**2)

    if not export_layers:
        log.warning("No export layers built, check downloaded NC files.")
        return []

    log.info(f"Built {len(export_layers)} layers: {list(export_layers.keys())}")

    export_layers = {k: v.compute() for k, v in export_layers.items()}
    src_da.close()

    processed_states = set()

    for layer_name, da in export_layers.items():
        if da.rio.crs is None:
            da = da.rio.write_crs("EPSG:4326")

        try:
            da_3857 = da.rio.reproject("EPSG:3857", resolution=1000, resampling=Resampling.bilinear)
        except Exception as e:
            log.error(f"Reproject failed for {layer_name}: {e}")
            continue

        for (code, clean_name, geom_3857) in states_cache:
            out_name   = f"{clean_name}_{layer_name}_{date_str}.tif"
            path_3857  = raster_3857_dir / out_name
            path_4326  = raster_4326_dir / out_name

            if path_3857.exists() and path_4326.exists():
                processed_states.add((code, clean_name))
                continue

            try:
                clipped = da_3857.rio.clip(geom_3857, da_3857.rio.crs, drop=True)
                write_cog_safe(clipped, path_3857, "EPSG:3857")
                write_cog_safe(clipped, path_4326, "EPSG:4326")
                processed_states.add((code, clean_name))
            except Exception as e:
                log.debug(f"Clip failed {clean_name}/{layer_name}: {e}")

    del export_layers
    gc.collect()

    return list(processed_states)

def compute_equal_bins_histogram(values, bins=20):
    vals = np.array(values)
    vals = vals[~np.isnan(vals)]

    if len(vals) == 0:
        return {}

    counts, edges = np.histogram(vals, bins=bins)

    return {
        f"{edges[i]:.2f}-{edges[i+1]:.2f}": int(counts[i])
        for i in range(len(counts))
    }

def process_vectors(folder, geojson_path, output_dir, file_prefix_filter=None):
    folder     = Path(folder)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    if not folder.exists() or not Path(geojson_path).exists():
        return

    try:
        gdf_base = gpd.read_file(geojson_path)
    except:
        return

    pattern   = f"{file_prefix_filter}*.tif" if file_prefix_filter else "*.tif"
    tif_files = list(folder.glob(pattern))
    if not tif_files:
        return

    for tif_path in tqdm(tif_files, desc=f"Stats {file_prefix_filter}", leave=False):
        output_path = output_dir / f"{tif_path.stem}.geojson"
        if output_path.exists():
            try:
                with open(output_path) as f:
                    data = json.load(f)
                if data and "features" in data and len(data["features"]) > 0:
                    first_feat = data["features"][0]
                    if "histogram" in first_feat.get("properties", {}):
                        continue
            except Exception as e:
                pass

        gdf = gdf_base.copy()
        try:
            z_stats = zonal_stats(
                gdf, str(tif_path),
                stats="count min mean max sum",
                nodata=np.nan,
                raster_out=True,
                all_touched=True
            )
            if not z_stats:
                continue

            df_stats = pd.DataFrame(z_stats)
            for col in ["count", "min", "mean", "max", "sum"]:
                gdf[col] = df_stats[col] if col in df_stats.columns else None

            histograms = []
            for zone in z_stats:
                if "mini_raster_array" in zone:
                    try:
                        pixel_values = zone["mini_raster_array"].compressed()
                        histogram = compute_equal_bins_histogram(pixel_values)
                    except Exception as e:
                        histogram = {}
                else:
                    histogram = {}
                histograms.append(histogram)

            gdf["histogram"] = histograms

            if "mean" in gdf.columns:
                gdf["rank"] = gdf["mean"].rank(ascending=False, method="min", na_option="bottom")

            gdf.to_file(output_path, driver="GeoJSON")
        except Exception as e:
            log.error(f"Zonal stats failed for {tif_path.name}: {e}")

tippecanoe_bin = "tippecanoe"
local_bin = Path("./tippecanoe/tippecanoe")
if local_bin.exists():
    tippecanoe_bin = str(local_bin)

def _vector_job(args):
    """Top-level so ProcessPoolExecutor can pickle it."""
    return process_vectors(*args)


def _tippecanoe(geojson):
    pm = geojson.with_suffix(".pmtiles")
    if pm.exists():
        return
    try:
        subprocess.run(
            [tippecanoe_bin, "-zg", "--projection=EPSG:4326",
             "--no-feature-limit", "--no-tile-size-limit",
             "-l", "zcta", "-o", str(pm), str(geojson)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True
        )
    except Exception as e:
        log.warning(f"PMTiles failed for {geojson.name}: {e}")


def convert_to_pmtiles(folder, workers=None):
    """Convert every GeoJSON in folder to PMTiles.

    tippecanoe runs as a subprocess, so threads give real parallelism. ERA5
    produces ~468 of these (19 layers x 36 states x 2 boundary levels) and they
    were previously converted strictly one at a time.
    """
    files = list(Path(folder).glob("*.geojson"))
    if not files:
        return
    # Same reason as ZONAL_WORKERS: the container's view of the host is not
    # the task's allocation.
    workers = workers or ZONAL_WORKERS
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(tqdm(pool.map(_tippecanoe, files), total=len(files), desc="PMTiles"))


def _upload_many(jobs, workers=None):
    """Upload (path, key) pairs concurrently; S3 puts are network-bound."""
    jobs = list(jobs)
    if not jobs:
        return
    with ThreadPoolExecutor(max_workers=workers or UPLOAD_WORKERS) as pool:
        list(tqdm(pool.map(lambda j: s3_utils.upload_to_cloud(*j), jobs),
                  total=len(jobs), desc="Upload"))

def main():
    try:
        args = parse_args()

        s3_utils.validate_env()
        s3_utils.initialize_gee()

        base       = Path(args.base_dir)
        output_base = base / "output_era5_stats_07"
        output_base.mkdir(parents=True, exist_ok=True)

        temp_nc_dir   = output_base / "era5_stats_nc"
        raster_4326   = output_base / "RASTER_4326"
        raster_3857   = output_base / "RASTER"
        vec_root      = output_base / "vector"
        vec_dist_dir  = vec_root / "district"
        vec_sub_dir   = vec_root / "subdistrict"

        gj_state_dir  = base / "geojsons" / "state_boundary"
        gj_dist_dir   = base / "geojsons" / "district_boundary"
        gj_sub_dir    = base / "geojsons" / "subdistrict_boundary"

        AREA_INDIA = [38, 68, 6, 98]

        monthly_dates = get_monthly_target_days(args.start_date, args.end_date)
        log.info(f"Dates to process ({len(monthly_dates)}): {[d.strftime('%Y-%m-%d') for d in monthly_dates]}")

        overall_start = time.time()
        failed_dates = []

        for date_obj in monthly_dates:
            date_str = date_obj.strftime("%Y-%m-%d")
            log.info(f"========== Processing {date_str} ==========")
            day_start = time.time()

            try:
                # Unique (statistic, variable) pairs aggregated in GEE and downloaded
                # as a single multi-band GeoTIFF.
                wanted, seen = [], set()
                for stat, var, layer in LAYER_CONFIG:
                    if (stat, var) not in seen:
                        seen.add((stat, var))
                        wanted.append((stat, var))

                dl_start = time.time()
                gee_tif_path, band_keys = download_era5_gee_daily(
                    date_obj, wanted, str(temp_nc_dir), AREA_INDIA
                )
                log.info(f"GEE download took {time.time() - dl_start:.2f}s")

                step_start = time.time()
                current_states = process_and_clip(
                    gee_tif_path, band_keys, date_obj, str(gj_state_dir), str(output_base)
                )
                log.info(f"⏱ TIF clipping: {time.time() - step_start:.2f}s | States: {len(current_states)}")

                # One job per state per boundary level. rasterstats releases the
                # GIL inside rasterio/numpy, and each job writes its own
                # {state}_{layer}_{date}.geojson, so these can overlap safely.
                step_start = time.time()
                vector_jobs = []
                for code, clean_name in current_states:
                    prefix    = f"{clean_name}_"
                    dist_gjs  = list(gj_dist_dir.glob(f"{code}_district_boundary.geojson"))
                    sub_gjs   = list(gj_sub_dir.glob(f"{code}_subdistrict_boundary.geojson"))

                    if dist_gjs:
                        vector_jobs.append((raster_4326, dist_gjs[0], vec_dist_dir, prefix))
                    if sub_gjs:
                        vector_jobs.append((raster_4326, sub_gjs[0], vec_sub_dir, prefix))

                # Processes, not threads: zonal_stats is CPU-bound and Python
                # threads serialise on the GIL for the parts that are not in C.
                # Falls back to threads if the pool cannot start.
                try:
                    with ProcessPoolExecutor(max_workers=ZONAL_WORKERS) as pool:
                        list(pool.map(_vector_job, vector_jobs))
                except Exception as e:
                    log.warning(f"Process pool unavailable ({e}); using threads")
                    with ThreadPoolExecutor(max_workers=ZONAL_WORKERS) as pool:
                        list(pool.map(_vector_job, vector_jobs))
                log.info(f"Vector stats: {time.time() - step_start:.2f}s "
                         f"({len(vector_jobs)} jobs, {ZONAL_WORKERS} workers)")

            except Exception as e:
                log.error(f"Error on {date_str}: {e}")
                failed_dates.append(date_str)
                import traceback
                traceback.print_exc()

            gc.collect()
            time.sleep(1)
            for tmp_file in list(temp_nc_dir.glob("*.nc")) + list(temp_nc_dir.glob("*.tif")):
                for attempt in range(3):
                    try:
                        tmp_file.unlink()
                        break
                    except Exception as e:
                        if attempt < 2:
                            time.sleep(1)
                        else:
                            log.warning(f"Could not delete {tmp_file}: {e}")

            log.info(f"{date_str} done in {time.time() - day_start:.2f}s")

        log.info("--- PMTiles ---")
        convert_to_pmtiles(vec_dist_dir)
        convert_to_pmtiles(vec_sub_dir)

        # Upload to S3/Azure (cloud target from .env CLOUD_TARGET)
        log.info("--- Uploading to Cloud ---")

        jobs = [(tif, s3_utils.build_s3_key("raster", tif.name))
                for tif in raster_3857.glob("*.tif")]

        for tif in raster_4326.glob("*.tif"):
            # Extract parameter from filename: {state}_{parameter}_{YYYYMMDD}.tif
            tif_match = re.match(r"^(.+?)_(.+?)_(\d{8})\.tif$", tif.name)
            param_for_key = tif_match.group(2) if tif_match else "unknown"
            jobs.append((tif, s3_utils.build_s3_key(param_for_key, "RASTER_4326", tif.name)))

        for f in vec_dist_dir.glob("*"):
            if f.suffix in [".geojson", ".pmtiles"]:
                jobs.append((f, s3_utils.build_s3_key("vector", "district", f.name)))

        for f in vec_sub_dir.glob("*"):
            if f.suffix in [".geojson", ".pmtiles"]:
                jobs.append((f, s3_utils.build_s3_key("vector", "subdistrict", f.name)))

        log.info(f"Uploading {len(jobs)} files concurrently...")
        _upload_many(jobs)

        # Append to Cloud Zarr Stores
        log.info("--- Appending ERA5 Rasters to Cloud Zarr Stores ---")
        def _zarr_job(tif):
            match = re.match(r"^(.+?)_(.+?)_(\d{8})\.tif$", tif.name)
            if not match:
                return
            st_name, param, d_str = match.groups()
            s3_utils.append_raster_to_zarr(
                tif_path_or_da=tif,
                state_name=st_name,
                parameter=param,
                date=pd.to_datetime(d_str, format="%Y%m%d"),
            )

        zarr_tifs = list(raster_4326.glob("*.tif"))
        log.info(f"Appending {len(zarr_tifs)} rasters to Zarr, {ZARR_WORKERS} at a time...")
        zstart = time.time()
        with ThreadPoolExecutor(max_workers=ZARR_WORKERS) as pool:
            list(pool.map(_zarr_job, zarr_tifs))
        log.info(f"Zarr appends: {time.time() - zstart:.2f}s")
        log.info("--- Cleaning up local raster & intermediate folders ---")
        for cleanup_dir in [raster_4326, raster_3857, temp_nc_dir]:
            if cleanup_dir.exists():
                try:
                    shutil.rmtree(cleanup_dir)
                    log.info(f"Cleaned up raster folder: {cleanup_dir}")
                except Exception as e:
                    log.warning(f"Could not clean {cleanup_dir}: {e}")

        # Dates that did work are published above. The run still has to fail,
        # or the dashboard reports success for a month that has no data.
        if failed_dates:
            log.error(f"Nothing produced for {failed_dates}")
            return False

        log.info(f"Pipeline complete in {(time.time() - overall_start) / 60:.2f} minutes")
        return True
    except Exception as e:
        log.error(f"Pipeline failed: {e}")
        return False

if __name__ == "__main__":
    sys.exit(0 if main() else 1)
