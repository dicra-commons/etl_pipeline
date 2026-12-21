"""
MODIS LST Monthly Raster & Vector Pipeline

Dataset
MODIS/061/MOD11A1

Band
----
LST_Day_1km

Features
- Monthly MODIS LST download
- Converts Kelvin to Celsius
- Monthly mean generation
- Local resampling to 100m
- Local clipping using Rasterio
- EPSG:3857 COG creation
- Removes temporary rasters automatically
- Zonal statistics computation for District and Subdistrict boundaries (mean, min, max, median, count, sum, histogram, rank)
- Optional PMTiles generation via tippecanoe
- S3 & optional Azure Blob Storage uploads (controlled via CLOUD_TARGET in .env)
- Cloud Zarr append support via s3_utils
"""

# IMPORTS

import ee
import geemap
import json
import os
import gc
import shutil
import subprocess
import argparse
import sys
import logging
import time

import numpy as np
import rasterio
from rasterio.mask import mask
from rasterio.enums import Resampling
from rasterio.transform import Affine
from shapely.geometry import shape
from rasterstats import zonal_stats, point_query
import pandas as pd

import s3_utils

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s'
)
logger = logging.getLogger("lst-pipeline")

# DATASET SETTINGS

COLLECTION_ID = "MODIS/061/MOD11A1"
BAND_NAME = "LST_Day_1km"
EXPORT_SCALE = 1000
TARGET_RESOLUTION = 100
TARGET_CRS = "EPSG:3857"
GDAL_RESAMPLING = "bilinear"

# COG OPTIONS

COG_OPTIONS = [
    "-of", "COG",
    "-co", "COMPRESS=LZW",
    "-co", "BLOCKSIZE=256",
    "-co", "OVERVIEWS=IGNORE_EXISTING",
    "-co", "OVERVIEW_COMPRESS=LZW",
    "-co", "BIGTIFF=IF_SAFER"
]

# STATE MAP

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

# DATE RANGE

def export_ee_image(ee_object, filename, scale, region, crs="EPSG:4326", attempts=3):
    """Export an Earth Engine image and prove it landed.

    geemap.ee_export_image can fail without raising - it prints the problem and
    returns - so the caller happily logs "RAW saved" and then dies on a missing
    file. Verify the file exists and is non-trivial, and retry, since these
    failures are transient (roughly 1 export in 350).
    """
    last = None
    for attempt in range(1, attempts + 1):
        try:
            if os.path.exists(filename):
                os.remove(filename)
            geemap.ee_export_image(
                ee_object=ee_object, filename=filename, scale=scale,
                crs=crs, region=region, file_per_band=False,
            )
        except Exception as e:                      # noqa: BLE001 - reported below
            last = e
        if os.path.exists(filename) and os.path.getsize(filename) > 1024:
            return True
        logger.warning(
            f"Export produced no usable file for {os.path.basename(filename)} "
            f"(attempt {attempt}/{attempts})" + (f": {last}" if last else "")
        )
        time.sleep(5 * attempt)
    raise RuntimeError(
        f"Earth Engine export failed after {attempts} attempts: {os.path.basename(filename)}"
    )


def month_range(year, month):
    start = ee.Date.fromYMD(year, month, 1)
    end = start.advance(1, 'month')
    last_day = end.advance(-1, 'day')
    datestr = last_day.format("YYYYMMdd").getInfo()
    return start, end, datestr

# PROCESS MODIS LST

def process_lst(img):
    # Kelvin to Celsius
    lst = (
        img
        .select(BAND_NAME)
        .multiply(0.02)
        .subtract(273.15)
    )
    return lst.copyProperties(img, img.propertyNames())

# RESAMPLE TO 100m

def resample_to_100m(input_raster, output_raster):
    with rasterio.open(input_raster) as src:
        # Original resolution
        xres = abs(src.transform.a)
        yres = abs(src.transform.e)

        logger.info(f"Original resolution: {xres} x {yres}")

        # Safety fallback
        if xres == 0 or yres == 0:
            logger.warning("Invalid resolution detected. Using fallback 1000m.")
            xres = 1000
            yres = 1000

        # Convert target resolution in meters to degrees if CRS is geographic
        if src.crs and src.crs.is_geographic:
            target_res = TARGET_RESOLUTION * (xres / EXPORT_SCALE)
        else:
            target_res = TARGET_RESOLUTION

        # Scale factor
        scale_x = xres / target_res
        scale_y = yres / target_res

        new_width = int(src.width * scale_x)
        new_height = int(src.height * scale_y)

        logger.info(f"New dimensions: {new_width} x {new_height}")

        # Read + resample
        data = src.read(
            out_shape=(src.count, new_height, new_width),
            resampling=Resampling.bilinear
        )

        # New transform
        new_transform = Affine(
            target_res,
            src.transform.b,
            src.transform.c,
            src.transform.d,
            -target_res,
            src.transform.f
        )

        profile = src.profile.copy()
        profile.update({
            "height": new_height,
            "width": new_width,
            "transform": new_transform,
            "compress": "lzw",
            "tiled": True,
            "dtype": "float32"
        })

        with rasterio.open(output_raster, "w", **profile) as dst:
            dst.write(data.astype("float32"))

# LOCAL CLIP

def local_clip_raster(input_raster, output_raster, geojson_path):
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

# CREATE EPSG:3857 COG

def create_cog_3857(input_raster, output_raster):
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

# BOUNDARY PATH RESOLUTION

def resolve_boundary_path(base_dir, subfolder, state_code):
    """
    Search for the appropriate boundary GeoJSON matching state_code across candidate directories.
    """
    from pathlib import Path
    script_geojsons = Path(__file__).resolve().parent / "geojsons"
    candidates = [
        os.path.join(str(script_geojsons), subfolder),
        os.path.join(str(script_geojsons), f"{subfolder}s"),
        os.path.join(base_dir, "geojsons", subfolder),
        os.path.join(base_dir, "geojsons", f"{subfolder}s"),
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

# MAIN LOOP

def main():
    from datetime import datetime
    now = datetime.now()

    parser = argparse.ArgumentParser(
        description="MODIS LST Pipeline (Raster, Vector, PMTiles, Cloud Uploads)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument("--year", type=int, default=now.year, help="Year to process (default: current year)")
    parser.add_argument("--start-month", type=int, default=now.month, help="Start month (1-12, default: current month)")
    parser.add_argument("--end-month", type=int, default=now.month, help="End month (1-12, default: current month)")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip district/subdistrict zonal statistics calculation")
    # Cloud upload target is now controlled via CLOUD_TARGET in .env
    parser.add_argument("--shard-index", type=int, default=0,
                        help="0-based index of this shard")
    parser.add_argument("--shard-count", type=int, default=1,
                        help="Total shards; states are split round-robin across them")

    args = parser.parse_args()

    # Verify environment and initialize GEE
    s3_utils.validate_env()
    s3_utils.initialize_gee()

    # Paths
    BASE_DIR = str(s3_utils.get_base_dir())

    RAW_RASTER_DIR = os.path.join(BASE_DIR, "MODIS_LST1", "raster_raw")
    RESAMPLED_DIR = os.path.join(BASE_DIR, "MODIS_LST1", "raster_100m")
    CLIPPED_RASTER_DIR = os.path.join(BASE_DIR, "MODIS_LST1", "raster_4326")
    RASTER_3857_DIR = os.path.join(BASE_DIR, "MODIS_LST1", "raster")
    DISTRICT_OUT_DIR = os.path.join(BASE_DIR, "MODIS_LST1", "vector", "district")
    SUBDISTRICT_OUT_DIR = os.path.join(BASE_DIR, "MODIS_LST1", "vector", "subdistrict")

    os.makedirs(RAW_RASTER_DIR, exist_ok=True)
    os.makedirs(RESAMPLED_DIR, exist_ok=True)
    os.makedirs(CLIPPED_RASTER_DIR, exist_ok=True)
    os.makedirs(RASTER_3857_DIR, exist_ok=True)
    os.makedirs(DISTRICT_OUT_DIR, exist_ok=True)
    os.makedirs(SUBDISTRICT_OUT_DIR, exist_ok=True)

    success = True

    # Round-robin rather than contiguous, so the big states spread evenly.
    target_states = STATE_CODE_MAP
    if args.shard_count > 1:
        target_states = dict(list(STATE_CODE_MAP.items())[args.shard_index::args.shard_count])
        logger.info(f"Shard {args.shard_index}/{args.shard_count}: "
                    f"{len(target_states)} of {len(STATE_CODE_MAP)} states")

    for code, state in target_states.items():
        logger.info("==================================================")
        logger.info(f"STATE: {state.upper()} ({code.upper()})")
        logger.info("==================================================")

        state_geojson = resolve_boundary_path(BASE_DIR, "state_boundary", code)
        district_geojson = resolve_boundary_path(BASE_DIR, "district_boundary", code)
        subdistrict_geojson = resolve_boundary_path(BASE_DIR, "subdistrict_boundary", code)

        if not state_geojson or not os.path.exists(state_geojson):
            logger.warning(f"State boundary missing for {state} ({code}), skipping.")
            continue

        try:
            with open(state_geojson, "r", encoding="utf-8") as f:
                aoi = geemap.coreutils.geojson_to_ee(json.load(f))
        except Exception as e:
            logger.error(f"Failed to load state boundary for {state}: {e}")
            continue

        for MONTH in range(args.start_month, args.end_month + 1):
            START, END, DATESTR = month_range(args.year, MONTH)

            logger.info("--------------------------------------------------")
            logger.info(f"MONTH: {MONTH}")
            logger.info("--------------------------------------------------")

            filename = f"{state}_lst_{DATESTR}.tif"

            raw_output_path = os.path.join(RAW_RASTER_DIR, filename)
            resampled_output_path = os.path.join(RESAMPLED_DIR, filename)
            clipped_output_path = os.path.join(CLIPPED_RASTER_DIR, filename)
            cog_3857_output = os.path.join(RASTER_3857_DIR, filename)

            try:
                # Load Collection
                if not os.path.exists(clipped_output_path) and not os.path.exists(cog_3857_output):
                    collection = (
                        ee.ImageCollection(COLLECTION_ID)
                        .filterBounds(aoi)
                        .filterDate(START, END)
                        .map(process_lst)
                    )

                    count = collection.size().getInfo()
                    if count == 0:
                        logger.warning("No data found")
                        continue

                    logger.info(f"Images Found: {count}")

                    # Monthly Mean
                    monthly = collection.mean().clip(aoi)

                    # Download RAW
                    logger.info(f"Downloading RAW: {filename}")
                    export_ee_image(
                        ee_object=monthly,
                        filename=raw_output_path,
                        scale=EXPORT_SCALE,
                        region=aoi.geometry(),
                    )
                    logger.info(f"RAW saved: {raw_output_path}")

                    # Resample to 100m
                    logger.info("Resampling to 100m...")
                    resample_to_100m(raw_output_path, resampled_output_path)
                    logger.info(f"100m saved: {resampled_output_path}")

                    # Clip
                    logger.info("Applying local clip...")
                    local_clip_raster(resampled_output_path, clipped_output_path, state_geojson)
                    logger.info(f"Clipped saved: {clipped_output_path}")

                    # Remove temp files
                    for temp_file in [raw_output_path, resampled_output_path]:
                        if os.path.exists(temp_file):
                            os.remove(temp_file)
                            logger.info(f"Removed: {temp_file}")

                    del monthly
                    del collection
                    gc.collect()

                # Create 3857 COG
                if os.path.exists(clipped_output_path) and not os.path.exists(cog_3857_output):
                    logger.info("Creating 3857 COG...")
                    create_cog_3857(clipped_output_path, cog_3857_output)
                    logger.info(f"3857 COG saved: {cog_3857_output}")

                # Upload Rasters to Cloud
                if os.path.exists(clipped_output_path):
                    s3_key_4326 = s3_utils.build_s3_key("lst", "RASTER_4326", filename)
                    logger.info(f"Uploading EPSG:4326 raster to cloud: {s3_key_4326}")
                    s3_utils.upload_to_cloud(clipped_output_path, s3_key_4326)

                if os.path.exists(cog_3857_output):
                    s3_key_3857 = s3_utils.build_s3_key("raster", filename)
                    logger.info(f"Uploading EPSG:3857 COG to cloud: {s3_key_3857}")
                    s3_utils.upload_to_cloud(cog_3857_output, s3_key_3857)

                # Append EPSG:4326 to Zarr store
                if os.path.exists(clipped_output_path):
                    logger.info(f"Appending {filename} to Zarr store ({state}_lst.zarr)...")
                    try:
                        s3_utils.append_raster_to_zarr(
                            tif_path_or_da=clipped_output_path,
                            state_name=state,
                            parameter="lst",
                            date=pd.to_datetime(DATESTR, format="%Y%m%d"),
                        )
                    except Exception as e:
                        logger.warning(f"Zarr append notice for {filename}: {e}")

                # Zonal Statistics on Boundaries
                if not args.skip_zonal and os.path.exists(clipped_output_path):
                    vec_basename = filename.replace(".tif", ".geojson")

                    # District Zonal Stats
                    if district_geojson and os.path.exists(district_geojson):
                        dist_geojson_out = os.path.join(DISTRICT_OUT_DIR, vec_basename)
                        logger.info(f"Calculating District Zonal Stats -> {vec_basename}")
                        if process_zonal(clipped_output_path, district_geojson, dist_geojson_out):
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
                        subdist_geojson_out = os.path.join(SUBDISTRICT_OUT_DIR, vec_basename)
                        logger.info(f"Calculating Subdistrict Zonal Stats -> {vec_basename}")
                        if process_zonal(clipped_output_path, subdistrict_geojson, subdist_geojson_out):
                            # Upload Subdistrict GeoJSON
                            s3_key_sub = s3_utils.build_s3_key("vector", "subdistrict", vec_basename)
                            s3_utils.upload_to_cloud(subdist_geojson_out, s3_key_sub)

                            # Convert to PMTiles & Upload
                            pmtiles_out = subdist_geojson_out.replace(".geojson", ".pmtiles")
                            if convert_to_pmtiles(subdist_geojson_out, pmtiles_out):
                                s3_key_sub_pm = s3_utils.build_s3_key("vector", "subdistrict", os.path.basename(pmtiles_out))
                                s3_utils.upload_to_cloud(pmtiles_out, s3_key_sub_pm)

                gc.collect()

            except Exception as e:
                logger.error(f"ERROR PROCESSING {state} month {MONTH}: {e}")
                success = False

    # Clean up local raster directories upon successful execution
    if success:
        logger.info("--- Cleaning up local raster folders ---")
        for raster_dir in [RAW_RASTER_DIR, RESAMPLED_DIR, CLIPPED_RASTER_DIR, RASTER_3857_DIR]:
            if os.path.exists(raster_dir):
                try:
                    shutil.rmtree(raster_dir)
                    logger.info(f"Cleaned up raster folder: {raster_dir}")
                except Exception as e:
                    logger.warning(f"Could not clean {raster_dir}: {e}")

    logger.info("==================================================")
    logger.info("LST PIPELINE EXECUTION COMPLETED")
    logger.info("==================================================")

    return success

if __name__ == "__main__":
    sys.exit(0 if main() else 1)
