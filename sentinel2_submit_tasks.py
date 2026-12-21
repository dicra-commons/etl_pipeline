"""
Sentinel-2 Google Earth Engine Task Dispatcher (Script 1)

Submits asynchronous batch export tasks (`ee.batch.Export.image.toDrive`)
to Google Drive for all 36 Indian states and 9 spectral indices (324 tasks per month).

Features:
- Queries COPERNICUS/S2_SR_HARMONIZED from Google Earth Engine.
- Applies SCL cloud/shadow masking, optical scaling, index calculations, and value clamping.
- Submits asynchronous ee.batch.Export.image.toDrive tasks to target Google Drive folder.
- Deduplicates: Skips tasks that are already active (READY, RUNNING, or COMPLETED).
- Includes --check-status flag to inspect progress of all submitted tasks.
"""

import os
import sys
import gc
import json
import calendar
import argparse
import logging
from datetime import datetime
from pathlib import Path

import ee
import geemap
import pandas as pd

import s3_utils

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s"
)
logger = logging.getLogger("s2-task-submitter")

# CONFIGURATION & CONSTANTS

COLLECTION_ID = "COPERNICUS/S2_SR_HARMONIZED"
DEFAULT_SCALE = 100
DEFAULT_DRIVE_FOLDER = "DICRA_S2_EXPORTS"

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

ALL_INDICES = [
    "ndvi", "ndwi", "ndre", "ndmi", "mndwi", "savi", "bsi", "evi", "lai"
]

# DATE RANGE HELPER

def month_range(year: int, month: int):
    """Generate ee.Date start, end and standard date string (YYYYMMDD)."""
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
    mask_val = scl.eq(4).Or(scl.eq(5)).Or(scl.eq(6))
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

# BOUNDARY RESOLUTION

def resolve_boundary_path(base_dir, subfolder, state_code):
    """Locate state boundary GeoJSON."""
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
        for f in os.listdir(candidate_dir):
            if f.startswith(f"{state_code}_") and f.endswith(".geojson"):
                return os.path.join(candidate_dir, f)
    return None

# TASK STATUS MONITORING

def get_active_and_completed_tasks():
    """Retrieve all GEE export tasks and organize by description."""
    try:
        tasks = ee.batch.Task.list()
        task_dict = {}
        for t in tasks:
            desc = t.config.get("description", "")
            state = t.state
            if desc:
                task_dict[desc] = {
                    "id": t.id,
                    "state": state,
                    "error_message": t.status().get("error_message", "")
                }
        return task_dict
    except Exception as e:
        logger.warning(f"Could not query GEE task list: {e}")
        return {}

def print_task_status_summary():
    """Print a summary table of all recent GEE export tasks."""
    s3_utils.initialize_gee()
    tasks = ee.batch.Task.list()
    if not tasks:
        logger.info("No GEE tasks found.")
        return

    records = []
    for t in tasks:
        desc = t.config.get("description", "unknown")
        status = t.status()
        state = status.get("state", "UNKNOWN")
        error = status.get("error_message", "")
        records.append({
            "Task ID": t.id,
            "Description": desc,
            "State": state,
            "Error": error[:40] if error else ""
        })

    df = pd.DataFrame(records)
    print("\n" + "=" * 80)
    print("GOOGLE EARTH ENGINE RECENT TASKS STATUS")
    print("=" * 80)
    print(df.to_string(index=False))
    print("=" * 80 + "\n")

    counts = df["State"].value_counts().to_dict()
    logger.info(f"Task summary by status: {counts}")

# MAIN DISPATCHER

def main():
    now = datetime.now()

    parser = argparse.ArgumentParser(
        description="Sentinel-2 GEE Batch Task Submitter to Google Drive (Script 1)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument("--year", type=int, default=now.year, help="Year to process")
    parser.add_argument("--month", type=int, default=None, help="Single month (1-12) to process (default: current month)")
    parser.add_argument("--start-month", type=int, default=None, help="Start month (1-12)")
    parser.add_argument("--end-month", type=int, default=None, help="End month (1-12)")
    parser.add_argument("--state", type=str, default=None, help="Specific state code (e.g. 'up', 'ts') or 'all'")
    parser.add_argument("--indices", type=str, default=None, help="Comma-separated list of indices (default: all 9)")
    parser.add_argument("--scale", type=int, default=DEFAULT_SCALE, help="GEE export scale in meters")
    parser.add_argument("--drive-folder", type=str, default=DEFAULT_DRIVE_FOLDER, help="Google Drive destination folder")
    parser.add_argument("--check-status", action="store_true", help="Only check and print status of existing GEE tasks")

    args = parser.parse_args()

    # If user just wants status report
    if args.check_status:
        print_task_status_summary()
        return True

    # Validate months
    if args.month is not None:
        start_month = args.month
        end_month = args.month
    else:
        start_month = args.start_month if args.start_month is not None else now.month
        end_month = args.end_month if args.end_month is not None else start_month

    year = args.year
    start_month = max(1, min(12, start_month))
    end_month = max(1, min(12, end_month))
    if start_month > end_month:
        end_month = start_month

    # Filter indices
    if args.indices:
        selected_indices = [idx.strip().lower() for idx in args.indices.split(",") if idx.strip().lower() in ALL_INDICES]
        if not selected_indices:
            logger.error(f"No valid indices specified in '{args.indices}'. Available: {ALL_INDICES}")
            return False
    else:
        selected_indices = list(ALL_INDICES)

    # Filter states
    if args.state and args.state.lower() != "all":
        st_lower = args.state.lower().strip()
        if st_lower in STATE_CODE_MAP:
            target_states = {st_lower: STATE_CODE_MAP[st_lower]}
        else:
            matching = {k: v for k, v in STATE_CODE_MAP.items() if v == st_lower or v == st_lower.replace(" ", "")}
            if matching:
                target_states = matching
            else:
                logger.error(f"Unknown state code or name: '{args.state}'.")
                return False
    else:
        target_states = STATE_CODE_MAP

    total_expected_tasks = len(target_states) * len(selected_indices) * (end_month - start_month + 1)

    logger.info("==================================================")
    logger.info("SENTINEL-2 GEE BATCH TASK SUBMISSION")
    logger.info(f"Target Year: {year} | Months: {start_month:02d} -> {end_month:02d}")
    logger.info(f"States ({len(target_states)}): {list(target_states.keys())}")
    logger.info(f"Indices ({len(selected_indices)}): {selected_indices}")
    logger.info(f"Total Expected Tasks: {total_expected_tasks} (324 per month across all 36 states x 9 indices)")
    logger.info(f"Google Drive Destination Folder: '{args.drive_folder}'")
    logger.info("==================================================")

    # Initialize GEE
    try:
        s3_utils.validate_env()
        s3_utils.initialize_gee()
    except Exception as e:
        logger.error(f"Failed to initialize GEE: {e}")
        return False

    base_dir = str(s3_utils.get_base_dir())

    # Get active tasks to prevent duplicate submissions
    existing_tasks = get_active_and_completed_tasks()
    logger.info(f"Found {len(existing_tasks)} existing GEE tasks on record.")

    submitted_count = 0
    skipped_count = 0

    for month in range(start_month, end_month + 1):
        ee_start, ee_end, datestr = month_range(year, month)
        logger.info(f"\n>>>>>>>> Submitting Tasks for Month: {year}-{month:02d} (Identifier: {datestr}) <<<<<<<<")

        for code, state in target_states.items():
            state_geojson = resolve_boundary_path(base_dir, "state_boundary", code)
            if not state_geojson or not os.path.exists(state_geojson):
                logger.warning(f"State boundary missing for {state} ({code}), skipping.")
                continue

            try:
                with open(state_geojson, "r", encoding="utf-8") as f:
                    aoi = geemap.coreutils.geojson_to_ee(json.load(f))
            except Exception as e:
                logger.error(f"Failed to load boundary for {state}: {e}")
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

                monthly_composite = s2_collection.select(selected_indices).mean().clip(aoi)

            except Exception as e:
                logger.error(f"Error querying Sentinel-2 for {state} ({code}): {e}")
                continue

            # Submit an async task for each index
            for band in selected_indices:
                task_desc = f"s2_{state}_{band}_{datestr}"
                file_prefix = f"{state}_{band}_{datestr}"

                # Check if task is already running or completed
                if task_desc in existing_tasks:
                    st = existing_tasks[task_desc]["state"]
                    if st in ("READY", "RUNNING", "COMPLETED"):
                        logger.info(f"⏭ Task already {st}: {task_desc} (Task ID: {existing_tasks[task_desc]['id']})")
                        skipped_count += 1
                        continue

                try:
                    task = ee.batch.Export.image.toDrive(
                        image=monthly_composite.select(band),
                        description=task_desc,
                        folder=args.drive_folder,
                        fileNamePrefix=file_prefix,
                        scale=args.scale,
                        region=aoi.geometry(),
                        crs="EPSG:4326",
                        maxPixels=1e13
                    )
                    task.start()
                    logger.info(f"SUBMITTED: {task_desc} -> Google Drive/{args.drive_folder}/{file_prefix}.tif (ID: {task.id})")
                    submitted_count += 1
                except Exception as ex:
                    logger.error(f"Failed to submit task {task_desc}: {ex}")

            del monthly_composite
            del s2_collection
            gc.collect()

    logger.info("==================================================")
    logger.info(f"TASK DISPATCH COMPLETE: {submitted_count} submitted, {skipped_count} skipped (already active).")
    logger.info(f"Run `python sentinel2_submit_tasks.py --check-status` to monitor progress.")
    logger.info("==================================================")
    return True

if __name__ == "__main__":
    sys.exit(0 if main() else 1)
