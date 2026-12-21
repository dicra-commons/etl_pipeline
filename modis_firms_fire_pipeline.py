"""
MODIS FIRMS Fire Events Raster & Vector Pipeline
(modis_firms_fire_pipeline.py)

Dataset
NASA FIRMS (Fire Information for Resource Management System)
MODIS Standard Product (MODIS_SP) / Near Real-Time (MODIS_NRT) / VIIRS

Features
- Automated NASA FIRMS API downloads with chunked 5-day requests
- Robust HTTP rate-limit (429) backoff and transient network error retries
- Per-state boundary spatial clipping using GeoPandas
- Point vector GeoJSON generation ({state_name}_fireevents_{YYYYMMDD}.geojson)
- Vector tile PMTiles archive generation via tippecanoe
- AWS S3 & Azure Blob Storage uploads under vector/point/
- Automatic cleanup of intermediate raw CSV files
- Integration with DiCRA automation orchestrator and .env configuration
"""

import os
import sys
import io
import gc
import json
import time
import shutil
import calendar
import argparse
import logging
import requests
import subprocess
from pathlib import Path
from datetime import datetime, timedelta

import pandas as pd
import geopandas as gpd
from concurrent.futures import ThreadPoolExecutor
from shapely.geometry import shape
from dotenv import load_dotenv

import s3_utils

# The per-state clip is 36 independent jobs and nearly all of its time is spent
# outside the interpreter - GDAL reads, shapely intersection, the tippecanoe
# subprocess and S3 uploads all release the GIL - so threads genuinely overlap.
# The download stays serial on purpose: the FIRMS API rate-limits, and a 429
# costs a 60s backoff, which is far more than concurrency would win.
FIRE_WORKERS = int(os.getenv("FIRE_WORKERS", "8"))   # matches the firms task definition

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s"
)
logger = logging.getLogger("firms-pipeline")

# STATE CODE MAP (36 States & UTs)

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

# Default Bounding Box covering India: [west, south, east, north]
DEFAULT_INDIA_BBOX = "68.1,6.7,97.4,35.5"

# HELPER FUNCTIONS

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
                return Path(p)
        for f in os.listdir(candidate_dir):
            if f.startswith(f"{state_code}_") and f.endswith(".geojson"):
                return Path(os.path.join(candidate_dir, f))

    return None


def shutil_which_tippecanoe():
    """Find tippecanoe binary in PATH or common local directories."""
    candidates = [
        "tippecanoe",
        os.path.join(str(s3_utils.get_base_dir()), "tippecanoe", "tippecanoe"),
        os.path.join(str(s3_utils.get_base_dir()), "tippecanoe", "tippecanoe.exe"),
        "./tippecanoe/tippecanoe"
    ]
    for c in candidates:
        if os.path.exists(c) or (sys.platform == "win32" and os.path.exists(c + ".exe")):
            return c
    return shutil.which("tippecanoe")


def convert_to_pmtiles(geojson_path, pmtiles_path, layer_name="fireevents"):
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
            "-l", layer_name,
            "-o", str(pmtiles_path),
            str(geojson_path)
        ]
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        return True
    except Exception as e:
        logger.debug(f"PMTiles conversion notice for {geojson_path}: {e}")
        return False


# STEP 1: DOWNLOAD NASA FIRMS DATA

def download_firms_data(
    map_key: str,
    start_date: datetime,
    end_date: datetime,
    output_csv: Path,
    area_box: str = DEFAULT_INDIA_BBOX,
    source: str = "MODIS_SP",
    max_retries: int = 5,
):
    """
    Downloads FIRMS active fire records for the given bounding box and date range.
    Queries the NASA FIRMS Area API in 5-day increments and writes to merged CSV.

    Parameters
    map_key : str
        FIRMS API Map Key.
    start_date : datetime
        Start date.
    end_date : datetime
        End date.
    output_csv : Path
        Destination CSV file path.
    area_box : str
        Bounding box 'west,south,east,north'.
    source : str
        FIRMS satellite product source (e.g. 'MODIS_SP', 'MODIS_NRT', 'VIIRS_SNPP_SP').
    max_retries : int
        Max retry attempts per chunk on rate limit or network errors.

    Returns
    int
        Total number of fire points downloaded.
    """
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    current_date = start_date
    first_chunk = True
    total_records = 0

    logger.info("=" * 60)
    logger.info(f"Downloading FIRMS {source} data")
    logger.info(f"Period: {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
    logger.info(f"Bounding Box: {area_box}")
    logger.info(f"Output File: {output_csv}")
    logger.info("=" * 60)

    # Truncate / create output CSV
    output_csv.write_text("", encoding="utf-8")

    session = requests.Session()

    while current_date <= end_date:
        days_remaining = (end_date - current_date).days + 1
        day_range = min(5, days_remaining)  # FIRMS area API supports up to 5-10 days
        date_str = current_date.strftime("%Y-%m-%d")

        url = (
            f"https://firms.modaps.eosdis.nasa.gov/api/area/csv"
            f"/{map_key}/{source}/{area_box}/{day_range}/{date_str}"
        )

        chunk_success = False
        for attempt in range(1, max_retries + 1):
            try:
                response = session.get(url, timeout=60)

                if response.status_code == 429:
                    wait_sec = 60 * attempt
                    logger.warning(f"  Rate-limited (429) on {date_str} (attempt {attempt}/{max_retries}). Waiting {wait_sec}s...")
                    time.sleep(wait_sec)
                    continue

                if response.status_code != 200:
                    logger.warning(f"  HTTP {response.status_code} on {date_str}: {response.text.strip()}")
                    if attempt < max_retries:
                        time.sleep(5 * attempt)
                        continue
                    else:
                        response.raise_for_status()

                # Parse CSV response
                text = response.text.strip()
                if text:
                    df_chunk = pd.read_csv(io.StringIO(text))
                    if not df_chunk.empty and "latitude" in df_chunk.columns and "longitude" in df_chunk.columns:
                        df_chunk.to_csv(output_csv, mode="a", header=first_chunk, index=False)
                        first_chunk = False
                        chunk_count = len(df_chunk)
                        total_records += chunk_count
                        logger.info(f"  [{date_str}] Fetched {day_range} day(s) -> {chunk_count:,} fire records")
                    else:
                        logger.info(f"  [{date_str}] Fetched {day_range} day(s) -> 0 records")
                else:
                    logger.info(f"  [{date_str}] Fetched {day_range} day(s) -> No data")

                chunk_success = True
                break

            except Exception as exc:
                logger.warning(f"  Error on {date_str} (attempt {attempt}/{max_retries}): {exc}")
                if attempt < max_retries:
                    time.sleep(5 * attempt)
                else:
                    logger.error(f"  Failed to fetch chunk for {date_str} after {max_retries} attempts.")

        if not chunk_success:
            logger.error(f"  Skipping chunk starting at {date_str} due to repeated fetch failures.")

        current_date += timedelta(days=day_range)
        time.sleep(1.5)  # Respect API rate limits

    logger.info(f"Download complete: {total_records:,} total fire records saved to {output_csv}")
    return total_records


# STEP 2: CLIP & PROCESS PER-STATE GEOJSONS & PMTILES

def clip_and_process_state_geojsons(
    csv_path: Path,
    date_id: str,
    base_dir: Path,
    points_dir: Path,
    target_state: str = "all",
    skip_pmtiles: bool = False,
    skip_upload: bool = False,
):
    """
    Reads the merged FIRMS CSV, clips fire points within each state boundary,
    saves per-state GeoJSON & PMTiles, and uploads them to AWS S3 & Azure Blob Storage.

    Parameters
    csv_path : Path
        Path to merged FIRMS CSV.
    date_id : str
        Date identifier string for output filenames (e.g. '20260101' or '20260601').
    base_dir : Path
        Base directory containing geojsons boundaries.
    points_dir : Path
        Directory to save output GeoJSON & PMTiles files.
    target_state : str
        State code to process (or 'all').
    skip_pmtiles : bool
        Whether to skip PMTiles generation.
    skip_upload : bool
        Whether to skip Cloud uploads.
    """
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        logger.warning(f"FIRMS CSV file is empty or missing: {csv_path}")
        return False

    logger.info("=" * 60)
    logger.info(f"Processing and clipping FIRMS fire points (Date ID: {date_id})")
    logger.info("=" * 60)

    logger.info(f"Loading fire records from {csv_path}...")
    df = pd.read_csv(csv_path)

    if "latitude" not in df.columns or "longitude" not in df.columns:
        raise ValueError(f"Expected 'latitude' and 'longitude' columns in {csv_path}. Found: {list(df.columns)}")

    gdf_fires = gpd.GeoDataFrame(
        df,
        geometry=gpd.points_from_xy(df["longitude"], df["latitude"]),
        crs="EPSG:4326",
    )
    logger.info(f"Total fire points loaded: {len(gdf_fires):,}")

    points_dir.mkdir(parents=True, exist_ok=True)

    states_to_process = (
        {target_state.lower(): STATE_CODE_MAP[target_state.lower()]}
        if target_state.lower() in STATE_CODE_MAP
        else STATE_CODE_MAP
    )

    def _one_state(item):
        """Clip, write, tile and upload one state. Returns True if a file was written.

        gdf_fires is read-only here, so the threads share it rather than each
        holding a copy - which is what keeps the memory flat as workers go up.
        """
        code, full_name = item
        state_file = resolve_boundary_path(base_dir, "state_boundary", code)

        if not state_file or not state_file.exists():
            logger.warning(f"  [{code.upper():>2}] Boundary GeoJSON not found for {full_name} ({code}), skipping.")
            return False

        out_name = f"{full_name}_fireevents_{date_id}.geojson"
        out_path = points_dir / out_name

        try:
            boundary = gpd.read_file(state_file).to_crs("EPSG:4326")
            mask = boundary.dissolve()

            clipped = gpd.clip(gdf_fires, mask)

            if clipped.empty:
                logger.info(f"  [{code.upper():>2}] {full_name:<30} -> 0 fire points (skipping file)")
                return False

            # Save per-state GeoJSON
            clipped.to_file(out_path, driver="GeoJSON")
            logger.info(f"  [{code.upper():>2}] {full_name:<30} -> {len(clipped):>6,} points -> {out_name}")

            # Upload GeoJSON to Cloud under vector/point/
            if not skip_upload:
                s3_key_geojson = s3_utils.build_s3_key("vector", "point", out_name)
                logger.info(f"      Uploading GeoJSON to cloud: {s3_key_geojson}")
                s3_utils.upload_to_cloud(str(out_path), s3_key_geojson)

            # Optional PMTiles conversion & upload
            if not skip_pmtiles:
                pmtiles_name = out_name.replace(".geojson", ".pmtiles")
                pmtiles_path = points_dir / pmtiles_name

                if convert_to_pmtiles(out_path, pmtiles_path, layer_name="fireevents"):
                    logger.info(f"      Generated PMTiles: {pmtiles_name}")
                    if not skip_upload:
                        s3_key_pmtiles = s3_utils.build_s3_key("vector", "point", pmtiles_name)
                        logger.info(f"      Uploading PMTiles to cloud: {s3_key_pmtiles}")
                        s3_utils.upload_to_cloud(str(pmtiles_path), s3_key_pmtiles)
            return True

        except Exception as exc:
            logger.error(f"  [{code.upper():>2}] ERROR processing {full_name}: {exc}")
            return False

    workers = max(1, min(FIRE_WORKERS, len(states_to_process)))
    logger.info(f"Clipping {len(states_to_process)} state(s) across {workers} worker(s)")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        processed_count = sum(pool.map(_one_state, states_to_process.items()))
    gc.collect()

    logger.info(f"\nAll state vector files processed ({processed_count} states generated) in: {points_dir}\n")
    return True


# MAIN PIPELINE ENTRY POINT

def main():
    now = datetime.now()

    parser = argparse.ArgumentParser(
        description="MODIS FIRMS Fire Events Pipeline (Download, Spatial Clip, PMTiles, S3/Azure Uploads)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--year", type=int, default=now.year,
        help="Year to process (default: current year)",
    )
    parser.add_argument(
        "--start-month", type=int, default=None,
        help="Optional start month (1-12)",
    )
    parser.add_argument(
        "--end-month", type=int, default=None,
        help="Optional end month (1-12)",
    )
    parser.add_argument(
        "--start-date", type=str, default=None,
        help="Optional custom start date in YYYY-MM-DD or YYYYMMDD format",
    )
    parser.add_argument(
        "--end-date", type=str, default=None,
        help="Optional custom end date in YYYY-MM-DD or YYYYMMDD format",
    )
    parser.add_argument(
        "--state", type=str, default="all",
        help="State code to process (e.g. 'up', 'mh', 'ka') or 'all'",
    )
    parser.add_argument(
        "--source", type=str, default="MODIS_SP",
        help="NASA FIRMS dataset source (e.g. 'MODIS_SP', 'MODIS_NRT', 'VIIRS_SNPP_SP', 'VIIRS_SNPP_NRT')",
    )
    parser.add_argument(
        "--area-box", type=str, default=DEFAULT_INDIA_BBOX,
        help="Bounding box 'west,south,east,north' (default: India)",
    )
    parser.add_argument(
        "--map-key", type=str, default=None,
        help="NASA FIRMS API Map Key override (defaults to FIRMS_MAP_KEY from .env)",
    )
    parser.add_argument(
        "--skip-download", action="store_true",
        help="Skip API download if merged CSV already exists locally",
    )
    parser.add_argument(
        "--skip-pmtiles", action="store_true",
        help="Skip PMTiles vector tile generation",
    )
    parser.add_argument(
        "--skip-upload", action="store_true",
        help="Skip cloud upload to AWS S3 / Azure Blob Storage",
    )
    parser.add_argument(
        "--keep-csv", action="store_true",
        help="Keep raw merged CSV file after clipping (default: deletes raw CSV to save disk space)",
    )

    args = parser.parse_args()

    # Load environment variables
    load_dotenv()
    s3_utils.validate_env()
    s3_utils.setup_proj_env()

    # Resolve API Map Key from .env or CLI argument
    map_key = args.map_key or os.getenv("FIRMS_MAP_KEY") or os.getenv("NASA_FIRMS_MAP_KEY")
    if not map_key:
        logger.error("No FIRMS API Map Key found. Please set FIRMS_MAP_KEY in .env or pass --map-key.")
        return False

    # Resolve Target Date Range
    year = args.year
    if args.start_date and args.end_date:
        start_str = args.start_date.replace("-", "")
        end_str = args.end_date.replace("-", "")
        start_date = datetime.strptime(start_str, "%Y%m%d")
        end_date = datetime.strptime(end_str, "%Y%m%d")
        date_id = f"{start_date.strftime('%Y%m%d')}"
    elif args.start_month and args.end_month:
        s_month = args.start_month
        e_month = args.end_month
        last_day = calendar.monthrange(year, e_month)[1]
        start_date = datetime(year, s_month, 1)
        end_date = datetime(year, e_month, last_day)
        date_id = f"{year}{s_month:02d}01"
    else:
        # Full year default
        start_date = datetime(year, 1, 1)
        end_date = datetime(year, 12, 31)
        date_id = f"{year}0101"

    BASE_DIR = s3_utils.get_base_dir()
    FIREEVENTS_DIR = BASE_DIR / "Fireevents"
    DATA_DIR = FIREEVENTS_DIR / "data"
    POINTS_DIR = FIREEVENTS_DIR / "points"

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    POINTS_DIR.mkdir(parents=True, exist_ok=True)

    csv_filename = f"firms_india_{args.source.lower()}_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.csv"
    csv_path = DATA_DIR / csv_filename

    # Step 1: Download FIRMS CSV
    if args.skip_download and csv_path.exists() and csv_path.stat().st_size > 0:
        logger.info(f"Skipping download as requested (CSV exists: {csv_path})")
    elif csv_path.exists() and csv_path.stat().st_size > 0:
        logger.info(f"Existing CSV found ({csv_path}). Using existing file (use --keep-csv or delete to re-download).")
    else:
        download_firms_data(
            map_key=map_key,
            start_date=start_date,
            end_date=end_date,
            output_csv=csv_path,
            area_box=args.area_box,
            source=args.source,
        )

    # Step 2: Clip Per State and Upload
    success = clip_and_process_state_geojsons(
        csv_path=csv_path,
        date_id=date_id,
        base_dir=BASE_DIR,
        points_dir=POINTS_DIR,
        target_state=args.state,
        skip_pmtiles=args.skip_pmtiles,
        skip_upload=args.skip_upload,
    )

    # Step 3: Cleanup Raw CSV
    if not args.keep_csv and csv_path.exists():
        try:
            csv_path.unlink()
            logger.info(f"Removed temporary raw CSV: {csv_path}")
        except Exception as e:
            logger.warning(f"Could not remove temporary CSV {csv_path}: {e}")

    logger.info("=" * 60)
    logger.info("MODIS FIRMS FIRE EVENTS PIPELINE COMPLETED")
    logger.info("=" * 60)
    return success


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
