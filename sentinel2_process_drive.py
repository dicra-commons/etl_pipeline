"""
Sentinel-2 Google Drive Ingestion & Post-Processor (Script 2)

Production Headless Architecture:
- Uses Google Drive API v3 via Service Account credentials (.env GEE_SERVICE_ACCOUNT_KEY_FILE).
- Works 100% headlessly on Linux/Windows production servers (no desktop UI needed).
- Connects directly to Google Drive folder 'DICRA_S2_EXPORTS'.
- Verifies that all 324 expected files (36 states x 9 indices) are present for the target month.
- Creates a structured missing-file log if any files are missing.
- Downloads files into a local temporary processing workspace.
- Performs local clipping against state boundaries (EPSG:4326).
- Converts to Web Mercator Cloud-Optimized GeoTIFFs (EPSG:3857 COG).
- Uploads rasters (4326 & 3857 COG) to S3 / Azure Blob Storage.
- Appends EPSG:4326 rasters into Cloud Zarr time-series stores ({state}_{band}.zarr).
- Computes District and Subdistrict zonal statistics (mean, min, max, median, count, sum, histogram, rank).
- Generates PMTiles vector tiles via tippecanoe and uploads to cloud.
- Automatically deletes processed files from Google Drive to reclaim cloud storage space.
"""

import os
import re
import sys
import gc
import io
import json
import calendar
import argparse
import subprocess
import logging
import shutil
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import rasterio
from rasterio.mask import mask
from shapely.geometry import shape
from rasterstats import zonal_stats, point_query

import s3_utils

# LOGGING SETUP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s"
)
logger = logging.getLogger("s2-drive-processor")

# CONFIGURATION & CONSTANTS

DEFAULT_DRIVE_FOLDER = "DICRA_S2_EXPORTS"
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

# GOOGLE DRIVE API CLIENT (HEADLESS PRODUCTION)

def get_drive_service():
    """
    Authenticate and build Google Drive API v3 service using Service Account credentials.
    Returns drive_service or None if credentials are not configured.
    """
    key_file = os.getenv("GEE_SERVICE_ACCOUNT_KEY_FILE")
    if not key_file:
        logger.warning("GEE_SERVICE_ACCOUNT_KEY_FILE not set in .env. Drive API unavailable.")
        return None

    key_path = Path(key_file)
    if not key_path.exists():
        # Try relative to script dir
        key_path = Path(__file__).resolve().parent / key_file
        if not key_path.exists():
            # Try relative to base dir
            key_path = s3_utils.get_base_dir() / key_file

    if not key_path.exists():
        logger.warning(f"Service account key file not found at: {key_file}")
        return None

    try:
        from google.oauth2 import service_account
        from googleapiclient.discovery import build

        scopes = ["https://www.googleapis.com/auth/drive"]
        credentials = service_account.Credentials.from_service_account_file(
            str(key_path), scopes=scopes
        )
        service = build("drive", "v3", credentials=credentials, cache_discovery=False)
        return service
    except ImportError:
        logger.warning("google-api-python-client or google-auth not installed. Cannot use Drive API.")
        return None
    except Exception as e:
        logger.error(f"Failed to initialize Google Drive API service: {e}")
        return None


def find_drive_folder_id(drive_service, folder_name=DEFAULT_DRIVE_FOLDER):
    """Search for folder_id by name across personal and shared drives."""
    if not drive_service:
        return None

    try:
        query = (
            f"name = '{folder_name}' and "
            f"mimeType = 'application/vnd.google-apps.folder' and "
            f"trashed = false"
        )
        response = drive_service.files().list(
            q=query,
            fields="files(id, name, parents)",
            spaces="drive",
            supportsAllDrives=True,
            includeItemsFromAllDrives=True
        ).execute()

        files = response.get("files", [])
        if files:
            folder_id = files[0]["id"]
            logger.info(f"Google Drive API: Found folder '{folder_name}' (ID: {folder_id})")
            return folder_id

        logger.warning(f"Google Drive API: Folder '{folder_name}' not found on Drive.")
        return None
    except Exception as e:
        logger.error(f"Error querying Drive for folder '{folder_name}': {e}")
        return None


def list_drive_files_in_folder(drive_service, folder_id, pattern_suffix=None):
    """
    List all files inside folder_id with pagination.
    Returns dict: {file_name: {'id': file_id, 'size': size, 'name': name}}
    """
    if not drive_service or not folder_id:
        return {}

    files_dict = {}
    page_token = None

    query = f"'{folder_id}' in parents and trashed = false"

    try:
        while True:
            response = drive_service.files().list(
                q=query,
                spaces="drive",
                fields="nextPageToken, files(id, name, size)",
                pageToken=page_token,
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
                pageSize=1000
            ).execute()

            for f in response.get("files", []):
                fname = f.get("name", "")
                if pattern_suffix and not fname.endswith(pattern_suffix):
                    continue
                files_dict[fname] = f

            page_token = response.get("nextPageToken")
            if not page_token:
                break

        return files_dict
    except Exception as e:
        logger.error(f"Error listing files in Drive folder {folder_id}: {e}")
        return {}


def download_drive_file_by_id(drive_service, file_id, dest_path):
    """Download a file from Google Drive to local dest_path."""
    from googleapiclient.http import MediaIoBaseDownload

    dest_path = Path(dest_path)
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        request = drive_service.files().get_media(fileId=file_id, supportsAllDrives=True)
        with io.FileIO(str(dest_path), "wb") as fh:
            downloader = MediaIoBaseDownload(fh, request, chunksize=10 * 1024 * 1024)
            done = False
            while not done:
                status, done = downloader.next_chunk()
        return True
    except Exception as e:
        logger.error(f"Failed to download Drive file {file_id} to {dest_path}: {e}")
        return False


def delete_drive_file_by_id(drive_service, file_id):
    """Delete a file from Google Drive via API."""
    if not drive_service:
        return False
    try:
        drive_service.files().delete(fileId=file_id, supportsAllDrives=True).execute()
        return True
    except Exception as e:
        logger.warning(f"Could not delete file {file_id} from Google Drive: {e}")
        return False

# DATE RANGE HELPER

def month_datestr(year: int, month: int):
    """Return YYYYMMDD date string for the last day of month."""
    last_day = calendar.monthrange(year, month)[1]
    return f"{year}{month:02d}{last_day:02d}"

# 324-FILE COUNT VERIFICATION & LOGGING

def verify_and_log_expected_files(available_filenames: set, year: int, month: int, log_dir: Path, source_desc: str):
    """
    Check if all 324 expected files (36 states x 9 indices = 324) exist for the month.
    If missing, writes a detailed missing files log file and warns in console.
    """
    datestr = month_datestr(year, month)
    log_dir.mkdir(parents=True, exist_ok=True)

    expected_files = {}
    for code, state_name in STATE_CODE_MAP.items():
        for band in ALL_INDICES:
            filename = f"{state_name}_{band}_{datestr}.tif"
            expected_files[filename] = (state_name, band)

    total_expected = len(expected_files)  # 36 * 9 = 324

    found_files = []
    missing_files = []

    for fname, (st, bd) in expected_files.items():
        if fname in available_filenames:
            found_files.append(fname)
        else:
            missing_files.append((fname, st, bd))

    found_count = len(found_files)
    missing_count = len(missing_files)

    logger.info("--------------------------------------------------")
    logger.info(f"FILE INVENTORY FOR {year}-{month:02d} ({datestr})")
    logger.info(f"Source: {source_desc}")
    logger.info(f"Found: {found_count} / {total_expected} expected files")
    logger.info("--------------------------------------------------")

    if missing_count > 0:
        log_file = log_dir / f"missing_s2_files_{datestr}.log"
        with open(log_file, "w", encoding="utf-8") as f:
            f.write(f"=== MISSING SENTINEL-2 FILES REPORT ({year}-{month:02d} | Date ID: {datestr}) ===\n")
            f.write(f"Generated at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
            f.write(f"Source: {source_desc}\n")
            f.write(f"Summary: {found_count}/{total_expected} present, {missing_count} MISSING.\n\n")
            f.write(f"{'Missing File Name':<45} | {'State':<25} | {'Index':<10}\n")
            f.write("-" * 85 + "\n")
            for fname, st, bd in missing_files:
                f.write(f"{fname:<45} | {st:<25} | {bd:<10}\n")

        logger.warning(
            f"ATTENTION: {missing_count}/{total_expected} files are missing! "
            f"Missing file list logged to: {log_file}"
        )
    else:
        logger.info(f"ALL {total_expected} EXPECTED FILES ARE PRESENT!")

    return found_files, missing_files

# BOUNDARY RESOLUTION

def resolve_boundary_path(base_dir, subfolder, state_code):
    """Search for the boundary GeoJSON matching state_code."""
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

# LOCAL RASTER CLIPPING & COG CREATION

def local_clip_raster(input_raster, output_raster, geojson_path):
    """Clip a raster to polygon boundary defined in geojson_path."""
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
        os.makedirs(os.path.dirname(output_raster), exist_ok=True)
        with rasterio.open(output_raster, "w", **out_meta) as dest:
            dest.write(out_image.astype("float32"))

def create_cog_3857(input_raster, output_raster):
    """Reproject raster to EPSG:3857 and convert to Cloud-Optimized GeoTIFF."""
    os.makedirs(os.path.dirname(output_raster), exist_ok=True)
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

# ZONAL STATISTICS & PMTILES

def process_zonal(raster_file, geojson_path, output_path):
    """Calculate zonal statistics (count, min, mean, max, median, sum, histogram, rank)."""
    if not os.path.exists(str(raster_file)) or not os.path.exists(str(geojson_path)):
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

    with open(str(geojson_path), "r", encoding="utf-8") as f:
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

    os.makedirs(os.path.dirname(str(output_path)), exist_ok=True)
    with open(str(output_path), "w", encoding="utf-8") as f:
        json.dump(gj, f)

    return True

def shutil_which_tippecanoe():
    """Find tippecanoe executable."""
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

def convert_to_pmtiles(geojson_path, pmtiles_path):
    """Generate PMTiles archive from GeoJSON using tippecanoe."""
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

# MAIN PROCESSOR

def main():
    now = datetime.now()

    parser = argparse.ArgumentParser(
        description="Sentinel-2 Google Drive Ingestion & Post-Processor (Headless Production)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument("--drive-folder", type=str, default=DEFAULT_DRIVE_FOLDER, help="Google Drive folder name to search via API")
    parser.add_argument("--input-dir", type=str, default=None, help="Optional local directory fallback (if not using Drive API)")
    parser.add_argument("--year", type=int, default=now.year, help="Year to process")
    parser.add_argument("--month", type=int, default=now.month, help="Month to process (1-12)")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip district/subdistrict zonal statistics")
    parser.add_argument("--keep-drive-files", action="store_true", help="Do not delete files from Google Drive after processing")

    args = parser.parse_args()

    s3_utils.validate_env()
    base_dir = s3_utils.get_base_dir()
    log_dir = base_dir / "logs"
    datestr = month_datestr(args.year, args.month)

    # Local temporary working directory for downloaded GeoTIFFs
    temp_download_dir = base_dir / "SENTINEL2" / "raster_raw"
    temp_download_dir.mkdir(parents=True, exist_ok=True)

    # Output directory paths
    clipped_raster_dir = base_dir / "SENTINEL2" / "raster_4326"
    raster_3857_dir = base_dir / "SENTINEL2" / "raster"
    district_out_dir = base_dir / "SENTINEL2" / "vector" / "district"
    subdistrict_out_dir = base_dir / "SENTINEL2" / "vector" / "subdistrict"

    clipped_raster_dir.mkdir(parents=True, exist_ok=True)
    raster_3857_dir.mkdir(parents=True, exist_ok=True)
    district_out_dir.mkdir(parents=True, exist_ok=True)
    subdistrict_out_dir.mkdir(parents=True, exist_ok=True)

    drive_service = None
    drive_folder_id = None
    drive_files_map = {}
    is_api_mode = False

    # 1. Try Google Drive API (Production Headless Mode)
    if not args.input_dir:
        drive_service = get_drive_service()
        if drive_service:
            drive_folder_id = find_drive_folder_id(drive_service, args.drive_folder)
            if drive_folder_id:
                drive_files_map = list_drive_files_in_folder(drive_service, drive_folder_id, pattern_suffix=f"_{datestr}.tif")
                is_api_mode = True
                logger.info(f"Google Drive API Mode Active: Found {len(drive_files_map)} files matching date '{datestr}' in Drive folder '{args.drive_folder}'")

    # 2. Local directory mode (if explicit input-dir or API fallback)
    local_files_map = {}
    if not is_api_mode:
        local_dir = Path(args.input_dir) if args.input_dir else base_dir / "DICRA_S2_EXPORTS"
        if not local_dir.exists():
            local_dir = temp_download_dir

        for p in local_dir.glob(f"*_{datestr}.tif"):
            local_files_map[p.name] = {"path": p, "id": None}
        logger.info(f"Local Directory Mode Active: {len(local_files_map)} files found in {local_dir}")

    available_names = set(drive_files_map.keys()) if is_api_mode else set(local_files_map.keys())
    source_description = f"Google Drive API Folder '{args.drive_folder}'" if is_api_mode else str(args.input_dir or local_dir)

    # 3. Verify 324 files & log missing report
    found_files, missing_files = verify_and_log_expected_files(
        available_filenames=available_names,
        year=args.year,
        month=args.month,
        log_dir=log_dir,
        source_desc=source_description
    )

    if not found_files:
        logger.error(f"No Sentinel-2 files found for {args.year}-{args.month:02d} ({datestr}). Exiting.")
        return False

    name_to_code = {v: k for k, v in STATE_CODE_MAP.items()}

    processed_count = 0
    failed_count = 0

    for fname in found_files:
        match = re.match(r"^(.+?)_(.+?)_(\d{8})\.tif$", fname)
        if not match:
            continue

        state_name, band, d_str = match.groups()
        state_code = name_to_code.get(state_name)

        if not state_code:
            logger.warning(f"Could not map state name '{state_name}' to code. Skipping {fname}")
            continue

        state_geojson = resolve_boundary_path(base_dir, "state_boundary", state_code)
        district_geojson = resolve_boundary_path(base_dir, "district_boundary", state_code)
        subdistrict_geojson = resolve_boundary_path(base_dir, "subdistrict_boundary", state_code)

        if not state_geojson or not os.path.exists(state_geojson):
            logger.warning(f"State boundary missing for {state_name} ({state_code}). Skipping {fname}")
            continue

        local_raw_path = temp_download_dir / fname

        # Download from Drive API if in API mode
        if is_api_mode:
            file_meta = drive_files_map[fname]
            file_id = file_meta["id"]
            logger.info(f"\nDownloading from Google Drive: {fname} (ID: {file_id})")
            if not download_drive_file_by_id(drive_service, file_id, local_raw_path):
                logger.error(f"Failed to download {fname} from Drive. Skipping.")
                failed_count += 1
                continue
        else:
            local_raw_path = local_files_map[fname]["path"]
            file_id = None

        clipped_output = clipped_raster_dir / fname
        cog_3857_output = raster_3857_dir / fname

        logger.info(f"⚙️ Processing: {fname} (State: {state_name}, Index: {band})")

        try:
            # 1. Local Clip to State Boundary (EPSG:4326)
            logger.info(f"  [1/6] Clipping to state boundary -> {clipped_output.name}")
            local_clip_raster(local_raw_path, clipped_output, state_geojson)

            # 2. Create EPSG:3857 COG
            logger.info(f"  [2/6] Generating EPSG:3857 COG -> {cog_3857_output.name}")
            create_cog_3857(clipped_output, cog_3857_output)

            # 3. Upload Rasters to Cloud (S3 / Azure)
            s3_key_4326 = s3_utils.build_s3_key(band, "RASTER_4326", fname)
            logger.info(f"  [3/6] Uploading EPSG:4326 raster to cloud: {s3_key_4326}")
            s3_utils.upload_to_cloud(clipped_output, s3_key_4326)

            s3_key_3857 = s3_utils.build_s3_key("raster", fname)
            logger.info(f"        Uploading EPSG:3857 COG to cloud: {s3_key_3857}")
            s3_utils.upload_to_cloud(cog_3857_output, s3_key_3857)

            # 4. Append EPSG:4326 to Cloud Zarr Store
            logger.info(f"  [4/6] Appending to Zarr store ({state_name}_{band}.zarr)...")
            try:
                s3_utils.append_raster_to_zarr(
                    tif_path_or_da=clipped_output,
                    state_name=state_name,
                    parameter=band,
                    date=pd.to_datetime(d_str, format="%Y%m%d"),
                )
            except Exception as ze:
                logger.warning(f"  Zarr append warning for {fname}: {ze}")

            # 5. Zonal Statistics on District and Subdistrict Boundaries
            if not args.skip_zonal and clipped_output.exists():
                vec_basename = fname.replace(".tif", ".geojson")
                logger.info(f"  [5/6] Calculating Zonal Statistics & PMTiles...")

                # District Zonal Stats
                if district_geojson and os.path.exists(district_geojson):
                    dist_geojson_out = district_out_dir / vec_basename
                    if process_zonal(clipped_output, district_geojson, dist_geojson_out):
                        s3_key_dist = s3_utils.build_s3_key("vector", "district", vec_basename)
                        s3_utils.upload_to_cloud(dist_geojson_out, s3_key_dist)

                        pmtiles_out = str(dist_geojson_out).replace(".geojson", ".pmtiles")
                        if convert_to_pmtiles(dist_geojson_out, pmtiles_out):
                            s3_key_dist_pm = s3_utils.build_s3_key("vector", "district", os.path.basename(pmtiles_out))
                            s3_utils.upload_to_cloud(pmtiles_out, s3_key_dist_pm)

                # Subdistrict Zonal Stats
                if subdistrict_geojson and os.path.exists(subdistrict_geojson):
                    subdist_geojson_out = subdistrict_out_dir / vec_basename
                    if process_zonal(clipped_output, subdistrict_geojson, subdist_geojson_out):
                        s3_key_sub = s3_utils.build_s3_key("vector", "subdistrict", vec_basename)
                        s3_utils.upload_to_cloud(subdist_geojson_out, s3_key_sub)

                        pmtiles_out = str(subdist_geojson_out).replace(".geojson", ".pmtiles")
                        if convert_to_pmtiles(subdist_geojson_out, pmtiles_out):
                            s3_key_sub_pm = s3_utils.build_s3_key("vector", "subdistrict", os.path.basename(pmtiles_out))
                            s3_utils.upload_to_cloud(pmtiles_out, s3_key_sub_pm)

            # 6. Delete File from Google Drive via API & Delete local temp file
            if not args.keep_drive_files:
                if is_api_mode and file_id:
                    logger.info(f"  [6/6] Deleting from Google Drive: {fname} (ID: {file_id})")
                    delete_drive_file_by_id(drive_service, file_id)
                elif local_raw_path.exists():
                    logger.info(f"  [6/6] Deleting local raw file: {local_raw_path.name}")
                    try:
                        local_raw_path.unlink()
                    except Exception as de:
                        logger.warning(f"Could not delete local file {local_raw_path}: {de}")

            # Clean local temp download if in API mode
            if is_api_mode and local_raw_path.exists():
                try:
                    local_raw_path.unlink()
                except Exception:
                    pass

            processed_count += 1
            gc.collect()

        except Exception as e:
            logger.error(f"Error processing {fname}: {e}")
            failed_count += 1

    # Clean up local raster directories upon successful execution
    if failed_count == 0 and processed_count > 0:
        logger.info("--- Cleaning up local raster folders ---")
        for raster_dir in [temp_download_dir, clipped_raster_dir, raster_3857_dir]:
            if raster_dir.exists():
                try:
                    shutil.rmtree(raster_dir)
                    logger.info(f"Cleaned up raster folder: {raster_dir}")
                except Exception as e:
                    logger.warning(f"Could not clean {raster_dir}: {e}")

    logger.info("==================================================")
    logger.info(f"PROCESSING COMPLETE: {processed_count} files processed & uploaded, {failed_count} errors.")
    logger.info("==================================================")
    return failed_count == 0

if __name__ == "__main__":
    sys.exit(0 if main() else 1)
