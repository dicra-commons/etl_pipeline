"""
gfs_thi_pipeline.py - NOAA GFS Daily Livestock THI Pipeline

Downloads 00z GFS (Global Forecast System) 0.25-degree forecast runs (forecast hours 18 to 42)
covering India, extracts 2m temperature and 2m dewpoint temperature,
calculates hourly Relative Humidity and Livestock Temperature-Humidity Index (THI),
aligns with Indian Standard Time (IST, UTC+5:30), computes daily mean THI for the target IST date,
resamples to 1km (~0.00898315°), clips to the India boundary,
optimizes as Cloud-Optimized GeoTIFF (COG), and syncs with Cloud Zarr and Blob/S3 storage.

All credentials and configurations are loaded from .env.
"""

import argparse
import glob
from concurrent.futures import ThreadPoolExecutor
import logging
import math
import os
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional, Tuple

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.enums import Resampling
from rasterio.warp import calculate_default_transform, reproject
import requests
import rioxarray
import xarray as xr
from dotenv import load_dotenv

# 1. ENVIRONMENT & LOGGING SETUP
SCRIPT_DIR = Path(__file__).resolve().parent
ENV_FILE = SCRIPT_DIR / ".env"

if ENV_FILE.exists():
    load_dotenv(dotenv_path=ENV_FILE)
else:
    load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("gfs-thi-pipeline")


# 2. PATH & SHAPEFILE RESOLUTION
# Default matches WARP_THREADS on the thi task definition (4 vCPU). Not
# os.cpu_count(): inside Fargate that reports the host's cores, not the
# task's, so it oversubscribed by a wide margin.
# GDAL's warp is threadable but defaults to one core. Upsampling the model grid
# to ~1 km is the single most expensive step in this pipeline, so give it the
# whole container.
WARP_THREADS = int(os.getenv("WARP_THREADS", "4"))


def resolve_shapefile(custom_path: Optional[str] = None) -> Path:
    """
    Resolves the path to the India boundary shapefile using:
    1. Explicit custom path passed as argument.
    2. Environment variables (INDIA_SHAPEFILE_PATH or SHAPEFILE_NAME).
    3. Standard candidate locations within the repository.
    """
    candidates = []
    if custom_path:
        candidates.append(Path(custom_path))

    env_shp = os.getenv("INDIA_SHAPEFILE_PATH") or os.getenv("SHAPEFILE_NAME")
    if env_shp:
        candidates.append(Path(env_shp))
        candidates.append(SCRIPT_DIR / env_shp)

    candidates.extend([
        SCRIPT_DIR / "india_shapefile" / "india_shapefile.shp",
        SCRIPT_DIR / "india_shapefile.shp",
        SCRIPT_DIR / "india_fixed" / "india_shp.shp",
        Path("india_shapefile/india_shapefile.shp"),
    ])

    for candidate in candidates:
        if candidate.is_file():
            log.info(f"Using boundary shapefile: {candidate.resolve()}")
            return candidate.resolve()

    raise FileNotFoundError(
        "India shapefile not found. Looked in: "
        + ", ".join(str(c) for c in candidates)
        + ". Please specify --shapefile or set INDIA_SHAPEFILE_PATH in .env."
    )


# 3. CLOUD STORAGE HANDLER (Azure Blob & AWS S3)
class CloudStorageHandler:
    """
    Handles cloud storage operations for Azure Blob Storage and/or AWS S3
    based on the CLOUD_TARGET variable in .env.
    """
    def __init__(self, target_override: Optional[str] = None):
        raw_target = (
            target_override
            or os.getenv("CLOUD_TARGET")
            or os.getenv("STORAGE_PROVIDER", "s3")   # not "both": Azure is being decommissioned
        )
        self.provider = raw_target.lower().strip()
        if self.provider in ["azure_blob", "az"]:
            self.provider = "azure"

        # Azure Configuration
        self.azure_conn_str = (
            os.getenv("AZURE_STORAGE_CONNECTION_STRING")
            or os.getenv("AZURE_CONNECTION_STRING", "")
        )
        self.azure_container = os.getenv("AZURE_CONTAINER_NAME", "dicra-dev")

        # AWS S3 Configuration
        self.aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "")
        self.aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "")
        self.aws_region = os.getenv("AWS_REGION", "ap-south-1")
        self.aws_bucket = os.getenv("AWS_S3_BUCKET_NAME") or os.getenv("S3_BUCKET_NAME", "dicratiler")
        self.aws_endpoint_url = os.getenv("AWS_S3_ENDPOINT_URL") or os.getenv("S3_ENDPOINT_URL", None)

        # Prefixes
        self.raster_prefix = (
            os.getenv("RASTER_PREFIX")
            or os.getenv("THI_RASTER_PREFIX", "dicra-dev/livestock_thi/raster")
        ).strip("/")
        self.zarr_prefix = (
            os.getenv("ZARR_PREFIX")
            or os.getenv("THI_ZARR_PREFIX", "dicra-dev/livestock_thi/zarr/thi.zarr")
        ).strip("/")

        log.info(f"Cloud Target active: [{self.provider.upper()}]")

    def get_zarr_fsspec_info(self, target: str):
        """
        Returns (fs, zarr_path, store) for fsspec Zarr operations for a given target ('azure' or 's3').
        """
        import fsspec

        if target == "s3":
            key_args = {}
            if self.aws_access_key and self.aws_secret_key:
                key_args["key"] = self.aws_access_key
                key_args["secret"] = self.aws_secret_key
            client_kwargs = {}
            if self.aws_region:
                client_kwargs["region_name"] = self.aws_region
            if self.aws_endpoint_url:
                client_kwargs["endpoint_url"] = self.aws_endpoint_url
            if client_kwargs:
                key_args["client_kwargs"] = client_kwargs

            fs = fsspec.filesystem("s3", **key_args)
            s3_zarr_prefix = self.zarr_prefix if self.zarr_prefix.startswith("dicra-dev/") else f"dicra-dev/{self.zarr_prefix}"
            zarr_path = f"{self.aws_bucket}/{s3_zarr_prefix}"
            store = fs.get_mapper(zarr_path)
            return fs, zarr_path, store

        elif target == "azure":
            if not self.azure_conn_str:
                raise ValueError("AZURE_STORAGE_CONNECTION_STRING is not set in .env")
            fs = fsspec.filesystem("az", connection_string=self.azure_conn_str)
            zarr_path = f"{self.azure_container}/{self.zarr_prefix}"
            store = fs.get_mapper(zarr_path)
            return fs, zarr_path, store

        else:
            raise ValueError(f"Unsupported Zarr target: '{target}'")

    def upload_file(self, local_path: Path, blob_subpath: str):
        """
        Uploads a single local file (e.g. COG GeoTIFF) to the active cloud storage provider(s).
        """
        local_path = Path(local_path)
        if not local_path.exists():
            raise FileNotFoundError(f"File to upload not found: {local_path}")

        target_name = blob_subpath.lstrip("/")
        targets = ["azure", "s3"] if self.provider == "both" else [self.provider]

        for tgt in targets:
            if tgt == "s3":
                self._upload_s3(local_path, target_name)
            elif tgt == "azure":
                self._upload_azure(local_path, target_name)

    def _upload_s3(self, local_path: Path, target_name: str):
        import boto3
        session_kwargs = {}
        if self.aws_access_key and self.aws_secret_key:
            session_kwargs["aws_access_key_id"] = self.aws_access_key
            session_kwargs["aws_secret_access_key"] = self.aws_secret_key
        if self.aws_region:
            session_kwargs["region_name"] = self.aws_region

        s3_client = boto3.client(
            "s3",
            endpoint_url=self.aws_endpoint_url if self.aws_endpoint_url else None,
            **session_kwargs
        )

        extra_args = {}
        if local_path.suffix.lower() in [".tif", ".tiff"]:
            extra_args["ContentType"] = "image/tiff"

        s3_key = target_name if target_name.startswith("dicra-dev/") else f"dicra-dev/{target_name}"
        log.info(f"Uploading {local_path.name} to S3 s3://{self.aws_bucket}/{s3_key}...")
        s3_client.upload_file(
            str(local_path),
            self.aws_bucket,
            s3_key,
            ExtraArgs=extra_args if extra_args else None
        )
        log.info(f"Uploaded to S3: s3://{self.aws_bucket}/{s3_key}")

    def _upload_azure(self, local_path: Path, target_name: str):
        from azure.storage.blob import BlobServiceClient, ContentSettings

        if not self.azure_conn_str:
            raise ValueError("AZURE_STORAGE_CONNECTION_STRING is not configured in .env")

        blob_service_client = BlobServiceClient.from_connection_string(self.azure_conn_str)
        blob_client = blob_service_client.get_blob_client(
            container=self.azure_container,
            blob=target_name
        )

        content_settings = None
        if local_path.suffix.lower() in [".tif", ".tiff"]:
            content_settings = ContentSettings(content_type="image/tiff")

        log.info(f"Uploading {local_path.name} to Azure Blob {self.azure_container}/{target_name}...")
        with open(local_path, "rb") as data:
            blob_client.upload_blob(data, overwrite=True, content_settings=content_settings)
        log.info(f"Uploaded to Azure Blob: {self.azure_container}/{target_name}")


# 4. SCIENTIFIC & SPATIAL HELPERS
def sat_vapor_pressure(temp_c):
    """
    Computes saturation vapor pressure (hPa) using the Tetens formula.
    """
    return 6.112 * np.exp((17.67 * temp_c) / (temp_c + 243.5))


def align_da_to_template(da: xr.DataArray, template_da: xr.DataArray) -> xr.DataArray:
    """
    Ensures CRS is present and reprojects DataArray to match template spatial grid.
    """
    if da.rio.crs is None:
        da = da.rio.write_crs("EPSG:4326")
    if template_da.rio.crs is None:
        template_da = template_da.rio.write_crs("EPSG:4326")

    da = da.astype("float32")
    da = da.rio.reproject_match(template_da, resampling=Resampling.bilinear)
    da.attrs = {}
    da.encoding = {}
    return da


def cog_convert(input_path: str, output_path: str, dst_crs: str = "EPSG:3857", zoom_level: int = 8) -> bool:
    """
    Reproject a single TIFF file to Web Mercator and optimize as Cloud Optimized GeoTIFF (COG)
    with pyramid overviews.
    """
    try:
        with rasterio.open(input_path) as src:
            resolution = None
            if zoom_level is not None and dst_crs == "EPSG:3857":
                resolution = 40075016.686 / (256 * 2**zoom_level)

            transform, width, height = calculate_default_transform(
                src.crs, dst_crs, src.width, src.height, *src.bounds,
                resolution=resolution
            )

            kwargs = src.meta.copy()
            kwargs.update({
                "crs": dst_crs,
                "transform": transform,
                "width": width,
                "height": height,
                "driver": "GTiff",
                "tiled": True,
                "blockxsize": 256,
                "blockysize": 256,
                "compress": "lzw"
            })

            with rasterio.open(output_path, "w", **kwargs) as dst:
                for i in range(1, src.count + 1):
                    reproject(
                        source=rasterio.band(src, i),
                        destination=rasterio.band(dst, i),
                        src_transform=src.transform,
                        src_crs=src.crs,
                        dst_transform=transform,
                        dst_crs=dst_crs,
                        resampling=Resampling.nearest,
                        num_threads=WARP_THREADS,
                    )

                factors = [2, 4, 8, 16, 32]
                dst.build_overviews(factors, Resampling.average)
                dst.update_tags(ns="rio_overview", resampling="average")

        return True
    except Exception as e:
        log.error(f"Error converting COG {input_path}: {e}")
        return False


def _append_to_single_zarr_target(da: xr.DataArray, date, storage: CloudStorageHandler, target: str, var_name: str = "thi", overwrite: bool = False):
    """
    Appends DataArray to a Zarr store on the specified cloud target (Azure or S3).
    """
    fs, zarr_path, _ = storage.get_zarr_fsspec_info(target)
    dt = pd.to_datetime(date)
    try:
        import s3_utils
        s3_utils._write_or_append_zarr_single_fs(
            fs=fs,
            zarr_store_path=zarr_path,
            da=da.copy(),
            parameter=var_name,
            date=dt,
            is_s3=(target == "s3"),
            overwrite=overwrite,
        )
    except Exception as e:
        log.error(f"Safe append to {target.upper()} Zarr failed: {e}", exc_info=True)


def safe_append_to_cloud_zarr(da: xr.DataArray, date, storage: CloudStorageHandler, var_name: str = "thi"):
    """
    Appends a DataArray to Cloud Zarr store(s) on Azure, S3, or both.
    """
    targets = ["azure", "s3"] if storage.provider == "both" else [storage.provider]
    for target in targets:
        # A second run on the same day carries a newer forecast and replaces the
        # files, so it has to replace the slice as well.
        _append_to_single_zarr_target(da, date, storage, target, var_name=var_name, overwrite=True)


# 5. GFS DATA INGESTION & CALCULATION
# The 25 forecast hours are independent HTTP fetches and were the bulk of this
# pipeline's runtime. NOMADS throttles aggressive clients and will drop an IP
# that hammers it, so this is a small pool, not one thread per file.
GFS_WORKERS = int(os.getenv("GFS_WORKERS", "6"))   # matches the thi task definition


def download_gfs_ist(save_dir: Path, target_date_ist: Optional[datetime.date] = None, max_days_back: int = 3) -> Optional[List[str]]:
    """
    Downloads forecast hours 18 to 42 of GFS 00z run covering the IST day from NOAA NOMADS.
    """
    base_url = "https://nomads.ncep.noaa.gov/cgi-bin/filter_gfs_0p25.pl"
    bounds = {"toplat": 37, "bottomlat": 6, "leftlon": 68, "rightlon": 97}

    if target_date_ist is None:
        target_date_ist = datetime.now(timezone.utc).date()

    def _fetch(f_hour, date_str):
        """Returns the local path if the file is on disk afterwards, else None."""
        f_str = f"f{f_hour:03d}"
        filename = f"gfs.t00z.pgrb2.0p25.{f_str}.india.TMP_DPT.{date_str}.grib2"
        save_path = save_dir / filename

        if save_path.exists() and save_path.stat().st_size > 0:
            return str(save_path)

        params = {
            "file": f"gfs.t00z.pgrb2.0p25.{f_str}",
            "dir": f"/gfs.{date_str}/00/atmos",
            "subregion": "on",
            "toplat": bounds["toplat"],
            "bottomlat": bounds["bottomlat"],
            "leftlon": bounds["leftlon"],
            "rightlon": bounds["rightlon"],
            "var_TMP": "on",
            "var_DPT": "on",
            "lev_2_m_above_ground": "on"
        }

        # Up to 4 attempts with exponential backoff on HTTP 302 (NOMADS rate limit)
        for attempt in range(1, 5):
            try:
                r = requests.get(base_url, params=params, stream=True, timeout=60)
                if r.status_code == 200:
                    tmp = save_path.with_suffix(save_path.suffix + ".part")
                    with open(tmp, "wb") as f:
                        for chunk in r.iter_content(8192):
                            f.write(chunk)
                    # Rename only once the body is complete, so an interrupted
                    # download is never mistaken for a cached file next run.
                    tmp.replace(save_path)
                    return str(save_path)
                if r.status_code == 302:
                    time.sleep(attempt * 1.5)
                    continue
                if r.status_code == 404:
                    return None          # run not published yet; no point retrying
            except Exception as exc:
                if attempt == 4:
                    log.debug(f"  {f_str}: {exc}")
                time.sleep(1)
        return None

    for i in range(max_days_back):
        run_date = target_date_ist - timedelta(days=i + 1)
        date_str = run_date.strftime("%Y%m%d")

        log.info(f"Checking GFS 00z run for date: {date_str} ({GFS_WORKERS} workers)...")
        f_hours = list(range(18, 43))
        with ThreadPoolExecutor(max_workers=GFS_WORKERS) as pool:
            got = list(pool.map(lambda h: _fetch(h, date_str), f_hours))

        # Sorted by forecast hour: the order f_hours went in, filtered to hits.
        downloaded_files = [p for p in got if p]
        success_count = len(downloaded_files)

        if success_count > 20:
            log.info(f"Successfully downloaded {success_count} GFS files for run date {date_str}")
            return downloaded_files
        else:
            log.warning(f"GFS run for {date_str} incomplete ({success_count} files). Trying previous day...")

    return None


def compute_gfs_daily_thi(gfs_files: List[str], shapefile_path: Path) -> Tuple[xr.DataArray, str]:
    """
    Computes daily mean THI for the target IST date, resamples to 1km, and clips to India boundary.
    """
    log.info(f"Loading {len(gfs_files)} GFS GRIB2 files...")
    ds = xr.open_mfdataset(
        gfs_files,
        engine="cfgrib",
        decode_timedelta=False,
        concat_dim="step",
        combine="nested",
        coords="different",
        compat="no_conflicts",
        backend_kwargs={
            "filter_by_keys": {
                "typeOfLevel": "heightAboveGround",
                "level": 2
            },
            "indexpath": ""
        }
    )

    # Convert UTC coordinates to IST
    if "valid_time" in ds.coords and "step" in ds.dims:
        ds = ds.swap_dims({"step": "valid_time"})
    else:
        time_utc = ds.time + pd.to_timedelta(ds.step, unit="h")
        ds = ds.assign_coords(valid_time=time_utc).swap_dims({"step": "valid_time"})

    ds_ist = ds.copy()
    ds_ist["valid_time"] = ds.valid_time + pd.Timedelta(hours=5, minutes=30)

    # Temperature & Dewpoint in Celsius
    t_celsius = ds_ist["t2m"] - 273.15
    td_celsius = ds_ist["d2m"] - 273.15

    # Relative Humidity (%)
    rh = 100 * sat_vapor_pressure(td_celsius) / sat_vapor_pressure(t_celsius)
    rh = rh.clip(0, 100)

    # Hourly THI (IMD Formulation)
    thi_hourly = (0.8 * t_celsius) + ((rh / 100) * (t_celsius - 14.4)) + 46.4
    thi_hourly.name = "THI"
    thi_hourly = thi_hourly.rio.write_crs("EPSG:4326")

    # Determine target IST day
    mid_idx = len(ds_ist.valid_time) // 2
    target_day = pd.to_datetime(ds_ist.valid_time.values[mid_idx]).strftime("%Y-%m-%d")
    log.info(f"Calculating Daily Mean THI for IST Day: {target_day}")

    thi_day_subset = thi_hourly.sel(valid_time=slice(f"{target_day} 00:00", f"{target_day} 23:59"))
    log.info(f"Hourly samples in IST Day: {len(thi_day_subset.valid_time)}")

    thi_mean = thi_day_subset.mean(dim="valid_time")
    thi_mean = thi_mean.rio.write_crs("EPSG:4326")

    # Load boundary shapefile
    log.info(f"Loading India boundary using {shapefile_path.name}...")
    india_gdf = gpd.read_file(shapefile_path).to_crs("EPSG:4326")
    minx, miny, maxx, maxy = india_gdf.total_bounds

    # Pre-crop if data extent is larger than India to avoid huge memory allocation on 1km reprojection
    lon_min, lon_max = float(thi_mean.longitude.min()), float(thi_mean.longitude.max())
    lat_min, lat_max = float(thi_mean.latitude.min()), float(thi_mean.latitude.max())
    if (lon_max - lon_min > 40) or (lat_max - lat_min > 40):
        log.info("Applying bounding box pre-crop before 1km reprojection...")
        thi_mean = thi_mean.rio.clip_box(
            minx=max(minx - 1.0, lon_min),
            miny=max(miny - 1.0, lat_min),
            maxx=min(maxx + 1.0, lon_max),
            maxy=min(maxy + 1.0, lat_max),
        )

    # Resample to 1 km (~0.00898315 deg) and clip
    log.info("Reprojecting THI mean to 1 km (~0.00898315 deg)...")
    thi_1km = thi_mean.rio.reproject(
        "EPSG:4326",
        resolution=0.00898315,
        resampling=Resampling.bilinear,
        num_threads=WARP_THREADS,
    )

    log.info("Clipping to India boundary...")
    thi_clip = thi_1km.rio.clip(
        india_gdf.geometry,
        india_gdf.crs,
        drop=True
    )
    return thi_clip, target_day


# 6. EXPORT, UPLOAD & CLEANUP
def export_and_upload(thi_clip: xr.DataArray, target_day: str, out_dir: Path, storage: CloudStorageHandler, keep_temp: bool = False):
    """
    Exports local GeoTIFF, creates COG, appends to cloud Zarr, and uploads to cloud storage.
    """
    cog_dir = out_dir / "cog"
    cog_dir.mkdir(parents=True, exist_ok=True)

    date_str = pd.to_datetime(str(target_day)).strftime("%d%m%Y")
    blob_subpath = f"{storage.raster_prefix}/thi_{date_str}.tif"

    out_tif = out_dir / f"thi_{date_str}.tif"
    cog_tif = cog_dir / f"thi_{date_str}.tif"

    log.info(f"Exporting local GeoTIFF: {out_tif.name}...")
    thi_clip.rio.to_raster(out_tif)

    log.info(f"Converting {out_tif.name} to COG (Zoom Level 8)...")
    cog_success = cog_convert(str(out_tif), str(cog_tif), zoom_level=8)
    if not cog_success:
        log.error(f"COG conversion failed for {out_tif.name}")
        return

    try:
        t_obj = pd.to_datetime(target_day)

        # 1. Update/Append Zarr Store
        log.info(f"Appending {target_day} to Cloud Zarr...")
        safe_append_to_cloud_zarr(thi_clip, t_obj, storage, var_name="thi")

        # 2. Upload COG GeoTIFF
        storage.upload_file(cog_tif, blob_subpath)

        # Cleanup local intermediate TIFFs if keep_temp is False
        if not keep_temp:
            if out_tif.exists():
                out_tif.unlink()
            if cog_tif.exists():
                cog_tif.unlink()

        log.info(f"Processing complete for date: {target_day}")
    except Exception as e:
        log.error(f"Cloud export failed for {target_day}: {e}", exc_info=True)


def cleanup_directory(save_dir: Path, out_dir: Path, gfs_files: List[str]):
    """
    Cleans up downloaded GRIB2 files, index files, and empty directories.
    """
    log.info("Cleaning up temporary GRIB files and directories...")
    try:
        for f in gfs_files:
            p = Path(f)
            if p.exists():
                p.unlink()

        for idx in glob.glob(str(save_dir / "*.idx")):
            Path(idx).unlink(missing_ok=True)

        cog_dir = out_dir / "cog"
        if cog_dir.exists() and not any(cog_dir.iterdir()):
            cog_dir.rmdir()
        if out_dir.exists() and not any(out_dir.iterdir()):
            out_dir.rmdir()
        if save_dir.exists() and not any(save_dir.iterdir()):
            save_dir.rmdir()

        log.info("GFS cleanup finished")
    except Exception as e:
        log.warning(f"Cleanup encountered a non-fatal issue: {e}")


# 7. CLI ARGUMENT PARSER & MAIN ENTRYPOINT
def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="NOAA GFS Daily Livestock THI Pipeline with Cloud Sync"
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target processing date in YYYY-MM-DD format (default: today UTC)."
    )
    parser.add_argument(
        "--max-days-back",
        type=int,
        default=int(os.getenv("MAX_DAYS_BACK", 3)),
        help="Maximum days back to search for available GFS 00z runs (default: 3)."
    )
    parser.add_argument(
        "--shapefile",
        type=str,
        default=None,
        help="Path to India boundary shapefile (default: auto-detected)."
    )
    parser.add_argument(
        "--cloud-target", "--storage-provider",
        dest="cloud_target",
        type=str,
        default=None,
        choices=["azure", "s3", "both"],
        help="Cloud storage destination: 'azure', 's3', or 'both' (default from .env CLOUD_TARGET)."
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=None,
        help="Working directory for output files (default: GFS_THI_DAILY_1KM in script directory)."
    )
    parser.add_argument(
        "--keep-temp",
        action="store_true",
        help="Retain downloaded and generated temporary files after completion."
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)

    storage = CloudStorageHandler(target_override=args.cloud_target)
    shapefile_path = resolve_shapefile(args.shapefile)

    target_date_ist = None
    if args.date:
        target_date_ist = datetime.strptime(args.date, "%Y-%m-%d").date()

    save_dir = SCRIPT_DIR / "gfs_india_tmp_dpt_hourly"
    save_dir.mkdir(parents=True, exist_ok=True)

    out_dir = Path(args.output_dir) if args.output_dir else (SCRIPT_DIR / "GFS_THI_DAILY_1KM")
    out_dir.mkdir(parents=True, exist_ok=True)

    gfs_files = []
    try:
        # Step 1: Download GFS files
        gfs_files = download_gfs_ist(
            save_dir,
            target_date_ist=target_date_ist,
            max_days_back=args.max_days_back
        )

        if not gfs_files:
            gfs_files = sorted(glob.glob(str(save_dir / "gfs.*.india.TMP_DPT.*.grib2")))
            if not gfs_files:
                raise FileNotFoundError(f"No GRIB2 files found in {save_dir}")

        # Step 2: Compute Daily Mean THI
        thi_clip, target_day = compute_gfs_daily_thi(gfs_files, shapefile_path)

        # Step 3: Export GeoTIFF, COG and upload to Cloud
        export_and_upload(thi_clip, target_day, out_dir, storage, keep_temp=args.keep_temp)

        log.info("GFS Livestock THI pipeline completed successfully!")
        return 0

    except Exception as e:
        log.error(f"GFS THI Pipeline failed: {e}", exc_info=True)
        return 1

    finally:
        if not args.keep_temp and gfs_files:
            cleanup_directory(save_dir, out_dir, gfs_files)


if __name__ == "__main__":
    sys.exit(main())
