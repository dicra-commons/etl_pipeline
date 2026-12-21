"""
era5_thi_pipeline.py - ERA5-Land Daily Livestock THI Pipeline

Downloads 2m temperature and 2m dewpoint temperature from CDS ERA5-Land,
calculates hourly Relative Humidity and Livestock Temperature-Humidity Index (THI),
shifts to Indian Standard Time (IST, UTC+5:30), calculates daily mean THI,
resamples to ~1km spatial resolution (0.009°), clips to the India boundary,
optimizes as Cloud-Optimized GeoTIFF (COG), and syncs with Cloud Zarr and Blob/S3 storage.

All credentials and configurations are loaded from .env.
"""

import argparse
import glob
import logging
import math
import os
import shutil
import sys
import tempfile
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Optional, Tuple

import cdsapi
import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.enums import Resampling
from rasterio.warp import calculate_default_transform, reproject
import rioxarray
from tqdm import tqdm
import xarray as xr
from dotenv import load_dotenv

# 1. ENVIRONMENT & LOGGING SETUP
SCRIPT_DIR = Path(__file__).resolve().parent
ENV_FILE = SCRIPT_DIR / ".env"

if ENV_FILE.exists():
    load_dotenv(dotenv_path=ENV_FILE)
else:
    load_dotenv()

# Setup CDS API credentials from environment
cds_url = os.getenv("CDS_API_URL") or os.getenv("CDSAPI_URL")
if cds_url:
    os.environ["CDSAPI_URL"] = cds_url

cds_key = os.getenv("CDS_API_KEY") or os.getenv("CDSAPI_KEY")
if cds_key:
    os.environ["CDSAPI_KEY"] = cds_key

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("era5-thi-pipeline")


# 2. PATH & SHAPEFILE RESOLUTION
# Default matches WARP_THREADS on the thi task definition (4 vCPU). Not
# os.cpu_count(): inside Fargate that reports the host's cores, not the
# task's, so it oversubscribed by a wide margin.
# GDAL's warp is threadable but defaults to one core. Upsampling the model grid
# to ~1 km is the most expensive raster step here, so give it the whole container.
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
                # Web Mercator resolution formula: circumference / (tile_size * 2^zoom)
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
        # This job exists to replace a date the store already holds: the forecast
        # of six days ago gives way to the reanalysis. Without overwrite the
        # writer leaves that date alone and the store keeps the forecast.
        _append_to_single_zarr_target(da, date, storage, target, var_name=var_name, overwrite=True)


# 5. DATA INGESTION & CALCULATION
def download_era5_land(target_dates: List[str], zip_file_path: Path, extract_dir: Path):
    """
    Downloads hourly 2m temperature and dewpoint temperature for India from CDS ERA5-Land.
    """
    log.info(f"Downloading ERA5-Land data for dates: {target_dates}")
    client = cdsapi.Client()

    client.retrieve(
        "reanalysis-era5-land",
        {
            "variable": [
                "2m_temperature",
                "2m_dewpoint_temperature"
            ],
            "date": target_dates,
            "time": [f"{h:02d}:00" for h in range(24)],
            "data_format": "grib",
            "download_format": "zip",
            "area": [38, 68, 6, 98]  # N, W, S, E (India region)
        }
    ).download(str(zip_file_path))
    log.info("ERA5-Land ZIP downloaded successfully")

    with zipfile.ZipFile(zip_file_path, "r") as z:
        z.extractall(extract_dir)
    log.info("ZIP extracted successfully")


def compute_era5_daily_thi(grib_files: List[str], target_date: datetime, shapefile_path: Path) -> xr.DataArray:
    """
    Computes daily mean THI aligned with IST (UTC+5:30), resamples to 1km, and clips to India boundary.
    """
    log.info(f"Loading {len(grib_files)} GRIB files for THI calculation...")
    ds = xr.open_mfdataset(
        grib_files,
        engine="cfgrib",
        decode_timedelta=False,
        combine="by_coords",
        backend_kwargs={"filter_by_keys": {"typeOfLevel": "surface"}}
    )

    # Convert Kelvin to Celsius
    t_celsius = ds["t2m"] - 273.15
    td_celsius = ds["d2m"] - 273.15

    # Relative Humidity (%)
    rh = 100 * sat_vapor_pressure(td_celsius) / sat_vapor_pressure(t_celsius)
    rh = rh.clip(0, 100)

    # Hourly THI (IMD Formulation)
    thi_hourly = (0.8 * t_celsius) + ((rh / 100) * (t_celsius - 14.4)) + 46.4
    thi_hourly.name = "THI_hourly"

    # Reshape if 'step' dimension is present
    if "step" in thi_hourly.dims:
        v_times = thi_hourly.valid_time.values.flatten()
        lats = thi_hourly.latitude
        lons = thi_hourly.longitude
        new_data = thi_hourly.data.reshape(-1, lats.size, lons.size)

        thi_hourly = xr.DataArray(
            new_data,
            coords={"time": v_times, "latitude": lats, "longitude": lons},
            dims=["time", "latitude", "longitude"],
            name="THI_hourly"
        )

    # Shift time from UTC to IST (UTC + 5:30)
    thi_hourly.coords["time"] = thi_hourly.coords["time"] + pd.Timedelta(hours=5, minutes=30)

    # Resample to Daily Mean
    thi_daily = thi_hourly.resample(time="1D").mean()

    # Filter to requested target date
    target_date_str = target_date.strftime("%Y-%m-%d")
    available_dates = [pd.to_datetime(t).strftime("%Y-%m-%d") for t in thi_daily.time.values]
    if target_date_str in available_dates:
        thi_daily = thi_daily.sel(time=[target_date_str])
    else:
        log.warning(f"Target date {target_date_str} not in calculated days: {available_dates}. Using all available days.")

    # Drop non-spatial/temporal singleton dimensions
    for dim in list(thi_daily.dims):
        if dim not in ["time", "latitude", "longitude"]:
            thi_daily = thi_daily.isel({dim: 0}, drop=True)

    thi_daily = thi_daily.rio.write_crs("EPSG:4326")

    # Resample to ~1 km grid in EPSG:4326 (0.009°)
    log.info("Resampling THI daily mean to 0.009° (~1 km)...")
    thi_1km = thi_daily.rio.reproject(
        "EPSG:4326",
        resolution=0.009,
        resampling=Resampling.bilinear,
        num_threads=WARP_THREADS,
    )

    # Clip to India boundary
    log.info(f"Clipping to India boundary using {shapefile_path.name}...")
    india_gdf = gpd.read_file(shapefile_path).to_crs("EPSG:4326")
    thi_clip = thi_1km.rio.clip(
        india_gdf.geometry,
        india_gdf.crs,
        drop=True
    )
    return thi_clip


# 6. EXPORT, UPLOAD & CLEANUP
def export_and_upload(thi_clip: xr.DataArray, out_dir: Path, storage: CloudStorageHandler, keep_temp: bool = False):
    """
    Exports local GeoTIFFs, creates COGs, appends to cloud Zarr, and uploads to cloud storage.
    """
    cog_dir = out_dir / "cog"
    cog_dir.mkdir(parents=True, exist_ok=True)

    for t in thi_clip.time.values:
        date_str = pd.to_datetime(str(t)).strftime("%d%m%Y")
        blob_subpath = f"{storage.raster_prefix}/thi_{date_str}.tif"

        out_tif = out_dir / f"thi_{date_str}.tif"
        cog_tif = cog_dir / f"thi_{date_str}.tif"

        log.info(f"Exporting local GeoTIFF: {out_tif.name}...")
        thi_clip.sel(time=t).rio.to_raster(out_tif)

        log.info(f"Converting {out_tif.name} to COG (Zoom Level 8)...")
        cog_success = cog_convert(str(out_tif), str(cog_tif), zoom_level=8)
        if not cog_success:
            log.error(f"COG conversion failed for {out_tif.name}")
            continue

        try:
            # 1. Update/Append Zarr Store
            log.info(f"Appending {date_str} to Cloud Zarr...")
            safe_append_to_cloud_zarr(thi_clip.sel(time=t), t, storage, var_name="thi")

            # 2. Upload COG GeoTIFF
            storage.upload_file(cog_tif, blob_subpath)

            # Cleanup individual local TIFFs if keep_temp is False
            if not keep_temp:
                if out_tif.exists():
                    out_tif.unlink()
                if cog_tif.exists():
                    cog_tif.unlink()

            log.info(f"Processing complete for date: {date_str}")
        except Exception as e:
            log.error(f"Cloud upload step failed for {date_str}: {e}", exc_info=True)


def cleanup_directory(base_dir: Path, zip_file: Path):
    """
    Cleans up downloaded GRIB files, index files, and empty directories.
    """
    log.info("Cleaning up temporary files and directories...")
    try:
        if zip_file.exists():
            zip_file.unlink()
            log.info(f"Removed ZIP archive: {zip_file.name}")

        for f in glob.glob(str(base_dir / "*.grib")) + glob.glob(str(base_dir / "*.idx")):
            Path(f).unlink(missing_ok=True)

        for folder in [base_dir / "THI_1KM_4326" / "cog", base_dir / "THI_1KM_4326", base_dir]:
            if folder.exists() and not any(folder.iterdir()):
                folder.rmdir()
                log.info(f"Removed empty directory: {folder.name}")

        log.info("Cleanup finished")
    except Exception as e:
        log.warning(f"Cleanup encountered a non-fatal issue: {e}")


# 7. CLI ARGUMENT PARSER & MAIN ENTRYPOINT
def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ERA5-Land Daily Livestock THI Pipeline with Cloud Sync"
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target processing date in YYYY-MM-DD format. Default is (today - days_back)."
    )
    parser.add_argument(
        "--days-back",
        type=int,
        default=int(os.getenv("DAYS_BACK", 6)),
        help="Number of days back from today if --date is omitted (default: 6)."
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
        help="Working directory for temporary files (default: temp_era5_data in script directory)."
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

    # Determine processing dates
    if args.date:
        latest_date = datetime.strptime(args.date, "%Y-%m-%d")
    else:
        latest_date = datetime.now() - timedelta(days=args.days_back)

    day_before = latest_date - timedelta(days=1)
    target_dates = [
        day_before.strftime("%Y-%m-%d"),
        latest_date.strftime("%Y-%m-%d")
    ]
    log.info(f"Target processing dates (UTC range for IST alignment): {target_dates}")

    base_dir = Path(args.output_dir) if args.output_dir else (SCRIPT_DIR / "temp_era5_data")
    out_dir = base_dir / "THI_1KM_4326"
    base_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    zip_file = base_dir / f"ERA5_LAND_{latest_date.strftime('%Y%m%d')}.zip"

    try:
        # Step 1: Download ERA5-Land
        download_era5_land(target_dates, zip_file, base_dir)

        # Step 2: Compute Daily THI
        grib_files = sorted(glob.glob(str(base_dir / "*.grib")))
        if not grib_files:
            raise FileNotFoundError(f"No GRIB files found after extraction in {base_dir}")

        thi_clip = compute_era5_daily_thi(grib_files, latest_date, shapefile_path)

        # Step 3: Export GeoTIFF, COG and upload to Cloud
        export_and_upload(thi_clip, out_dir, storage, keep_temp=args.keep_temp)

        log.info("ERA5 Livestock THI pipeline completed successfully!")
        return 0

    except Exception as e:
        log.error(f"ERA5 THI Pipeline failed: {e}", exc_info=True)
        return 1

    finally:
        if not args.keep_temp:
            cleanup_directory(base_dir, zip_file)


if __name__ == "__main__":
    sys.exit(main())
