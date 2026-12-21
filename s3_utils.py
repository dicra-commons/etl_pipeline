"""
s3_utils.py - Shared S3 & Zarr Upload Utility for Dicra Automation Pipelines

Provides functions to:
1. Upload processed raster/vector files to AWS S3.
2. Append/update raster data in Cloud Zarr stores (AWS S3 and optional Azure Blob Storage).
3. Initialize Google Earth Engine via Service Account.
4. Support optional Azure Blob Storage fallback.

All credentials and configurations are loaded from .env.
"""

import os
import re
import gc
import math
import json
import logging
import time
from pathlib import Path
import numpy as np
import pandas as pd
import xarray as xr
import rioxarray
import rasterio
import rasterio.crs
from dotenv import load_dotenv

# Load .env from the same directory as this script
load_dotenv(Path(__file__).parent / ".env")

# Every HTTP client here defaults to a pool of 10 connections. With shards
# running several bands or products at once, urllib3 overflows that pool and
# logs "Connection pool is full, discarding connection" while tearing down and
# re-establishing TLS on each overflow.
# Reassigning requests.adapters.DEFAULT_POOLSIZE does NOT help: HTTPAdapter
# binds it as a default argument at definition time. Patch the constructor so
# sessions built later by earthengine-api and google-auth get a real pool.
# geedim is unaffected either way, it uses aiohttp with its own semaphore.
HTTP_POOL = int(os.getenv("HTTP_POOL_SIZE", "64"))

try:
    from requests.adapters import HTTPAdapter as _HTTPAdapter

    if not getattr(_HTTPAdapter, "_dicra_pooled", False):
        _orig_adapter_init = _HTTPAdapter.__init__

        def _pooled_init(self, *args, **kwargs):
            kwargs.setdefault("pool_connections", HTTP_POOL)
            kwargs.setdefault("pool_maxsize", HTTP_POOL)
            _orig_adapter_init(self, *args, **kwargs)

        _HTTPAdapter.__init__ = _pooled_init
        _HTTPAdapter._dicra_pooled = True
except Exception:  # pragma: no cover - requests is always in the image
    pass

log = logging.getLogger("dicra.s3_utils")

# S3 / CLOUD CONFIG

def get_s3_client():
    """Create and return a boto3 S3 client using .env credentials."""
    import boto3

    from botocore.config import Config

    client = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION", "ap-south-1"),
        # botocore also defaults to 10; era5 uploads 32-wide and appends zarr
        # 24-wide, so it overflowed too.
        config=Config(max_pool_connections=HTTP_POOL,
                      retries={"max_attempts": 5, "mode": "adaptive"}),
    )
    return client


def get_s3_bucket():
    """Return the configured S3 bucket name."""
    return os.getenv("S3_BUCKET_NAME", "dicratiler")


def get_s3_prefix():
    """Return the configured S3 key prefix."""
    return os.getenv("S3_PREFIX", "dicra-dev/parameters-v3")


def get_s3fs():
    """Create and return an s3fs.S3FileSystem instance using .env credentials."""
    import s3fs

    s3_kwargs = {}
    key = os.getenv("AWS_ACCESS_KEY_ID")
    secret = os.getenv("AWS_SECRET_ACCESS_KEY")
    region = os.getenv("AWS_REGION", "ap-south-1")

    if key and secret:
        s3_kwargs["key"] = key
        s3_kwargs["secret"] = secret
    if region:
        s3_kwargs["client_kwargs"] = {"region_name": region}

    return s3fs.S3FileSystem(**s3_kwargs)


def get_azure_fs():
    """Create and return an adlfs.AzureBlobFileSystem instance if configured."""
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        return None
    try:
        from adlfs import AzureBlobFileSystem
        return AzureBlobFileSystem(connection_string=conn_str)
    except Exception as e:
        log.warning(f"Could not initialize AzureBlobFileSystem: {e}")
        return None


def force_refresh():
    """Whether to overwrite objects that already exist.

    Uploads skip existing keys by default, which means a month written from
    incomplete source data can never be corrected by re-running - every file is
    already there. FORCE_REFRESH=1 turns the skip off so a backfill actually
    replaces what is in S3.
    """
    return os.getenv("FORCE_REFRESH", "").strip().lower() in ("1", "true", "yes")


def get_cloud_target():
    """Return the configured cloud upload target from .env CLOUD_TARGET.

    Returns one of: 's3', 'azure', or 'both'. Defaults to 's3': Azure is being
    decommissioned, and defaulting to 'both' meant a missing CLOUD_TARGET
    silently resumed writing to it.
    """
    target = os.getenv("CLOUD_TARGET", "s3").strip().lower()
    if target not in ("s3", "azure", "both"):
        log.warning(f"Unknown CLOUD_TARGET='{target}', defaulting to 's3'")
        return "s3"
    return target


# S3 FILE UPLOAD FUNCTIONS

def check_s3_exists(s3_key, client=None):
    """Check if an object already exists in S3."""
    if client is None:
        client = get_s3_client()
    bucket = get_s3_bucket()

    try:
        client.head_object(Bucket=bucket, Key=s3_key)
        return True
    except client.exceptions.ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise


def _stac_register(local_path, s3_key):
    """Add the file just written to S3 to the STAC catalog. Never fails the upload."""
    if os.getenv("STAC_REGISTER", "").strip().lower() != "true":
        return
    try:
        import register_asset
        register_asset.register_key(s3_key, str(local_path))
    except Exception as e:
        log.warning(f"STAC register skipped for {s3_key}: {e}")


def upload_file_to_s3(
    local_path,
    s3_key,
    content_type=None,
    skip_existing=True,
    client=None,
    max_retries=3,
):
    """
    Upload a single file to S3.
    """
    if client is None:
        client = get_s3_client()
    bucket = get_s3_bucket()
    local_path = Path(local_path)

    if not local_path.exists():
        log.error(f"File not found: {local_path}")
        return False

    if skip_existing and not force_refresh() and check_s3_exists(s3_key, client):
        log.info(f"S3 skip (exists): {s3_key}")
        return True

    extra_args = {}
    if content_type:
        extra_args["ContentType"] = content_type
    elif local_path.suffix.lower() in (".tif", ".tiff"):
        extra_args["ContentType"] = "image/tiff"
    elif local_path.suffix.lower() == ".geojson":
        extra_args["ContentType"] = "application/geo+json"
    elif local_path.suffix.lower() == ".pmtiles":
        extra_args["ContentType"] = "application/octet-stream"

    file_size = local_path.stat().st_size
    size_mb = file_size / (1024 * 1024)

    for attempt in range(1, max_retries + 1):
        try:
            start = time.time()
            client.upload_file(
                str(local_path),
                bucket,
                s3_key,
                ExtraArgs=extra_args,
            )
            elapsed = time.time() - start
            log.info(
                f"S3 uploaded: {s3_key} ({size_mb:.1f} MB in {elapsed:.1f}s)"
            )
            _stac_register(local_path, s3_key)
            return True
        except Exception as e:
            log.warning(
                f"S3 upload attempt {attempt}/{max_retries} failed for {s3_key}: {e}"
            )
            if attempt < max_retries:
                time.sleep(2 ** attempt)

    log.error(f"S3 upload FAILED after {max_retries} retries: {s3_key}")
    return False


def upload_directory_to_s3(
    local_dir,
    s3_prefix,
    skip_existing=True,
    extensions=None,
    client=None,
):
    """
    Upload all files in a local directory to S3.
    """
    if client is None:
        client = get_s3_client()

    local_dir = Path(local_dir)
    if not local_dir.exists():
        log.warning(f"Directory not found: {local_dir}")
        return 0, 0

    uploaded = 0
    skipped = 0

    for file_path in sorted(local_dir.rglob("*")):
        if not file_path.is_file():
            continue

        if extensions and file_path.suffix.lower() not in extensions:
            continue

        relative = file_path.relative_to(local_dir)
        s3_key = f"{s3_prefix}/{relative.as_posix()}"

        result = upload_file_to_s3(
            file_path,
            s3_key,
            skip_existing=skip_existing,
            client=client,
        )

        if result:
            if skip_existing and not force_refresh() and check_s3_exists(s3_key, client):
                skipped += 1
            else:
                uploaded += 1
        else:
            log.error(f"Failed to upload: {file_path}")

    log.info(
        f"Directory upload complete: {uploaded} uploaded, {skipped} skipped"
    )
    return uploaded, skipped


def build_s3_key(*parts):
    """
    Build a full S3 key from the configured prefix and additional path parts.

    Example:
        build_s3_key("raster", "file.tif")
        -> "dicra-dev/parameters-v3/raster/file.tif"
        build_s3_key("ndvi", "RASTER_4326", "file.tif")
        -> "dicra-dev/parameters-v3/ndvi/RASTER_4326/file.tif"
    """
    prefix = get_s3_prefix().rstrip("/")
    path = "/".join(str(p).replace("\\", "/").strip("/") for p in parts)
    return f"{prefix}/{path}"


# AZURE BLOB STORAGE (OPTIONAL FALLBACK)

def get_azure_blob_client():
    """Create and return an Azure BlobServiceClient (optional fallback)."""
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        log.warning("AZURE_STORAGE_CONNECTION_STRING not set. Azure upload disabled.")
        return None

    try:
        from azure.storage.blob import BlobServiceClient
        return BlobServiceClient.from_connection_string(conn_str)
    except ImportError:
        log.warning("azure-storage-blob not installed. Azure upload disabled.")
        return None
    except Exception as e:
        log.error(f"Failed to create Azure client: {e}")
        return None


def upload_file_to_azure(
    local_path,
    blob_name,
    container_name=None,
    content_type=None,
    skip_existing=True,
):
    """Upload a single file to Azure Blob Storage (optional fallback)."""
    blob_service = get_azure_blob_client()
    if blob_service is None:
        return False

    if container_name is None:
        container_name = os.getenv("AZURE_CONTAINER_NAME", "dicra-dev")

    local_path = Path(local_path)
    if not local_path.exists():
        log.error(f"File not found: {local_path}")
        return False

    try:
        from azure.storage.blob import ContentSettings

        blob_client = blob_service.get_blob_client(
            container=container_name,
            blob=blob_name,
        )

        if skip_existing and not force_refresh() and blob_client.exists():
            log.info(f"Azure skip (exists): {blob_name}")
            return True

        content_settings = None
        if content_type:
            content_settings = ContentSettings(content_type=content_type)
        elif local_path.suffix.lower() in (".tif", ".tiff"):
            content_settings = ContentSettings(content_type="image/tiff")

        with open(local_path, "rb") as data:
            blob_client.upload_blob(
                data,
                overwrite=True,
                content_settings=content_settings,
            )

        log.info(f"Azure uploaded: {blob_name}")
        return True

    except Exception as e:
        log.error(f"Azure upload failed for {blob_name}: {e}")
        return False


def upload_to_cloud(
    local_path,
    s3_key,
    azure_blob_name=None,
    content_type=None,
    skip_existing=True,
    use_azure=None,
):
    """Upload a file to S3 and/or Azure Blob Storage based on CLOUD_TARGET in .env.

    The `use_azure` parameter is deprecated and ignored. Cloud target is now
    determined exclusively by the CLOUD_TARGET environment variable.
    """
    cloud_target = get_cloud_target()

    s3_ok = True
    if cloud_target in ("s3", "both"):
        s3_ok = upload_file_to_s3(
            local_path, s3_key,
            content_type=content_type,
            skip_existing=skip_existing,
        )

    if cloud_target in ("azure", "both"):
        blob_name = azure_blob_name if azure_blob_name else s3_key
        upload_file_to_azure(
            local_path, blob_name,
            content_type=content_type,
            skip_existing=skip_existing,
        )

    return s3_ok


# ZARR APPEND & PROCESSING LOGIC

def clean_for_zarr(ds: xr.Dataset) -> xr.Dataset:
    """
    Remove encoding/attribute fields that cause conflicts
    during Zarr append operations.
    """
    for key in ["add_offset", "scale_factor", "_FillValue"]:
        ds.attrs.pop(key, None)

    for var in ds.variables:
        for key in ["add_offset", "scale_factor", "_FillValue"]:
            ds[var].attrs.pop(key, None)
            ds[var].encoding.pop(key, None)

    return ds


def normalize_raster_crs(da: xr.DataArray) -> xr.DataArray:
    """
    Ensure the DataArray has a valid, standard CRS recognized by PROJ/GDAL.
    Fixes malformed 'LOCAL_CS["WGS 84 / Pseudo-Mercator", ...]' engineering CRSs
    and infers EPSG:3857 vs EPSG:4326 when CRS is missing or unprojectable.
    """
    da_crs = getattr(da.rio, "crs", None) if hasattr(da, "rio") else None
    crs_str = str(da_crs or "").lower()

    if (
        "pseudo-mercator" in crs_str
        or "web mercator" in crs_str
        or "3857" in crs_str
        or "popular visualisations" in crs_str
    ):
        da = da.rio.write_crs("EPSG:3857", inplace=True)
        return da

    is_valid_crs = False
    if da_crs is not None:
        try:
            if da_crs.is_projected or da_crs.is_geographic:
                is_valid_crs = True
        except Exception:
            is_valid_crs = False

    if not is_valid_crs:
        if "x" in da.dims and (float(da["x"].min()) < -180 or float(da["x"].max()) > 180):
            da = da.rio.write_crs("EPSG:3857", inplace=True)
        else:
            da = da.rio.write_crs("EPSG:4326", inplace=True)

    return da


def _read_src_to_dataarray(src, target_dtype=np.float32) -> xr.DataArray:
    """Helper to convert an open rasterio source into an xr.DataArray."""
    if src.count == 1:
        data = src.read(1, out_dtype=target_dtype)
        dims = ["y", "x"]
    else:
        data = src.read(out_dtype=target_dtype)
        if data.shape[0] == 1:
            data = data[0]
            dims = ["y", "x"]
        else:
            dims = ["band", "y", "x"]

    transform = src.transform
    width = src.width
    height = src.height

    xs = transform.c + (np.arange(width) + 0.5) * transform.a
    ys = transform.f + (np.arange(height) + 0.5) * transform.e

    coords = {"y": ys, "x": xs}
    if len(dims) == 3:
        coords["band"] = np.arange(1, data.shape[0] + 1)

    da = xr.DataArray(data, dims=dims, coords=coords)
    da = da.rio.write_crs(src.crs)
    da = da.rio.write_transform(transform)
    if src.nodata is not None:
        da = da.rio.write_nodata(src.nodata)
    return normalize_raster_crs(da)


def read_tiff_as_dataarray(
    tif_path: str,
    fs=None,
    target_dtype=np.float32,
) -> xr.DataArray:
    """
    Read a GeoTIFF directly into target_dtype (default float32) using rasterio with
    a bounded GDAL block cache to prevent out-of-memory errors on large rasters.
    """
    with rasterio.Env(GDAL_CACHEMAX=64):
        is_s3 = (
            fs is not None
            and isinstance(tif_path, str)
            and (tif_path.startswith("s3://") or not os.path.exists(tif_path))
        )
        if is_s3:
            s3_clean = tif_path.replace("s3://", "").lstrip("/")
            with fs.open(s3_clean, "rb") as f:
                with rasterio.open(f) as src:
                    return _read_src_to_dataarray(src, target_dtype=target_dtype)
        else:
            with rasterio.open(tif_path) as src:
                return _read_src_to_dataarray(src, target_dtype=target_dtype)


def get_dataset_crs(ds):
    """Extract rasterio CRS from xarray Dataset/DataArray or spatial_ref attrs."""
    if hasattr(ds, "rio") and ds.rio.crs is not None:
        return ds.rio.crs
    if "spatial_ref" in ds:
        try:
            crs_val = ds.spatial_ref.attrs.get("crs_wkt") or ds.spatial_ref.attrs.get("spatial_ref")
            if crs_val:
                return rasterio.crs.CRS.from_user_input(crs_val)
        except Exception:
            pass
    return None


def align_spatial_grid(da: xr.DataArray, ds_existing: xr.Dataset, parameter: str = None) -> xr.DataArray:
    """
    Align a new DataArray's spatial grid (x, y) to match an existing Dataset's grid.
    This prevents dimension mismatch errors when appending or updating a Zarr store.
    """
    if ds_existing is None or "x" not in ds_existing.coords or "y" not in ds_existing.coords:
        return da

    if "band" in da.dims and da.sizes["band"] == 1:
        da = da.squeeze("band", drop=True)

    target_dtype = None
    if parameter and parameter in ds_existing:
        target_dtype = ds_existing[parameter].dtype
    elif da.dtype == np.float64:
        target_dtype = np.float32

    if target_dtype is not None and da.dtype != target_dtype:
        da = da.astype(target_dtype)

    target_y_size = ds_existing.sizes.get("y")
    target_x_size = ds_existing.sizes.get("x")

    x_matches = ("x" in da.dims) and (da.sizes.get("x") == target_x_size) and da.x.equals(ds_existing["x"])
    y_matches = ("y" in da.dims) and (da.sizes.get("y") == target_y_size) and da.y.equals(ds_existing["y"])

    if x_matches and y_matches:
        return da

    if ("x" in da.dims and "y" in da.dims and
        da.sizes.get("x") == target_x_size and
        da.sizes.get("y") == target_y_size):
        try:
            if np.allclose(da.x.values, ds_existing["x"].values, atol=1e-3) and np.allclose(da.y.values, ds_existing["y"].values, atol=1e-3):
                return da.assign_coords(x=ds_existing["x"], y=ds_existing["y"])
        except Exception:
            pass

    log.info(
        f"  Notice: Spatial grid mismatch detected. "
        f"Incoming shape: ({da.sizes.get('y')}, {da.sizes.get('x')}), "
        f"Existing shape: ({target_y_size}, {target_x_size}). "
        f"Aligning incoming raster to match existing Zarr spatial grid..."
    )

    da = normalize_raster_crs(da)

    existing_crs = get_dataset_crs(ds_existing) or rasterio.crs.CRS.from_epsg(4326)
    da_crs = getattr(da.rio, "crs", None) if hasattr(da, "rio") else None

    same_crs = False
    if existing_crs is not None and da_crs is not None:
        try:
            same_crs = (existing_crs == da_crs or existing_crs.to_epsg() == da_crs.to_epsg())
        except Exception:
            same_crs = (existing_crs == da_crs)
    elif (-180 <= float(ds_existing["x"].min()) <= 180) and (-180 <= float(da["x"].min()) <= 180):
        same_crs = True

    # 1. If same CRS, sequential 1D nearest-neighbor reindex is ultra-fast and uses negligible memory
    if same_crs:
        try:
            da_aligned = da.reindex(y=ds_existing["y"], method="nearest").reindex(x=ds_existing["x"], method="nearest")
            if "band" in da_aligned.dims and da_aligned.sizes["band"] == 1:
                da_aligned = da_aligned.squeeze("band", drop=True)
            if da_aligned.sizes.get("y") == target_y_size and da_aligned.sizes.get("x") == target_x_size:
                return da_aligned.assign_coords(x=ds_existing["x"], y=ds_existing["y"])
        except Exception as e:
            log.warning(f"  Warning: Sequential reindex failed ({e}), trying reproject_match...")

    # 2. If not same CRS or reindex failed, reproject to target CRS matching existing Zarr grid
    log.info(f"  Notice: Raster CRS ({da_crs}) is not existing Zarr CRS ({existing_crs}). Converting to match Zarr grid...")
    target_coords = xr.Dataset(
        coords={
            "x": ("x", np.asarray(ds_existing["x"].values)),
            "y": ("y", np.asarray(ds_existing["y"].values)),
        }
    )
    target_coords = target_coords.rio.write_crs(existing_crs)

    gc.collect()

    try:
        with rasterio.Env(GDAL_CACHEMAX=64):
            da_aligned = da.rio.reproject_match(
                target_coords,
                resampling=rasterio.enums.Resampling.bilinear,
            )
            if "band" in da_aligned.dims and da_aligned.sizes["band"] == 1:
                da_aligned = da_aligned.squeeze("band", drop=True)
            if da_aligned.sizes.get("y") == target_y_size and da_aligned.sizes.get("x") == target_x_size:
                return da_aligned.assign_coords(x=ds_existing["x"], y=ds_existing["y"])
    except Exception as e:
        log.warning(f"  Warning: rioxarray reproject_match failed ({e}), trying alternative...")

    # 3. Fallback: Interpolation ONLY IF both datasets share the same CRS/units
    if same_crs:
        try:
            da_aligned = da.interp(x=ds_existing["x"], y=ds_existing["y"], method="nearest")
            if "band" in da_aligned.dims and da_aligned.sizes["band"] == 1:
                da_aligned = da_aligned.squeeze("band", drop=True)
            if da_aligned.sizes.get("y") == target_y_size and da_aligned.sizes.get("x") == target_x_size:
                return da_aligned.assign_coords(x=ds_existing["x"], y=ds_existing["y"])
        except Exception as e:
            log.warning(f"  Warning: Interpolation failed ({e})...")

    raise ValueError(
        f"Failed to align raster spatial dimensions. Expected shape: ({target_y_size}, {target_x_size}), "
        f"but got: ({da.sizes.get('y')}, {da.sizes.get('x')})"
    )


def sanitize_zarr_store(fs, zarr_blob_path: str, parameter: str):
    """
    Inspect and repair any inconsistencies in a Zarr store:
    1. Ensure time array length matches parameter data variable length.
    2. Clean up any orphan/corrupted data chunk files (keys beyond valid time/spatial chunk grid)
       and test decoding on boundary chunks to avoid unnecessary network calls.
    3. Re-consolidate store metadata.
    """
    try:
        import zarr
        mapper = fs.get_mapper(zarr_blob_path)
        z = zarr.open(mapper, mode="r+")

        # Auto-heal spatial_ref dtype / chunk byte size mismatch if present
        if "spatial_ref" in z:
            sref = z["spatial_ref"]
            if sref.shape == ():
                try:
                    _ = sref[()]
                except Exception:
                    sref_c = f"{zarr_blob_path.rstrip('/')}/spatial_ref/0"
                    sref_za = f"{zarr_blob_path.rstrip('/')}/spatial_ref/.zarray"
                    if fs.exists(sref_c) and fs.exists(sref_za):
                        c_size = fs.info(sref_c).get("size", 0)
                        if c_size in (4, 8):
                            target_dt = "<i8" if c_size == 8 else "<i4"
                            with fs.open(sref_za, "r") as f:
                                meta = json.load(f)
                            if meta.get("dtype") != target_dt:
                                meta["dtype"] = target_dt
                                with fs.open(sref_za, "w") as f:
                                    json.dump(meta, f, indent=4)
                                log.info(f"  Notice: Auto-healed spatial_ref dtype to {target_dt} in {zarr_blob_path}")
                                z = zarr.open(mapper, mode="r+")

        if parameter not in z:
            return

        arr = z[parameter]
        var_time_len = arr.shape[0]

        # 1. Sync time dimension with data variable dimension
        if "time" in z:
            time_arr = z["time"]
            time_len = time_arr.shape[0]

            existing_time_chunks = set()
            for k in list(time_arr.chunk_store.keys()):
                if k.startswith("time/"):
                    cname = k.split("/")[-1]
                    if cname.isdigit():
                        existing_time_chunks.add(int(cname))

            max_contiguous_time = 0
            while max_contiguous_time in existing_time_chunks:
                max_contiguous_time += 1

            # The files count chunks, not time steps. A coordinate stored 21 steps
            # to a chunk has one file, and reading that as "one valid step" would
            # cut the store, data included, down to its first date.
            steps_per_chunk = time_arr.chunks[0]
            valid_time_len = (
                min(time_len, max_contiguous_time * steps_per_chunk) if existing_time_chunks else time_len
            )
            common_len = min(valid_time_len, var_time_len)

            if max(time_len, var_time_len) - common_len > 1:
                # An append that died half way leaves one step too many, and that
                # is all this clean-up is for. A larger gap is damage of another
                # kind (a lost coordinate file in the middle of the store), and
                # cutting back to it would delete every later date for good: the
                # bucket keeps no old versions. Leave the store as it is.
                log.error(
                    f"  Zarr store {zarr_blob_path} has {time_len} time steps and {var_time_len} "
                    f"{parameter} slices, but only the first {common_len} are consistent. Not truncating."
                )
                return

            if var_time_len > common_len:
                log.info(
                    f"  Notice: Truncating uncommitted {parameter} slices ({var_time_len} -> {common_len}) "
                    f"to match valid time coordinate in {zarr_blob_path}..."
                )
                arr.resize((common_len, *arr.shape[1:]))
                var_time_len = common_len

            if time_len > common_len:
                log.info(
                    f"  Notice: Resizing time array ({time_len} -> {common_len}) "
                    f"to match {parameter} dimension in {zarr_blob_path}..."
                )
                time_arr.resize((common_len,))
                time_len = common_len

            orphan_time_chunks = [
                f"{zarr_blob_path.rstrip('/')}/time/{idx}"
                for idx in existing_time_chunks
                if idx * steps_per_chunk >= common_len
            ]
            if orphan_time_chunks:
                try:
                    fs.rm(orphan_time_chunks)
                except Exception:
                    pass

        # 2. Compute expected chunk grid dimensions
        chunk_shape = arr.chunks
        time_chunks = math.ceil(arr.shape[0] / chunk_shape[0]) if len(chunk_shape) >= 1 else 1
        y_chunks = math.ceil(arr.shape[1] / chunk_shape[1]) if len(chunk_shape) >= 2 else 1
        x_chunks = math.ceil(arr.shape[2] / chunk_shape[2]) if len(chunk_shape) >= 3 else 1

        corrupted = []
        for k in list(arr.chunk_store.keys()):
            if k.startswith(parameter + "/"):
                filename = k.split("/")[-1]
                if not (filename and filename[0].isdigit()):
                    continue

                parts = filename.split(".")
                if len(parts) >= 1 and parts[0].isdigit():
                    t_idx = int(parts[0])
                    if t_idx >= time_chunks:
                        corrupted.append(k)
                        continue

                    if len(parts) >= 2 and parts[1].isdigit() and int(parts[1]) >= y_chunks:
                        corrupted.append(k)
                        continue
                    if len(parts) >= 3 and parts[2].isdigit() and int(parts[2]) >= x_chunks:
                        corrupted.append(k)
                        continue

                    if t_idx >= max(0, time_chunks - 1):
                        try:
                            cdata = arr.chunk_store[k]
                            arr._decode_chunk(cdata)
                        except Exception:
                            corrupted.append(k)

        if corrupted:
            log.info(f"  Notice: Sanitizing {len(corrupted)} corrupted/orphan data chunks in {zarr_blob_path}...")
            full_paths = [f"{zarr_blob_path.rstrip('/')}/{k}" for k in corrupted]
            batch_size = 500
            for i in range(0, len(full_paths), batch_size):
                batch = full_paths[i:i + batch_size]
                try:
                    fs.rm(batch)
                except Exception:
                    for k in corrupted[i:i + batch_size]:
                        try:
                            del arr.chunk_store[k]
                        except Exception:
                            pass

        zarr.consolidate_metadata(mapper)
    except Exception as e:
        log.debug(f"  Notice: Store sanitization notice for {zarr_blob_path}: {e}")


def _write_or_append_zarr_single_fs(
    fs,
    zarr_store_path: str,
    da: xr.DataArray,
    parameter: str,
    date: pd.Timestamp,
    is_s3: bool = True,
    overwrite: bool = False,
):
    """Internal helper to write or append a raster DataArray to a Zarr store on a specific filesystem."""
    mapper = fs.get_mapper(zarr_store_path)
    store_desc = f"s3://{zarr_store_path}" if is_s3 else f"azure://{zarr_store_path}"

    # FORCE_REFRESH=1 is how a published period is corrected. It rewrites the
    # files, so it has to rewrite the slice too, or the store keeps the values
    # that were being replaced.
    overwrite = overwrite or force_refresh()

    ds_existing = None
    existing_index = None

    if fs.exists(zarr_store_path):
        sanitize_zarr_store(fs, zarr_store_path, parameter)

        try:
            ds_existing = xr.open_zarr(mapper, consolidated=True, decode_times=True)
        except Exception:
            try:
                ds_existing = xr.open_zarr(mapper, consolidated=False, decode_times=True)
            except Exception:
                try:
                    ds_existing = xr.open_zarr(mapper, consolidated=True, decode_times=False)
                except Exception:
                    try:
                        ds_existing = xr.open_zarr(mapper, consolidated=False, decode_times=False)
                    except Exception as e4:
                        log.info(f"  Notice: Read attempt for Zarr '{zarr_store_path}' failed ({e4}). Attempting force re-sanitization...")
                        try:
                            sanitize_zarr_store(fs, zarr_store_path, parameter)
                            ds_existing = xr.open_zarr(mapper, consolidated=False, decode_times=True)
                        except Exception:
                            try:
                                ds_existing = xr.open_zarr(mapper, consolidated=False, decode_times=False)
                            except Exception as e5:
                                log.warning(f"Could not read existing Zarr '{zarr_store_path}': {e5}")

    if ds_existing is not None and "time" in ds_existing:
        try:
            existing_dates = pd.to_datetime(ds_existing["time"].values).normalize()
            target_date_norm = pd.to_datetime(date).normalize()
            param_time_len = (
                ds_existing[parameter].sizes.get("time", len(existing_dates))
                if parameter in ds_existing
                else len(existing_dates)
            )
            max_valid_len = min(len(existing_dates), param_time_len)

            for idx in range(max_valid_len):
                if existing_dates[idx] == target_date_norm:
                    existing_index = idx
                    break
        except Exception:
            units_str = (
                ds_existing["time"].encoding.get("units")
                or ds_existing["time"].attrs.get("units")
                or ""
            )
            if not units_str and fs.exists(zarr_store_path):
                try:
                    import zarr
                    zg_temp = zarr.open_group(mapper, mode="r")
                    if "time" in zg_temp:
                        units_str = zg_temp["time"].attrs.get("units", "")
                except Exception:
                    pass

            m_ref = re.search(r"days since (\d{4}-\d{2}-\d{2})", units_str)
            ref_dt = pd.to_datetime(m_ref.group(1)) if m_ref else pd.to_datetime("2015-01-01")
            target_day = (date - ref_dt).days
            t_vals = list(ds_existing["time"].values)
            param_time_len = (
                ds_existing[parameter].sizes.get("time", len(t_vals))
                if parameter in ds_existing
                else len(t_vals)
            )
            max_valid_len = min(len(t_vals), param_time_len)

            for idx in range(max_valid_len):
                val = t_vals[idx]
                if val == target_day:
                    existing_index = idx
                    break

    if existing_index is not None:
        if not overwrite:
            log.info(
                f"  Notice: Date {date.date()} already exists in Zarr store '{store_desc}' "
                f"(at index {existing_index}). Skipping..."
            )
            if ds_existing is not None:
                del ds_existing
            gc.collect()
            return
        else:
            log.info(
                f"  Notice: Date {date.date()} already exists in Zarr store '{store_desc}' "
                f"(at index {existing_index}). Overwrite flag set: updating existing slice..."
            )

    if "band" in da.dims and da.sizes["band"] == 1:
        da = da.squeeze("band", drop=True)

    # Align spatial grid with existing Zarr dataset, or ensure EPSG:4326 if new
    if ds_existing is not None:
        da = align_spatial_grid(da, ds_existing, parameter=parameter)
    else:
        da = normalize_raster_crs(da)
        da_crs = getattr(da.rio, "crs", None) if hasattr(da, "rio") else None
        is_4326 = False
        try:
            if da_crs is not None and da_crs.to_epsg() == 4326:
                is_4326 = True
        except Exception:
            pass
        if not is_4326:
            log.info(f"  Notice: Raster CRS ({da_crs}) is not EPSG:4326. Converting to EPSG:4326 before creating Zarr...")
            with rasterio.Env(GDAL_CACHEMAX=64):
                da = da.rio.reproject("EPSG:4326", resampling=rasterio.enums.Resampling.bilinear)

    if "band" in da.dims and da.sizes["band"] == 1:
        da = da.squeeze("band", drop=True)

    da = da.expand_dims(time=[date])
    ds_new = da.to_dataset(name=parameter)

    layer_display_name = parameter.upper()
    ds_new.attrs["Layer_Name"] = layer_display_name
    if parameter in ds_new:
        ds_new[parameter].attrs["Layer_Name"] = layer_display_name

    if ds_existing is not None and parameter in ds_existing:
        expected_dtype = ds_existing[parameter].dtype
        if ds_new[parameter].dtype != expected_dtype:
            ds_new[parameter] = ds_new[parameter].astype(expected_dtype)

    if ds_existing is not None and parameter in ds_existing:
        target_dims = list(ds_existing[parameter].dims)
        if "band" in target_dims and "band" not in ds_new.dims:
            band_val = ds_existing.coords["band"].values if "band" in ds_existing.coords else [1]
            ds_new = ds_new.expand_dims(band=band_val)
        elif "band" not in target_dims and "band" in ds_new.dims:
            ds_new = ds_new.squeeze("band", drop=True)

        if set(ds_new[parameter].dims) == set(target_dims):
            ds_new = ds_new.transpose(*target_dims)

    if "time" in ds_new:
        existing_units = None
        existing_calendar = None

        if ds_existing is not None and "time" in ds_existing:
            existing_units = (
                ds_existing["time"].encoding.get("units")
                or ds_existing["time"].attrs.get("units")
            )
            existing_calendar = (
                ds_existing["time"].encoding.get("calendar")
                or ds_existing["time"].attrs.get("calendar")
            )

        if not existing_units and fs.exists(zarr_store_path):
            try:
                import zarr
                zg_temp = zarr.open_group(mapper, mode="r")
                if "time" in zg_temp:
                    existing_units = zg_temp["time"].attrs.get("units")
                    existing_calendar = zg_temp["time"].attrs.get("calendar")
            except Exception:
                pass

        if existing_units:
            ds_new["time"].encoding["units"] = existing_units
            ds_new["time"].encoding["calendar"] = existing_calendar or "proleptic_gregorian"
        else:
            ds_new["time"].encoding["units"] = "days since 2015-01-01 00:00:00"
            ds_new["time"].encoding["calendar"] = "proleptic_gregorian"
        ds_new["time"].encoding["dtype"] = "int64"

    is_empty_or_new = (
        not fs.exists(zarr_store_path)
        or ds_existing is None
        or len(ds_existing.data_vars) == 0
        or parameter not in ds_existing
    )

    if is_empty_or_new:
        log.info(f"Creating new Zarr store: {store_desc}")
        ds_new = clean_for_zarr(ds_new)
        ds_new.to_zarr(mapper, mode="w", consolidated=True)
    elif existing_index is not None:
        log.info(f"Updating date {date.date()} (index {existing_index}) in Zarr store: {store_desc}")
        ds_new = clean_for_zarr(ds_new)
        ds_update = ds_new.drop_vars([v for v in ds_new.coords if "time" not in ds_new[v].dims])
        try:
            ds_update.to_zarr(
                mapper,
                mode="r+",
                region={"time": slice(existing_index, existing_index + 1)},
                consolidated=True,
            )
        except Exception as update_err:
            log.warning(f"Consolidated region update failed ({update_err}), trying unconsolidated...")
            ds_update.to_zarr(
                mapper,
                mode="r+",
                region={"time": slice(existing_index, existing_index + 1)},
                consolidated=False,
            )
            try:
                import zarr
                zarr.consolidate_metadata(mapper)
            except Exception:
                pass
    else:
        log.info(f"Appending date {date.date()} to Zarr store: {store_desc}")
        ds_new = clean_for_zarr(ds_new)
        try:
            ds_new.to_zarr(
                mapper,
                mode="a",
                append_dim="time",
                consolidated=True,
            )
        except Exception as append_err:
            log.warning(f"Consolidated append failed ({append_err}), trying unconsolidated...")
            try:
                ds_new.to_zarr(
                    mapper,
                    mode="a",
                    append_dim="time",
                    consolidated=False,
                )
                try:
                    import zarr
                    zarr.consolidate_metadata(mapper)
                except Exception:
                    pass
            except Exception:
                try:
                    sanitize_zarr_store(fs, zarr_store_path, parameter)
                except Exception:
                    pass
                raise

    del ds_new
    if ds_existing is not None:
        del ds_existing
    gc.collect()


def append_raster_to_zarr(
    tif_path_or_da,
    state_name: str,
    parameter: str,
    date,
    output_subfolder: str = "zarr",
    use_azure: bool = None,
    overwrite: bool = False,
):
    """
    Append a single raster (from file path or xr.DataArray) to Cloud Zarr stores.
    Cloud targets are determined by the CLOUD_TARGET environment variable.

    Parameters
    tif_path_or_da : str, Path, or xr.DataArray
        Input GeoTIFF file path or in-memory xarray DataArray.
    state_name : str
        State name (e.g. 'andhrapradesh').
    parameter : str
        Parameter name (e.g. 'avgtemperature', 'lst', 'no2', 'soilm').
    date : str, datetime, or pd.Timestamp
        Timestamp for the raster slice.
    output_subfolder : str, optional
        Subfolder inside S3_PREFIX for zarr stores (default: 'zarr').
    use_azure : bool, optional
        Deprecated. Ignored. Cloud target is read from CLOUD_TARGET in .env.
    overwrite : bool, optional
        If True, overwrite existing date slice in the Zarr store; if False (default), skip existing dates.

    Returns
    bool
        True if append/update/skip succeeded, False otherwise.
    """
    cloud_target = get_cloud_target()
    date = pd.to_datetime(date)
    zarr_name = f"{state_name}_{parameter}.zarr"

    # 1. Load DataArray
    da = None
    if isinstance(tif_path_or_da, (str, Path)):
        tif_path = str(tif_path_or_da)
        if not os.path.exists(tif_path):
            log.error(f"Cannot append to Zarr, file not found: {tif_path}")
            return False
        try:
            da = read_tiff_as_dataarray(tif_path, target_dtype=np.float32)
        except Exception as e:
            log.error(f"Failed to read raster for Zarr append ({tif_path}): {e}")
            return False
    elif isinstance(tif_path_or_da, xr.DataArray):
        da = tif_path_or_da.copy()
    else:
        log.error(f"Unsupported data type for Zarr append: {type(tif_path_or_da)}")
        return False

    # Normalize coordinate names
    if "longitude" in da.dims:
        da = da.rename({"longitude": "x"})
    elif "lon" in da.dims:
        da = da.rename({"lon": "x"})
    if "latitude" in da.dims:
        da = da.rename({"latitude": "y"})
    elif "lat" in da.dims:
        da = da.rename({"lat": "y"})

    if "longitude" in da.coords and "x" not in da.dims:
        da = da.swap_dims({"longitude": "x"})
    if "latitude" in da.coords and "y" not in da.dims:
        da = da.swap_dims({"latitude": "y"})

    if "band" in da.dims and da.sizes["band"] == 1:
        da = da.squeeze("band", drop=True)

    da = normalize_raster_crs(da)

    # 2. Append to AWS S3 Zarr Store
    s3_success = False
    if cloud_target in ("s3", "both"):
        try:
            fs_s3 = get_s3fs()
            bucket = get_s3_bucket()
            prefix = get_s3_prefix().strip("/")
            subfolder = output_subfolder.strip("/")

            zarr_s3_path = f"{bucket}/{prefix}/{subfolder}/{zarr_name}"
            _write_or_append_zarr_single_fs(
                fs_s3, zarr_s3_path, da, parameter, date, is_s3=True, overwrite=overwrite
            )
            s3_success = True
        except Exception as e:
            log.error(f"S3 Zarr append failed for {zarr_name} (date {date.date()}): {e}", exc_info=True)

    # 3. Append to Azure Blob Storage Zarr Store
    if cloud_target in ("azure", "both"):
        try:
            fs_azure = get_azure_fs()
            if fs_azure is not None:
                container = os.getenv("AZURE_CONTAINER_NAME", "dicra-dev")
                azure_prefix = os.getenv("AZURE_BLOB_PREFIX", "parameters-v3").strip("/")
                subfolder = output_subfolder.strip("/")
                zarr_azure_path = f"{container}/{azure_prefix}/{subfolder}/{zarr_name}"
                _write_or_append_zarr_single_fs(
                    fs_azure, zarr_azure_path, da, parameter, date, is_s3=False, overwrite=overwrite
                )
        except Exception as e:
            log.error(f"Azure Zarr append failed for {zarr_name} (date {date.date()}): {e}")

    return s3_success


def process_directory_to_zarr(
    local_dir,
    output_subfolder: str = "zarr",
    parameter_filter: str = None,
    use_azure: bool = None,
):
    """
    Scan a directory for TIFF files named {state}_{parameter}_{YYYYMMDD}.tif
    and append each to the corresponding Cloud Zarr store.
    """
    local_dir = Path(local_dir)
    if not local_dir.exists():
        log.warning(f"Directory for Zarr append not found: {local_dir}")
        return 0

    tif_files = sorted(list(local_dir.glob("*.tif")))
    log.info(f"Processing {len(tif_files)} TIFF files to Zarr from {local_dir}...")

    count = 0
    for tif_path in tif_files:
        filename = tif_path.name
        match = re.match(r"^(.+?)_(.+?)_(\d{8})\.tif$", filename)
        if not match:
            continue

        state_name, parameter, date_str = match.groups()
        if parameter_filter and parameter.lower() != parameter_filter.lower():
            continue

        date = pd.to_datetime(date_str, format="%Y%m%d")
        success = append_raster_to_zarr(
            tif_path_or_da=tif_path,
            state_name=state_name,
            parameter=parameter,
            date=date,
            output_subfolder=output_subfolder,
        )
        if success:
            count += 1

    log.info(f"Zarr append completed: {count}/{len(tif_files)} files processed.")
    return count


# GEE AUTH HELPER

def initialize_gee():
    """
    Initialize Google Earth Engine using service account credentials from .env.
    Falls back to interactive authentication if service account is not configured.
    """
    import ee

    project_id = os.getenv("GEE_PROJECT_ID")
    service_account = os.getenv("GEE_SERVICE_ACCOUNT_EMAIL")
    key_file = os.getenv("GEE_SERVICE_ACCOUNT_KEY_FILE")
    print(project_id,service_account,key_file)

    if service_account and key_file and os.path.exists(key_file):
        log.info(f"GEE: Authenticating with service account: {service_account}")
        credentials = ee.ServiceAccountCredentials(service_account, key_file)
        ee.Initialize(credentials, project=project_id)
    else:
        log.warning(
            "GEE: Service account not configured. "
            "Falling back to interactive authentication."
        )
        ee.Authenticate()
        ee.Initialize(project=project_id)

    log.info("GEE: Initialized successfully.")


# CONFIG HELPERS

def get_base_dir():
    """Return the configured base directory from .env."""
    base = os.getenv("BASE_DIR", r"D:\scripts\Dicra_automation")
    return Path(base)


def get_proj_lib():
    """Return the configured PROJ_LIB path from .env if present, else None."""
    proj_path = os.getenv("PROJ_LIB", "").strip()
    return proj_path if proj_path else None


def setup_proj_env():
    """
    Optionally configure PROJ data directory if PROJ_LIB is specified in .env.
    If not specified or empty, defaults to the active Python environment's built-in PROJ data directory.
    """
    proj_path = get_proj_lib()
    if proj_path and os.path.exists(proj_path):
        os.environ["PROJ_LIB"] = proj_path
        os.environ["PROJ_DATA"] = proj_path
        try:
            import pyproj
            pyproj.datadir.set_data_dir(proj_path)
            log.info(f"Using custom PROJ data directory: {proj_path}")
        except Exception as e:
            log.warning(f"Could not set custom PROJ data dir: {e}")



def validate_env():
    """
    Validate that required .env variables are set.
    Returns a list of missing variable names.
    """
    required = [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "S3_BUCKET_NAME",
    ]
    missing = [var for var in required if not os.getenv(var)]
    if missing:
        log.warning(f"Missing required .env variables: {missing}")
    return missing
