import os
import sys
import logging
import argparse
import requests
from bs4 import BeautifulSoup
import re
import datetime
import calendar
import urllib3
import pandas as pd
import rioxarray as rxr
import xarray as xr
from pathlib import Path
import numpy as np
import json
import gc
import shutil
import subprocess
try:
    from osgeo import gdal
except ImportError:
    try:
        import gdal
    except ImportError:
        gdal = None
import geopandas as gpd
from rasterio.enums import Resampling
from shapely.geometry import shape
from rasterstats import zonal_stats, point_query
from dotenv import load_dotenv

import s3_utils

# Disable SSL verification warnings
urllib3.disable_warnings()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s'
)
logger = logging.getLogger("smap-pipeline")

# WKT CRS DEFINITIONS (BYPASS PROJ DB ISSUES)
WKT_4326 = r'''GEOGCS["WGS 84",
DATUM["WGS_1984",
SPHEROID["WGS 84",6378137,298.257223563,
AUTHORITY["EPSG","7030"]],
AUTHORITY["EPSG","6326"]],
PRIMEM["Greenwich",0,
AUTHORITY["EPSG","8901"]],
UNIT["degree",0.0174532925199433,
AUTHORITY["EPSG","9122"]],
AXIS["Latitude",NORTH],
AXIS["Longitude",EAST],
AUTHORITY["EPSG","4326"]]'''

WKT_3857 = r'''PROJCS["WGS 84 / Pseudo-Mercator",
GEOGCS["WGS 84",
DATUM["WGS_1984",
SPHEROID["WGS 84",6378137,298.257223563,
AUTHORITY["EPSG","7030"]],
AUTHORITY["EPSG","6326"]],
PRIMEM["Greenwich",0,
AUTHORITY["EPSG","8901"]],
UNIT["degree",0.0174532925199433,
AUTHORITY["EPSG","9122"]],
AXIS["Latitude",NORTH],
AXIS["Longitude",EAST],
AUTHORITY["EPSG","4326"]],
PROJECTION["Mercator_1SP"],
PARAMETER["central_meridian",0],
PARAMETER["scale_factor",1],
PARAMETER["false_easting",0],
PARAMETER["false_northing",0],
UNIT["metre",1,
AUTHORITY["EPSG","9001"]],
AXIS["Easting",EAST],
AXIS["Northing",NORTH],
AUTHORITY["EPSG","3857"]]'''

STATE_MAP = {
    "an":"andamannicobar","ap":"andhrapradesh","ar":"arunachalpradesh",
    "as":"assam","br":"bihar","ch":"chandigarh","ct":"chhattisgarh",
    "dl":"delhi","dn":"dadranagarhavelidamandiu","ga":"goa",
    "gj":"gujarat","hp":"himachalpradesh","hr":"haryana",
    "jh":"jharkhand","jk":"jammukashmir","ka":"karnataka",
    "kl":"kerala","la":"ladakh","ld":"lakshadweep","mh":"maharashtra",
    "ml":"meghalaya","mn":"manipur","mp":"madhyapradesh","mz":"mizoram",
    "nl":"nagaland","od":"odisha","pb":"punjab","py":"puducherry",
    "rj":"rajasthan","sk":"sikkim","tn":"tamilnadu","tr":"tripura",
    "ts":"telangana","up":"uttarpradesh","ut":"uttarakhand","wb":"westbengal"
}

# ZONAL STATISTICS & VECTOR PROCESSING

def process_zonal(raster_file, geojson_path, output_path):
    """
    Calculate zonal statistics (count, min, mean, max, median, sum, histogram, rank)
    for polygons in geojson_path against raster_file, and save output GeoJSON.
    """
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

# MAIN

def main():
    import calendar
    now = datetime.datetime.now()

    parser = argparse.ArgumentParser(
        description="SMAP Pipeline (Raster, Vector, PMTiles, Cloud Uploads)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    # Default: current month date range
    default_start = f"{now.year}{now.month:02d}01"
    last_day = calendar.monthrange(now.year, now.month)[1]
    default_end = f"{now.year}{now.month:02d}{last_day:02d}"

    parser.add_argument('--start-date', type=str, default=default_start, help="Start date in YYYYMMDD format (default: 1st of current month)")
    parser.add_argument('--end-date', type=str, default=default_end, help="End date in YYYYMMDD format (default: last day of current month)")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip district/subdistrict zonal statistics calculation")
    # Cloud upload target is now controlled via CLOUD_TARGET in .env
    args = parser.parse_args()

    load_dotenv()
    s3_utils.validate_env()
    s3_utils.initialize_gee()
    
    username = os.getenv('MOSDAC_USERNAME')
    password = os.getenv('MOSDAC_PASSWORD')
    
    if not username or not password:
        logger.error("MOSDAC_USERNAME and MOSDAC_PASSWORD must be set in .env")
        return False
        
    start_date = args.start_date
    end_date = args.end_date

    try:
        BASE_DIR = s3_utils.get_base_dir()
        DOWNLOAD_DIR = BASE_DIR / "mosdac_swi_download"
        OUTPUT_DIR = BASE_DIR / "smap_monthly"
        OUTPUT_RESAMPLE_DIR = BASE_DIR / "smap_resampled"
        OUTPUT_4326_DIR = BASE_DIR / "raster_4326"
        OUTPUT_3857_DIR = BASE_DIR / "raster"
        DISTRICT_OUT_DIR = BASE_DIR / "SMAP" / "vector" / "district"
        SUBDISTRICT_OUT_DIR = BASE_DIR / "SMAP" / "vector" / "subdistrict"
        STATE_BOUNDARY_DIR = BASE_DIR / "geojsons" / "state_boundary"

        # Ensure directories exist
        os.makedirs(DOWNLOAD_DIR, exist_ok=True)
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        os.makedirs(OUTPUT_RESAMPLE_DIR, exist_ok=True)
        OUTPUT_4326_DIR.mkdir(parents=True, exist_ok=True)
        OUTPUT_3857_DIR.mkdir(parents=True, exist_ok=True)
        DISTRICT_OUT_DIR.mkdir(parents=True, exist_ok=True)
        SUBDISTRICT_OUT_DIR.mkdir(parents=True, exist_ok=True)

        logger.info(f"Starting SMAP pipeline for period: {start_date} to {end_date}...")

        # 1. DOWNLOAD
        ENTRY_URL = "https://www.mosdac.gov.in/opendata/soil_moisture/"
        TARGET_URL = "https://www.mosdac.gov.in/opendata/soil_moisture/swi/"

        session = requests.Session()
        logger.info("Opening MOSDAC login page...")
        response = session.get(ENTRY_URL, verify=False)
        soup = BeautifulSoup(response.text, "html.parser")

        form = soup.find("form")
        if not form:
            raise Exception("Login form not found on the page.")
        action_url = form.get("action")

        payload = {}
        for inp in form.find_all("input"):
            if inp.get("name"):
                payload[inp.get("name")] = inp.get("value", "")

        payload["username"] = username
        payload["password"] = password

        logger.info("Logging in...")
        login = session.post(action_url, data=payload, verify=False)

        if "Sign in" in login.text:
            raise Exception("Login failed")

        logger.info("Login successful")

        start = datetime.datetime.strptime(str(start_date), "%Y%m%d")
        end = datetime.datetime.strptime(str(end_date), "%Y%m%d")

        logger.info("Scanning MOSDAC directory...")
        r = session.get(TARGET_URL, verify=False)
        soup = BeautifulSoup(r.text, "html.parser")

        files = []
        for a in soup.find_all("a"):
            href = a.get("href")
            if href and href.endswith(".tif"):
                match = re.search(r"SWI_SMAP_I_(\d{8})_(\d{8})", href)
                if match:
                    file_date = datetime.datetime.strptime(match.group(1), "%Y%m%d")
                    if start <= file_date <= end:
                        files.append(href)

        logger.info(f"Files found in MOSDAC directory matching date range: {len(files)}")

        for file in files:
            url = TARGET_URL + file
            save_path = os.path.join(DOWNLOAD_DIR, file)
            if os.path.exists(save_path):
                logger.info(f"Skipping download (already exists): {file}")
                continue

            logger.info(f"Downloading: {file}")
            r = session.get(url, stream=True, verify=False)
            with open(save_path, "wb") as f:
                for chunk in r.iter_content(8192):
                    f.write(chunk)
            logger.info(f"Saved: {save_path}")

        logger.info("Download completed")

        # 2. MONTHLY CONVERSION
        pattern = re.compile(r"(\d{8})_(\d{8})")
        records = []
        all_tifs = sorted(DOWNLOAD_DIR.glob("*.tif"))
        for f in all_tifs:
            match = pattern.search(f.name)
            if match:
                f_start = pd.to_datetime(match.group(1))
                f_end = pd.to_datetime(match.group(2))
                
                # Check if f_start falls within the start/end date range
                if pd.to_datetime(start) <= f_start <= pd.to_datetime(end):
                    records.append({
                        "file": f,
                        "date": f_end
                    })

        if not records:
            logger.info("No downloaded files found to process for monthly mean conversion in the date range.")
            return True

        df = pd.DataFrame(records)
        df["month"] = df["date"].dt.to_period("M")
        groups = df.groupby("month")

        generated_monthly_files = []
        for month, group in groups:
            logger.info(f"Processing Monthly Mean for {month}...")
            rasters = []
            for row in group.itertuples():
                r_data = rxr.open_rasterio(row.file, masked=True)
                rasters.append(r_data)

            stack = xr.concat(rasters, dim="time")
            monthly_mean = stack.mean(dim="time")

            # Use last day of the month as date identifier
            m_year = month.start_time.year
            m_month = month.start_time.month
            m_last_day = calendar.monthrange(m_year, m_month)[1]
            last_day_str = f"{m_year}{m_month:02d}{m_last_day:02d}"
            output_file = OUTPUT_DIR / f"india_smap_{last_day_str}.tif"

            monthly_mean.rio.to_raster(
                output_file,
                compress="LZW"
            )
            logger.info(f"Saved monthly composite: {output_file}")
            generated_monthly_files.append(output_file)

        # 3. GDAL RESAMPLE (process files matching the current month)
        generated_resampled_files = []
        # Derive expected filename from start_date (last day of target month)
        target_year = int(start_date[:4])
        target_month = int(start_date[4:6])
        target_last_day = calendar.monthrange(target_year, target_month)[1]
        target_date_str = f"{target_year}{target_month:02d}{target_last_day:02d}"
        target_monthly_filename = f"india_smap_{target_date_str}.tif"
        files_to_resample = [f for f in generated_monthly_files if f.name == target_monthly_filename]

        if not files_to_resample:
            logger.warning(f"Warning: Monthly composite file '{target_monthly_filename}' was not generated. Resampling will be skipped.")

        for monthly_file in files_to_resample:
            file_name = monthly_file.name
            output_path = os.path.join(OUTPUT_RESAMPLE_DIR, file_name)

            logger.info(f"Resampling: {file_name}")
            ds = gdal.Open(str(monthly_file))
            band = ds.GetRasterBand(1)

            arr = band.ReadAsArray().astype(float)
            nodata = band.GetNoDataValue()

            # Replace nodata with nan
            arr[arr == nodata] = np.nan

            # Fill temporary missing values with mean (no blur)
            mean_val = np.nanmean(arr)
            arr[np.isnan(arr)] = mean_val

            # Save temporary raster
            driver = gdal.GetDriverByName("GTiff")
            temp_path = os.path.join(OUTPUT_RESAMPLE_DIR, "temp.tif")

            out_ds = driver.Create(
                temp_path,
                ds.RasterXSize,
                ds.RasterYSize,
                1,
                gdal.GDT_Float32
            )

            out_ds.SetGeoTransform(ds.GetGeoTransform())
            out_ds.SetProjection(ds.GetProjection())

            out_ds.GetRasterBand(1).WriteArray(arr)
            out_ds.GetRasterBand(1).SetNoDataValue(-9999)

            out_ds = None
            ds = None

            # Resample to 1 km
            gdal.Warp(
                output_path,
                temp_path,
                xRes=0.008983,
                yRes=0.008983,
                resampleAlg="bilinear",
                dstNodata=-9999
            )

            # Final gap filling
            ds = gdal.Open(output_path, gdal.GA_Update)
            band = ds.GetRasterBand(1)

            gdal.FillNodata(
                band,
                None,
                maxSearchDist=200,
                smoothingIterations=1
            )

            ds = None

            # Delete temp file
            if os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except Exception as e:
                    logger.error(f"Could not remove temp file: {e}")

            logger.info(f"Saved resampled raster: {output_path}")
            generated_resampled_files.append(Path(output_path))

        # 4. CLIP (Use resampled folder to get data for clipping)
        target_resampled_file = Path(OUTPUT_RESAMPLE_DIR) / target_monthly_filename
        logger.info(f"Target resampled raster to clip: {target_resampled_file}")

        if not target_resampled_file.exists():
            logger.error(f"Error: Target resampled file '{target_resampled_file}' does not exist in resampled folder. Skipping clipping.")
            return False

        raster = rxr.open_rasterio(target_resampled_file, masked=True)
        if raster.rio.crs is None:
            raster = raster.rio.write_crs(WKT_4326)

        # Date string for output filenames: last day of month
        date_str = target_date_str

        for state_code, state_name in STATE_MAP.items():
            logger.info("==================================================")
            logger.info(f"Processing state: {state_name.upper()} ({state_code.upper()})")
            logger.info("==================================================")

            state_geojson_path = resolve_boundary_path(BASE_DIR, "state_boundary", state_code)
            district_geojson = resolve_boundary_path(BASE_DIR, "district_boundary", state_code)
            subdistrict_geojson = resolve_boundary_path(BASE_DIR, "subdistrict_boundary", state_code)

            if not state_geojson_path or not os.path.exists(str(state_geojson_path)):
                logger.warning(f"State boundary missing for {state_name} ({state_code}), skipping.")
                continue

            gdf = gpd.read_file(state_geojson_path)
            if gdf.crs is None:
                gdf = gdf.set_crs(WKT_4326)

            logger.info(f"Clipping raster: {target_resampled_file.name}")

            gdf_proj = gdf.to_crs(raster.rio.crs)

            try:
                clipped = raster.rio.clip(
                    gdf_proj.geometry,
                    gdf_proj.crs,
                    drop=True
                )
            except Exception as e:
                logger.error(f"Clip failed: {e}")
                continue

            if clipped.rio.width == 0 or clipped.rio.height == 0:
                logger.warning(f"No overlap for state: {state_name}")
                continue

            clipped = clipped.rio.write_crs(WKT_4326)

            # Save EPSG:4326, filename: statename_soilm_YYYYMMDD.tif
            out_4326_filename = f"{state_name}_soilm_{date_str}.tif"
            out_4326 = OUTPUT_4326_DIR / out_4326_filename
            clipped.rio.to_raster(
                out_4326,
                compress="LZW"
            )
            logger.info(f"Saved 4326: {out_4326}")

            # Upload EPSG:4326 to Cloud
            s3_key_4326 = s3_utils.build_s3_key('soilm', 'RASTER_4326', out_4326_filename)
            logger.info(f"Uploading EPSG:4326 raster to cloud: {s3_key_4326}")
            s3_utils.upload_to_cloud(str(out_4326), s3_key_4326)

            # Append EPSG:4326 to Zarr store
            logger.info(f"Appending {out_4326_filename} to Zarr store ({state_name}_soilm.zarr)...")
            try:
                s3_utils.append_raster_to_zarr(
                    tif_path_or_da=out_4326,
                    state_name=state_name,
                    parameter="soilm",
                    date=pd.to_datetime(date_str, format="%Y%m%d"),
                )
            except Exception as e:
                logger.warning(f"Zarr append notice for {out_4326_filename}: {e}")

            # Reproject to Web Mercator
            reproj = clipped.rio.reproject(
                WKT_3857,
                resampling=Resampling.average
            )

            # Save COG (Maplibre ready) EPSG:3857, filename: statename_soilm_YYYYMMDD.tif
            out_3857_filename = f"{state_name}_soilm_{date_str}.tif"
            out_3857 = OUTPUT_3857_DIR / out_3857_filename
            reproj.rio.to_raster(
                out_3857,
                driver="COG",
                compress="LZW",
                blocksize=256,
                resampling="AVERAGE",
                overview_compress="LZW"
            )
            logger.info(f"Saved 3857 (COG): {out_3857}")

            # Upload EPSG:3857 COG to Cloud
            s3_key_3857 = s3_utils.build_s3_key('raster', out_3857_filename)
            logger.info(f"Uploading EPSG:3857 COG to cloud: {s3_key_3857}")
            s3_utils.upload_to_cloud(str(out_3857), s3_key_3857)

            # Zonal Statistics on Boundaries
            if not args.skip_zonal and out_4326.exists():
                vec_basename = out_4326_filename.replace(".tif", ".geojson")

                # District Zonal Stats
                if district_geojson and os.path.exists(str(district_geojson)):
                    dist_geojson_out = DISTRICT_OUT_DIR / vec_basename
                    logger.info(f"Calculating District Zonal Stats -> {vec_basename}")
                    if process_zonal(str(out_4326), str(district_geojson), str(dist_geojson_out)):
                        s3_key_dist = s3_utils.build_s3_key("vector", "district", vec_basename)
                        s3_utils.upload_to_cloud(str(dist_geojson_out), s3_key_dist)

                        pmtiles_out = str(dist_geojson_out).replace(".geojson", ".pmtiles")
                        if convert_to_pmtiles(str(dist_geojson_out), pmtiles_out):
                            s3_key_dist_pm = s3_utils.build_s3_key("vector", "district", os.path.basename(pmtiles_out))
                            s3_utils.upload_to_cloud(pmtiles_out, s3_key_dist_pm)

                # Subdistrict Zonal Stats
                if subdistrict_geojson and os.path.exists(str(subdistrict_geojson)):
                    subdist_geojson_out = SUBDISTRICT_OUT_DIR / vec_basename
                    logger.info(f"Calculating Subdistrict Zonal Stats -> {vec_basename}")
                    if process_zonal(str(out_4326), str(subdistrict_geojson), str(subdist_geojson_out)):
                        s3_key_sub = s3_utils.build_s3_key("vector", "subdistrict", vec_basename)
                        s3_utils.upload_to_cloud(str(subdist_geojson_out), s3_key_sub)

                        pmtiles_out = str(subdist_geojson_out).replace(".geojson", ".pmtiles")
                        if convert_to_pmtiles(str(subdist_geojson_out), pmtiles_out):
                            s3_key_sub_pm = s3_utils.build_s3_key("vector", "subdistrict", os.path.basename(pmtiles_out))
                            s3_utils.upload_to_cloud(pmtiles_out, s3_key_sub_pm)

            gc.collect()

        # Clean up local raster directories upon successful execution
        logger.info("--- Cleaning up local raster folders ---")
        for raster_dir in [DOWNLOAD_DIR, OUTPUT_DIR, OUTPUT_RESAMPLE_DIR, OUTPUT_4326_DIR, OUTPUT_3857_DIR]:
            if raster_dir.exists():
                try:
                    shutil.rmtree(raster_dir)
                    logger.info(f"Cleaned up raster folder: {raster_dir}")
                except Exception as e:
                    logger.warning(f"Could not clean {raster_dir}: {e}")

        logger.info("===================================")
        logger.info("All states processed successfully.")
        logger.info("===================================")
        logger.info("SMAP PIPELINE EXECUTION COMPLETED")
        return True
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        return False

if __name__ == '__main__':
    sys.exit(0 if main() else 1)
