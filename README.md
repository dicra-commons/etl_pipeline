# DiCRA Geospatial ETL Automation Pipeline

This repository contains automated geospatial ETL pipelines for the **Data in Climate Resilient Agriculture (DiCRA)** platform. It processes satellite imagery and climate reanalysis data across all 36 Indian states and union territories.

The pipelines download raw rasters, apply cloud/QA masking and spectral transformations, clip to administrative boundaries, generate Cloud-Optimized GeoTIFFs (COGs), compute district/subdistrict zonal statistics, generate PMTiles vector tiles, and upload results to **AWS S3**, **Azure Blob Storage**, and **Cloud Zarr** time-series stores.

## Architecture

```mermaid
flowchart LR
    src[Earth Engine, Copernicus CDS, NASA FIRMS, NOAA GFS, ISRO MOSDAC] --> run[Pipeline container]
    sched[EventBridge Scheduler] --> run
    run --> cog[Cloud Optimized GeoTIFF]
    run --> tiles[PMTiles with district values]
    run --> zarr[Zarr time series]
    cog --> s3[(S3)]
    tiles --> s3
    zarr --> s3
    run -->|new items| stac[STAC API]
    logs[Dashboard Lambda] --> run
```

Every pipeline does the same four steps: download the source for a period, clean and clip it for each state, compute district and subdistrict values, then upload the results and register them in the STAC catalogue. In production each pipeline is a scheduled Fargate task, and long ones are split into shards by state. See [infra/README.md](infra/README.md).

| Path | What it holds |
|---|---|
| `*_pipeline.py` | one file per data source |
| `run_scripts/` | command line runners, `run_all.py` runs them in order |
| `register_asset.py`, `ingest_stac.py` | STAC registration |
| `s3_utils.py` | uploads |
| `geojsons/`, `india_shapefile/` | state, district and subdistrict boundaries |
| `infra/` | CloudFormation template and run dashboard |

## Technology stack

| Area | Used |
|---|---|
| Language | Python 3 on the GDAL 3.9 base image |
| Sources | Google Earth Engine, Google Drive API, Copernicus Climate Data Store, NASA FIRMS, NOAA GFS, ISRO MOSDAC |
| Rasters | GDAL, rasterio, rioxarray, rasterstats |
| Arrays | xarray, Zarr 2, NumPy, statsmodels |
| Vectors | GeoPandas, Shapely, tippecanoe |
| Cloud | AWS Fargate, EventBridge Scheduler, S3, Lambda, CloudFormation |

## Pipeline Execution Summary

| Pipeline | Command | Common Arguments | Description & Outputs |
| :--- | :--- | :--- | :--- |
| **All Pipelines (Orchestrator)** | `python run_scripts/run_all.py` | `--scripts era5,lst,sentinel5p,smap`<br>`--continue-on-error`<br>`--dry-run` | Runs selected or all pipelines sequentially with auto-detected current-month date range and logging. |
| **Sentinel-2 (1. GEE Task Submitter)** | `python sentinel2_submit_tasks.py` | `--year 2026 --month 6`<br>`--state up`<br>`--indices ndvi,lai`<br>`--check-status` | Submits 324 asynchronous `ee.batch.Export.image.toDrive` tasks to Google Drive folder (`DICRA_S2_EXPORTS`). |
| **Sentinel-2 (2. Drive Post-Processor)** | `python sentinel2_process_drive.py` | `--year 2026 --month 6`<br>`--drive-folder DICRA_S2_EXPORTS`<br>`--keep-drive-files` | Connects via Drive API, verifies 324 files, clips to state polygons, creates COGs & Zarr, computes zonal stats, and deletes files from Drive. |
| **Sentinel-2 (Direct / Monolithic)** | `python sentinel2_pipeline.py` | `--year 2026 --month 6`<br>`--state all`<br>`--scale 100` | Synchronous direct export & process from GEE (best for small states or local interactive tests). |
| **ERA5 Climate Statistics** | `python era5_pipeline.py` | `--start-date 2026-06-01`<br>`--end-date 2026-06-30` | Downloads Copernicus CDS NetCDF reanalysis, computes temperature (°C), RH (%), pressure, wind, and clips state rasters. |
| **ERA5-Land Livestock THI** | `python era5_thi_pipeline.py` | `--date 2026-01-22`<br>`--days-back 6` | Runs daily at morning 6:30 AM. Downloads CDS ERA5-Land 2m temp & dewpoint, calculates hourly RH & THI, daily mean THI, and creates COGs & Zarr. |
| **NOAA GFS Livestock THI** | `python gfs_thi_pipeline.py` | `--date 2026-01-22`<br>`--max-days-back 3` | Runs daily at morning 6:30 AM. Downloads 00z GFS forecast (hours 18-42), calculates hourly RH & THI, daily mean THI for India, and creates COGs & Zarr. |
| **Livestock THI (Unified Runner)** | `python run_scripts/run_thi.py` | `--pipeline all`<br>`--date 2026-01-22` | Runs ERA5-Land and NOAA GFS livestock THI pipelines sequentially (scheduled daily at morning 6:30 AM). |
| **MODIS Land Surface Temp (LST)** | `python lst_pipeline.py` | `--year 2026`<br>`--start-month 1 --end-month 6`<br>`--skip-zonal` | Queries `MODIS/061/MOD11A1`, converts Kelvin to Celsius, resamples to 100m, creates COGs, and updates Zarr. |
| **Sentinel-5P Atmospheric Gases** | `python sentinel5p_pipeline.py` | `--year 2026 --start-month 6`<br>`--end-month 6` | Downloads 8 products (NO2, SO2, CO, O3, HCHO, CH4, AERI, Cloud), applies QA masks, focal mean gap filling, and COGs. |
| **SMAP Soil Moisture** | `python smap_pipeline.py` | `--start-date 20260601`<br>`--end-date 20260630` | Scrapes ISRO MOSDAC SWI data, computes monthly mean, resamples with GDAL, gap fills, and generates COGs & Zonal stats. |
| **MODIS FIRMS Fire Events** | `python modis_firms_fire_pipeline.py` | `--year 2026`<br>`--start-month 1 --end-month 6`<br>`--state up` | Queries NASA FIRMS API (MODIS/VIIRS), clips point fire events to state boundaries, generates PMTiles, and uploads to S3/Azure under `vector/point/`. |
| **DPPD (Trend Score)** | `python dppd_pipeline.py` | `--year 2026 --month 1`<br>`--indices evi,ndvi,lai`<br>`--state up` | Runs every **January 1st** and **July 1st**. Computes pixel-wise STL trend slopes for EVI, LAI, NDVI, NDWI, and Soil Moisture, normalizes to `[-1, 1]`, and uploads COGs & zonal stats. |

## Environment Setup

### 1. Python Virtual Environment

Create and activate a virtual environment, then install dependencies:

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# Linux / macOS:
source venv/bin/activate
# Windows:
venv\Scripts\activate

# Install required packages
pip install -r requirements.txt
```

### 2. Environment Variables (`.env`)

Create your `.env` file from `.env.example`:

```bash
cp .env.example .env
```

Configure your credentials and paths in `.env`:

```ini
# AWS S3 Settings
AWS_ACCESS_KEY_ID=your_aws_access_key
AWS_SECRET_ACCESS_KEY=your_aws_secret_key
AWS_REGION=ap-south-1
S3_BUCKET_NAME=dicratiler
S3_PREFIX=dicra-dev/parameters-v3

# Cloud Target: "s3", "azure", or "both"
CLOUD_TARGET=both

# Azure Blob Storage Settings
AZURE_STORAGE_CONNECTION_STRING=your_connection_string
AZURE_CONTAINER_NAME=dicra-dev
AZURE_BLOB_PREFIX=parameters-v3

# Google Earth Engine & Google Drive API (Service Account)
GEE_PROJECT_ID=your_gee_project_id
GEE_SERVICE_ACCOUNT_EMAIL=your_service_account@your_project.iam.gserviceaccount.com
GEE_SERVICE_ACCOUNT_KEY_FILE=optical-office-497011-v4-b5e0120072cf.json

# Copernicus Climate Data Store (ERA5)
CDS_API_URL=https://cds.climate.copernicus.eu/api
CDS_API_KEY=your_uid:your_api_key

# MOSDAC Portal (SMAP Soil Moisture)
MOSDAC_USERNAME=your_mosdac_username
MOSDAC_PASSWORD=your_mosdac_password

# Local Workspace Directory
BASE_DIR=D:\scripts\Dicra_automation
```

### 3. Google Drive Setup for Headless Production

To allow the server to ingest exported Sentinel-2 rasters without manual downloads:

1. Go to [Google Drive](https://drive.google.com).
2. Create or open the folder **`DICRA_S2_EXPORTS`**.
3. Click **Share** and add your Service Account email:
   ```text
   your_service_account@your_project.iam.gserviceaccount.com
   ```
   Give it **Editor** permissions.

## Sentinel-2 Decoupled Processing Flow

Direct exports from GEE can time out when processing large states at high resolution. To avoid this, Sentinel-2 processing is split into two asynchronous steps:

```mermaid
flowchart LR
    A["1. Task Submitter<br>(sentinel2_submit_tasks.py)"] -->|"Dispatches 324 export tasks"| B["Google Earth Engine"]
    B -->|"Exports GeoTIFFs"| C[("Google Drive<br>DICRA_S2_EXPORTS")]
    C -->|"Headless Drive API v3"| D["2. Post-Processor<br>(sentinel2_process_drive.py)"]
    D -->|"Uploads COGs & Zarr"| E["AWS S3 & Azure"]
    D -->|"Deletes raw files"| C
```

### Step 1: Submit Tasks to Google Earth Engine
Submits asynchronous export tasks for all 36 states/UTs and 9 spectral indices (324 tasks per month).

```bash
# Submit tasks for the current month
python sentinel2_submit_tasks.py

# Submit tasks for a specific date or state
python sentinel2_submit_tasks.py --year 2026 --month 6 --state up --indices ndvi,lai

# Check the status of running/completed GEE tasks
python sentinel2_submit_tasks.py --check-status
```

### Step 2: Ingest from Google Drive and Process
Connects directly to the Google Drive API, downloads each GeoTIFF to a temporary workspace, clips to state polygons, creates Web Mercator COGs, uploads rasters and Zarr stores to S3/Azure, computes zonal statistics, and deletes the raw file from Google Drive to free storage.

```bash
# Ingest, process, upload, and clean Drive for the current month
python sentinel2_process_drive.py

# Specify an explicit target period
python sentinel2_process_drive.py --year 2026 --month 6

# Process without deleting raw files from Drive
python sentinel2_process_drive.py --keep-drive-files
```

If any files are missing from Google Drive, the processor writes a report to `logs/missing_s2_files_{YYYYMMDD}.log` detailing which state/index pairs were not found.

## Other Dataset Pipelines

### ERA5 Reanalysis Daily Statistics
Downloads daily mean, minimum, maximum surface pressure, 2m temperature, relative humidity, total precipitation, and 10m wind speed from the Copernicus Climate Data Store:

```bash
python era5_pipeline.py
# Or with explicit date range:
python era5_pipeline.py --start-date 2026-06-01 --end-date 2026-06-30
```

### MODIS Land Surface Temperature (LST)
Downloads monthly MODIS LST (`MOD11A1`), converts Kelvin to Celsius, resamples to 100m, clips to state boundaries, and generates COGs and Zarr slices:

```bash
python lst_pipeline.py
# Or for a specific range:
python lst_pipeline.py --year 2026 --start-month 1 --end-month 6
```

### Sentinel-5P Atmospheric Products
Downloads monthly composites for 8 atmospheric products (`no2`, `so2`, `co`, `o3`, `hcho`, `ch4`, `aeri`, `cloud`), applies QA masking, gap fills, and generates COGs and zonal stats:

```bash
python sentinel5p_pipeline.py
# Or for a specific period:
python sentinel5p_pipeline.py --year 2026 --start-month 6 --end-month 6
```

### SMAP Soil Moisture
Scrapes daily Soil Water Index (SWI) data from the ISRO MOSDAC portal, creates monthly composites, resamples to 1km with GDAL, and generates COGs and zonal stats:

```bash
python smap_pipeline.py
# Or with explicit date format:
python smap_pipeline.py --start-date 20260601 --end-date 20260630
```

### MODIS FIRMS Fire Events
Downloads active fire point data from NASA FIRMS API, clips points to state boundaries, generates PMTiles, and uploads to S3/Azure under `vector/point/`:

```bash
python modis_firms_fire_pipeline.py
# Or for a specific year and month range:
python modis_firms_fire_pipeline.py --year 2026 --start-month 1 --end-month 6
# Or for a specific state:
python modis_firms_fire_pipeline.py --state up
```

### NOAA GFS Livestock THI
Runs daily at morning 6:30 AM. Downloads 00z GFS 0.25-degree forecast runs (hours 18 to 42) covering India, extracts 2m temperature and dewpoint, calculates hourly Relative Humidity and Livestock Temperature-Humidity Index (THI), computes daily mean THI, resamples to 1km, and syncs COGs and Cloud Zarr:

```bash
python gfs_thi_pipeline.py
# Or for a specific date:
python gfs_thi_pipeline.py --date 2026-01-22
```

### ERA5-Land Livestock THI
Runs daily at morning 6:30 AM. Downloads hourly 2m temperature and dewpoint from CDS ERA5-Land, calculates hourly Relative Humidity and Livestock Temperature-Humidity Index (THI), shifts to IST, calculates daily mean THI, resamples to ~1km, and syncs COGs and Cloud Zarr:

```bash
python era5_thi_pipeline.py
# Or for a specific date:
python era5_thi_pipeline.py --date 2026-01-22
```

### Livestock THI Unified Runner
Runs both ERA5-Land and NOAA GFS livestock THI pipelines sequentially:

```bash
python run_scripts/run_thi.py
# Or for a specific pipeline and date:
python run_scripts/run_thi.py --pipeline all --date 2026-01-22
```

### DPPD (Degradation / Productivity Pixel-wise Trend Score)
Runs twice a year on **January 1st** and **July 1st**. It looks at the monthly history (at least 24 months) for `evi`, `lai`, `ndvi`, `ndwi`, and `soilm`, runs a seasonal-trend (STL) decomposition on each pixel to measure the long-term slope, clips and normalizes the result to `[-1, 1]`, and generates EPSG:4326 rasters, EPSG:3857 COGs, district/subdistrict GeoJSONs, and PMTiles (`evidppd`, `laidppd`, `ndvidppd`, `ndwidppd`, `soilmdppd`):

```bash
# Run for the current month across all states and all 5 indices
python dppd_pipeline.py

# Run for a specific scheduled date (e.g., January 1st or July 1st)
python dppd_pipeline.py --date 20260101
python dppd_pipeline.py --date 20260701

# Run for a specific state and subset of indices
python dppd_pipeline.py --year 2026 --month 7 --state up --indices evi,ndvi,soilm

# Run from a local folder of monthly GeoTIFFs
python dppd_pipeline.py --source local --input-dir D:\downloaded_indices
```

## Execution Guide & Run Commands

### 1. Master Orchestrator (Run Everything)
To run all pipelines in sequence or execute specific pipelines for the current month:

```bash
# Run all pipelines for the current month
python run_scripts/run_all.py

# Test configuration without executing (dry run)
python run_scripts/run_all.py --dry-run

# Run specific pipelines only
python run_scripts/run_all.py --scripts era5,lst,sentinel5p,smap,firms
```

### 2. Run Pipelines Directly
You can run any pipeline directly using Python:

```bash
# Sentinel-2 (Step 1: Submit GEE tasks to Google Drive)
python sentinel2_submit_tasks.py

# Sentinel-2 (Check GEE export progress)
python sentinel2_submit_tasks.py --check-status

# Sentinel-2 (Step 2: Ingest from Drive, process COGs/Zarr, upload & delete from Drive)
python sentinel2_process_drive.py

# ERA5 Daily Climate Statistics
python era5_pipeline.py

# ERA5-Land Daily Livestock THI (runs daily at morning 6:30 AM)
python era5_thi_pipeline.py

# NOAA GFS Daily Livestock THI (runs daily at morning 6:30 AM)
python gfs_thi_pipeline.py

# MODIS Land Surface Temperature (LST)
python lst_pipeline.py

# Sentinel-5P Atmospheric Trace Gases
python sentinel5p_pipeline.py

# SMAP Soil Moisture
python smap_pipeline.py

# MODIS FIRMS Fire Events
python modis_firms_fire_pipeline.py

# DPPD Trend Score (runs every January 1st and July 1st)
python dppd_pipeline.py
```

### 3. Run via Pre-configured Runner Wrappers

#### Python Runners
```bash
python run_scripts/run_era5.py
python run_scripts/run_era5_thi.py
python run_scripts/run_gfs_thi.py
python run_scripts/run_thi.py
python run_scripts/run_lst.py
python run_scripts/run_sentinel5p.py
python run_scripts/run_smap.py
python run_scripts/run_firms.py
python run_scripts/run_dppd.py
python run_scripts/run_sentinel2_submit.py
python run_scripts/run_sentinel2_process.py
```

#### Linux / Bash Runners
```bash
bash run_scripts/run_era5.sh
bash run_scripts/run_era5_thi.sh
bash run_scripts/run_gfs_thi.sh
bash run_scripts/run_thi.sh
bash run_scripts/run_lst.sh
bash run_scripts/run_sentinel5p.sh
bash run_scripts/run_smap.sh
bash run_scripts/run_firms.sh
bash run_scripts/run_dppd.sh
bash run_scripts/run_sentinel2_submit.sh
bash run_scripts/run_sentinel2_process.sh
```

## Cloud Storage Layout

Uploaded files are structured in AWS S3 and Azure Blob Storage under the configured prefix (`S3_PREFIX` / `AZURE_BLOB_PREFIX`):

```
Bucket Root / Container
 └── {PREFIX} (e.g. dicra-dev/parameters-v3)
      ├── raster/                                     # Web Mercator COGs (EPSG:3857) for map tile rendering
      │    └── {state}_{parameter}_{YYYYMMDD}.tif
      ├── {parameter}/RASTER_4326/                    # Geographic Rasters (EPSG:4326) for spatial analysis
      │    └── {state}_{parameter}_{YYYYMMDD}.tif
      ├── vector/                                     # District & Subdistrict summaries + Point vector layers
      │    ├── district/
      │    │    ├── {state}_{parameter}_{YYYYMMDD}.geojson
      │    │    └── {state}_{parameter}_{YYYYMMDD}.pmtiles
      │    ├── subdistrict/
      │    │    ├── {state}_{parameter}_{YYYYMMDD}.geojson
      │    │    └── {state}_{parameter}_{YYYYMMDD}.pmtiles
      │    └── point/                                 # Point vector datasets (e.g. Fire Events)
      │         ├── {state}_fireevents_{YYYYMMDD}.geojson
      │         └── {state}_fireevents_{YYYYMMDD}.pmtiles
      └── zarr/                                       # Multi-dimensional time-series Zarr stores
           └── {state}_{parameter}.zarr/
```

## State Codes

| Code | State Name | Code | State Name | Code | State Name |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `an` | Andaman & Nicobar | `hp` | Himachal Pradesh | `nl` | Nagaland |
| `ap` | Andhra Pradesh | `hr` | Haryana | `od` | Odisha |
| `ar` | Arunachal Pradesh | `jh` | Jharkhand | `pb` | Punjab |
| `as` | Assam | `jk` | Jammu & Kashmir | `py` | Puducherry |
| `br` | Bihar | `ka` | Karnataka | `rj` | Rajasthan |
| `ch` | Chandigarh | `kl` | Kerala | `sk` | Sikkim |
| `ct` | Chhattisgarh | `la` | Ladakh | `tn` | Tamil Nadu |
| `dl` | Delhi | `ld` | Lakshadweep | `tr` | Tripura |
| `dn` | Dadra & Nagar Haveli | `mh` | Maharashtra | `ts` | Telangana |
| `ga` | Goa | `ml` | Meghalaya | `up` | Uttar Pradesh |
| `gj` | Gujarat | `mn` | Manipur | `ut` | Uttarakhand |
| `mp` | Madhya Pradesh | `mz` | Mizoram | `wb` | West Bengal |

## Automatic Local Cleanup

To keep server storage clean, each pipeline automatically removes its temporary local raster working directories (`shutil.rmtree`) once all files are successfully processed and uploaded to S3/Azure.

## Licence

The code is under the [MIT licence](LICENSE). Names, logos, fonts and third party data keep their own terms.
