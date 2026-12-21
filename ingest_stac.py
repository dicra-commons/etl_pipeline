#!/usr/bin/env python3
"""
DiCRA to STAC ETL

Discovers DiCRA parameter assets (raster GeoTIFFs and vector GeoJSONs), turns
them into STAC Collections + Items, and writes them to a stac-server instance
via the Transaction extension (POST /collections, POST /collections/{id}/items).

Designed for LOCAL use first, switchable to remote later, nothing here is
hard-wired to a machine. Everything is configured via env vars / CLI flags:

  * Source of the files    -> --source {local|blob|s3}
  * STAC server target     -> STAC_API_URL / STAC_SECRET_TOKEN
  * Layer metadata         -> LAYER_CONFIG_URL (the getlayerconfig API)

DATA MODEL
File name convention (per the DiCRA spec):

    {state}_{layer}_{yyyyddmm}.{tif|geojson}

Folder layout under the prefix `parameters-v3/`:

    raster/                      -> data_type=raster      (.tif)
    vector/district/             -> data_type=district    (.geojson)
    vector/subdistrict/          -> data_type=subdistrict (.geojson)
    vector/point/                -> data_type=point       (.geojson)

We model **one Collection per layer** (collection id == layer_id, e.g. "ndvi"),
populated from the getlayerconfig API, and **one Item per layer + state + date**
that carries every file of that date as an asset:

    item id  = {state}_{layer}_{date}
    assets   = data (raster), district, district_tiles, subdistrict,
               subdistrict_tiles, point, point_tiles  (whichever files exist)
    props    = datetime + dicra:{state,layer,...} + layer metadata

The item footprint comes from the raster when there is one, else from the first
vector. Point layers (POINT_LAYERS) are read only from vector/point/.

KNOWN GAPS (need credentials you have locally)
1. The "STAC data mapping" Google Sheet is private (HTTP 401). Until it is
   exported, layer metadata is taken from the getlayerconfig API (which is
   comprehensive). If/when you export the sheet to CSV, point --mapping-csv at
   it and the columns there OVERRIDE the API-derived fields. See apply_sheet_overrides().
2. The blob container `dicra-dev` is private (anonymous list & read both 404).
   For --source blob you must supply BLOB_SAS_TOKEN. For --source local you
   only need a local copy of the parameters-v3 folder.

USAGE
    # Dry run against a local copy of the files (no STAC writes):
    python ingest_stac.py --source local --root ./parameters-v3 --dry-run

    # Ingest local files into a locally-running stac-server:
    STAC_API_URL=http://localhost:3000 STAC_SECRET_TOKEN=... \
        python ingest_stac.py --source local --root ./parameters-v3

    # Ingest straight from blob storage (needs a SAS token):
    BLOB_SAS_TOKEN='sv=...&sig=...' \
        python ingest_stac.py --source blob

    # Catch up from S3 inside the VPC, writing straight into the catalog database
    # (the public API is read-only). Files join the items that already exist:
    OPENSEARCH_HOST=https://10.1.0.5:9200 OPENSEARCH_USERNAME=... OPENSEARCH_PASSWORD=... \
    OPENSEARCH_SSL_REJECT_UNAUTHORIZED=false \
        python ingest_stac.py --source s3 --target opensearch --since 20260601 --update

Dependencies:  requests  (required)
               rasterio  (optional, enables real raster bbox/CRS; otherwise a
                          default bbox is used for .tif items)
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterable, Iterator, Optional

import requests

# Configuration

STAC_VERSION = "1.0.0"

# data_type -> (subfolder under prefix, file extension, asset media type, asset key)
# Rasters are tiled+overviews GeoTIFFs in EPSG:3857 => Cloud-Optimized GeoTIFF profile.
COG_MEDIA_TYPE = "image/tiff; application=geotiff; profile=cloud-optimized"
DATA_TYPES = {
    "raster":      ("raster",             ".tif",     COG_MEDIA_TYPE,         "data"),
    "district":    ("vector/district",    ".geojson", "application/geo+json", "district"),
    "subdistrict": ("vector/subdistrict", ".geojson", "application/geo+json", "subdistrict"),
    "point":       ("vector/point",       ".geojson", "application/geo+json", "point"),
}
# The order above is also the footprint precedence and the asset order of an item.
ASSET_ORDER = [k for *_rest, key in DATA_TYPES.values() for k in (key, f"{key}_tiles")]

# Layers stored as points. Their district/subdistrict copies are ignored.
POINT_LAYERS = {"fireevents", "warehouse", "coldstorage"}

# Public base of the asset files (CloudFront in front of the S3 tiler bucket).
DEFAULT_ASSET_BASE_URL = "https://d3jnlkrsl22dlr.cloudfront.net/dicra-dev/parameters-v3"

# Geometry is reusable across dates, so it's read once and cached:
#  - admin polygons (district/subdistrict) are identical per state+granularity
#  - rasters of the same state+layer share one footprint (verified)
#  - points vary, so they are never cached
def geom_cache_key(asset: "Asset"):
    if asset.data_type == "raster":
        return ("raster", asset.state, asset.layer)
    if asset.data_type in ("district", "subdistrict"):
        return (asset.data_type, asset.state)
    return None

# Known state-token typos in the data -> canonical region_req_name.
STATE_ALIASES = {
    "andamanandnicobar": "andamannicobar",
}

# Third-party data sources / agencies / missions that must NOT be credited or
# mentioned anywhere in the catalog. Any sentence containing one of these is
# dropped from collection titles/descriptions (case-insensitive substring match).
THIRD_PARTY_TERMS = (
    "sentinel", "copernicus", "esa", "gmes", "nasa", "modis", "landsat",
    "era5", "era-5", "era 5", "ecmwf", "nabard", "isro", "mosdac", "bhuvan",
    "jaxa", "noaa", "usgs", "drusch", "et al", "doi:", "doi.org",
    "remote sensing of environment", "http://", "https://",
)


def scrub_text(text):
    """Drop any sentence that names a third party, so only DiCRA-safe prose
    remains. Returns '' if nothing is left (caller supplies a fallback)."""
    if not text:
        return ""
    sentences = re.split(r"(?<=[.!?])\s+", str(text).strip())
    kept = [s for s in sentences
            if not any(term in s.lower() for term in THIRD_PARTY_TERMS)]
    return " ".join(kept).strip()

# Fallback bbox (roughly India) used for raster items when rasterio is not
# available and for collection extents when geometry fetching is disabled.
DEFAULT_BBOX = [68.0, 6.0, 98.0, 38.0]

# Companion tiled format that sits next to each .geojson (account is "dicratiler").
PMTILES_MEDIA_TYPE = "application/vnd.pmtiles"

# State / UT lookup (the "STAC data mapping" sheet). region_req_name is the
# state token used in filenames. Override with --regions-csv (columns:
# id,name,type,region_req_name). Keyed by region_req_name.
REGIONS = {
    "andamannicobar": (1, "ANDAMAN AND NICOBAR ISLANDS", "UT"),
    "andhrapradesh": (2, "ANDHRA PRADESH", "STATE"),
    "arunachalpradesh": (3, "ARUNACHAL PRADESH", "STATE"),
    "assam": (4, "ASSAM", "STATE"),
    "bihar": (5, "BIHAR", "STATE"),
    "chandigarh": (6, "CHANDIGARH", "UT"),
    "chhattisgarh": (7, "CHHATTISGARH", "STATE"),
    "dadranagarhavelidamandiu": (8, "DADRA AND NAGAR HAVELI & DAMAN AND DIU", "UT"),
    "delhi": (9, "DELHI", "UT"),
    "goa": (10, "GOA", "UT"),
    "gujarat": (11, "GUJARAT", "STATE"),
    "haryana": (12, "HARYANA", "STATE"),
    "himachalpradesh": (13, "HIMACHAL PRADESH", "STATE"),
    "jammukashmir": (14, "JAMMU AND KASHMIR", "STATE"),
    "jharkhand": (15, "JHARKHAND", "STATE"),
    "karnataka": (16, "KARNATAKA", "STATE"),
    "kerala": (17, "KERALA", "STATE"),
    "ladakh": (18, "LADAKH", "UT"),
    "lakshadweep": (19, "LAKSHADWEEP", "UT"),
    "madhyapradesh": (20, "MADHYA PRADESH", "STATE"),
    "maharashtra": (21, "MAHARASHTRA", "STATE"),
    "manipur": (22, "MANIPUR", "STATE"),
    "meghalaya": (23, "MEGHALAYA", "STATE"),
    "mizoram": (24, "MIZORAM", "STATE"),
    "nagaland": (25, "NAGALAND", "STATE"),
    "odisha": (26, "ODISHA", "STATE"),
    "puducherry": (27, "PUDUCHERRY", "UT"),
    "punjab": (28, "PUNJAB", "STATE"),
    "rajasthan": (29, "RAJASTHAN", "STATE"),
    "sikkim": (30, "SIKKIM", "STATE"),
    "tamilnadu": (31, "TAMILNADU", "STATE"),
    "telangana": (32, "TELANGANA", "STATE"),
    "tripura": (33, "TRIPURA", "STATE"),
    "uttarpradesh": (34, "UTTAR PRADESH", "STATE"),
    "uttarakhand": (35, "UTTARAKHAND", "STATE"),
    "westbengal": (36, "WEST BENGAL", "STATE"),
}


@dataclass
class Config:
    source: str
    root: str                      # local source root (folder that holds raster/ and vector/)
    # blob source
    blob_account: str
    blob_container: str
    blob_prefix: str
    blob_sas: str
    # s3 source
    s3_bucket: str
    s3_prefix: str
    since: Optional[datetime]      # only files dated on or after this day
    # canonical asset href base (what we store in STAC, regardless of read source)
    asset_base_url: str
    # stac server
    stac_url: str
    stac_token: str
    # where items are written: the STAC API, or straight into the catalog database
    target: str
    opensearch_host: str
    opensearch_user: str
    opensearch_password: str
    opensearch_verify: bool
    # layer metadata
    layer_config_url: str
    region_id: str
    mapping_csv: Optional[str]
    # parsing / behaviour
    filename_regex: re.Pattern
    date_format: str
    default_bbox: list
    regions: dict                  # region_req_name -> (id, name, type)
    fetch_geometry: bool
    with_pmtiles: bool             # attach sibling .pmtiles as a companion asset
    allow_default_bbox: bool       # permit default-bbox fallback for rasters (not "clean")
    collections_only: bool         # (re)create collections only; skip item posting
    dry_run: bool
    update: bool
    limit: Optional[int]
    workers: int                   # parallel item POSTs
    layers: Optional[set]          # filter to these layer tokens
    states: Optional[set]          # filter to these state tokens
    data_types: set                # which data_types to process
    verbose: bool
    geom_cache: dict = field(default_factory=dict)  # (state, data_type) -> (bbox, geometry, epsg)


def build_config(args) -> Config:
    env = os.environ.get
    asset_base = (
        args.asset_base_url
        or env("ASSET_BASE_URL")
        or DEFAULT_ASSET_BASE_URL
    )
    return Config(
        source=args.source,
        root=args.root or env("LOCAL_ROOT", "./parameters-v3"),
        blob_account=args.blob_account,
        blob_container=args.blob_container,
        blob_prefix=args.blob_prefix.strip("/"),
        blob_sas=(args.blob_sas or env("BLOB_SAS_TOKEN", "")).lstrip("?"),
        s3_bucket=args.s3_bucket,
        s3_prefix=args.s3_prefix.strip("/"),
        since=datetime.strptime(args.since, "%Y%m%d").replace(tzinfo=timezone.utc) if args.since else None,
        asset_base_url=asset_base.rstrip("/"),
        stac_url=(args.stac_url or env("STAC_API_URL", "http://localhost:3000")).rstrip("/"),
        stac_token=args.stac_token or env("STAC_SECRET_TOKEN", ""),
        target=args.target,
        opensearch_host=env("OPENSEARCH_HOST", "").rstrip("/"),
        opensearch_user=env("OPENSEARCH_USERNAME", ""),
        opensearch_password=env("OPENSEARCH_PASSWORD", ""),
        opensearch_verify=env("OPENSEARCH_SSL_REJECT_UNAUTHORIZED", "true").lower() != "false",
        layer_config_url=args.layer_config_url or env(
            "LAYER_CONFIG_URL",
            "https://api-v2-dicra.dev2prod.co/api/v2/getlayerconfig",
        ),
        region_id=str(args.region_id or env("REGION_ID", "11")),
        mapping_csv=args.mapping_csv or env("MAPPING_CSV"),
        filename_regex=re.compile(args.filename_regex),
        date_format=args.date_format,
        default_bbox=DEFAULT_BBOX,
        regions=load_regions(args.regions_csv or env("REGIONS_CSV")),
        fetch_geometry=not args.no_geometry,
        with_pmtiles=not args.no_pmtiles,
        allow_default_bbox=args.allow_default_bbox,
        collections_only=args.collections_only,
        dry_run=args.dry_run,
        update=args.update,
        limit=args.limit,
        workers=max(1, args.workers),
        layers=set(args.layers.split(",")) if args.layers else None,
        states=set(s.strip().lower() for s in args.states.split(",")) if args.states else None,
        data_types=set(args.data_types.split(",")) if args.data_types else set(DATA_TYPES),
        verbose=args.verbose,
    )


# Logging helpers

def log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def vlog(cfg: Config, msg: str) -> None:
    if cfg.verbose:
        log(msg)


# Layer metadata (getlayerconfig API + optional sheet override)

def load_regions(csv_path: Optional[str]) -> dict:
    """State/UT lookup keyed by region_req_name. CSV override columns:
    id, name, type, region_req_name."""
    if not csv_path:
        return dict(REGIONS)
    import csv
    out = {}
    with open(csv_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            token = (row.get("region_req_name") or "").strip().lower()
            if token:
                out[token] = (int(row.get("id") or 0), (row.get("name") or "").strip(),
                              (row.get("type") or "").strip())
    return out or dict(REGIONS)


def load_layer_config(cfg: Config) -> dict:
    """Return {layer_id: layer_dict} from the getlayerconfig API."""
    url = f"{cfg.layer_config_url}?region_id={cfg.region_id}"
    log(f"[layers] fetching {url}")
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    by_id = {str(item["layer_id"]).lower(): item for item in data if item.get("layer_id")}
    log(f"[layers] loaded {len(by_id)} layers")
    apply_sheet_overrides(cfg, by_id)
    return by_id


def apply_sheet_overrides(cfg: Config, layers: dict) -> None:
    """
    Hook for the private "STAC data mapping" Google Sheet.

    The sheet is not publicly accessible, so export it to CSV and pass
    --mapping-csv. Expected (suggested) columns, all optional except layer_id:

        layer_id, stac_collection_id, title, description, license,
        keywords, unit, provider, citation

    Any value present here overrides the API-derived metadata for that layer.
    Adjust the column names below once the real sheet is available.
    """
    if not cfg.mapping_csv:
        return
    import csv
    log(f"[layers] applying sheet overrides from {cfg.mapping_csv}")
    with open(cfg.mapping_csv, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            lid = (row.get("layer_id") or "").strip().lower()
            if not lid:
                continue
            layers.setdefault(lid, {"layer_id": lid})
            for col, val in row.items():
                if val not in (None, ""):
                    layers[lid][f"sheet_{col}"] = val.strip()


# Asset discovery, local filesystem or blob storage

@dataclass(slots=True)
class Asset:
    state: str
    layer: str          # token from filename (usually a layer_id)
    date: datetime
    data_type: str      # raster | district | subdistrict | point
    rel_path: str       # path relative to the prefix root, e.g. raster/odisha_ndvi_20260615.tif
    local_path: Optional[str] = None    # filesystem path when --source local
    pmtiles_rel: Optional[str] = None   # sibling .pmtiles rel_path, if present (vectors)


def parse_filename(cfg: Config, fname: str, data_type: str, rel_path: str,
                   local_path: Optional[str]) -> Optional[Asset]:
    stem = re.sub(r"\.(tif|tiff|geojson|json)$", "", fname, flags=re.IGNORECASE)
    m = cfg.filename_regex.match(stem)
    if not m:
        log(f"[skip] unparseable name: {fname}")
        return None
    gd = m.groupdict()
    try:
        dt = datetime.strptime(gd["date"], cfg.date_format).replace(tzinfo=timezone.utc)
    except ValueError as exc:
        log(f"[skip] bad date in {fname}: {exc}")
        return None
    state = gd["state"].lower()
    state = STATE_ALIASES.get(state, state)
    return Asset(
        state=state,
        layer=gd["layer"].lower(),
        date=dt,
        data_type=data_type,
        rel_path=rel_path,
        local_path=local_path,
    )


def discover_local(cfg: Config) -> Iterator[Asset]:
    for data_type in cfg.data_types:
        subdir, ext, *_ = DATA_TYPES[data_type]
        folder = os.path.join(cfg.root, *subdir.split("/"))
        if not os.path.isdir(folder):
            vlog(cfg, f"[local] no folder {folder}, skipping {data_type}")
            continue
        names = set(os.listdir(folder))
        for fname in sorted(names):
            if not fname.lower().endswith(ext):
                continue
            rel = f"{subdir}/{fname}"
            asset = parse_filename(cfg, fname, data_type, rel, os.path.join(folder, fname))
            if not asset:
                continue
            if cfg.with_pmtiles and ext == ".geojson":
                pm = fname[: -len(".geojson")] + ".pmtiles"
                if pm in names:
                    asset.pmtiles_rel = f"{subdir}/{pm}"
            yield asset


def _blob_list(cfg: Config, prefix: str) -> Iterator[str]:
    """List blob names under a prefix via the Azure REST API + SAS, paginated."""
    base = f"https://{cfg.blob_account}.blob.core.windows.net/{cfg.blob_container}"
    marker = ""
    while True:
        params = {
            "restype": "container", "comp": "list",
            "prefix": prefix, "maxresults": "5000",
        }
        if marker:
            params["marker"] = marker
        url = f"{base}?{cfg.blob_sas}&" + "&".join(f"{k}={v}" for k, v in params.items())
        resp = requests.get(url, timeout=60)
        resp.raise_for_status()
        root = ET.fromstring(resp.text)
        for blob in root.iter("Blob"):
            name = blob.findtext("Name")
            if name:
                yield name
        marker = root.findtext("NextMarker") or ""
        if not marker:
            break


def _discover_listed(cfg: Config, list_names, root: str) -> Iterator[Asset]:
    """Assets of a store that can only be listed (blob container or S3 bucket).
    `list_names(prefix)` yields full names, `root` is the parameters prefix."""
    for data_type in cfg.data_types:
        subdir, ext, *_ = DATA_TYPES[data_type]
        prefix = f"{root}/{subdir}/"
        # direct children only: nested folders and 'raster//x.tif' doubles are not assets
        all_names = [n for n in list_names(prefix) if "/" not in n[len(prefix):]]
        basenames = {n.rsplit("/", 1)[-1] for n in all_names}
        for name in all_names:
            if not name.lower().endswith(ext):
                continue
            fname = name.rsplit("/", 1)[-1]
            asset = parse_filename(cfg, fname, data_type, name[len(root) + 1:], None)
            if not asset:
                continue
            if cfg.with_pmtiles and ext == ".geojson":
                pm = fname[: -len(".geojson")] + ".pmtiles"
                if pm in basenames:
                    asset.pmtiles_rel = f"{subdir}/{pm}"
            yield asset


def discover_blob(cfg: Config) -> Iterator[Asset]:
    if not cfg.blob_sas:
        raise SystemExit("BLOB_SAS_TOKEN is required for --source blob (container is private).")
    return _discover_listed(cfg, lambda prefix: _blob_list(cfg, prefix), cfg.blob_prefix)


def discover_s3(cfg: Config) -> Iterator[Asset]:
    import boto3
    pages = boto3.client("s3").get_paginator("list_objects_v2")

    def list_names(prefix):
        for page in pages.paginate(Bucket=cfg.s3_bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield obj["Key"]
    return _discover_listed(cfg, list_names, cfg.s3_prefix)


def discover(cfg: Config) -> Iterator[Asset]:
    gen = {"local": discover_local, "blob": discover_blob, "s3": discover_s3}[cfg.source](cfg)
    n = 0
    for asset in gen:
        if cfg.states and asset.state not in cfg.states:
            continue
        if cfg.layers and asset.layer not in cfg.layers:
            continue
        if asset.layer in POINT_LAYERS and asset.data_type != "point":
            continue
        if cfg.since and asset.date < cfg.since:
            continue
        yield asset
        n += 1
        if cfg.limit and n >= cfg.limit:
            break


# Geometry

def _walk_coords(obj) -> Iterator[tuple]:
    """Yield (x, y) pairs from any GeoJSON coordinate structure."""
    if isinstance(obj, (list, tuple)):
        if obj and isinstance(obj[0], (int, float)) and len(obj) >= 2:
            yield (obj[0], obj[1])
        else:
            for sub in obj:
                yield from _walk_coords(sub)


def bbox_from_geojson(doc: dict) -> Optional[list]:
    if isinstance(doc.get("bbox"), list) and len(doc["bbox"]) >= 4:
        b = doc["bbox"]
        return [b[0], b[1], b[-2], b[-1]]
    geoms = []
    if doc.get("type") == "FeatureCollection":
        geoms = [f.get("geometry") for f in doc.get("features", []) if f.get("geometry")]
    elif doc.get("type") == "Feature":
        geoms = [doc.get("geometry")]
    else:
        geoms = [doc]
    xs, ys = [], []
    for g in geoms:
        if not g:
            continue
        for x, y in _walk_coords(g.get("coordinates", [])):
            xs.append(x)
            ys.append(y)
    if not xs:
        return None
    return [min(xs), min(ys), max(xs), max(ys)]


def blob_read_url(cfg: Config, rel_path: str) -> str:
    """URL to READ a file: the blob with its SAS when one is configured,
    otherwise the public asset URL stored in the catalog."""
    if not cfg.blob_sas:
        return f"{cfg.asset_base_url}/{rel_path}"
    url = (f"https://{cfg.blob_account}.blob.core.windows.net/"
           f"{cfg.blob_container}/{cfg.blob_prefix}/{rel_path}")
    if cfg.blob_sas:
        url += f"?{cfg.blob_sas}"
    return url


def fetch_vector_bbox(cfg: Config, asset: Asset) -> Optional[list]:
    try:
        if asset.local_path:
            with open(asset.local_path, encoding="utf-8") as fh:
                doc = json.load(fh)
        else:
            r = requests.get(blob_read_url(cfg, asset.rel_path), timeout=120)
            r.raise_for_status()
            doc = r.json()
        return bbox_from_geojson(doc)
    except Exception as exc:  # noqa: BLE001, best-effort geometry
        log(f"[geom] failed for {asset.rel_path}: {exc}")
        return None


def fetch_raster_bbox(cfg: Config, asset: Asset) -> tuple[Optional[list], Optional[int]]:
    """Return (bbox_wgs84, epsg). Requires rasterio; otherwise (None, None)."""
    try:
        import rasterio
        from rasterio.warp import transform_bounds
    except ImportError:
        return None, None
    try:
        if asset.local_path:
            src_path = asset.local_path
        else:
            src_path = "/vsicurl/" + blob_read_url(cfg, asset.rel_path)
        with rasterio.open(src_path) as ds:
            epsg = ds.crs.to_epsg() if ds.crs else None
            b = ds.bounds
            if epsg == 4326:
                wgs = (b.left, b.bottom, b.right, b.top)
            else:
                try:
                    wgs = transform_bounds(ds.crs, "EPSG:4326", b.left, b.bottom, b.right, b.top)
                except Exception:  # noqa: BLE001
                    # Some DiCRA rasters carry a non-transformable EngineeringCRS
                    # variant of Web Mercator. All DiCRA rasters are EPSG:3857,
                    # so fall back to that explicitly.
                    wgs = transform_bounds("EPSG:3857", "EPSG:4326",
                                           b.left, b.bottom, b.right, b.top)
                    epsg = 3857
            return [wgs[0], wgs[1], wgs[2], wgs[3]], epsg
    except Exception as exc:  # noqa: BLE001
        log(f"[geom] raster read failed for {asset.rel_path}: {exc}")
        return None, None


def bbox_to_geometry(bbox: list) -> dict:
    """Valid GeoJSON geometry for a bbox. A zero-area bbox (e.g. a single-point
    vector file) becomes a Point; a line-degenerate bbox is nudged by epsilon so
    OpenSearch's geo_shape mapper accepts the polygon."""
    x0, y0, x1, y1 = bbox
    if x0 == x1 and y0 == y1:
        return {"type": "Point", "coordinates": [x0, y0]}
    eps = 1e-6
    if x0 == x1:
        x1 += eps
    if y0 == y1:
        y1 += eps
    return {
        "type": "Polygon",
        "coordinates": [[[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]],
    }


def resolve_geometry(cfg: Config, asset: Asset) -> tuple[list, dict, Optional[int]]:
    """Return (bbox, geometry, epsg) for an asset, with caching + fallbacks."""
    cache_key = geom_cache_key(asset)
    if cache_key is not None and cache_key in cfg.geom_cache:
        return cfg.geom_cache[cache_key]

    bbox, epsg = None, None
    if cfg.fetch_geometry:
        if asset.data_type == "raster":
            bbox, epsg = fetch_raster_bbox(cfg, asset)
        else:
            bbox = fetch_vector_bbox(cfg, asset)
    if not bbox:
        bbox = list(cfg.default_bbox)
    result = (bbox, bbox_to_geometry(bbox), epsg)

    if cache_key is not None and bbox != cfg.default_bbox:
        cfg.geom_cache[cache_key] = result
    return result


# STAC builders

def asset_href(cfg: Config, asset: Asset) -> str:
    return f"{cfg.asset_base_url}/{asset.rel_path}"


def build_collection(cfg: Config, layer_token: str, layer_meta: Optional[dict],
                     bbox: list, t_start: datetime, t_end: datetime) -> dict:
    meta = layer_meta or {}

    def pick(*keys, default=None):
        for k in keys:
            if meta.get(f"sheet_{k}"):   # sheet override wins
                return meta[f"sheet_{k}"]
        for k in keys:
            if meta.get(k) not in (None, ""):
                return meta[k]
        return default

    fallback_title = layer_token.upper()
    fallback_desc = f"DiCRA {layer_token} layer."
    title = scrub_text(pick("title", "display_name", default=fallback_title)) or fallback_title
    description = scrub_text(
        pick("description", "long_description", "short_description", default=fallback_desc)
    ) or fallback_desc
    coll = {
        "type": "Collection",
        "stac_version": STAC_VERSION,
        "id": pick("stac_collection_id", default=layer_token),
        "title": title,
        "description": description,
        "license": pick("license", default="proprietary"),
        "extent": {
            "spatial": {"bbox": [bbox]},
            "temporal": {"interval": [[
                t_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                t_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            ]]},
        },
        "links": [],
        "keywords": ["dicra", layer_token],
        "summaries": {},
        # DiCRA is the sole provider. Upstream data sources / agencies are
        # intentionally NOT credited anywhere (no sci:citation, source, standards).
        "providers": [{
            "name": "DiCRA",
            "roles": ["producer", "processor", "licensor", "host"],
            "url": "https://dicra.org",
        }],
        "dicra:layer_id": layer_token,
    }
    if pick("unit"):
        coll["summaries"]["dicra:unit"] = [pick("unit")]
    if pick("category_id") is not None:
        coll["dicra:category_id"] = pick("category_id")
    return coll


def build_item(cfg: Config, assets: list, layer_meta: Optional[dict],
               collection_id: str, geoms: dict) -> dict:
    """One Item for the files of one layer + state + date.
    `geoms` maps rel_path -> (bbox, geometry, epsg)."""
    by_type = {a.data_type: a for a in assets}
    base = next(by_type[t] for t in DATA_TYPES if t in by_type)   # raster footprint wins
    bbox, geometry, epsg = geoms[base.rel_path]

    props = {
        "datetime": base.date.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dicra:state": base.state,
        "dicra:layer": base.layer,
    }
    region = cfg.regions.get(base.state)
    if region:
        props["dicra:region_id"] = region[0]
        props["dicra:state_name"] = region[1]
        props["dicra:region_type"] = region[2]
    if layer_meta:
        if layer_meta.get("unit"):
            props["dicra:unit"] = layer_meta["unit"]
        if layer_meta.get("display_name"):
            props["dicra:display_name"] = layer_meta["display_name"]

    stac_exts = []
    if epsg:
        stac_exts.append("https://stac-extensions.github.io/projection/v1.1.0/schema.json")
        props["proj:epsg"] = epsg

    item_assets = {}
    for data_type, (_subdir, _ext, media_type, key) in DATA_TYPES.items():
        asset = by_type.get(data_type)
        if not asset:
            continue
        label = f"{asset.layer} {data_type} {asset.date.date()}"
        item_assets[key] = {
            "href": asset_href(cfg, asset),
            "type": media_type,
            "title": label,
            "roles": ["data"],
        }
        if asset.pmtiles_rel:
            item_assets[f"{key}_tiles"] = {
                "href": f"{cfg.asset_base_url}/{asset.pmtiles_rel}",
                "type": PMTILES_MEDIA_TYPE,
                "title": f"{label} (PMTiles)",
                "roles": ["data", "visual"],
            }

    return {
        "type": "Feature",
        "stac_version": STAC_VERSION,
        "stac_extensions": stac_exts,
        "id": f"{base.state}_{base.layer}_{base.date.strftime('%Y%m%d')}",
        "collection": collection_id,
        "bbox": bbox,
        "geometry": geometry,
        "properties": props,
        "links": [],
        "assets": item_assets,
    }


def merge_into_existing(existing: dict, new: dict) -> dict:
    """Add the new item's assets to the stored item. The footprint, projection
    and properties stay with the better source: the raster, then a vector file,
    then tiles alone. On a tie the new file wins."""
    def source(it):
        keys = it.get("assets", {})
        return 2 if "data" in keys else 1 if any(not k.endswith("_tiles") for k in keys) else 0
    keep, other = (new, existing) if source(new) >= source(existing) else (existing, new)
    assets = {**existing.get("assets", {}), **new["assets"]}
    rank = lambda k: ASSET_ORDER.index(k) if k in ASSET_ORDER else len(ASSET_ORDER)
    props = {k: v for k, v in {**other.get("properties", {}), **keep["properties"]}.items()
             if k not in ("created", "updated")}
    return {**keep, "properties": props, "links": [],
            "assets": {k: assets[k] for k in sorted(assets, key=rank)}}


# STAC server client

class StacClient:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=cfg.workers, pool_maxsize=cfg.workers, max_retries=3)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        if cfg.stac_token:
            self.session.headers["x-api-token"] = cfg.stac_token

    def _post(self, path: str, body: dict) -> requests.Response:
        return self.session.post(f"{self.cfg.stac_url}{path}", json=body, timeout=60)

    def _put(self, path: str, body: dict) -> requests.Response:
        return self.session.put(f"{self.cfg.stac_url}{path}", json=body, timeout=60)

    def create_collection(self, coll: dict) -> str:
        if self.cfg.dry_run:
            return "dry-run"
        r = self._post("/collections", coll)
        if r.status_code not in (200, 201, 409):
            raise RuntimeError(f"collection {coll['id']} -> {r.status_code}: {r.text[:300]}")
        res = "exists" if r.status_code == 409 else "created"
        # The collection doc must be refreshed/searchable before items can be
        # posted (the server validates the collection exists), so wait for it.
        if not self._wait_collection_visible(coll["id"]):
            raise RuntimeError(f"collection {coll['id']} not queryable after create (timeout)")
        return res

    def collection_exists(self, cid: str) -> bool:
        r = self.session.get(f"{self.cfg.stac_url}/collections/{cid}", timeout=30)
        if r.status_code not in (200, 404):
            raise RuntimeError(f"checking collection {cid} -> {r.status_code}: {r.text[:200]}")
        return r.status_code == 200

    def _wait_collection_visible(self, cid: str, attempts: int = 20, delay: float = 1.0) -> bool:
        for _ in range(attempts):
            r = self.session.get(f"{self.cfg.stac_url}/collections/{cid}", timeout=30)
            if r.status_code == 200:
                return True
            time.sleep(delay)
        return False

    def upsert_item(self, item: dict) -> str:
        if self.cfg.dry_run:
            return "dry-run"
        cid, iid = item["collection"], item["id"]
        r = self._post(f"/collections/{cid}/items", item)
        if r.status_code in (200, 201):
            return "created"
        if r.status_code == 409:
            if not self.cfg.update:
                return "exists"
            cur = self.session.get(f"{self.cfg.stac_url}/collections/{cid}/items/{iid}", timeout=60)
            if cur.status_code == 200:
                item = merge_into_existing(cur.json(), item)
            r2 = self._put(f"/collections/{cid}/items/{iid}", item)
            if r2.status_code in (200, 204):
                return "updated"
            raise RuntimeError(f"item {iid} update -> {r2.status_code}: {r2.text[:300]}")
        raise RuntimeError(f"item {iid} -> {r.status_code}: {r.text[:300]}")


class OpenSearchClient:
    """Writes item documents straight into the catalog database. For pipelines
    that run inside the VPC while the public API stays read-only. Items are only
    added or merged, never deleted, and only into collections that already exist."""

    def __init__(self, cfg: Config):
        if not (cfg.opensearch_host and cfg.opensearch_password) and not cfg.dry_run:
            raise SystemExit("--target opensearch needs OPENSEARCH_HOST, OPENSEARCH_USERNAME "
                             "and OPENSEARCH_PASSWORD in the environment.")
        self.cfg = cfg
        self.session = requests.Session()
        # A dropped connection is tried again. If a write was applied and only its
        # answer was lost, the retry comes back as a conflict and upsert_item merges.
        from urllib3.util.retry import Retry
        adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=max(32, cfg.workers),
                                                max_retries=Retry(total=2, backoff_factor=0.5))
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.session.auth = (cfg.opensearch_user, cfg.opensearch_password)
        self.session.verify = cfg.opensearch_verify
        if not cfg.opensearch_verify:      # the database uses a self-signed certificate
            import urllib3
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    # Short timeouts (connect, read): a database that is down must not stall the pipeline that calls us.
    TIMEOUT = (5, 20)

    def _doc(self, index: str, doc_id: str) -> str:
        return f"{self.cfg.opensearch_host}/{index}/_doc/{doc_id}"

    def collection_exists(self, cid: str) -> bool:
        r = self.session.get(self._doc("collections", cid), timeout=self.TIMEOUT)
        if r.status_code not in (200, 404):
            raise RuntimeError(f"checking collection {cid} -> {r.status_code}: {r.text[:200]}")
        return r.status_code == 200

    def create_collection(self, coll: dict) -> str:
        if self.cfg.dry_run:
            return "dry-run"
        if self.collection_exists(coll["id"]):
            return "exists"
        # A new collection needs its item index created with the right mapping,
        # which only the STAC API does. Indexing into a missing index would let
        # the database guess the mapping and break spatial search.
        raise RuntimeError(f"collection {coll['id']} does not exist; create it through the STAC API first")

    def upsert_item(self, item: dict) -> str:
        if self.cfg.dry_run:
            return "dry-run"
        cid, iid = item["collection"], item["id"]
        untimed = lambda d: {**d, "properties": {k: v for k, v in d.get("properties", {}).items()
                                                 if k not in ("created", "updated")}}
        # The files of one item can arrive from several threads at once (the raster
        # and its vectors share an item). Every write is conditional on what was
        # read, and a writer that loses the race reads again and merges.
        for _ in range(10):
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
            cur = self.session.get(self._doc(cid, iid), timeout=self.TIMEOUT)
            if cur.status_code == 200:
                if not self.cfg.update:
                    return "exists"
                hit = cur.json()
                stored = hit["_source"]
                doc, result = merge_into_existing(stored, item), "updated"
                if untimed(doc) == untimed(stored):
                    return "exists"     # the file is already on the item, nothing to write
                created = stored.get("properties", {}).get("created", now)
                guard = {"if_seq_no": hit["_seq_no"], "if_primary_term": hit["_primary_term"]}
            elif cur.status_code == 404 and cur.json().get("found") is False:
                doc, result, created, guard = dict(item), "created", now, {"op_type": "create"}
            else:   # includes a missing index, which must not be created by accident
                raise RuntimeError(f"item {iid} lookup -> {cur.status_code}: {cur.text[:200]}")
            doc["properties"] = {**doc["properties"], "created": created, "updated": now}
            r = self.session.put(self._doc(cid, iid), params=guard, json=doc, timeout=self.TIMEOUT)
            if r.status_code in (200, 201):
                return result
            if r.status_code != 409:
                raise RuntimeError(f"item {iid} write -> {r.status_code}: {r.text[:300]}")
        raise RuntimeError(f"item {iid}: still losing the write race after 10 tries")


def make_client(cfg: Config):
    return OpenSearchClient(cfg) if cfg.target == "opensearch" else StacClient(cfg)


# Orchestration

@dataclass
class CollectionGroup:
    layer: str
    assets: list = field(default_factory=list)
    bbox: Optional[list] = None
    t_start: Optional[datetime] = None
    t_end: Optional[datetime] = None
    item_geoms: dict = field(default_factory=dict)   # rel_path -> (bbox, geometry, epsg)


def _merge_bbox(a: Optional[list], b: list) -> list:
    if not a:
        return list(b)
    return [min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3])]


def preflight(cfg: Config) -> None:
    """Fail fast on conditions that would produce a non-clean ingest."""
    if "raster" in cfg.data_types and cfg.fetch_geometry and not cfg.allow_default_bbox:
        try:
            import rasterio  # noqa: F401
        except ImportError:
            raise SystemExit(
                "rasterio is required for clean raster geometry (rasters are EPSG:3857 "
                "COGs that must be reprojected to WGS84). Install it (pip install rasterio), "
                "or exclude rasters (--data-types district,subdistrict,point), or accept a "
                "fixed bbox with --allow-default-bbox."
            )


def run(cfg: Config) -> int:
    preflight(cfg)
    layer_cfg = load_layer_config(cfg)
    client = make_client(cfg)

    # Pass 1: discover assets, group by layer, compute per-item geometry + extents.
    log(f"[discover] source={cfg.source} data_types={sorted(cfg.data_types)}")
    groups: dict[str, CollectionGroup] = {}
    total = 0
    for asset in discover(cfg):
        total += 1
        grp = groups.setdefault(asset.layer, CollectionGroup(layer=asset.layer))
        grp.assets.append(asset)
        bbox, geometry, epsg = resolve_geometry(cfg, asset)
        grp.item_geoms[asset.rel_path] = (bbox, geometry, epsg)
        grp.bbox = _merge_bbox(grp.bbox, bbox)
        grp.t_start = asset.date if not grp.t_start else min(grp.t_start, asset.date)
        grp.t_end = asset.date if not grp.t_end else max(grp.t_end, asset.date)
        vlog(cfg, f"  + {asset.rel_path}  ({asset.state}/{asset.layer}/{asset.data_type})")
        if total % 1000 == 0:
            log(f"[discover] {total} assets scanned… ({len(cfg.geom_cache)} geometries cached)")

    log(f"[discover] {total} assets across {len(groups)} layers")
    if total == 0:
        log("[done] nothing to ingest")
        return 0

    seen_states = {a.state for g in groups.values() for a in g.assets}
    unknown_states = sorted(s for s in seen_states if s not in cfg.regions)
    if unknown_states:
        log(f"[warn] {len(unknown_states)} state token(s) not in the region lookup "
            f"(ingested without region metadata): {unknown_states}")
    unknown_layers = sorted(l for l in groups if l not in layer_cfg)
    if unknown_layers:
        log(f"[warn] {len(unknown_layers)} layer(s) not in getlayerconfig "
            f"(generic collections): {unknown_layers}")

    # Pass 2: create collections, then items.
    stats = {"coll_created": 0, "coll_exists": 0,
             "items_created": 0, "items_exists": 0, "items_updated": 0, "errors": 0}

    for layer, grp in sorted(groups.items()):
        meta = layer_cfg.get(layer)
        if meta is None:
            log(f"[warn] layer '{layer}' not in layer config, using generic metadata")
        coll = build_collection(cfg, layer, meta, grp.bbox or cfg.default_bbox,
                                grp.t_start, grp.t_end)
        cid = coll["id"]
        by_item: dict = {}                      # (state, date) -> the files of one item
        for asset in grp.assets:
            by_item.setdefault((asset.state, asset.date), []).append(asset)
        try:
            res = client.create_collection(coll)
            stats["coll_created" if res in ("created", "dry-run") else "coll_exists"] += 1
            log(f"[collection] {cid}: {res}  (extent {grp.bbox}, {len(grp.assets)} files, {len(by_item)} items)")
        except Exception as exc:  # noqa: BLE001
            stats["errors"] += 1
            log(f"[error] collection {cid}: {exc}")
            continue

        if cfg.collections_only:
            continue

        def post_one(assets):
            item = build_item(cfg, assets, meta, cid, grp.item_geoms)
            try:
                return ("ok", client.upsert_item(item), item["id"])
            except Exception as exc:  # noqa: BLE001
                return ("err", str(exc), item["id"])

        done = 0
        with ThreadPoolExecutor(max_workers=cfg.workers) as pool:
            for status, res, iid in pool.map(post_one, by_item.values()):
                done += 1
                if status == "err":
                    stats["errors"] += 1
                    log(f"[error] item {iid}: {res}")
                else:
                    key = {"created": "items_created", "dry-run": "items_created",
                           "exists": "items_exists", "updated": "items_updated"}[res]
                    stats[key] += 1
                    vlog(cfg, f"    item {iid}: {res}")
                if done % 500 == 0:
                    log(f"  [{cid}] {done}/{len(by_item)} items posted")

    log("-" * 60)
    mode = "DRY RUN, no writes" if cfg.dry_run else f"wrote to {cfg.stac_url}"
    log(f"[done] {mode}")
    log(f"[done] collections: {stats['coll_created']} created/new, {stats['coll_exists']} existed")
    log(f"[done] items: {stats['items_created']} created, {stats['items_updated']} updated, "
        f"{stats['items_exists']} skipped(existing)")
    log(f"[done] errors: {stats['errors']}")
    return 1 if stats["errors"] else 0


# CLI

def parse_args(argv=None):
    p = argparse.ArgumentParser(description="DiCRA to STAC ETL")
    p.add_argument("--source", choices=["local", "blob", "s3"], default=os.environ.get("ETL_SOURCE", "local"),
                   help="where to find the files: a local folder, the Azure container or the S3 bucket")
    p.add_argument("--root", help="local source root holding raster/ and vector/ (default ./parameters-v3)")
    p.add_argument("--blob-account", default=os.environ.get("BLOB_ACCOUNT", "dicratiler"))
    p.add_argument("--blob-container", default=os.environ.get("BLOB_CONTAINER", "dicra-dev"))
    p.add_argument("--blob-prefix", default=os.environ.get("BLOB_PREFIX", "parameters-v3"))
    p.add_argument("--blob-sas", help="SAS token (or BLOB_SAS_TOKEN env), required for --source blob")
    p.add_argument("--s3-bucket", default=os.environ.get("S3_BUCKET_NAME", "dicratiler"))
    p.add_argument("--s3-prefix", default=os.environ.get("S3_PREFIX", "dicra-dev/parameters-v3"))
    p.add_argument("--since", metavar="YYYYMMDD", help="only files dated on or after this day")
    p.add_argument("--asset-base-url", help="base URL stored in STAC asset hrefs "
                   "(or ASSET_BASE_URL env; default: the CloudFront tiler)")
    p.add_argument("--target", choices=["api", "opensearch"], default=os.environ.get("STAC_TARGET", "api"),
                   help="write through the STAC API (default) or straight into the catalog database "
                        "(OPENSEARCH_HOST, OPENSEARCH_USERNAME, OPENSEARCH_PASSWORD)")
    p.add_argument("--stac-url", help="STAC server base URL (or STAC_API_URL env)")
    p.add_argument("--stac-token", help="write token (or STAC_SECRET_TOKEN env)")
    p.add_argument("--layer-config-url", help="getlayerconfig base URL (or LAYER_CONFIG_URL env)")
    p.add_argument("--region-id", help="region_id for getlayerconfig (or REGION_ID env, default 11)")
    p.add_argument("--mapping-csv", help="CSV export of the STAC mapping sheet (overrides metadata)")
    p.add_argument("--filename-regex",
                   default=os.environ.get("FILENAME_REGEX",
                                          r"^(?P<state>[^_]+)_(?P<layer>.+)_(?P<date>\d{8})$"),
                   help="named-group regex for {state,layer,date} (date = 8 digits)")
    p.add_argument("--date-format", default=os.environ.get("DATE_FORMAT", "%Y%m%d"),
                   help="strptime format for the date token (real data is yyyymmdd => %%Y%%m%%d)")
    p.add_argument("--regions-csv", help="CSV of the state lookup (cols: id,name,type,region_req_name)")
    p.add_argument("--no-pmtiles", action="store_true",
                   help="do not attach sibling .pmtiles as a companion 'tiles' asset")
    p.add_argument("--data-types", help="comma list subset of: raster,district,subdistrict,point")
    p.add_argument("--layers", help="comma list of layer tokens to include (default: all)")
    p.add_argument("--states", help="comma list of state tokens (region_req_name) to include")
    p.add_argument("--limit", type=int, help="cap number of assets (for testing)")
    p.add_argument("--workers", type=int, default=int(os.environ.get("ETL_WORKERS", "12")),
                   help="parallel item POSTs (default 12)")
    p.add_argument("--no-geometry", action="store_true",
                   help="skip reading files for bbox; use default bbox (fast structural run)")
    p.add_argument("--allow-default-bbox", action="store_true",
                   help="permit the fixed fallback bbox for rasters when rasterio is absent "
                        "(NOT a clean ingest)")
    p.add_argument("--update", action="store_true",
                   help="add the files to items that already exist (assets are merged, not replaced)")
    p.add_argument("--collections-only", action="store_true",
                   help="(re)create collections with correct extents/metadata; do not post items")
    p.add_argument("--dry-run", action="store_true", help="discover & build but do not write to STAC")
    p.add_argument("--verbose", "-v", action="store_true")
    return p.parse_args(argv)


def main(argv=None) -> int:
    cfg = build_config(parse_args(argv))
    if cfg.target == "api" and not cfg.dry_run and not cfg.stac_token:
        log("[warn] no STAC_SECRET_TOKEN set, writes will be rejected (403) unless the "
            "server has auth disabled. Use --dry-run to preview.")
    return run(cfg)


if __name__ == "__main__":
    raise SystemExit(main())
