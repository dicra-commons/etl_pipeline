#!/usr/bin/env python3
"""
Register ONE newly written DiCRA file into its STAC item.

The catalog holds one Item per layer + state + date. Each file adds only itself
as an asset to that item, which is created if it is missing:

    raster/{state}_{layer}_{yyyymmdd}.tif                          -> data
    vector/{district|subdistrict|point}/{...}.geojson              -> district | subdistrict | point
    vector/{district|subdistrict|point}/{...}.pmtiles              -> district_tiles | ...

Registering the same file again changes nothing. Files of one item may be
registered in any order and from several threads at once.

From a pipeline, right after a file has been written to S3:

    import register_asset
    register_asset.register_key(s3_key, local_path)   # None when the key is not a catalog file

It never raises: a failure is logged, counted and returned, and after
MAX_STRIKES failures in a row registration is switched off for the rest of the
process so a database that is down cannot stall the pipeline. A line
`STAC_RESULT registered=.. unchanged=.. failed=..` is logged when the process ends.

Env:
  STAC_TARGET         api (default) writes through the STAC API; opensearch writes
                      straight into the catalog database from inside the VPC
  STAC_API_URL        target api: e.g. https://dicra.nabard.org/api-stac
  STAC_SECRET_TOKEN   target api: write token (sent as x-api-token)
  OPENSEARCH_HOST, OPENSEARCH_USERNAME, OPENSEARCH_PASSWORD
                      target opensearch; OPENSEARCH_SSL_REJECT_UNAUTHORIZED=false
                      for the self-signed certificate
  ASSET_BASE_URL      public base of the files, stored in the asset links
  S3_PREFIX           key prefix of the catalog files (default dicra-dev/parameters-v3)
  LAYER_CONFIG_URL    getlayerconfig API, read once per process for unit and display name
  BLOB_SAS_TOKEN      only when geometry must be read from a private blob. Without
                      it a file that is not on disk is read from its public link.

Command line:
  python register_asset.py --data-type raster \
    --href "https://d3jnlkrsl22dlr.cloudfront.net/dicra-dev/parameters-v3/raster/odisha_ndvi_20260701.tif"

  python register_asset.py --data-type district \
    --href "https://d3jnlkrsl22dlr.cloudfront.net/dicra-dev/parameters-v3/vector/district/odisha_ndvi_20260701.geojson" \
    --local-path ./odisha_ndvi_20260701.geojson
"""
import argparse
import atexit
import os
import re
import threading

import ingest_stac as e  # same directory

MAX_STRIKES = 20
STATS = {"registered": 0, "unchanged": 0, "failed": 0}
_LOCK = threading.Lock()
_CTX = {}   # built once per process: config, client, layer metadata, known collections

# Catalog files, relative to the prefix. Everything else (RASTER_4326, zarr, ...) is not registered.
_CATALOG_FILE = re.compile(
    r"^(?:(raster)/[^/]+\.tif|vector/(district|subdistrict|point)/[^/]+\.(?:geojson|pmtiles))$")


def _ctx() -> dict:
    with _LOCK:
        if not _CTX:
            _CTX.update(collections=set(), strikes=0)
            try:
                cfg = e.build_config(e.parse_args(["--source", "blob"]))
                cfg.update = True   # a file joins the item of its layer + state + date
                _CTX.update(cfg=cfg, client=e.make_client(cfg))
            except (Exception, SystemExit) as exc:   # bad or missing settings: say it once, not once per file
                _CTX["off"] = str(exc)
                e.log(f"[error] STAC registration is off for this run: {exc}")
                return _CTX
            try:
                _CTX["layers"] = e.load_layer_config(cfg)
            except Exception as exc:  # noqa: BLE001, metadata is optional, the item is not
                e.log(f"[warn] layer config unavailable ({exc}); items are written without unit and display name")
                _CTX["layers"] = {}
        return _CTX


@atexit.register
def _summary() -> None:
    if any(STATS.values()):
        e.log("STAC_RESULT " + " ".join(f"{k}={v}" for k, v in STATS.items()))


def _done(ctx: dict, outcome: str) -> int:
    with _LOCK:
        STATS[outcome] += 1
        ctx["strikes"] = ctx["strikes"] + 1 if outcome == "failed" else 0
        if ctx["strikes"] >= MAX_STRIKES and "off" not in ctx:
            ctx["off"] = f"{MAX_STRIKES} failures in a row"
            e.log(f"[error] STAC registration is off for the rest of this run: {ctx['off']}")
    return 1 if outcome == "failed" else 0


def register(rel_path: str, data_type: str, local_path: str = None) -> int:
    """Add the file at `rel_path` (relative to the prefix) to its item.
    Returns 0 done, 1 error, 2 not a registrable file."""
    ctx = _ctx()
    if "off" in ctx:
        return _done(ctx, "failed")
    cfg = ctx["cfg"]
    tiles = rel_path.endswith(".pmtiles")
    vector_rel = rel_path[: -len(".pmtiles")] + ".geojson" if tiles else rel_path
    asset = e.parse_filename(cfg, vector_rel.rsplit("/", 1)[-1], data_type, vector_rel, local_path)
    if asset is None or (tiles and data_type == "raster"):
        e.log(f"[error] could not read '{rel_path}' as {{state}}_{{layer}}_{{yyyymmdd}}")
        return 2
    if asset.layer in e.POINT_LAYERS and data_type != "point":
        e.log(f"[error] '{asset.layer}' is a point layer, only vector/point files are registered")
        return 2
    try:
        if tiles:
            # The footprint of a tiles file is read from the .geojson beside it on disk.
            # Without one the item keeps the footprint it has, or starts with the default.
            asset.pmtiles_rel = rel_path
            sibling = local_path[: -len(".pmtiles")] + ".geojson" if local_path else ""
            asset.local_path = sibling if os.path.exists(sibling) else None
        if tiles and not asset.local_path:
            geom = (list(cfg.default_bbox), e.bbox_to_geometry(cfg.default_bbox), None)
        else:
            geom = e.resolve_geometry(cfg, asset)
        meta = ctx["layers"].get(asset.layer)
        item = e.build_item(cfg, [asset], meta, asset.layer, {asset.rel_path: geom})
        if tiles:
            del item["assets"][e.DATA_TYPES[data_type][3]]   # only the tiles file is new

        client = ctx["client"]
        if asset.layer not in ctx["collections"]:
            # Through the API a brand-new layer is created on its first file;
            # the direct writer refuses, see OpenSearchClient.
            if not client.collection_exists(asset.layer):
                client.create_collection(e.build_collection(cfg, asset.layer, meta, geom[0], asset.date, asset.date))
                e.log(f"[collection] {asset.layer}: created (new layer)")
            ctx["collections"].add(asset.layer)
        res = client.upsert_item(item)
    except Exception as exc:  # noqa: BLE001, the caller's pipeline must keep running
        e.log(f"[error] STAC register failed for {rel_path}: {exc}")
        return _done(ctx, "failed")
    return _done(ctx, "unchanged" if res == "exists" else "registered")


def register_key(s3_key: str, local_path: str = None):
    """For upload hooks: register the file just written to S3 under `s3_key`.
    Returns None for keys that are not catalog files, else the result of register()."""
    prefix = os.environ.get("S3_PREFIX", "dicra-dev/parameters-v3").strip("/") + "/"
    m = _CATALOG_FILE.match(s3_key[len(prefix):]) if s3_key.startswith(prefix) else None
    if not m:
        return None
    return register(s3_key[len(prefix):], m.group(1) or m.group(2), local_path)


def derive_rel_path(cfg, href: str) -> str:
    """Path relative to the prefix, e.g. 'raster/odisha_ndvi_20260701.tif'."""
    marker = f"/{cfg.blob_prefix}/"
    if marker in href:
        return href.split(marker, 1)[1].split("?", 1)[0]
    return href.rsplit("/", 1)[-1]  # bare filename fallback


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Register one new DiCRA file in its STAC item")
    ap.add_argument("--href", required=True, help="full public URL of the new file")
    ap.add_argument("--data-type", required=True, choices=list(e.DATA_TYPES),
                    help="raster | district | subdistrict | point")
    ap.add_argument("--local-path", help="local copy to read the footprint from")
    ap.add_argument("--no-pmtiles", action="store_true",
                    help="kept for compatibility; a .geojson never adds its .pmtiles, register that file itself")
    ap.add_argument("--update", action="store_true",
                    help="kept for compatibility; a registration always merges into the existing item")
    args = ap.parse_args(argv)

    ctx = _ctx()
    if "off" in ctx:
        return 1
    cfg = ctx["cfg"]
    if cfg.target == "api" and not cfg.stac_token:
        e.log("[warn] STAC_SECRET_TOKEN not set, the write will be rejected (403).")
    rc = register(derive_rel_path(cfg, args.href), args.data_type, args.local_path)
    e.log(f"[item] {args.href} -> {['done', 'error', 'not registrable'][rc]}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
