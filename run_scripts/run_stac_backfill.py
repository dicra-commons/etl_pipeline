#!/usr/bin/env python3
"""
Register files already in S3 into the STAC catalog.

The pipelines register each file as they write it. This covers what was written
before that hook existed. It reads S3 and writes items; it never moves, rewrites
or deletes a file.

It has to run inside the VPC - OpenSearch is on a private address - so it runs as
a Fargate task on the normal ETL image:

    PIPELINE=stac_backfill  ->  entrypoint.sh runs this script

Nothing happens without --execute. Every run is a dry run first, which lists
exactly what it would register and stops.

    # see what one layer-month would do, writes nothing
    --layer lst --year 2026 --month 9

    # do it
    --layer lst --year 2026 --month 9 --execute

Scope it. A whole-bucket run is ~517,000 writes to the catalog that serves
production, and the catalog runs on a small instance.

Re-running is safe: a file that is already registered comes back "unchanged",
so an interrupted run is resumed by running the same command again.

Ordering is deliberate. Rasters go first because an item takes its footprint
from the raster; vectors then merge into the item that already has it. A
.pmtiles with no .geojson beside it on disk would otherwise fall back to a
default bbox.
"""
import argparse
import os
import sys
import time
from collections import Counter

sys.path.insert(0, "/app")

import boto3
from botocore.config import Config

import register_asset

# Raster first: it carries the real footprint that the vectors then merge into.
GROUPS = ["raster/", "vector/district/", "vector/subdistrict/", "vector/point/"]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Backfill already-written S3 files into STAC")
    p.add_argument("--execute", action="store_true",
                   help="actually write. Without it nothing is registered.")
    p.add_argument("--layer", help="one layer, e.g. lst, ndvi, no2")
    p.add_argument("--state", help="one state, e.g. kerala")
    p.add_argument("--year", type=int, help="restrict to a year")
    p.add_argument("--month", type=int, help="restrict to a month (needs --year)")
    p.add_argument("--group", choices=[g.rstrip("/") for g in GROUPS],
                   help="only one of raster, vector/district, vector/subdistrict, vector/point")
    p.add_argument("--limit", type=int, default=0, help="stop after N files (0 = no cap)")
    p.add_argument("--rate", type=float, default=float(os.getenv("BACKFILL_RATE", "8")),
                   help="writes per second. The catalog is a small instance; be kind to it.")
    p.add_argument("--report-every", type=int, default=500)
    return p.parse_args(argv)


# Exactly the extensions the pipelines write. Checked rather than inferred:
# "x.pmtiles-journal" strips to a valid-looking stem and would otherwise be
# offered to the catalog only to be rejected as unusable.
CATALOG_EXT = (".tif", ".geojson", ".pmtiles")


def wanted(name, a):
    """name is {state}_{layer}_{yyyymmdd}.{ext}"""
    if not name.endswith(CATALOG_EXT):
        return False
    stem = name.rsplit(".", 1)[0]
    bits = stem.split("_")
    if len(bits) < 3 or not bits[-1].isdigit() or len(bits[-1]) != 8:
        return False
    state, layer, date = bits[0], "_".join(bits[1:-1]), bits[-1]
    if a.state and state != a.state.lower():
        return False
    if a.layer and layer != a.layer.lower():
        return False
    if a.year and date[:4] != str(a.year):
        return False
    if a.month and date[4:6] != f"{a.month:02d}":
        return False
    return True


def main(argv=None):
    a = parse_args(argv)
    if a.month and not a.year:
        print("--month needs --year", file=sys.stderr)
        return 2

    prefix = os.getenv("S3_PREFIX", "dicra-dev/parameters-v3").strip("/")
    bucket = os.environ["S3_BUCKET_NAME"]
    s3 = boto3.client("s3", config=Config(retries={"max_attempts": 5, "mode": "adaptive"}))
    pager = s3.get_paginator("list_objects_v2")

    groups = [g for g in GROUPS if not a.group or g.rstrip("/") == a.group]
    scope = ", ".join(f"{k}={v}" for k, v in
                      (("layer", a.layer), ("state", a.state),
                       ("year", a.year), ("month", a.month)) if v) or "everything"
    print(f"[backfill] scope: {scope}")
    print(f"[backfill] groups: {', '.join(g.rstrip('/') for g in groups)}")
    print(f"[backfill] mode: {'EXECUTE' if a.execute else 'DRY RUN (nothing is written)'}")

    seen = Counter()
    results = Counter()
    gap = 1.0 / a.rate if a.rate > 0 else 0
    started = time.time()

    for group in groups:
        for page in pager.paginate(Bucket=bucket, Prefix=f"{prefix}/{group}"):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                name = key.rsplit("/", 1)[-1]
                # Keep the shape the pipelines write; skip anything else, including
                # the stray double-slash keys and tippecanoe journals.
                if key != f"{prefix}/{group}{name}" or not wanted(name, a):
                    continue
                seen[group] += 1
                if a.limit and sum(seen.values()) > a.limit:
                    print(f"[backfill] stopping at --limit {a.limit}")
                    return report(seen, results, started, a)
                if not a.execute:
                    if seen[group] <= 3:
                        print(f"  would register {key[len(prefix) + 1:]}")
                    continue
                # local_path is None on purpose: the file is not on this disk, so
                # register_asset reads the footprint from the public link.
                rc = register_asset.register_key(key, None)
                results["skipped" if rc is None else
                        ("ok" if rc == 0 else "failed" if rc == 1 else "unusable")] += 1
                if sum(results.values()) % a.report_every == 0:
                    rate = sum(results.values()) / max(1e-6, time.time() - started)
                    print(f"[backfill] {sum(results.values())} done "
                          f"({dict(results)}) {rate:.1f}/s")
                if gap:
                    time.sleep(gap)

    return report(seen, results, started, a)


def report(seen, results, started, a):
    took = time.time() - started
    print(f"[backfill] matched {sum(seen.values())} files " +
          " ".join(f"{g.rstrip('/')}={n}" for g, n in seen.items()))
    if a.execute:
        print(f"[backfill] BACKFILL_RESULT " +
              " ".join(f"{k}={v}" for k, v in sorted(results.items())) +
              f" seconds={took:.0f}")
        return 1 if results.get("failed") else 0
    print("[backfill] dry run only. Add --execute to write.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
