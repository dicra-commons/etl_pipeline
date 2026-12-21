#!/usr/bin/env bash
# Container entrypoint for a single DiCRA ETL pipeline run.
#   PIPELINE   era5 | lst | sentinel2 | sentinel5p | smap | all   (required)
#   PERIOD     previous (default for others) | current (default for era5)
#   MAX_RUNTIME_SECONDS  hard kill after this long (default 6h)
#   SHARD_INDEX / SHARD_COUNT   split the 36 states round-robin across parallel
#     tasks (lst, sentinel5p, sentinel2 only). Defaults to a single shard.
# Config bootstrap: .env and the GEE service-account key are pulled from S3 at
# start-up so credentials never live in the image. Container env vars still win,
# python-dotenv does not override anything already exported.
set -uo pipefail

: "${PIPELINE:?PIPELINE must be set}"
: "${CONFIG_BUCKET:?CONFIG_BUCKET must be set}"
CONFIG_PREFIX="${CONFIG_PREFIX:-etl}"
if [ -z "${PERIOD:-}" ]; then
  if [ "$PIPELINE" = "era5" ]; then
    PERIOD="current"
  else
    PERIOD="previous"
  fi
fi
MAX_RUNTIME_SECONDS="${MAX_RUNTIME_SECONDS:-21600}"
SHARD_INDEX="${SHARD_INDEX:-0}"
SHARD_COUNT="${SHARD_COUNT:-1}"

echo "DICRA_START pipeline=${PIPELINE} period=${PERIOD} shard=${SHARD_INDEX}/${SHARD_COUNT} image=${IMAGE_TAG:-unknown}"

# env bootstrap
# boto3 is already a dependency, so no aws-cli in the image.
python3 - <<'PY' || exit 90
import os, sys, boto3, botocore

bucket = os.environ["CONFIG_BUCKET"]
prefix = os.environ.get("CONFIG_PREFIX", "etl").strip("/")
s3 = boto3.client("s3")

# Lines the container must own, whatever a pasted .env happens to contain:
# Windows paths that do not exist here, and long-lived AWS keys that would
# shadow the ECS task role.
STRIP = ("PROJ_LIB=", "BASE_DIR=", "AWS_ACCESS_KEY_ID=", "AWS_SECRET_ACCESS_KEY=",
         "AWS_SESSION_TOKEN=")


def pull(key, dest, required):
    try:
        s3.download_file(bucket, f"{prefix}/{key}", dest)
    except botocore.exceptions.ClientError as e:
        if required:
            print(f"BOOTSTRAP_FATAL missing s3://{bucket}/{prefix}/{key}: {e}", file=sys.stderr)
            sys.exit(1)
        print(f"BOOTSTRAP_SKIP s3://{bucket}/{prefix}/{key} not present")
        return False
    print(f"BOOTSTRAP_OK s3://{bucket}/{prefix}/{key} -> {dest}")
    return True

pull(".env", "/app/.env", required=True)
pull("gee-service-account.json", "/app/gee-key.json", required=False)

with open("/app/.env") as fh:
    kept = [ln for ln in fh if not ln.lstrip().startswith(STRIP)]
with open("/app/.env", "w") as fh:
    fh.writelines(kept)
print(f"BOOTSTRAP_ENV {len(kept)} lines kept, {len(STRIP)} keys reserved for the task")
PY

# boundary geojsons
# ~385MB of state/district/subdistrict polygons live in S3, not the image, so a
# boundary change needs no rebuild. In-region transfer is free and parallel.
python3 - <<'GEO' || exit 92
import os, sys, boto3
from concurrent.futures import ThreadPoolExecutor

bucket = os.environ["CONFIG_BUCKET"]
dest_root = "/app/geojsons"
s3 = boto3.client("s3")

keys, tok = [], None
while True:
    kw = {"Bucket": bucket, "Prefix": "geojsons/"}
    if tok:
        kw["ContinuationToken"] = tok
    r = s3.list_objects_v2(**kw)
    keys += [(o["Key"], o["Size"]) for o in r.get("Contents", []) if not o["Key"].endswith("/")]
    tok = r.get("NextContinuationToken")
    if not tok:
        break

if not keys:
    print(f"BOUNDARY_FATAL nothing under s3://{bucket}/geojsons/", file=sys.stderr)
    sys.exit(1)


def pull(item):
    key, size = item
    dest = os.path.join(dest_root, key[len("geojsons/"):])
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest) and os.path.getsize(dest) == size:
        return 0
    boto3.client("s3").download_file(bucket, key, dest)
    return size


with ThreadPoolExecutor(max_workers=16) as pool:
    total = sum(pool.map(pull, keys))
print(f"BOUNDARY_OK {len(keys)} files, {total/1e6:.0f} MB from s3://{bucket}/geojsons/")
GEO

# Point the pipelines at the key we just pulled. Exported here, so it takes
# precedence over whatever the .env says about a Windows path.
if [ -f /app/gee-key.json ]; then
  export GEE_SERVICE_ACCOUNT_KEY_FILE=/app/gee-key.json
fi
mkdir -p "${BASE_DIR:-/data}"

# dispatch
mapfile -t PERIOD_ARGS < <(python3 /app/docker/period_args.py "$PIPELINE" "$PERIOD")
RUNNER="/app/run_scripts/run_${PIPELINE}.py"
[ -f "$RUNNER" ] || { echo "DICRA_RESULT status=FAILED pipeline=${PIPELINE} exit=91 reason=no-such-pipeline"; exit 91; }

SHARD_ARGS=()
if [ "$SHARD_COUNT" -gt 1 ]; then
  SHARD_ARGS=(--shard-index "$SHARD_INDEX" --shard-count "$SHARD_COUNT")
fi

echo "DICRA_CMD ${RUNNER} ${PERIOD_ARGS[*]} ${SHARD_ARGS[*]} $*"
START=$(date +%s)
timeout --signal=TERM --kill-after=120 "$MAX_RUNTIME_SECONDS" \
  python3 "$RUNNER" "${PERIOD_ARGS[@]}" "${SHARD_ARGS[@]}" "$@"
CODE=$?
DURATION=$(( $(date +%s) - START ))

[ "$CODE" -eq 0 ] && STATUS=SUCCESS || STATUS=FAILED
[ "$CODE" -eq 124 ] && STATUS=TIMEOUT
# Final marker line, the dashboard reads this to report run outcome long after
# ECS has forgotten the task.
echo "DICRA_RESULT status=${STATUS} pipeline=${PIPELINE} shard=${SHARD_INDEX}/${SHARD_COUNT} exit=${CODE} duration_s=${DURATION}"
exit "$CODE"
