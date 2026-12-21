#!/bin/bash
# Run Sentinel-2 Pipeline
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_sentinel2.sh
#   ./run_sentinel2.sh --year 2026 --start-month 6 --end-month 8
#   ./run_sentinel2.sh --state up --indices ndvi,lai
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_sentinel2.py" "$@"

