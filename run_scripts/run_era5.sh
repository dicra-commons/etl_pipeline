#!/bin/bash
# Run ERA5 Daily Statistics Pipeline
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_era5.sh
#   ./run_era5.sh --start-date 2026-07-01 --end-date 2026-07-31
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_era5.py" "$@"

