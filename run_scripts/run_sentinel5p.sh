#!/bin/bash
# Run Sentinel-5P Pipeline
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_sentinel5p.sh
#   ./run_sentinel5p.sh --year 2026 --start-month 6 --end-month 8
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_sentinel5p.py" "$@"

