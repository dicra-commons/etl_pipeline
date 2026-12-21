#!/bin/bash
# Run MODIS LST Pipeline
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_lst.sh
#   ./run_lst.sh --year 2026 --start-month 6 --end-month 8
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_lst.py" "$@"

