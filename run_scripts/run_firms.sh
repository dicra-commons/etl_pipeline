#!/bin/bash
# Run MODIS FIRMS Fire Events Pipeline
# Defaults to current year/month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_firms.sh
#   ./run_firms.sh --year 2026 --start-month 1 --end-month 6
#   ./run_firms.sh --state up
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_firms.py" "$@"
