#!/bin/bash
# Run ERA5-Land Daily Livestock THI Pipeline
# Defaults to latest available data (~6 days ago).
# Usage:
#   ./run_era5_thi.sh
#   ./run_era5_thi.sh --date 2026-01-22
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_era5_thi.py" "$@"
