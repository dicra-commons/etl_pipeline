#!/bin/bash
# Run SMAP Soil Moisture Pipeline
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_smap.sh
#   ./run_smap.sh --start-date 20260701 --end-date 20260731
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_smap.py" "$@"

