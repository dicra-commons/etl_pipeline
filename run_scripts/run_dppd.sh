#!/bin/bash
# Run DPPD Pipeline
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_dppd.sh
#   ./run_dppd.sh --year 2026 --month 12 --indices evi,ndvi
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_dppd.py" "$@"
