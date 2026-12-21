#!/bin/bash
# Unified Runner for Livestock THI Pipelines (ERA5-Land & GFS)
# Usage:
#   ./run_thi.sh --pipeline era5
#   ./run_thi.sh --pipeline gfs
#   ./run_thi.sh --pipeline all
#   ./run_thi.sh --date 2026-01-22
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_thi.py" "$@"
