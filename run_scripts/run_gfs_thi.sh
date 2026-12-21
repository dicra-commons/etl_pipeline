#!/bin/bash
# Run NOAA GFS Daily Livestock THI Pipeline
# Defaults to latest available run.
# Usage:
#   ./run_gfs_thi.sh
#   ./run_gfs_thi.sh --date 2026-01-22
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_gfs_thi.py" "$@"
