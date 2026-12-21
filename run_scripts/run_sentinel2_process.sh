#!/usr/bin/env bash
# Run Sentinel-2 Google Drive Processing (Script 2)
# Ingests, clips, creates COGs, updates Zarr, zonal stats, and cleans Drive
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

PYTHON="${PYTHON:-python}"

echo "Starting Sentinel-2 Google Drive Processing..."
"$PYTHON" "$SCRIPT_DIR/sentinel2_process_drive.py" "$@"
