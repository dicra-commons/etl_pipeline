#!/usr/bin/env bash
# Run Sentinel-2 Task Submission (Script 1)
# Submits GEE batch export tasks to Google Drive
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

PYTHON="${PYTHON:-python}"

echo "Starting Sentinel-2 GEE Batch Task Submitter..."
"$PYTHON" "$SCRIPT_DIR/sentinel2_submit_tasks.py" "$@"
