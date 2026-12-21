#!/bin/bash
# Run All DICRA Pipelines (Orchestrator)
# Defaults to current month. Pass custom args if needed.
# Cloud target is controlled via CLOUD_TARGET in .env
# Usage:
#   ./run_all.sh                                    # All pipelines
#   ./run_all.sh --scripts era5,smap                # Specific pipelines
#   ./run_all.sh --dry-run                          # Validate only
#   ./run_all.sh --continue-on-error                # Don't stop on failure
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$SCRIPT_DIR/run_all.py" "$@"

