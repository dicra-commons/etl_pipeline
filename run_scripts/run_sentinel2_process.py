"""
Run Sentinel-2 Google Drive Processing (Script 2 Runner).

Verifies 324 expected files in Google Drive, processes COGs, updates Zarr,
computes zonal stats, converts PMTiles, uploads to cloud, and cleans up Drive.

Usage:
    python run_scripts/run_sentinel2_process.py                    # Process current month from default Google Drive
    python run_scripts/run_sentinel2_process.py --year 2026 --month 6
    python run_scripts/run_sentinel2_process.py --input-dir "G:/My Drive/DICRA_S2_EXPORTS"
"""

import subprocess
import sys
import argparse
from datetime import datetime
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent.parent

def main():
    now = datetime.now()

    parser = argparse.ArgumentParser(
        description="Run Sentinel-2 Google Drive Ingestion & Processing",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--input-dir", type=str, default=None, help="Google Drive / downloaded files directory")
    parser.add_argument("--year", type=int, default=now.year, help="Year to process")
    parser.add_argument("--month", type=int, default=now.month, help="Month to process (1-12)")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip zonal statistics calculation")
    parser.add_argument("--keep-drive-files", action="store_true", help="Do not delete files from Google Drive after processing")

    args = parser.parse_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "sentinel2_process_drive.py"),
        "--year", str(args.year),
        "--month", str(args.month),
    ]

    if args.input_dir:
        cmd.extend(["--input-dir", str(args.input_dir)])
    if args.skip_zonal:
        cmd.append("--skip-zonal")
    if args.keep_drive_files:
        cmd.append("--keep-drive-files")

    print(f"[run_sentinel2_process] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)

if __name__ == "__main__":
    main()
