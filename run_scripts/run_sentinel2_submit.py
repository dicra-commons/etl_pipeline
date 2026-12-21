"""
Run Sentinel-2 Task Submission (Script 1 Runner).

Dispatches batch export tasks to Google Earth Engine exporting to Google Drive.
Defaults to the current year and current month.

Usage:
    python run_scripts/run_sentinel2_submit.py                             # Current month, all states, all 9 indices (324 tasks)
    python run_scripts/run_sentinel2_submit.py --state dl --indices ndvi   # Single state & index test
    python run_scripts/run_sentinel2_submit.py --check-status              # View status of active/recent GEE tasks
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
        description="Run Sentinel-2 GEE Batch Task Submission",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--year", type=int, default=now.year, help="Year to process")
    parser.add_argument("--month", type=int, default=None, help="Single month (1-12) to process")
    parser.add_argument("--start-month", type=int, default=now.month, help="Start month (1-12)")
    parser.add_argument("--end-month", type=int, default=now.month, help="End month (1-12)")
    parser.add_argument("--state", type=str, default=None, help="Specific state code (e.g. 'up', 'ts') or 'all'")
    parser.add_argument("--indices", type=str, default=None, help="Comma-separated list of indices (e.g. 'ndvi,lai')")
    parser.add_argument("--scale", type=int, default=100, help="GEE export scale in meters")
    parser.add_argument("--drive-folder", type=str, default="DICRA_S2_EXPORTS", help="Google Drive target folder")
    parser.add_argument("--check-status", action="store_true", help="Check and print status of existing GEE tasks")

    args = parser.parse_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "sentinel2_submit_tasks.py"),
        "--year", str(args.year),
    ]

    if args.check_status:
        cmd.append("--check-status")
    else:
        if args.month is not None:
            cmd.extend(["--month", str(args.month)])
        else:
            cmd.extend([
                "--start-month", str(args.start_month),
                "--end-month", str(args.end_month),
            ])

        if args.state:
            cmd.extend(["--state", args.state])
        if args.indices:
            cmd.extend(["--indices", args.indices])
        if args.scale:
            cmd.extend(["--scale", str(args.scale)])
        if args.drive_folder:
            cmd.extend(["--drive-folder", str(args.drive_folder)])

    print(f"[run_sentinel2_submit] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)

if __name__ == "__main__":
    main()
