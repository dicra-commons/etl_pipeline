"""
Run SMAP Soil Moisture Pipeline.

Defaults to the current month if no date arguments are provided.
Works on both Linux and Windows.

Usage:
    python run_smap.py                                         # Current month
    python run_smap.py --start-date 20260701 --end-date 20260731
"""

import subprocess
import sys
import argparse
import calendar
from datetime import datetime
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent.parent


def get_current_month_range():
    """Return (start_date, end_date) strings for the current month in YYYYMMDD format."""
    now = datetime.now()
    last_day = calendar.monthrange(now.year, now.month)[1]
    return (
        f"{now.year}{now.month:02d}01",
        f"{now.year}{now.month:02d}{last_day:02d}",
    )


def main():
    default_start, default_end = get_current_month_range()

    parser = argparse.ArgumentParser(
        description="Run SMAP Soil Moisture Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--start-date", default=default_start,
        help="Start date (YYYYMMDD)",
    )
    parser.add_argument(
        "--end-date", default=default_end,
        help="End date (YYYYMMDD)",
    )
    # Cloud upload target is now controlled via CLOUD_TARGET in .env

    args = parser.parse_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "smap_pipeline.py"),
        "--start-date", args.start_date,
        "--end-date", args.end_date,
    ]

    print(f"[run_smap] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()

