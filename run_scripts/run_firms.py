"""
Run MODIS FIRMS Fire Events Pipeline.

Defaults to the current year. Custom date ranges, states, and sources can be provided.
Works on both Linux and Windows.

Usage:
    python run_firms.py                                   # Current year, all states
    python run_firms.py --year 2026 --start-month 1 --end-month 6
    python run_firms.py --state up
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
        description="Run MODIS FIRMS Fire Events Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--year", type=int, default=now.year,
        help="Year to process",
    )
    parser.add_argument(
        "--start-month", type=int, default=None,
        help="Start month (1-12)",
    )
    parser.add_argument(
        "--end-month", type=int, default=None,
        help="End month (1-12)",
    )
    parser.add_argument(
        "--start-date", type=str, default=None,
        help="Start date in YYYY-MM-DD or YYYYMMDD format",
    )
    parser.add_argument(
        "--end-date", type=str, default=None,
        help="End date in YYYY-MM-DD or YYYYMMDD format",
    )
    parser.add_argument(
        "--state", type=str, default="all",
        help="State code to process (e.g. 'up', 'mh') or 'all'",
    )
    parser.add_argument(
        "--source", type=str, default="MODIS_SP",
        help="NASA FIRMS dataset source (e.g. 'MODIS_SP', 'MODIS_NRT')",
    )
    parser.add_argument(
        "--skip-download", action="store_true",
        help="Skip download if CSV already exists",
    )
    parser.add_argument(
        "--skip-pmtiles", action="store_true",
        help="Skip PMTiles conversion",
    )
    parser.add_argument(
        "--skip-upload", action="store_true",
        help="Skip cloud uploads",
    )

    args, unknown = parser.parse_known_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "modis_firms_fire_pipeline.py"),
        "--year", str(args.year),
        "--state", str(args.state),
        "--source", str(args.source),
    ]

    if args.start_month is not None:
        cmd.extend(["--start-month", str(args.start_month)])
    if args.end_month is not None:
        cmd.extend(["--end-month", str(args.end_month)])
    if args.start_date:
        cmd.extend(["--start-date", args.start_date])
    if args.end_date:
        cmd.extend(["--end-date", args.end_date])
    if args.skip_download:
        cmd.append("--skip-download")
    if args.skip_pmtiles:
        cmd.append("--skip-pmtiles")
    if args.skip_upload:
        cmd.append("--skip-upload")

    if unknown:
        cmd.extend(unknown)

    print(f"[run_firms] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
