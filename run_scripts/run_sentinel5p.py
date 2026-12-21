"""
Run Sentinel-5P Pipeline.

Defaults to the current year and current month if no arguments are provided.
Works on both Linux and Windows.

Usage:
    python run_sentinel5p.py                                    # Current month
    python run_sentinel5p.py --year 2026 --start-month 6 --end-month 8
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
        description="Run Sentinel-5P Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--year", type=int, default=now.year,
        help="Year to process",
    )
    parser.add_argument(
        "--start-month", type=int, default=now.month,
        help="Start month (1-12)",
    )
    parser.add_argument(
        "--end-month", type=int, default=now.month,
        help="End month (1-12)",
    )
    # Cloud upload target is now controlled via CLOUD_TARGET in .env

    parser.add_argument("--shard-index", type=int, default=0)
    parser.add_argument("--shard-count", type=int, default=1)

    args = parser.parse_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "sentinel5p_pipeline.py"),
        "--year", str(args.year),
        "--start-month", str(args.start_month),
        "--end-month", str(args.end_month),
    ]

    if args.shard_count > 1:
        cmd.extend(["--shard-index", str(args.shard_index),
                    "--shard-count", str(args.shard_count)])

    print(f"[run_sentinel5p] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()

