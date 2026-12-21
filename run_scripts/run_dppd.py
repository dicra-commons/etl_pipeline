"""
Run DPPD Pipeline.

Defaults to the current year and current month if no arguments are provided.
Works on both Linux and Windows.

Usage:
    python run_dppd.py                                          # Current month, all states, all 5 indices
    python run_dppd.py --year 2026 --month 12 --state up
    python run_dppd.py --indices evi,ndvi,soilm --source zarr
    python run_dppd.py --source local --input-dir D:\\downloaded_indices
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
        description="Run DPPD Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--year", type=int, default=now.year, help="Target year")
    parser.add_argument("--month", type=int, default=now.month, help="Target month (1-12)")
    parser.add_argument("--date", type=str, default=None, help="Explicit output date YYYYMMDD")
    parser.add_argument("--state", type=str, default=None, help="Specific state code or name (e.g. 'up', 'ts')")
    parser.add_argument(
        "--indices", type=str, default=None,
        help="Comma-separated list of indices: evi,lai,ndvi,ndwi,soilm (or ssm)",
    )
    parser.add_argument(
        "--source", type=str, default="auto",
        choices=["auto", "zarr", "s3_tif", "local"],
        help="Input monthly raster source",
    )
    parser.add_argument("--input-dir", type=str, default=None, help="Local directory of monthly rasters")
    parser.add_argument("--skip-zonal", action="store_true", help="Skip district/subdistrict zonal statistics")
    parser.add_argument("--shard-index", type=int, default=0)
    parser.add_argument("--shard-count", type=int, default=1)

    args = parser.parse_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "dppd_pipeline.py"),
        "--year", str(args.year),
        "--month", str(args.month),
        "--source", args.source,
    ]

    if args.date:
        cmd.extend(["--date", args.date])
    if args.state:
        cmd.extend(["--state", args.state])
    if args.indices:
        cmd.extend(["--indices", args.indices])
    if args.input_dir:
        cmd.extend(["--input-dir", args.input_dir])
    if args.skip_zonal:
        cmd.append("--skip-zonal")
    if args.shard_count > 1:
        cmd.extend(["--shard-index", str(args.shard_index),
                    "--shard-count", str(args.shard_count)])

    print(f"[run_dppd] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
