"""
Unified Runner for Livestock THI Pipelines (ERA5-Land & GFS).

Allows running ERA5-Land THI, GFS THI, or both pipelines sequentially.
Works on both Linux and Windows.

Usage:
    python run_thi.py --pipeline era5                # Run only ERA5 THI
    python run_thi.py --pipeline gfs                 # Run only GFS THI
    python run_thi.py --pipeline all                 # Run both pipelines (default)
    python run_thi.py --date 2026-01-22              # Process specific date
"""

import argparse
import subprocess
import sys
from pathlib import Path

RUN_SCRIPTS_DIR = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(
        description="Unified Runner for Livestock THI Pipelines",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--pipeline",
        type=str,
        choices=["era5", "gfs", "all"],
        default="all",
        help="Which pipeline to execute: 'era5', 'gfs', or 'all'",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target processing date in YYYY-MM-DD format",
    )
    parser.add_argument(
        "--shapefile",
        type=str,
        default=None,
        help="Path to India boundary shapefile (default: auto-detected)",
    )
    parser.add_argument(
        "--cloud-target", "--storage-provider",
        dest="cloud_target",
        type=str,
        default=None,
        choices=["azure", "s3", "both"],
        help="Cloud storage destination: 'azure', 's3', or 'both'",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=None,
        help="Custom working directory for outputs",
    )
    parser.add_argument(
        "--keep-temp",
        action="store_true",
        help="Retain downloaded and intermediate files",
    )

    args, unknown = parser.parse_known_args()

    pipelines_to_run = []
    if args.pipeline in ["era5", "all"]:
        pipelines_to_run.append(("ERA5-Land THI", "run_era5_thi.py"))
    if args.pipeline in ["gfs", "all"]:
        pipelines_to_run.append(("NOAA GFS THI", "run_gfs_thi.py"))

    exit_code = 0
    for name, script_name in pipelines_to_run:
        print(f"\n{'=' * 60}")
        print(f"▶ Starting {name}...")
        print(f"{'=' * 60}")

        cmd = [sys.executable, str(RUN_SCRIPTS_DIR / script_name)]
        if args.date:
            cmd.extend(["--date", args.date])
        if args.shapefile:
            cmd.extend(["--shapefile", args.shapefile])
        if args.cloud_target:
            cmd.extend(["--cloud-target", args.cloud_target])
        if args.output_dir:
            cmd.extend(["--output-dir", args.output_dir])
        if args.keep_temp:
            cmd.append("--keep-temp")
        if unknown:
            cmd.extend(unknown)

        res = subprocess.run(cmd)
        if res.returncode != 0:
            print(f"{name} failed with exit code {res.returncode}")
            exit_code = res.returncode
        else:
            print(f"{name} completed successfully")

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
