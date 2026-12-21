"""
Run NOAA GFS Daily Livestock THI Pipeline.

Defaults to the latest available GFS 00z run.
Works on both Linux and Windows.

Usage:
    python run_gfs_thi.py                            # Default: latest available run
    python run_gfs_thi.py --date 2026-01-22          # Specific date
    python run_gfs_thi.py --max-days-back 5          # Search up to 5 days back
"""

import argparse
import subprocess
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(
        description="Run NOAA GFS Daily Livestock THI Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--date", type=str, default=None,
        help="Target processing date in YYYY-MM-DD format (default: today UTC)",
    )
    parser.add_argument(
        "--max-days-back", type=int, default=3,
        help="Maximum days back to search for available GFS 00z runs",
    )
    parser.add_argument(
        "--shapefile", type=str, default=None,
        help="Path to India boundary shapefile (default: auto-detected)",
    )
    parser.add_argument(
        "--cloud-target", "--storage-provider",
        dest="cloud_target",
        type=str,
        default=None,
        choices=["azure", "s3", "both"],
        help="Cloud storage target: 'azure', 's3', or 'both'",
    )
    parser.add_argument(
        "--output-dir", type=str, default=None,
        help="Working directory for output files",
    )
    parser.add_argument(
        "--keep-temp", action="store_true",
        help="Retain downloaded and generated temporary files",
    )

    args, unknown = parser.parse_known_args()

    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "gfs_thi_pipeline.py"),
    ]

    if args.date:
        cmd.extend(["--date", args.date])
    if args.max_days_back != 3:
        cmd.extend(["--max-days-back", str(args.max_days_back)])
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

    print(f"[run_gfs_thi] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
