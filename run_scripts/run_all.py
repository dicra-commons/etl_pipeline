"""
DICRA Pipeline Orchestrator, runs selected pipelines as subprocesses.

Each pipeline runs in its own process with clean arguments.
Defaults to the current month for all date parameters.
Cloud upload target is controlled via CLOUD_TARGET in .env.
Works on both Linux and Windows.

Usage:
    python run_all.py                                    # Run all pipelines, current month
    python run_all.py --scripts era5,smap                # Run only ERA5 and SMAP
    python run_all.py --dry-run                          # Validate config only
    python run_all.py --continue-on-error                # Don't stop on first failure
"""

import subprocess
import sys
import time
import argparse
import logging
import calendar
from datetime import datetime
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent.parent
RUN_SCRIPTS_DIR = Path(__file__).resolve().parent

PIPELINES = {
    "era5": "run_era5.py",
    "lst": "run_lst.py",
    "sentinel5p": "run_sentinel5p.py",
    "smap": "run_smap.py",
    "firms": "run_firms.py",
    "sentinel2_submit": "run_sentinel2_submit.py",
    "sentinel2_process": "run_sentinel2_process.py",
}


def setup_logging():
    log_dir = SCRIPT_DIR / "logs"
    log_dir.mkdir(exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = log_dir / f"pipeline_{timestamp}.log"

    logger = logging.getLogger("run_all")
    logger.setLevel(logging.INFO)

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(message)s"
    )

    fh = logging.FileHandler(log_file)
    fh.setLevel(logging.INFO)
    fh.setFormatter(formatter)
    logger.addHandler(fh)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(formatter)
    logger.addHandler(ch)

    return logger, log_file


def get_current_month_defaults():
    """Return a dict with current-month date defaults for all pipelines."""
    now = datetime.now()
    last_day = calendar.monthrange(now.year, now.month)[1]
    return {
        "year": now.year,
        "month": now.month,
        "start_date_dash": f"{now.year}-{now.month:02d}-01",
        "end_date_dash": f"{now.year}-{now.month:02d}-{last_day:02d}",
        "start_date_compact": f"{now.year}{now.month:02d}01",
        "end_date_compact": f"{now.year}{now.month:02d}{last_day:02d}",
    }


def build_pipeline_cmd(pipeline_name, defaults):
    """Build the subprocess command list for a given pipeline."""
    runner = RUN_SCRIPTS_DIR / PIPELINES[pipeline_name]
    cmd = [sys.executable, str(runner)]

    if pipeline_name == "era5":
        cmd.extend(["--start-date", defaults["start_date_dash"]])
        cmd.extend(["--end-date", defaults["end_date_dash"]])
    elif pipeline_name == "smap":
        cmd.extend(["--start-date", defaults["start_date_compact"]])
        cmd.extend(["--end-date", defaults["end_date_compact"]])
        cmd.extend(["--year", str(defaults["year"])])
        cmd.extend(["--start-month", str(defaults["month"])])
        cmd.extend(["--end-month", str(defaults["month"])])
    elif pipeline_name == "firms":
        cmd.extend(["--year", str(defaults["year"])])
        cmd.extend(["--start-month", str(defaults["month"])])
        cmd.extend(["--end-month", str(defaults["month"])])
    elif pipeline_name in ("sentinel2_submit", "sentinel2_process"):
        cmd.extend(["--year", str(defaults["year"])])
        cmd.extend(["--month", str(defaults["month"])])

    # Cloud upload target is now controlled via CLOUD_TARGET in .env

    return cmd


def print_summary(results):
    print("\n" + "=" * 55)
    print("PIPELINE EXECUTION SUMMARY")
    print("=" * 55)
    print(f"{'Pipeline':<15} | {'Status':<10} | {'Duration (s)':<15}")
    print("-" * 55)

    all_success = True
    for name, data in results.items():
        status = data["status"]
        duration = data.get("duration", 0)
        dur_str = f"{duration:.2f}" if status != "SKIPPED" else "N/A"
        print(f"{name:<15} | {status:<10} | {dur_str:<15}")
        if status == "FAILED":
            all_success = False

    print("=" * 55 + "\n")
    return all_success


def main():
    parser = argparse.ArgumentParser(
        description="DICRA Pipeline Orchestrator, runs pipelines as subprocesses",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--scripts", type=str, default="all",
        help="Comma-separated list of pipelines to run (era5, lst, sentinel5p, smap, firms). Default: all",
    )
    parser.add_argument(
        "--continue-on-error", action="store_true",
        help="Don't stop on first pipeline failure",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Only print commands, don't execute",
    )
    # Cloud upload target is now controlled via CLOUD_TARGET in .env

    args = parser.parse_args()

    logger, log_file = setup_logging()
    logger.info("Starting DICRA pipeline orchestrator")
    logger.info(f"Log file: {log_file}")

    # Determine which pipelines to run
    if args.scripts.lower() == "all":
        scripts_to_run = list(PIPELINES.keys())
    else:
        scripts_to_run = [s.strip().lower() for s in args.scripts.split(",")]
        invalid = [s for s in scripts_to_run if s not in PIPELINES]
        if invalid:
            logger.error(f"Invalid scripts: {invalid}")
            logger.error(f"Available: {list(PIPELINES.keys())}")
            sys.exit(1)

    logger.info(f"Pipelines selected: {scripts_to_run}")

    defaults = get_current_month_defaults()
    logger.info(
        f"Date defaults: year={defaults['year']}, month={defaults['month']}, "
        f"range={defaults['start_date_dash']} to {defaults['end_date_dash']}"
    )

    if args.dry_run:
        logger.info("--- DRY RUN MODE ---")
        for name in scripts_to_run:
            cmd = build_pipeline_cmd(name, defaults)
            logger.info(f"  [{name}] Would run: {' '.join(cmd)}")
        logger.info("Dry run complete.")
        sys.exit(0)

    # Execute pipelines
    results = {name: {"status": "SKIPPED", "duration": 0} for name in scripts_to_run}

    for name in scripts_to_run:
        cmd = build_pipeline_cmd(name, defaults)
        logger.info(f"--- Starting pipeline: {name} ---")
        logger.info(f"Command: {' '.join(cmd)}")

        start_time = time.time()
        try:
            result = subprocess.run(cmd, cwd=str(SCRIPT_DIR))
            success = result.returncode == 0
        except Exception as e:
            logger.error(f"Pipeline {name} crashed: {e}")
            success = False

        duration = time.time() - start_time

        if success:
            logger.info(f"--- Pipeline {name} SUCCESS ({duration:.2f}s) ---")
            results[name] = {"status": "SUCCESS", "duration": duration}
        else:
            logger.error(f"--- Pipeline {name} FAILED ({duration:.2f}s) ---")
            results[name] = {"status": "FAILED", "duration": duration}
            if not args.continue_on_error:
                logger.warning("Stopping due to failure (use --continue-on-error to override)")
                break

    all_success = print_summary(results)

    if not all_success:
        logger.error("One or more pipelines failed.")
        sys.exit(1)

    logger.info("All pipelines completed successfully.")
    sys.exit(0)


if __name__ == "__main__":
    main()

