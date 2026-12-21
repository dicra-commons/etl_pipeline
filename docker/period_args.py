"""Emit the CLI arguments that select the month a scheduled run should process.

Defaults to the *current* month for era5, and *previous* month for other pipelines.
"""
import calendar
import sys
from datetime import date

SELFTEST = "--selftest" in sys.argv
pipeline = sys.argv[1] if not SELFTEST else "era5"
if len(sys.argv) > 2 and not SELFTEST:
    period = sys.argv[2]
elif pipeline == "era5":
    period = "current"
else:
    period = "previous"

today = date.today()
if period == "previous":
    year, month = (today.year - 1, 12) if today.month == 1 else (today.year, today.month - 1)
else:
    year, month = today.year, today.month
last_day = calendar.monthrange(year, month)[1]

if pipeline == "era5":
    args = ["--start-date", f"{year}-{month:02d}-01",
            "--end-date", f"{year}-{month:02d}-{last_day:02d}"]
elif pipeline == "smap":
    args = ["--start-date", f"{year}{month:02d}01",
            "--end-date", f"{year}{month:02d}{last_day:02d}"]
elif pipeline == "thi":
    # THI runs daily and each of its two pipelines already picks its own window:
    # GFS takes the last published 00z run, ERA5-Land works DAYS_BACK behind to
    # stay inside the reanalysis lag. A month window here would be wrong for both.
    args = []
elif pipeline == "firms":
    # Fire events are held as one file per year, not per month: the pipeline
    # names its output <state>_fireevents_<year>0101 and rewrites it each run.
    # Passing only --year gives it the whole-year window it expects.
    fire_year = today.year if period == "current" else today.year - 1
    args = ["--year", str(fire_year)]
elif pipeline == "dppd":
    # Twice a year. The output is named for the first day of the half-year it
    # opens (20260101, 20260701) and uses the monthly history up to that day.
    # Left to itself the pipeline would name it for the end of the month it
    # runs in, a date that has not happened yet.
    half = date(today.year, 7 if today.month >= 7 else 1, 1)
    if period == "previous":
        half = date(half.year - 1, 7, 1) if half.month == 1 else date(half.year, 1, 1)
    args = ["--date", half.strftime("%Y%m%d")]
elif pipeline in ("lst", "sentinel2", "sentinel5p"):
    args = ["--year", str(year), "--start-month", str(month), "--end-month", str(month)]
elif pipeline in ("sentinel2_submit", "sentinel2_process"):
    # The decoupled Sentinel-2 phases take a single --month, not a range.
    args = ["--year", str(year), "--month", str(month)]
else:  # run_all.py takes no date args
    args = []

if not SELFTEST and args:
    # Printing an empty line here is not harmless: entrypoint.sh reads this with
    # mapfile, which turns one newline into one empty array element, and the
    # runner then receives '' as an argument and rejects it.
    print("\n".join(args))


def _selftest():
    """python3 period_args.py --selftest"""
    import subprocess
    here = [sys.executable, __file__]
    out = subprocess.run(here + ["era5", "previous"], capture_output=True, text=True).stdout.split()
    assert out[0] == "--start-date" and out[2] == "--end-date", out
    y, m = (today.year - 1, 12) if today.month == 1 else (today.year, today.month - 1)
    assert out[1] == f"{y}-{m:02d}-01", out
    assert out[3] == f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}", out
    smap = subprocess.run(here + ["smap", "previous"], capture_output=True, text=True).stdout.split()
    assert smap[1] == f"{y}{m:02d}01", smap
    lst = subprocess.run(here + ["lst", "current"], capture_output=True, text=True).stdout.split()
    assert lst == ["--year", str(today.year), "--start-month", str(today.month),
                   "--end-month", str(today.month)], lst
    # firms is a yearly dataset: only --year, and the year follows the period
    fire = subprocess.run(here + ["firms", "current"], capture_output=True, text=True).stdout.split()
    assert fire == ["--year", str(today.year)], fire
    fire_prev = subprocess.run(here + ["firms", "previous"], capture_output=True, text=True).stdout.split()
    assert fire_prev == ["--year", str(today.year - 1)], fire_prev
    for phase in ("sentinel2_submit", "sentinel2_process"):
        out = subprocess.run(here + [phase, "previous"], capture_output=True, text=True).stdout.split()
        assert out == ["--year", str(y), "--month", str(m)], (phase, out)
    # dppd is named for the half-year: 1 January or 1 July, never a later day
    dppd = subprocess.run(here + ["dppd", "current"], capture_output=True, text=True).stdout.split()
    assert dppd == ["--date", f"{today.year}{'07' if today.month >= 7 else '01'}01"], dppd
    dppd_prev = subprocess.run(here + ["dppd", "previous"], capture_output=True, text=True).stdout.split()
    assert dppd_prev[1][4:] in ("0101", "0701") and dppd_prev[1] < dppd[1], (dppd_prev, dppd)
    # thi and run_all take no date arguments at all, and must emit nothing -
    # not a blank line, which becomes an empty argv entry downstream.
    for none_arg in ("thi", "all"):
        out = subprocess.run(here + [none_arg, "previous"], capture_output=True, text=True).stdout
        assert out == "", (none_arg, repr(out))
    # and nothing that does emit args may contain a blank line
    for some_arg in ("era5", "smap", "lst", "sentinel2", "sentinel5p", "firms"):
        out = subprocess.run(here + [some_arg, "previous"], capture_output=True, text=True).stdout
        assert "" not in out.split("\n")[:-1], (some_arg, repr(out))
    # era5 defaults to current month
    era5_default = subprocess.run(here + ["era5"], capture_output=True, text=True).stdout.split()
    assert era5_default[1] == f"{today.year}-{today.month:02d}-01", era5_default
    # other pipelines default to previous month
    smap_default = subprocess.run(here + ["smap"], capture_output=True, text=True).stdout.split()
    assert smap_default[1] == f"{y}{m:02d}01", smap_default
    print("period_args selftest OK")


if __name__ == "__main__" and SELFTEST:
    _selftest()
