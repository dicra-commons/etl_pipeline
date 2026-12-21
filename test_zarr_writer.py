"""python3 test_zarr_writer.py

The shared Zarr writer against local stores laid out like the ones in production.
Every scheduled job writes through it, and its clean-up step deletes data, so the
three behaviours a run depends on are pinned here:

  * a store whose time coordinate holds many steps per chunk is appended to,
    not cut down to its first date (the 36 population stores are laid out so)
  * a store that has lost a coordinate file in the middle is not cut back to
    that point: every later date would go with it
  * a date that is already in the store is left alone on a normal run
  * the same date is rewritten when FORCE_REFRESH=1, which is how a month is corrected
  * the daily THI jobs rewrite a date that is already there on every run: that
    is how the forecast of six days ago is replaced by the reanalysis
"""
import os
import tempfile

import fsspec
import numpy as np
import pandas as pd
import rioxarray  # noqa: F401  (registers the .rio accessor)
import xarray as xr

import s3_utils

Y = np.linspace(10.20, 10.05, 4)
X = np.linspace(76.00, 76.20, 5)


def _raster(value):
    da = xr.DataArray(np.full((4, 5), value, dtype="float32"), dims=("y", "x"), coords={"y": Y, "x": X})
    return da.rio.write_crs("EPSG:4326")


def _make_store(path, steps, steps_per_chunk):
    times = pd.date_range("2005-01-01", periods=steps, freq="YS")
    data = np.stack([np.full((4, 5), float(i), dtype="float32") for i in range(steps)])
    ds = xr.DataArray(
        data, dims=("time", "y", "x"), coords={"time": times, "y": Y, "x": X}, name="population"
    ).to_dataset().rio.write_crs("EPSG:4326")
    ds.to_zarr(path, mode="w", consolidated=True, encoding={
        "time": {"chunks": (steps_per_chunk,), "units": "days since 2000-01-01", "dtype": "int64"},
        "population": {"chunks": (1, 4, 5)},
    })
    return times


def _read(path, decode_times=True):
    return xr.open_zarr(path, consolidated=False, decode_times=decode_times)["population"].load()


def _write(path, value, date):
    s3_utils._write_or_append_zarr_single_fs(
        fsspec.filesystem("file"), path, _raster(value), "population", pd.Timestamp(date), is_s3=False)


class _LocalStorage:
    """What the THI jobs ask of their storage handler, on a local folder."""
    provider = "s3"

    def __init__(self, path):
        self.path = path

    def get_zarr_fsspec_info(self, target):
        return fsspec.filesystem("file"), self.path, None


def _thi_jobs_update_in_place(tmp):
    try:
        import era5_thi_pipeline
        import gfs_thi_pipeline
    except ImportError as e:                                    # their download libraries are only in the image
        print(f"THI jobs not checked here: {e}")
        return
    for job in (era5_thi_pipeline, gfs_thi_pipeline):
        path = os.path.join(tmp, f"{job.__name__}.zarr")
        _make_store(path, 21, 1)
        job.safe_append_to_cloud_zarr(
            _raster(-5.0), pd.Timestamp("2010-01-01"), _LocalStorage(path), var_name="population")
        got = _read(path)
        assert float(got.sel(time="2010-01-01")[0, 0]) == -5.0, f"{job.__name__} left the existing date as it was"
        assert got.sizes["time"] == 21 and float(got[20, 0, 0]) == 20.0, job.__name__


def main():
    os.environ.pop("FORCE_REFRESH", None)
    with tempfile.TemporaryDirectory() as tmp:
        for steps_per_chunk in (21, 1):
            path = os.path.join(tmp, f"chunk{steps_per_chunk}.zarr")
            times = _make_store(path, 21, steps_per_chunk)

            _write(path, 99.0, "2026-01-01")
            got = _read(path)
            assert got.sizes["time"] == 22, (steps_per_chunk, dict(got.sizes))
            assert list(pd.to_datetime(got.time.values)[:21]) == list(times), steps_per_chunk
            assert [float(got[i, 0, 0]) for i in range(22)] == [float(i) for i in range(21)] + [99.0]

            _write(path, -5.0, "2010-01-01")                    # already there: a normal run leaves it
            assert float(_read(path).sel(time="2010-01-01")[0, 0]) == 5.0, steps_per_chunk

            os.environ["FORCE_REFRESH"] = "1"                   # a correction run replaces it
            try:
                _write(path, -5.0, "2010-01-01")
            finally:
                del os.environ["FORCE_REFRESH"]
            got = _read(path)
            assert float(got.sel(time="2010-01-01")[0, 0]) == -5.0, steps_per_chunk
            assert got.sizes["time"] == 22 and float(got[20, 0, 0]) == 20.0, steps_per_chunk

        path = os.path.join(tmp, "hole.zarr")
        _make_store(path, 21, 1)
        os.remove(os.path.join(path, "time", "5"))              # a coordinate file lost mid-store
        _write(path, 99.0, "2026-01-01")
        got = _read(path, decode_times=False)                   # the lost date no longer decodes; the data is all there
        assert got.sizes["time"] == 22, dict(got.sizes)
        assert [float(got[i, 0, 0]) for i in (4, 6, 20, 21)] == [4.0, 6.0, 20.0, 99.0]

        _thi_jobs_update_in_place(tmp)
    print("zarr writer selftest OK")


if __name__ == "__main__":
    main()
