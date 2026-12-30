"""ERA5 request area and interpolation. No network needed."""
from datetime import datetime

import numpy as np
import pandas as pd
import pytest
import xarray as xr

import fetch_data.fetch_from_era5 as era5
from fetch_data.fetch_from_cdip import fill_month_ends, months_covered
from fetch_data.fetch_from_era5 import at_buoy, era5_box


def test_box_contains_the_buoy_and_grid_points():
    """The bug: a zero-size area at the buoy has no grid point, which the API rejects."""
    n, w, s, e = era5_box(28.4, -80.533)
    assert (n, w, s, e) == (28.5, -80.75, 28.25, -80.5)


def test_gridded_data_is_interpolated_to_the_buoy():
    ds = xr.Dataset({"u10": (("latitude", "longitude"), [[4.0, 8.0], [0.0, 4.0]])},
                    coords={"latitude": [28.5, 28.25], "longitude": [-80.75, -80.5]})
    assert float(at_buoy(ds, 28.375, -80.625).u10) == pytest.approx(4.0)
    point = ds.isel(latitude=[0], longitude=[0])
    assert at_buoy(point, 28.375, -80.625) is point


def test_last_half_hour_of_a_month_is_filled():
    """The bug: 23:30 on the last day of each month had no wind. Direction crosses north here."""
    met = pd.DataFrame({
        "datetime": pd.to_datetime(["2024-08-31 22:30", "2024-08-31 23:00",
                                    "2024-09-01 00:00", "2024-09-01 00:30"], utc=True),
        "WSPD": 5.0, "WDIR": [350.0, 350.0, 10.0, 10.0], "GST": [6.0, 6.0, 8.0, 8.0]})
    out = fill_month_ends(met).set_index("datetime")
    gap = out.loc["2024-08-31 23:30+00:00"]
    assert gap.GST == 7.0
    assert min(gap.WDIR, 360 - gap.WDIR) == pytest.approx(0.0, abs=1e-6)
    kept = out.loc[met.datetime]
    assert np.allclose(kept.WDIR, met.WDIR) and np.allclose(kept.WSPD, 5.0)


def test_only_months_with_records_are_requested():
    """The bug: some deployments also asked for the month after their last record."""
    t = pd.to_datetime(["2023-12-06 17:00", "2024-02-27 22:30"])
    assert list(months_covered(t).strftime("%Y%m")) == ["202312", "202401", "202402"]


def test_request_is_valid(monkeypatch, tmp_path):
    sent = {}

    class Client:
        def retrieve(self, name, request, target):
            sent.update(request)
            raise RuntimeError("stop before downloading")

    monkeypatch.setattr(era5.cdsapi, "Client", Client)
    with pytest.raises(RuntimeError):
        era5.fetch_from_era5(1, datetime(2024, 6, 1), 28.4, -80.5, "x.nc", str(tmp_path / "x.zip"))
    assert sent["day"][-1] == "30"                             # not June 31
    assert sent["area"][0] > sent["area"][2] and sent["area"][3] > sent["area"][1]
