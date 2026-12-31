"""Tide gaps. No network or database needed."""
import json
from types import SimpleNamespace

import pandas as pd
import pytest

import config.config as c
import processes.utils as u


@pytest.fixture
def gauge(monkeypatch, tmp_path):
    """One gauge beside the buoy. Returns a function that sets what NOAA answers."""
    stations = tmp_path / "stations.json"
    stations.write_text(json.dumps({"stations": [{"id": "1", "name": "g", "lat": 26.0, "lng": -90.0}]}))
    monkeypatch.setattr(c, "stations_path", str(stations), raising=False)
    monkeypatch.setattr(c, "tidal_path", str(tmp_path), raising=False)
    monkeypatch.setattr(u.q, "get_buoy_id", lambda s: pd.DataFrame({"id": [1]}))
    monkeypatch.setattr(u.q, "get_station_lat_lon",
                        lambda *a: pd.DataFrame({"lat": [26.0], "lon": [-90.0]}))

    def answer(reply):
        monkeypatch.setattr(u.requests, "get", lambda *a, **k: SimpleNamespace(status_code=200, json=lambda: reply))
    return answer


def buoy(times):
    return pd.DataFrame({"station_id": "x", "datetime": pd.to_datetime(times, utc=True)})


def test_year_before_the_gauge_existed_loads_without_a_tide(gauge):
    """The bug: 42055 could not load 2015 because its nearest gauge started in 2016."""
    gauge({"error": {"message": "No data was found. This product may not be offered."}})
    out = u.get_tidal_data(buoy(["2015-01-01 00:00", "2015-01-02 00:00"]), "d")
    assert len(out) == 2 and out["tide"].isna().all()


def test_service_errors_still_stop_the_run(gauge):
    gauge({"error": {"message": "Too many requests"}})
    with pytest.raises(RuntimeError, match="Too many requests"):
        u.get_tidal_data(buoy(["2015-01-01 00:00", "2015-01-02 00:00"]), "d")


def test_outage_is_left_empty_not_drawn_across(gauge):
    gauge({"data": [{"t": "2020-01-01 00:00", "v": "1.0"}, {"t": "2020-01-01 01:00", "v": "2.0"},
                    {"t": "2020-01-03 00:00", "v": "9.0"}]})
    out = u.get_tidal_data(buoy(["2020-01-01 00:30", "2020-01-02 00:00", "2020-01-03 00:00"]), "d")
    assert out["tide"].iloc[0] == 1.5 and out["tide"].iloc[2] == 9.0
    assert pd.isna(out["tide"].iloc[1]) and pd.isna(out["tide_source"].iloc[1])


def test_brief_gateway_timeouts_are_retried(monkeypatch):
    replies = [SimpleNamespace(status_code=504),
               SimpleNamespace(status_code=200, json=lambda: {"data": [{"t": "2020-01-01 00:00", "v": "1.0"}]})]
    monkeypatch.setattr(u.requests, "get", lambda *a, **k: replies.pop(0))
    monkeypatch.setattr(u.time, "sleep", lambda s: None)
    assert u.request_tide("1", "hourly_height", "20200101", "20200101")["v"].tolist() == [1.0]
