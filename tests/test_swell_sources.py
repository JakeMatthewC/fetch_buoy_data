"""Distant swell sources, checked against wave theory and geography."""
import numpy as np
import pandas as pd
import pytest

from processes.swell_sources import (distance_and_bearing, group_speed_kmh, longest_land_km,
                                     max_travel, summarise_sources, swell_sources)

CANAVERAL = (28.88, -78.47)      # 41010
CAMPECHE = (22.14, -94.11)       # 42055


def track(lat, lon, sid="AL012024", wind=80.0, start="2024-09-01", hours=240, dlon=0.0):
    t = pd.date_range(start, periods=hours * 2 + 1, freq="30min")
    return pd.DataFrame({"hurdat_storm_id": sid, "timestamp": t, "lat": lat,
                         "lon": lon + dlon * np.arange(len(t)), "wind_speed": wind})


def hourly(start, days):
    return pd.date_range(start, periods=24 * days, freq="h", tz="UTC")


def test_group_speed():
    # textbook: 1.56 * T / 2 m/s
    assert group_speed_kmh([1 / 12])[0] == pytest.approx(1.5613 * 12 / 2 * 3.6, rel=1e-3)


def test_long_waves_arrive_first_and_on_time():
    storm = track(30.0, -60.0, hours=24)
    freqs = [0.06, 0.08, 0.10]
    out = swell_sources(storm, *CANAVERAL, hourly("2024-09-01", 14), freqs)
    km, bearing = distance_and_bearing(*CANAVERAL, 30.0, -60.0)
    first = out.groupby("frequency")["timestamp"].min()
    assert first.is_monotonic_increasing
    for f in freqs:
        due = pd.Timestamp("2024-09-01", tz="UTC") + pd.Timedelta(hours=km / group_speed_kmh(f))
        assert pd.Timedelta(0) <= first[f] - due < pd.Timedelta(hours=1)
        assert (out.frequency == f).sum() == 24        # a 24 h storm sends 24 h of swell
    assert out["bearing_deg"].to_numpy() == pytest.approx(bearing)
    assert 70 < bearing < 90                            # FROM the east


def test_moving_storm_uses_its_position_at_departure():
    storm = track(30.0, -50.0, dlon=-0.1)              # 0.2 degrees west per hour
    out = swell_sources(storm, *CANAVERAL, hourly("2024-09-01", 9), [0.08])
    left = out["timestamp"] - pd.to_timedelta(out["travel_hours"], unit="h")
    hours = (left - pd.Timestamp("2024-09-01", tz="UTC")).dt.total_seconds() / 3600
    assert len(out) > 50
    np.testing.assert_allclose(out["storm_lon"], -50 - 0.2 * hours, atol=0.02)


@pytest.mark.parametrize("buoy, storm, reachable", [
    (CANAVERAL, (30.0, -60.0), True),       # open Atlantic
    (CAMPECHE, (26.0, -88.0), True),        # across the Gulf
    (CAMPECHE, (15.0, -105.0), False),      # Pacific storm, Mexico in the way
    (CAMPECHE, (28.0, -70.0), False),       # Atlantic storm, Florida in the way
])
def test_land_blocks_swell(buoy, storm, reachable):
    out = swell_sources(track(*storm), *buoy, hourly("2024-09-01", 10), [0.08])
    assert out.empty != reachable


def test_land_run_is_the_longest_stretch():
    km, b = distance_and_bearing(28.0, -84.0, 28.0, -78.0)       # Gulf to Atlantic
    assert 150 < longest_land_km(28.0, -84.0, km, b)[0] < 260    # Florida's width


def test_limits():
    times = hourly("2024-09-01", 20)
    assert swell_sources(track(30, -60, wind=30.0), *CANAVERAL, times, [0.08]).empty
    assert swell_sources(track(30, -60), *CANAVERAL, times, [0.08], max_km=1000).empty
    assert max_travel([0.05, 0.10]) == pd.Timedelta(hours=float(3000 / group_speed_kmh(0.10)))


def test_two_storms_report_the_angle_between_them():
    storms = pd.concat([track(30.0, -60.0, "AL01"), track(17.0, -62.0, "AL02")])
    got = summarise_sources(swell_sources(storms, *CANAVERAL, hourly("2024-09-08", 1), [0.08]))
    assert (got["source_count"] == 2).all()
    assert (got["nearest_hurdat_storm_id"] == "AL01").all()
    assert got["source_angle_deg"].iloc[0] == pytest.approx(
        abs(got["nearest_bearing_deg"].iloc[0] - got["second_bearing_deg"].iloc[0]))
    assert 30 < got["source_angle_deg"].iloc[0] < 60


def test_no_storms_gives_empty_results():
    none = swell_sources(track(30, -60).iloc[:0], *CANAVERAL, hourly("2024-09-01", 1), [0.08])
    assert none.empty and summarise_sources(none).empty
