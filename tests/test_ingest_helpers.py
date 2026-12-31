"""Tests for the parsing and geometry helpers in processes/utils.py.

These only became testable once config stopped opening a database connection at
import time -- utils imports config, so importing utils used to require Postgres.
See config/config.py.

Every test here is a REGRESSION PIN for a defect that reached production data.
"""
import numpy as np
import pandas as pd
import pytest

import processes.utils as u


# --------------------------------------------------------------------------
# NDBC fill values. The bug: '99' was passed to read_csv(na_values=...), which
# blanked 2,502 legitimate swdir bearings of 99 degrees and 57 legitimate r
# values of 0.99 in a single station-year.
# --------------------------------------------------------------------------
def test_stdmet_sentinels_blank_only_the_right_columns():
    df = pd.DataFrame({
        "WDIR": [99, 999, 180],       # 99 deg is a real bearing; 999 is the fill
        "MWD": [99, 999, 45],         # same
        "WVHT": [99.0, 1.25, 0.4],    # here 99.00 IS the fill
        "DPD": [99.0, 8.3, 7.1],
        "PRES": [9999.0, 1013.2, 1009.0],
        "WTMP": [999.0, 21.4, 22.0],
    })
    out = u.mask_stdmet_sentinels(df.copy())

    # bearings of 99 degrees survive -- this is the whole point
    assert out["WDIR"].iloc[0] == 99
    assert out["MWD"].iloc[0] == 99

    # the documented fill values are blanked
    assert pd.isna(out["WDIR"].iloc[1])
    assert pd.isna(out["MWD"].iloc[1])
    assert pd.isna(out["WVHT"].iloc[0])
    assert pd.isna(out["DPD"].iloc[0])
    assert pd.isna(out["PRES"].iloc[0])
    assert pd.isna(out["WTMP"].iloc[0])

    # real measurements are untouched
    assert out["WVHT"].iloc[1] == pytest.approx(1.25)
    assert out["PRES"].iloc[1] == pytest.approx(1013.2)


def test_stdmet_sentinels_ignores_absent_columns():
    df = pd.DataFrame({"WVHT": [99.0, 2.0]})
    out = u.mask_stdmet_sentinels(df.copy())
    assert pd.isna(out["WVHT"].iloc[0]) and out["WVHT"].iloc[1] == 2.0


# --------------------------------------------------------------------------
# Tide request chunking. The bug: `while start < end` produced ZERO chunks when
# a deployment's timesteps all fell on one calendar day, so no tide data was
# requested and get_tidal_data raised UnboundLocalError on an unassigned frame.
# --------------------------------------------------------------------------
def test_single_day_span_still_produces_a_chunk():
    chunks = u.date_chunks("20240101", "20240101")
    assert chunks == [("20240101", "20240101")]


def test_short_span_is_one_chunk():
    assert u.date_chunks("20240101", "20240103") == [("20240101", "20240103")]


def test_long_span_is_split_into_month_sized_chunks():
    chunks = u.date_chunks("20240101", "20240331", days=30)
    assert len(chunks) == 3
    assert chunks[0][0] == "20240101"
    assert chunks[-1][1] == "20240331"
    # chunks must not overlap: each starts after the previous one ends
    for (_, end), (start, _) in zip(chunks, chunks[1:]):
        assert pd.to_datetime(start) > pd.to_datetime(end)


# --------------------------------------------------------------------------
# Direction conversion. Not used when building D any more -- that is done on the
# meteorological grid directly -- but still exported, so its contract is pinned.
# --------------------------------------------------------------------------
@pytest.mark.parametrize("bearing", [0.0, 45.0, 90.0, 135.0, 180.0, 270.0, 359.0])
def test_met_math_conversion_round_trips(bearing):
    assert u.math_to_met_dir(u.met_to_math_dir(bearing)) == pytest.approx(bearing, abs=1e-9)


def test_met_to_math_is_a_reflection_not_a_rotation():
    """Why converting alpha without converting theta mirrors the spectrum.

    A rotation preserves the gap between two bearings. This map does not: it
    reverses the sign, which is what reflected D about the 135/315 axis.
    """
    gap_before = 40.0
    a = np.degrees(u.met_to_math_dir(10.0))
    b = np.degrees(u.met_to_math_dir(10.0 + gap_before))
    assert (b - a) % 360 == pytest.approx(360 - gap_before)


# --------------------------------------------------------------------------
# Geometry used for nearest-tide-station and storm distance.
# --------------------------------------------------------------------------
def test_haversine_matches_a_known_distance():
    # one degree of latitude at the equator is about 111.19 km
    assert u.haversine(0.0, 0.0, 1.0, 0.0) == pytest.approx(111.19, abs=0.5)


def test_haversine_is_zero_for_the_same_point():
    assert u.haversine(29.1, -85.0, 29.1, -85.0) == pytest.approx(0.0, abs=1e-9)


def test_haversine_is_symmetric():
    a = u.haversine(29.1, -85.0, 25.9, -89.7)
    b = u.haversine(25.9, -89.7, 29.1, -85.0)
    assert a == pytest.approx(b, abs=1e-9)


def test_safe_val_maps_missing_to_none():
    assert u.safe_val(np.nan) is None
    assert u.safe_val(None) is None
    assert u.safe_val(3.5) == 3.5
    assert u.safe_val(0.0) == 0.0          # zero is a value, not missing


# --------------------------------------------------------------------------
# ENSO lookup. The bugs: the DJ season in row Y covers Dec (Y-1) - Jan Y but was
# assigned to December Y, a year late; and -999 fill values were stored as data.
# --------------------------------------------------------------------------
def _mei(monkeypatch, tmp_path, *dates):
    f = tmp_path / "mei.data"
    f.write_text("2023 " + " ".join(f"{m}.23" for m in range(12)) + "\n"
                 "2024 " + " ".join(f"{m}.24" for m in range(12)) + "\n"
                 "2025 0.25 1.25" + " -999.00" * 10 + "\n")
    monkeypatch.setattr(u.c, "meiv2_path", str(f))
    df = pd.DataFrame({"datetime": pd.to_datetime(list(dates), utc=True)})
    return u.get_enso_index(df)["MEI"].tolist()


def test_december_uses_the_next_years_dj_season(monkeypatch, tmp_path):
    assert _mei(monkeypatch, tmp_path, "2023-11-15", "2023-12-15", "2024-01-15",
                "2024-12-31") == [11.23, 0.24, 1.24, 0.25]


def test_unpublished_enso_seasons_are_missing(monkeypatch, tmp_path):
    assert all(pd.isna(v) for v in
               _mei(monkeypatch, tmp_path, "2025-06-10", "2025-12-10"))


def test_bundled_enso_file_covers_2025_and_gaps_are_announced(capsys):
    """The file stopped at April 2025, so later records silently got no ENSO value."""
    times = pd.to_datetime(["2025-07-15", "2025-12-15", "2040-01-15"], utc=True)
    out = u.get_enso_index(pd.DataFrame({"datetime": times}))
    assert out["MEI"].tolist()[:2] == [-0.87, -0.76] and pd.isna(out["MEI"].iloc[2])
    assert "no ENSO value for 1 timesteps" in capsys.readouterr().out
