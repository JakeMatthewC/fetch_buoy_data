"""HURDAT2 parsing, interpolation and matching. No database or network needed."""
from datetime import datetime
from unittest.mock import MagicMock

import pandas as pd
import pytest

import processes.storm_buoy_match as sbm
from fetch_data.fetch_from_hurdat2 import interpolate_tracks, parse_hurdat2

TEXT = """\
AL092024,             HELENE,      2,
20240926, 1200,  , HU, 27.0N,  84.0W, 100,  950, -999
20240926, 1800, L, TS, 28.0N,  84.0W, 110, -999, -999
EP012024,            UNNAMED,      1,
20240701, 0000,  , TD, 10.0N, 110.0W,  30, 1005, -999
"""


def test_parse():
    storms, tracks = parse_hurdat2(TEXT)
    assert [(s["hurdat_storm_id"], s["storm_name"], s["basin"], s["season_year"], s["storm_number"])
            for s in storms] == [("AL092024", "HELENE", "AL", 2024, 9),
                                 ("EP012024", "UNNAMED", "EP", 2024, 1)]
    assert storms[0]["end_time"] == datetime(2024, 9, 26, 18)
    assert (tracks[0]["lat"], tracks[0]["lon"]) == (27.0, -84.0)
    assert tracks[1]["pressure"] is None                       # -999
    assert tracks[0]["heading"] is None
    assert tracks[1]["heading"] == pytest.approx(0.0)          # moving TOWARD north
    assert tracks[1]["speed"] == pytest.approx(10.0, abs=0.05)  # 60 nmi in 6 h
    assert tracks[2]["heading"] is None                        # not carried between storms


def test_interpolation():
    df = interpolate_tracks(parse_hurdat2(TEXT)[1])
    helene = df[df.hurdat_storm_id == "AL092024"]
    assert len(helene) == 13 and len(df) == 14
    assert (helene.timestamp.diff().dropna() == pd.Timedelta("30min")).all()
    mid = helene.iloc[6]
    assert (mid.lat, mid.wind_speed, mid.storm_type) == (27.5, 105, "HU")
    assert pd.isna(mid.pressure)                               # one end is missing


def test_only_buoys_in_range_are_flagged(monkeypatch):
    storm = pd.DataFrame([{
        "timestamp": pd.Timestamp("2024-09-26 12:00"), "lat": 27.0, "lon": -84.0,
        "hurdat_storm_id": "AL092024", "storm_name": "HELENE", "storm_type": "HU",
        "heading": 20.0, "speed": 15.0}])
    monkeypatch.setattr(sbm, "find_buoys_with_timestamp", lambda ts: pd.DataFrame(
        {"id": [1, 2], "timestamp": [ts, ts], "lat": [27.5, 45.0], "lon": [-84.0, -30.0]}))
    monkeypatch.setattr(sbm, "update_storm_match", MagicMock())
    cur = MagicMock()

    assert sbm.match_new_storms(cur, storm) == 1
    (_, params), = [call.args for call in cur.execute.call_args_list]
    assert params[0] == "HELENE" and params[7] is True and params[8] == 1
    assert params[4] == pytest.approx(55.6, abs=0.5)           # half a degree of latitude


def test_a_farther_storm_cannot_replace_a_closer_one():
    """The bug: the storm processed last won, however far away it was."""
    cur = MagicMock()
    row = dict.fromkeys(["storm_type", "storm_heading_deg", "storm_speed_kts", "storm_section_9",
                         "hurdat_storm_id", "is_storm"])
    sbm.update_time_steps_table(cur, {**row, "storm_distance_km": 120.0}, "ISAAC", 7)
    sql, params = cur.execute.call_args.args
    assert "ts.storm_distance_km > %s" in sql
    assert params[-2:] == (7, 120.0)


def test_a_track_point_halfway_between_two_timesteps_flags_both(monkeypatch):
    """The bug: only the first timestep in the window was compared with the storm."""
    times = pd.to_datetime(["2024-11-06 23:00", "2024-11-06 23:30"], utc=True)
    storm = pd.DataFrame([{
        "timestamp": pd.Timestamp("2024-11-06 23:15"), "lat": 24.0, "lon": -83.0,
        "hurdat_storm_id": "AL182024", "storm_name": "RAFAEL", "storm_type": "HU",
        "heading": 300.0, "speed": 10.0}])
    monkeypatch.setattr(sbm, "find_storms_within_timestamps", lambda start, end: storm)
    monkeypatch.setattr(sbm, "get_buoy_id", lambda station: 20)
    monkeypatch.setattr(sbm, "find_buoy_timestamp", lambda ts, buoy, deployment: pd.DataFrame(
        {"id": [1, 2], "timestamp": times, "lat": 24.4, "lon": -82.0}))
    monkeypatch.setattr(sbm, "update_storm_match", MagicMock())

    buoy_df = pd.DataFrame({"station_id": "244", "datetime": times})
    _, flagged = sbm.storm_buoy_match(MagicMock(), buoy_df, 400, 5)
    assert flagged == {1: True, 2: True}


def test_renumbered_seasons_are_not_imported_twice():
    """The 2025 file renumbered 1971-1975; a new ID there is a storm we already have."""
    from scripts.import_storms import import_storms
    text = TEXT + "AL181973,            UNNAMED,      1,\n19730801, 0000,  , TS, 30.0N,  60.0W,  40, -999, -999\n"
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [("AL031973",)]
    new = import_storms(conn, text, dry_run=True)
    assert [s["hurdat_storm_id"] for s in new] == ["AL092024", "EP012024"]
