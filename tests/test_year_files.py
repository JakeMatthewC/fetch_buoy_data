"""Yearly NDBC files, written to a temporary folder. No network or database needed."""
from types import SimpleNamespace

import numpy as np
import pandas as pd

import config.config as c
import fetch_data.fetch_from_year as year
import processes.utils as u

FREQS = [".0200"] + [f"f{i}" for i in range(46)]


def write(folder, ext, minutes, value, columns=FREQS):
    rows = [["#YY", "MM", "DD", "hh", "mm", *columns], ["#yr", "mo", "dy", "hr", "mn"] + ["-"] * len(columns)]
    rows += [["2015", "08", "26", "20", f"{m:02d}"] + [str(value + m)] * len(columns) for m in minutes]
    (folder / f"2015_year_42001.{ext}").write_text("\n".join(" ".join(r) for r in rows) + "\n")


def test_tables_line_up_when_a_direction_row_is_missing(monkeypatch, tmp_path):
    """The bug: 42001 in 2015 has one record with no direction row. calc_D pairs the tables
    row by row, so it stopped the whole run with the timesteps stored and no spectra."""
    folder = tmp_path / "42001"
    folder.mkdir()
    write(folder, "txt", [0, 10, 20, 30, 40], 1, ["WDIR", "WVHT"])      # stdmet has extra times
    write(folder, "data_spec", [0, 10, 30, 40], 0)
    for ext in ("swdir", "swdir2", "swr1", "swr2"):
        write(folder, ext, [0, 30, 40], 0)                      # no :10

    monkeypatch.setattr(c, "noaa_year_path", str(tmp_path), raising=False)
    # setitem, because setattr would read c.conn first, and that opens a connection
    monkeypatch.setitem(vars(c), "conn", SimpleNamespace(cursor=lambda: None, commit=lambda: None))
    monkeypatch.setattr(year.q, "insert_buoy", lambda *a: None)
    monkeypatch.setattr(year.q, "insert_deployment", lambda *a: None)
    monkeypatch.setattr(year.q, "get_buoy_id", lambda s: pd.DataFrame({"id": [1]}))
    monkeypatch.setattr(u, "get_noaa_station_row",
                        lambda s: pd.DataFrame({"name": ["x"], "lat": [25.9], "lon": [-89.7]}))

    *tables, deployment = year.fetch_from_year(42001, 2015)
    assert deployment == "NOAA-42001-2015"
    for df in tables:
        assert list(df["datetime"].dt.minute) == [0, 30, 40]
        assert list(df.index) == [0, 1, 2]
    assert np.allclose(tables[1][1], [0, 30, 40])               # values stay with their time


def stdmet(rows):
    t, height = zip(*rows)
    return pd.DataFrame({"station_id": 1, "datetime": pd.to_datetime(t, utc=True),
                         "WVHT": height, "WSPD": range(len(rows))})


def test_spectra_on_the_hour_match_stdmet_ten_minutes_earlier():
    """The bug: only exact times were kept, so nearly every record before 2018 was dropped."""
    df = stdmet([("2014-12-31 23:50", 1.0), ("2015-01-01 00:50", 2.0), ("2015-01-01 01:50", 3.0)])
    spectra = pd.Series(pd.to_datetime(["2015-01-01 00:00", "2015-01-01 02:00"], utc=True))
    out = u.match_stdmet(df, spectra)
    assert list(out["datetime"]) == list(spectra)
    assert list(out["WVHT"]) == [1.0, 3.0]


def test_exact_match_wins_and_rows_are_used_once():
    df = stdmet([("2020-01-01 00:30", np.nan), ("2020-01-01 00:40", 1.0),
                 ("2020-01-01 01:30", np.nan), ("2020-01-01 01:40", 2.0)])
    spectra = pd.Series(pd.to_datetime(
        ["2020-01-01 00:40", "2020-01-01 00:41",        # :41 has no row of its own left
         "2020-01-01 01:32", "2020-01-01 03:00"], utc=True))
    out = u.match_stdmet(df, spectra)
    assert list(out["datetime"].dt.strftime("%H:%M")) == ["00:40", "01:32"]
    assert list(out["WVHT"]) == [1.0, 2.0]              # not the nearer row without waves
