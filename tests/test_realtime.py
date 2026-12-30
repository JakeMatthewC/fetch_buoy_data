"""Reading NDBC realtime files, and the preliminary tide that goes with them."""
import numpy as np
import pandas as pd
import pytest

import config.config as c
import processes.utils as u
from fetch_data.fetch_from_api import parse_realtime
from fetch_data.fetch_from_rt import RT_EXTS, clean_realtime

NEW, OLD = "2025 06 29 19 20", "2025 06 29 18 50"


def _spectral(ext, rows, freqs=None):
    """NDBC's layout: newest first, each value followed by its frequency."""
    freqs = c.noaa_freqs if freqs is None else freqs
    lines = ["#YY  MM DD hh mm ..."]
    for time, values in rows:
        sep = "0.113 " if ext == "data_spec" else ""
        lines.append(f"{time} {sep}" + " ".join(
            f"{v} ({f + 1e-9:.3f})" for v, f in zip(values, freqs)))
    return "\n".join(lines) + "\n"


def _files(**override):
    txt = ("#YY  MM DD hh mm WDIR WSPD GST  WVHT   DPD   APD MWD   PRES  ATMP  WTMP  DEWP  VIS PTDY  TIDE\n"
           "#yr  mo dy hr mn degT m/s  m/s     m   sec   sec degT   hPa  degC  degC  degC  nmi  hPa    ft\n"
           "2025 06 29 19 30 120  9.0 11.0    MM    MM    MM  MM 1013.8  28.6  28.7  25.5   MM   MM    MM\n"
           f"{NEW}  99  9.0 11.0   1.8   6.0   5.2 139 1014.0  28.6  28.7  25.3   MM -0.5    MM\n"
           f"{OLD} 120  9.0 11.0   1.7   6.0   5.2 139 1014.0  28.6  28.7  25.3   MM   MM    MM\n")
    n = len(c.noaa_freqs)
    files = {"txt": txt}
    for ext, value in (("data_spec", 1.5), ("swdir", 99.0), ("swdir2", 120.0),
                       ("swr1", 0.99), ("swr2", 0.4)):
        files[ext] = _spectral(ext, [(NEW, [value] * n), (OLD, [value / 2] * n)])
    files.update(override)
    return {ext: parse_realtime(files[ext], ext) for ext in RT_EXTS}


def test_realtime_tables_match_the_yearly_layout():
    dfs = clean_realtime(_files(), "42055")
    for ext in RT_EXTS[1:]:
        assert list(dfs[ext].columns) == ["station_id", "datetime"] + list(range(1, 47))
    for df in dfs.values():
        assert df["datetime"].tolist() == list(pd.to_datetime(
            ["2025-06-29 18:50", "2025-06-29 19:20"], utc=True))
    # each value belongs to its own time, not to the row position in the file
    assert dfs["data_spec"][1].tolist() == [0.75, 1.5]


def test_realtime_keeps_99_and_does_not_rescale_r():
    dfs = clean_realtime(_files(), "42055")
    assert dfs["txt"]["WDIR"].iloc[1] == 99
    assert dfs["swdir"][1].iloc[1] == 99
    assert dfs["swr1"][1].iloc[1] == 0.99


def test_realtime_missing_directions_are_missing():
    values = [999.0] * 10 + [140.0] * 36
    dfs = clean_realtime(_files(swdir=_spectral("swdir", [(NEW, values)])), "42055")
    assert dfs["swdir"][10].isna().all() and dfs["swdir"][11].iloc[0] == 140


def test_record_missing_from_one_file_is_left_out_of_all():
    late = _spectral("swr2", [(OLD, [0.4] * 46)])
    dfs = clean_realtime(_files(swr2=late), "42055")
    assert {len(df) for df in dfs.values()} == {1}


def test_extra_low_frequency_bin_does_not_shift_the_rest():
    freqs = np.r_[0.02, c.noaa_freqs]
    spec = _spectral("data_spec", [(NEW, range(47)), (OLD, range(47))], freqs)
    dfs = clean_realtime(_files(data_spec=spec), "42055")
    assert dfs["data_spec"].iloc[0, 2:].tolist() == list(range(1, 47))


def test_other_frequency_bins_are_refused():
    freqs = np.linspace(0.025, 0.58, 64)      # like the buoys CDIP runs
    spec = _spectral("data_spec", [(NEW, [1.0] * 64)], freqs)
    with pytest.raises(ValueError, match="cdip"):
        clean_realtime(_files(data_spec=spec), "41114")


def test_scaled_r_values_are_refused():
    with pytest.raises(ValueError, match="above 1"):
        clean_realtime(_files(swr1=_spectral("swr1", [(NEW, [83.0] * 46)])), "42055")


def test_preliminary_tide_only_fills_in_after_the_verified_one(monkeypatch):
    def fake(station, product, begin, end):
        if product == "hourly_height":
            return pd.DataFrame({"t": pd.date_range("2025-06-01", periods=3, freq="h"), "v": 1.0})
        return pd.DataFrame({"t": pd.date_range("2025-06-01", periods=60, freq="6min"), "v": 2.0})
    monkeypatch.setattr(u, "request_tide", fake)
    tide, last_verified = u.get_realtime_tide("8779749", [("20250601", "20250601")])
    assert last_verified == pd.Timestamp("2025-06-01 02:00")
    assert tide["t"].is_unique
    assert tide["v"].tolist() == [1, 1, 1, 2, 2, 2]
