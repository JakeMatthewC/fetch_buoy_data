"""CDIP -> NDBC frequency resampling.

The bug: E*df was interpolated and then divided by the NDBC bandwidth, which
halved the density above ~0.35 Hz, where NDBC bins are 0.02 Hz wide and CDIP's
are 0.01.
"""
import numpy as np
import pytest

from processes.resample import resample_energy_density

# CDIP 64-bin layout
CDIP_F = np.r_[np.arange(15) * 0.005 + 0.025, 0.1013, np.arange(48) * 0.01 + 0.11]
CDIP_DF = np.r_[np.full(15, 0.005), 0.0075, np.full(48, 0.01)]
# NDBC layout: 0.005, 0.01, then 0.02 Hz bins
NDBC_F = np.r_[np.arange(13) * 0.005 + 0.0325, np.arange(26) * 0.01 + 0.10,
               np.arange(7) * 0.02 + 0.365]
NDBC_DF = np.r_[np.full(13, 0.005), np.full(26, 0.01), np.full(7, 0.02)]


def test_flat_spectrum_stays_flat_across_bandwidth_changes():
    out = resample_energy_density(CDIP_F, np.ones((2, 64)), NDBC_F)
    assert out.shape == (2, 46)
    np.testing.assert_allclose(out, 1.0)


@pytest.mark.parametrize("tp", [6.0, 8.0, 12.0])
def test_wave_height_survives_resampling(tp):
    fp = 1 / tp
    E = fp ** 4 * CDIP_F ** -5.0 * np.exp(-1.25 * (fp / CDIP_F) ** 4)
    before = np.sqrt((E * CDIP_DF).sum())
    out = resample_energy_density(CDIP_F, E[None, :], NDBC_F)[0]
    assert np.sqrt((out * NDBC_DF).sum()) == pytest.approx(before, rel=0.01)


def test_out_of_band_bins_are_zero_and_missing_input_stays_missing():
    out = resample_energy_density([0.1, 0.2], [[1.0, 1.0], [np.nan, np.nan]],
                                  [0.05, 0.15, 0.25])
    np.testing.assert_array_equal(out[0], [0.0, 1.0, 0.0])
    assert np.isnan(out[1, 1])
