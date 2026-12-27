"""Resampling a wave spectrum onto another frequency grid. numpy only."""
import numpy as np


def resample_energy_density(freqs_in, density, freqs_out):
    """Interpolate energy density E(f), m^2/Hz, onto freqs_out.

    density has shape (ntime, nfreq). Bins outside the input band are 0.

    Interpolate the DENSITY, never E*df: energy per bin scales with the width of
    the bin it came from, so dividing it by a different output bandwidth rescales
    the spectrum by the ratio of the two widths.
    """
    density = np.asarray(density, dtype=float)
    return np.stack([np.interp(freqs_out, freqs_in, row, left=0.0, right=0.0)
                     for row in density])
