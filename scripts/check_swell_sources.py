"""Test predicted swell directions against what a buoy measured. Read-only.

    python scripts/check_swell_sources.py --station 41010 --start 2024-08-01 --end 2024-11-01

For every frequency it compares the bearing of the predicted storm source with the
measured alpha1. "chance" is the same comparison with the measurements shuffled in
time. If the tracing works, "error" is clearly below "chance". Expect noise: the
prediction covers tropical cyclones only, and other swell is often stronger.
"""
import argparse
import os
import sys

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
import config.db as db  # noqa: E402
from processes.swell_sources import angle_between, max_travel, swell_sources  # noqa: E402


def load_spectra(engine, station, start, end, max_freq):
    return pd.read_sql(text("""
        SELECT DISTINCT ON (ts.id, sp.frequency)
               ts.timestamp, bd.id AS deployment, bd.lat, bd.lon, sp.frequency, sp.alpha1,
               sp.energy_density
        FROM dirspec.time_steps ts
        JOIN dirspec.buoys b ON b.id = ts.buoy_id
        JOIN dirspec.buoy_deployments bd
            ON bd.buoy_id = b.id AND ts.timestamp BETWEEN bd.start_time AND bd.end_time
        JOIN dirspec.spectra_parameters sp ON sp.time_step_id = ts.id
        WHERE b.station_id = :station AND ts.timestamp >= :start AND ts.timestamp < :end
          AND sp.frequency <= :max_freq AND sp.alpha1 IS NOT NULL
        ORDER BY ts.id, sp.frequency, bd.start_time DESC
    """), engine, params={"station": station, "start": start, "end": end, "max_freq": max_freq})


def load_tracks(engine, start, end):
    return pd.read_sql(text("""
        SELECT hurdat_storm_id, timestamp, lat, lon, wind_speed
        FROM storms.storm_tracks WHERE timestamp BETWEEN :start AND :end
    """), engine, params={"start": start.tz_localize(None), "end": end.tz_localize(None)})


def compare(spectra, tracks, max_km):
    """Join predictions to measurements; one row per predicted source."""
    parts = []
    for _, d in spectra.groupby('deployment'):
        found = swell_sources(tracks, d['lat'].iloc[0], d['lon'].iloc[0], d['timestamp'].unique(),
                              np.sort(d['frequency'].unique()), max_km=max_km)
        if not found.empty:
            parts.append(found.merge(d, on=['timestamp', 'frequency']))
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--station", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--max-km", type=float, default=3000)
    ap.add_argument("--max-freq", type=float, default=0.15, help="Hz; swell band only")
    args = ap.parse_args()
    start, end = (pd.Timestamp(x, tz='UTC') for x in (args.start, args.end))

    engine = create_engine(db.conn_str())
    spectra = load_spectra(engine, args.station, start, end, args.max_freq)
    if spectra.empty:
        sys.exit("no directional spectra for that station and period")
    spectra['timestamp'] = pd.to_datetime(spectra['timestamp'], utc=True)
    tracks = load_tracks(engine, start - max_travel(spectra['frequency'].unique(), args.max_km), end)
    got = compare(spectra, tracks, args.max_km)
    if got.empty:
        sys.exit("no storm could have sent swell to this buoy in that period")

    got['error'] = angle_between(got['bearing_deg'], got['alpha1'])
    rng = np.random.default_rng(0)
    pool = {f: g['alpha1'].to_numpy() for f, g in spectra.groupby('frequency')}
    print(f"storms: {', '.join(sorted(got['hurdat_storm_id'].unique()))}")
    print(f"{'freq':>7} {'period':>7} {'n':>7} {'error':>7} {'chance':>7}   (median degrees)")
    for f, g in got.groupby('frequency'):
        chance = angle_between(g['bearing_deg'].to_numpy(), rng.choice(pool[f], len(g)))
        print(f"{f:7.4f} {1 / f:6.1f}s {len(g):7d} {g['error'].median():7.0f} {np.median(chance):7.0f}")


if __name__ == "__main__":
    main()
