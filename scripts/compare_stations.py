"""Compare stations and storms, to choose what to hold out when testing a model.

    python scripts/compare_stations.py
    python scripts/compare_stations.py --sample 3000 --out some_folder   # also write CSVs

Read-only. Prints:
  stations     position, period, gaps, wave and wind climate
  spectra      from an even sample of records: share of swell energy, and how far the
               measured direction is from the wind (the error of the simplest baseline)
  sectors      share of records by direction the waves come from
  pairs        distance, and how alike two stations are at the same hour
  storms       each storm at each station: hours in range, distance, wave height
"""
import argparse
import os
import sys

import numpy as np
import pandas as pd
import psycopg2

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config.db as db  # noqa: E402

SWELL_BELOW_HZ = 0.1    # waves longer than 10 s
SECTORS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]
# 42001 was probably in port (see ROADMAP.md, known limits)
EXCLUDE = ("not (b.station_id = '42001' and ts.timestamp >= '2019-06-01' "
           "and ts.timestamp < '2019-06-19')")


def angle_between(a, b):
    """Smallest angle between two bearings, 0-180 degrees."""
    return np.abs((a - b + 180) % 360 - 180)


def distance_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    h = (np.sin((lat2 - lat1) / 2) ** 2
         + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2)
    return 2 * 6371 * np.arcsin(np.sqrt(h))


def weighted_median(values, weights):
    order = np.argsort(values)
    cumulative = np.cumsum(np.asarray(weights)[order])
    return float(np.asarray(values)[order][np.searchsorted(cumulative, cumulative[-1] / 2)])


def read(conn, sql, **params):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


def station_table(ts, positions):
    rows = []
    for station, g in ts.groupby("station"):
        days = g.timestamp.dt.floor("D").nunique()
        span = (g.timestamp.max() - g.timestamp.min()).days + 1
        step = g.timestamp.sort_values().diff().dt.total_seconds().median() / 60
        pos = positions.loc[station]
        rows.append({
            "station": station, "name": pos["name"], "source": "/".join(sorted(g.source.unique())),
            "lat": pos.lat, "lon": pos.lon, "depth_m": pos.depth,
            "first": g.timestamp.min().date(), "last": g.timestamp.max().date(),
            "records": len(g), "step_min": step, "days": days,
            "days_pct": 100 * days / span,
            "hs_median": g.hs.median(), "hs_p95": g.hs.quantile(.95), "hs_max": g.hs.max(),
            "dpd_median": g.dpd.median(), "te_median": g.te.median(),
            "wspd_median": g.wspd.median(), "no_wind": int(g.wdir.isna().sum()),
            "no_mwd": int(g.mwd.isna().sum()),
            "two_systems_pct": 100 * (g.sep > 45).sum() / max(g.sep.notna().sum(), 1),
            "peak_vs_wind_deg": angle_between(g.mwd, g.wdir).median(),
            "storm_records": int(g.is_storm.sum()),
        })
    return pd.DataFrame(rows)


def spectra_table(conn, ts, sample):
    rows = []
    for station, g in ts.groupby("station"):
        g = g.sort_values("timestamp")
        # evenly spaced through the record, so every season and year is included
        picked = g.iloc[np.unique(np.linspace(0, len(g) - 1, min(sample, len(g))).astype(int))]
        sp = read(conn, """select time_step_id as id, frequency, bandwidth, energy_density,
                                  alpha1, alpha2, r1, r2
                           from dirspec.spectra_parameters where time_step_id = any(%(ids)s)""",
                  ids=[int(i) for i in picked.id])
        sp = sp.merge(picked[["id", "wdir"]], on="id")
        complete = sp[["alpha1", "alpha2", "r1", "r2"]].notna().all(axis=1)
        sp["energy"] = sp.energy_density * sp.bandwidth
        row = {"station": station, "sampled": len(picked), "with_spectrum": sp.id.nunique(),
               "incomplete_bins_pct": 100 * (1 - complete.mean()),
               "swell_energy_pct": 100 * sp.energy[sp.frequency < SWELL_BELOW_HZ].sum() / sp.energy.sum()}
        ok = sp[complete & sp.wdir.notna() & (sp.energy > 0)].copy()
        # each record counts once, so storms do not decide the whole result
        ok["weight"] = ok.energy / ok.groupby("id").energy.transform("sum")
        ok["error"] = angle_between(ok.alpha1, ok.wdir.astype(float))
        for name, part in (("all", ok), ("swell", ok[ok.frequency < SWELL_BELOW_HZ]),
                           ("wind_sea", ok[ok.frequency >= SWELL_BELOW_HZ])):
            row[f"wind_error_{name}"] = (weighted_median(part.error.values, part.weight.values)
                                         if len(part) else np.nan)
        row["r1_median"] = weighted_median(ok.r1.values, ok.weight.values) if len(ok) else np.nan
        rows.append(row)
    return pd.DataFrame(rows)


def sector_table(ts):
    known = ts[ts.mwd.notna()]
    sector = (((known.mwd + 22.5) % 360) // 45).astype(int).map(dict(enumerate(SECTORS)))
    return (pd.crosstab(known.station, sector, normalize="index") * 100).reindex(
        columns=SECTORS, fill_value=0).reset_index()


def pair_table(ts, positions):
    """How alike stations are at the same hour. High values mean one leaks into the other."""
    hourly = ts.assign(hour=ts.timestamp.dt.floor("h")).drop_duplicates(["station", "hour"])
    hs = hourly.pivot(index="hour", columns="station", values="hs")
    mwd = hourly.pivot(index="hour", columns="station", values="mwd")
    rows = []
    names = list(hs.columns)
    for i, a in enumerate(names):
        for b in names[i + 1:]:
            both = hs[[a, b]].dropna()
            pa, pb = positions.loc[a], positions.loc[b]
            rows.append({"a": a, "b": b, "km": distance_km(pa.lat, pa.lon, pb.lat, pb.lon),
                         "shared_hours": len(both),
                         "hs_corr": both[a].corr(both[b]) if len(both) > 100 else np.nan,
                         "mwd_diff_median": angle_between(mwd[a], mwd[b]).median()})
    return pd.DataFrame(rows).sort_values("km")


def storm_table(conn):
    """One row per storm and station. Hours are distinct clock hours in range."""
    return read(conn, f"""
        select s.hurdat_storm_id as storm_id, s.storm_name as name, s.season_year as year,
               b.station_id as station, count(distinct ts.id) as records,
               count(distinct date_trunc('hour', ts.timestamp)) as hours,
               min(m.storm_distance_km) as min_km, max(ts.wvht) as hs_max,
               max(t.wind_speed) as storm_kts, min(ts.timestamp)::date as first_day,
               count(distinct ts.id) filter (where ts.wdir is null) as no_wind
        from storms.storm_matches m
        join storms.storms s on s.hurdat_storm_id = m.hurdat_storm_id
        join dirspec.time_steps ts on ts.id = m.time_step_id
        join dirspec.buoys b on b.id = ts.buoy_id
        left join storms.storm_tracks t on t.hurdat_storm_id = m.hurdat_storm_id
                                       and t.timestamp = m.storm_track_time
        where {EXCLUDE}
        group by 1, 2, 3, 4 order by 3, 1, 4""")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", type=int, default=2000, help="spectra to read per station")
    ap.add_argument("--out", help="folder to write the tables to as CSV")
    args = ap.parse_args()

    conn = psycopg2.connect(**db.conn_params(), connect_timeout=10)
    conn.set_session(readonly=True)
    positions = read(conn, """
        select distinct on (b.station_id) b.station_id as station, b.name, d.lat, d.lon,
               max(d.depth) over (partition by b.station_id) as depth
        from dirspec.buoys b join dirspec.buoy_deployments d on d.buoy_id = b.id
        order by b.station_id, d.end_time desc""").set_index("station")
    ts = read(conn, f"""
        select ts.id, b.station_id as station, ts.timestamp, ts.source, ts.is_storm,
               coalesce(ts.wvht, ts.hm0) as hs, ts.dpd, ts.te, ts.mwd,
               ts.wspd, ts.wdir, ts.sea_swell_sep_deg as sep
        from dirspec.time_steps ts join dirspec.buoys b on b.id = ts.buoy_id
        where {EXCLUDE}""")
    ts["timestamp"] = pd.to_datetime(ts.timestamp, utc=True)
    numeric = ["hs", "dpd", "te", "mwd", "wspd", "wdir", "sep"]
    ts[numeric] = ts[numeric].astype(float)
    ts["is_storm"] = ts.is_storm.fillna(False).astype(bool)

    years = pd.crosstab(ts.station, ts.timestamp.dt.year).reset_index()
    tables = {"stations": station_table(ts, positions), "records_by_year": years,
              "spectra": spectra_table(conn, ts, args.sample), "sectors": sector_table(ts),
              "pairs": pair_table(ts, positions), "storms": storm_table(conn)}
    conn.close()
    for name, table in tables.items():
        print(f"\n## {name}\n" + table.to_csv(index=False, float_format="%.2f"))
        if args.out:
            os.makedirs(args.out, exist_ok=True)
            table.to_csv(os.path.join(args.out, f"{name}.csv"), index=False)


if __name__ == "__main__":
    main()
