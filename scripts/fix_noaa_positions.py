"""Correct the stored positions of NOAA buoys, and the storm matches that used them.

    python scripts/fix_noaa_positions.py --dry-run    # report the changes, keep none
    python scripts/fix_noaa_positions.py

Until 2026-12-31 every NOAA deployment was stored at the station's current position,
whatever the year. This gives each its dated positions (fetch_data/noaa_positions.py),
splitting a year in which the buoy moved, then matches the affected records with storms
again. Spectra, waves, wind and tide are not touched.

Everything is one transaction, so a failed run leaves nothing behind. Running it again
changes nothing. Honours the PGDIRSPEC_* environment variables (see config/db.py).
"""
import argparse
import os
import sys

import pandas as pd
import psycopg2

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
import config.db as db  # noqa: E402
import data.query as q  # noqa: E402
import processes.storm_buoy_match as sbm  # noqa: E402
from fetch_data.noaa_positions import (  # noqa: E402
    load_metadata, position_history, split_by_position)

MAX_DISTANCE_KM = 400


def storm_labels(cur, buoy_id, start, end):
    """{timestep id: (storm id, distance)} for the records labelled with a storm."""
    cur.execute("""
        SELECT id, hurdat_storm_id, storm_distance_km FROM dirspec.time_steps
        WHERE buoy_id = %s AND timestamp BETWEEN %s AND %s AND is_storm
    """, (buoy_id, start, end))
    return {i: (storm, km) for i, storm, km in cur.fetchall()}


def rematch(cur, buoy_id, positions):
    """Match one deployment's records with storms again, from nothing."""
    start, end = positions[0][0], positions[-1][1]
    cur.execute("""
        DELETE FROM storms.storm_matches WHERE time_step_id IN (
            SELECT id FROM dirspec.time_steps
            WHERE buoy_id = %s AND timestamp BETWEEN %s AND %s)
    """, (buoy_id, start, end))
    cur.execute("""
        UPDATE dirspec.time_steps
        SET is_storm = FALSE, storm_name = NULL, storm_type = NULL, storm_heading_deg = NULL,
            storm_speed_kts = NULL, storm_distance_km = NULL, hurdat_storm_id = NULL
        WHERE buoy_id = %s AND timestamp BETWEEN %s AND %s AND is_storm
    """, (buoy_id, start, end))

    for start, end, lat, lon in positions:
        cur.execute("""
            SELECT st.hurdat_storm_id, s.storm_name, st.timestamp, st.lat, st.lon,
                   st.storm_type, st.heading, st.speed
            FROM storms.storm_tracks st
            JOIN storms.storms s ON st.hurdat_storm_id = s.hurdat_storm_id
            WHERE st.timestamp BETWEEN %s::timestamptz - INTERVAL '15 minutes'
                                   AND %s::timestamptz + INTERVAL '15 minutes'
        """, (start, end))
        columns = [d[0] for d in cur.description]
        for values in cur.fetchall():
            storm = dict(zip(columns, values))
            km = sbm.haversine_km(storm['lat'], storm['lon'], lat, lon)
            if km > MAX_DISTANCE_KM:
                continue
            # the same 15 minutes and closest-wins rules as when data is loaded
            cur.execute("""
                SELECT id FROM dirspec.time_steps
                WHERE buoy_id = %s AND timestamp BETWEEN %s AND %s
                  AND timestamp BETWEEN %s::timestamptz - INTERVAL '15 minutes'
                                    AND %s::timestamptz + INTERVAL '15 minutes'
            """, (buoy_id, start, end, storm['timestamp'], storm['timestamp']))
            for (time_step_id,) in cur.fetchall():
                sbm.update_storm_match(cur, time_step_id, storm['hurdat_storm_id'], km,
                                       storm['timestamp'])
                row, name = sbm.update_buoy_time_steps({}, storm, km)
                sbm.update_time_steps_table(cur, row, name, time_step_id)


def fix_positions(cur, metadata):
    """Returns one row per changed deployment, for the report."""
    cur.execute("""
        SELECT DISTINCT b.id, b.station_id, bd.deployment_id
        FROM dirspec.buoys b JOIN dirspec.buoy_deployments bd ON bd.buoy_id = b.id
        WHERE bd.deployment_type = 'NOAA' ORDER BY b.station_id, bd.deployment_id
    """)
    report = []
    for buoy_id, station_id, deployment_id in cur.fetchall():
        history = position_history(metadata, station_id)
        if not history:
            print(f"No position history for {station_id}; left as it is.")
            continue
        old = q.get_positions(cur, buoy_id, deployment_id)
        start, end = old[0][0], old[-1][1]
        new = split_by_position(history, start, end)
        if not q.save_positions(cur, buoy_id, deployment_id, new):
            continue

        before = storm_labels(cur, buoy_id, start, end)
        rematch(cur, buoy_id, new)
        after = storm_labels(cur, buoy_id, start, end)
        both = before.keys() & after.keys()
        report.append({
            'deployment': deployment_id,
            'positions': len(new),
            'moved_km': max(sbm.haversine_km(old[0][2], old[0][3], p[2], p[3]) for p in new),
            'storm_before': len(before),
            'storm_after': len(after),
            'gained': len(after.keys() - before.keys()),
            'lost': len(before.keys() - after.keys()),
            'other_storm': sum(before[i][0] != after[i][0] for i in both),
            'max_change_km': max((abs(before[i][1] - after[i][1]) for i in both), default=0.0),
        })
    return pd.DataFrame(report)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="report the changes, keep none")
    args = ap.parse_args()

    metadata = load_metadata()
    params = db.conn_params()
    print(f"Database: {params['host']}:{params['port']}/{params['dbname']}")
    conn = psycopg2.connect(**params, connect_timeout=10)
    try:
        with conn.cursor() as cur:
            report = fix_positions(cur, metadata)
        if report.empty:
            print("Every NOAA position is already right.")
            return
        print(report.round(1).to_string(index=False))
        counts = ['storm_before', 'storm_after', 'gained', 'lost', 'other_storm']
        print("Total:", report[counts].sum().to_dict())
        if args.dry_run:
            conn.rollback()
            print("Dry run, nothing kept.")
        else:
            conn.commit()
            print("Saved.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
