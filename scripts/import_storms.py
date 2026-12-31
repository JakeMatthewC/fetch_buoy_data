"""Import HURDAT2 storms, then flag stored buoy timesteps that were near them.

    python scripts/import_storms.py --dry-run        # list new storms, write nothing
    python scripts/import_storms.py
    python scripts/import_storms.py --file hurdat2.txt

Storms that already have tracks in the database are skipped, so NOAA's later corrections
to them are not picked up. Seasons whose storms NOAA has renumbered are skipped too. Everything is written
in one transaction, so a failed run leaves nothing behind and can simply be re-run.
NOAA renames the file with each yearly release: update hurdat2_url in
config/paths.py, or pass --url.

Honours the PGDIRSPEC_* environment variables (see config/db.py).
"""
import argparse
import io
import os
import sys

import psycopg2
from psycopg2.extras import execute_values

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
import config as c  # noqa: E402
import config.db as db  # noqa: E402
from fetch_data.fetch_from_hurdat2 import (  # noqa: E402
    TRACK_COLUMNS, download_hurdat2, interpolate_tracks, parse_hurdat2)
from processes.storm_buoy_match import match_new_storms  # noqa: E402

STORM_COLUMNS = ['hurdat_storm_id', 'storm_name', 'basin', 'season_year', 'storm_number',
                 'start_time', 'end_time']


def import_storms(conn, text, dry_run=False):
    """Import every storm in HURDAT2 text that has no tracks yet. Returns the new storms."""
    storms, tracks = parse_hurdat2(text)
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT hurdat_storm_id FROM storms.storm_tracks")
        existing = {row[0] for row in cur.fetchall()}
        new = [s for s in storms if s['hurdat_storm_id'] not in existing]
        # NOAA sometimes reanalyses old seasons and renumbers their storms. A stored ID that
        # is gone from the file shows it, and importing would add the same storm twice.
        redone = {int(i[4:]) for i in existing - {s['hurdat_storm_id'] for s in storms}
                  if i[:2] in {s['basin'] for s in storms}}
        skipped = [s['hurdat_storm_id'] for s in new if s['season_year'] in redone]
        new = [s for s in new if s['season_year'] not in redone]
        if redone:
            print(f"Renumbered by NOAA since they were stored, left as they are: seasons "
                  f"{sorted(redone)}. Skipped {skipped}.")
        print(f"{len(storms)} storms in the file, {len(new)} new.")
        if dry_run or not new:
            return new

        execute_values(cur, f"""
            INSERT INTO storms.storms ({', '.join(STORM_COLUMNS)})
            VALUES %s
            ON CONFLICT (hurdat_storm_id) DO NOTHING
        """, [[s[k] for k in STORM_COLUMNS] for s in new])

        names = {s['hurdat_storm_id']: s['storm_name'] for s in new}
        track_df = interpolate_tracks([t for t in tracks if t['hurdat_storm_id'] in names])
        rows = track_df.astype(object).where(track_df.notna(), None)
        execute_values(cur, f"""
            INSERT INTO storms.storm_tracks ({', '.join(TRACK_COLUMNS)})
            VALUES %s
        """, rows.values.tolist())
        print(f"{len(rows)} track points added. Matching buoys ...")

        rows['storm_name'] = rows['hurdat_storm_id'].map(names)
        print(f"{match_new_storms(cur, rows)} storm-buoy matches found.")
    conn.commit()
    return new


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=c.hurdat2_url)
    ap.add_argument("--file", help="read a downloaded HURDAT2 file instead of --url")
    ap.add_argument("--dry-run", action="store_true", help="list new storms, write nothing")
    args = ap.parse_args()

    if args.file:
        with io.open(args.file, encoding="utf-8") as fh:
            text = fh.read()
    else:
        text = download_hurdat2(args.url)

    params = db.conn_params()
    print(f"Database: {params['host']}:{params['port']}/{params['dbname']}")
    conn = psycopg2.connect(**params, connect_timeout=10)
    try:
        new = import_storms(conn, text, dry_run=args.dry_run)
    finally:
        conn.close()
    if args.dry_run:
        for s in new:
            print(f"  {s['hurdat_storm_id']} {s['storm_name']}")


if __name__ == "__main__":
    main()
