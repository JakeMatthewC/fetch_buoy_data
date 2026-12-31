"""Where NOAA buoys were, and when.

NDBC's station list (activestations.xml) has only the current position. Its station
metadata lists every deployment with dates, which is what a past year needs: 42055 was
18 km from its current position until March 2023.
"""
import os
import time
import xml.etree.ElementTree as ET

import pandas as pd
import requests

import config.config as c
import data.query as q
import processes.utils as u

MAX_AGE_DAYS = 7


def load_metadata():
    """NDBC's station metadata as an XML tree, downloaded again when over a week old."""
    path = c.noaa_metadata_path
    if not os.path.exists(path) or time.time() - os.path.getmtime(path) > MAX_AGE_DAYS * 86400:
        try:
            response = requests.get(c.noaa_metadata_url, timeout=60)
            response.raise_for_status()
            ET.fromstring(response.content)   # never replace a good copy with a bad one
            with open(path, "wb") as f:
                f.write(response.content)
        except (requests.exceptions.RequestException, ET.ParseError) as e:
            if not os.path.exists(path):
                raise RuntimeError(f"Could not download NDBC's station positions: {e}") from e
            print(f"Could not refresh NDBC's station positions, using the saved copy: {e}")
    return ET.parse(path).getroot()


def position_history(metadata, station_id):
    """[(start, lat, lon), ...] for one station, oldest first. Dates start at 00:00 UTC."""
    station = metadata.find(f"station[@id='{station_id}']")
    if station is None:
        return []
    history = [(pd.Timestamp(h.get("start"), tz="UTC"), float(h.get("lat")), float(h.get("lng")))
               for h in station.findall("history")]
    # NDBC lists the newest first, so reversing keeps entries of the same day in order
    return sorted(reversed(history), key=lambda h: h[0])


def split_by_position(history, start, end):
    """Cut start..end wherever the buoy moved: [(start, end, lat, lon), ...].

    A piece ends a minute before the next one starts, the resolution of NDBC's times,
    so no record belongs to two. Service visits that left the buoy in place are ignored.
    """
    # the last known position before the start, or the first one if there is none
    before = [h for h in history if h[0] <= start] or history[:1]
    pieces = [(start, *before[-1][1:])]
    for moved, lat, lon in history:
        if not start < moved <= end:
            continue
        if pieces[-1][0] == moved:
            pieces.pop()          # two entries on one day: the later one counts
        if not pieces or pieces[-1][1:] != (lat, lon):
            pieces.append((moved, lat, lon))

    ends = [piece[0] - pd.Timedelta(minutes=1) for piece in pieces[1:]] + [end]
    return [(s, e, lat, lon) for (s, lat, lon), e in zip(pieces, ends)]


def save_noaa_deployment(station_id, deployment_id, timestamps):
    """Save the buoy and its deployment, one row per position it had.

    Widens a deployment that is already there, for realtime data, where every run brings
    a new date range for the same station.
    """
    row = u.get_noaa_station_row(station_id)
    if row.empty:
        raise ValueError(f"Station {station_id} is not in {c.noaa_stations_path}.")
    history = position_history(load_metadata(), station_id)
    if not history:
        print(f"NDBC has no position history for {station_id}; using its current position.")
        history = [(timestamps.min(), float(row['lat'].iloc[0]), float(row['lon'].iloc[0]))]

    cur = c.conn.cursor()
    q.insert_buoy(cur, {
        'station_id': station_id,
        # .iloc[0] (positional), not [0] (label-based): get_noaa_station_row returns
        # a .loc[] slice that keeps the original index, so station 42001 sits at
        # label 139 and row['name'][0] raises KeyError.
        'name': str(row['name'].iloc[0]),
        'project': 'NOAA'
    })
    c.conn.commit()
    buoy_id = int(q.get_buoy_id(str(station_id)).loc[0, 'id'])

    stored = q.get_positions(cur, buoy_id, deployment_id)
    start = min([timestamps.min()] + [p[0] for p in stored])
    end = max([timestamps.max()] + [p[1] for p in stored])
    q.save_positions(cur, buoy_id, deployment_id, split_by_position(history, start, end))
    c.conn.commit()
