"""Download and parse NOAA HURDAT2 storm tracks. No database access here."""
from datetime import datetime, timedelta

import pandas as pd
import requests

from processes.storm_buoy_match import haversine_km, calculate_heading

KM_PER_HOUR_TO_KNOTS = 0.539957
TRACK_COLUMNS = ['hurdat_storm_id', 'timestamp', 'lat', 'lon', 'wind_speed', 'pressure',
                 'storm_type', 'heading', 'speed']


def download_hurdat2(url):
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    return response.text


def _motion(start, end):
    """(heading in degrees TOWARD, speed in knots) between two track points."""
    hours = (end['timestamp'] - start['timestamp']).total_seconds() / 3600
    if hours <= 0:
        return None, None
    km = haversine_km(start['lat'], start['lon'], end['lat'], end['lon'])
    return (calculate_heading(start['lat'], start['lon'], end['lat'], end['lon']),
            km / hours * KM_PER_HOUR_TO_KNOTS)


def parse_hurdat2(text):
    """Return (storms, tracks): lists of dicts. Times are UTC without a zone.

    A track point's heading and speed describe the leg that led to it, so the
    first point of each storm has neither.
    """
    storms, tracks = [], []
    prev = None
    for line in text.splitlines():
        fields = [f.strip() for f in line.split(',')]
        if line.startswith(('AL', 'EP')):
            sid = fields[0]
            storms.append({'hurdat_storm_id': sid, 'storm_name': fields[1], 'basin': sid[:2],
                           'season_year': int(sid[4:]), 'storm_number': int(sid[2:4]),
                           'start_time': None, 'end_time': None})
            prev = None
            continue
        if not line.strip():
            continue

        lat, lon = fields[4], fields[5]
        point = {
            'hurdat_storm_id': storms[-1]['hurdat_storm_id'],
            'timestamp': datetime.strptime(fields[0] + fields[1], '%Y%m%d%H%M'),
            'lat': float(lat[:-1]) * (1 if lat[-1] == 'N' else -1),
            'lon': float(lon[:-1]) * (-1 if lon[-1] == 'W' else 1),
            'wind_speed': int(fields[6]),
            'pressure': int(fields[7]) if fields[7].isdigit() else None,   # -999 is missing
            'storm_type': fields[3],
        }
        point['heading'], point['speed'] = _motion(prev, point) if prev else (None, None)
        tracks.append(point)
        prev = point

        storm = storms[-1]
        storm['start_time'] = min(storm['start_time'] or point['timestamp'], point['timestamp'])
        storm['end_time'] = max(storm['end_time'] or point['timestamp'], point['timestamp'])
    return storms, tracks


def interpolate_tracks(tracks, minutes=30):
    """Linearly interpolate each storm to a fixed step. Returns a DataFrame.

    Interpolated points take the storm type of the point before them, and the
    heading and speed of the leg they are on.
    """
    by_storm = {}
    for point in tracks:
        by_storm.setdefault(point['hurdat_storm_id'], []).append(point)

    rows = []
    for points in by_storm.values():
        points = sorted(points, key=lambda p: p['timestamp'])
        for start, end in zip(points, points[1:]):
            steps = int((end['timestamp'] - start['timestamp']).total_seconds() / (minutes * 60))
            heading, speed = _motion(start, end)
            for step in range(steps):
                f = step / steps
                mix = {k: None if start[k] is None or end[k] is None
                       else start[k] + f * (end[k] - start[k])
                       for k in ('lat', 'lon', 'wind_speed', 'pressure')}
                rows.append({**start, **mix, 'heading': heading, 'speed': speed,
                             'timestamp': start['timestamp'] + timedelta(minutes=minutes * step)})
        rows.append(points[-1])
    return pd.DataFrame(rows, columns=TRACK_COLUMNS)
