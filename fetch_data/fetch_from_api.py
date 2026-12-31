import io
import os
from datetime import datetime

import pandas as pd
import requests

import config.config as c
from fetch_data.fetch_from_rt import RT_EXTS, fetch_from_rt, rt_file


def fetch_from_api(station_id):
    """Download the last 45 days from NDBC, save them, then load them.

    NDBC deletes realtime files after 45 days, so the saved copy is the only way
    to rebuild these records before the yearly file is published.
    """
    raw = {}
    for ext in RT_EXTS:
        response = requests.get(f"{c.url}{station_id}.{ext}", timeout=30)
        if response.status_code == 404:
            raise FileNotFoundError(f"NDBC has no realtime {ext} file for station {station_id}.")
        response.raise_for_status()
        raw[ext] = parse_realtime(response.text, ext)

    # save only once all six have arrived
    date = datetime.today().strftime('%Y-%m-%d')
    os.makedirs(c.noaa_rt_path, exist_ok=True)
    for ext, df in raw.items():
        df.to_csv(rt_file(station_id, date, ext))
    return fetch_from_rt(station_id, date)


def parse_realtime(text, ext):
    """Read one realtime file as NDBC serves it."""
    # 999.0 is only a fill value in the spectral files; stdmet marks gaps with MM
    if ext == 'txt':
        return pd.read_csv(io.StringIO(text), sep=r'\s+', skiprows=[1], na_values=['MM'])
    return pd.read_csv(io.StringIO(text), sep=r'\s+', skiprows=1, header=None,
                       na_values=['MM', '999.0'])
