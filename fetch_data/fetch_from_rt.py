import os

import numpy as np
import pandas as pd

import config.config as c
import data.query as q
import processes.utils as u

RT_EXTS = ('txt', 'data_spec', 'swdir', 'swdir2', 'swr1', 'swr2')


def rt_file(station_id, date, ext):
    return f"{c.noaa_rt_path}/{date}_rt_{station_id}.{ext}"


def fetch_from_rt(station_id, date):
    """Load realtime files saved earlier by fetch_from_api. date: 'YYYY-MM-DD'."""
    missing = [e for e in RT_EXTS if not os.path.exists(rt_file(station_id, date, e))]
    if missing:
        raise FileNotFoundError(f"No saved realtime files for {station_id} on {date}: {missing}")
    raw = {e: pd.read_csv(rt_file(station_id, date, e), index_col=0) for e in RT_EXTS}
    dfs = clean_realtime(raw, station_id)

    # the yearly file is the quality-controlled version of the same records
    keep = ~q.covered_by_year_file(station_id, dfs['txt']['datetime'])
    if not keep.all():
        print(f"Skipping {(~keep).sum()} realtime records already covered by a yearly file.")
        dfs = {e: df[keep.values].reset_index(drop=True) for e, df in dfs.items()}

    deployment_id = f"NOAA-{station_id}-rt"
    if len(dfs['txt']):
        save_deployment(station_id, deployment_id, dfs['txt']['datetime'])

    return (dfs['txt'], dfs['data_spec'], dfs['swdir'], dfs['swdir2'], dfs['swr1'], dfs['swr2'],
            deployment_id)


def clean_realtime(raw, station_id):
    """Put the six realtime tables into the layout fetch_from_year returns.

    Every table comes back with the same timesteps, oldest first.
    """
    dfs = {'txt': u.mask_stdmet_sentinels(u.datetime_dfs(raw['txt'].copy(), station_id))}
    for ext in RT_EXTS[1:]:
        dfs[ext] = _spectral_table(raw[ext], ext, station_id)

    # The newest record can be in some files and not others yet.
    common = set(dfs['txt']['datetime'])
    for df in dfs.values():
        common &= set(df['datetime'])
    for ext, df in dfs.items():
        df = df[df['datetime'].isin(common)].drop_duplicates('datetime')
        dfs[ext] = df.sort_values('datetime').reset_index(drop=True)
    return dfs


def _spectral_table(raw, ext, station_id):
    """Pick the pipeline's 46 bins out of rows of 'value (frequency)' pairs."""
    # data_spec has a separation frequency before the pairs
    first = 6 if ext == 'data_spec' else 5
    labels = raw.iloc[:, first + 1::2]
    if not (labels.nunique(dropna=False) == 1).all():
        raise ValueError(f"{station_id}.{ext}: frequency bins change within the file.")
    freqs = labels.iloc[0].astype(str).str.strip('()').astype(float).to_numpy()

    # labels are rounded to 3 decimals, so 0.0325 reads (0.033)
    gap = np.abs(freqs[None, :] - c.noaa_freqs[:, None])
    if gap.min(axis=1).max() > 0.00051:
        raise ValueError(
            f"{station_id}.{ext} does not use the NDBC frequency bins. Stations run by CDIP "
            "do this; ingest those with file type 'cdip'.")
    values = raw.iloc[:, first::2].iloc[:, gap.argmin(axis=1)].astype(float)
    values.columns = range(1, len(c.noaa_freqs) + 1)

    # unlike the yearly files, realtime r1 and r2 are not scaled by 100
    if ext in ('swr1', 'swr2') and values.max().max() > 1.0:
        raise ValueError(f"{station_id}.{ext} has values above 1; expected 0 to 1.")

    times = u.datetime_dfs(raw.iloc[:, :5].copy(), station_id)
    return pd.concat([times, values], axis=1)


def save_deployment(station_id, deployment_id, timestamps):
    row = u.get_noaa_station_row(station_id)
    if row.empty:
        raise ValueError(f"Station {station_id} is not in {c.noaa_stations_path}.")

    cur = c.conn.cursor()
    q.insert_buoy(cur, {'station_id': station_id, 'name': str(row['name'].iloc[0]),
                        'project': 'NOAA'})
    c.conn.commit()
    buoy_id = q.get_buoy_id(str(station_id)).loc[0, 'id']
    q.extend_deployment(cur, {
        'buoy_id': buoy_id,
        'deployment_id': deployment_id,
        'start_time': timestamps.min(),
        'end_time': timestamps.max(),
        'latitude': float(row['lat'].iloc[0]),
        'longitude': float(row['lon'].iloc[0]),
        'deployment_type': 'NOAA',
        'depth': None,
    })
    c.conn.commit()
