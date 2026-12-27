"""Which distant storms could have sent the swell seen at a buoy.

Waves leave a storm and disperse: in deep water energy travels at g / (4 pi f), so
12 s swell covers about 810 km a day and arrives before shorter waves. For each
buoy time and frequency this finds where a storm WAS when waves of that frequency
had to leave it to arrive at that time.

Separate from time_steps.is_storm, which flags storms within 400 km at the moment
of the reading. Computed on demand from storm tracks, not stored.

WHAT IT DOES NOT KNOW
- Only tropical cyclones are in HURDAT2. Most swell comes from other weather, so no
  source here does not mean no swell.
- It says swell COULD arrive, not that it did or how big it was. Storm size, fetch
  and the direction a storm throws its waves are not modelled.
- Travel is along a great circle at deep-water speed.
"""
import numpy as np
import pandas as pd
from global_land_mask import globe

G = 9.81
EARTH_KM = 6371.0
PATH_STEP_KM = 10.0

COLUMNS = ['timestamp', 'frequency', 'hurdat_storm_id', 'distance_km', 'bearing_deg',
           'travel_hours', 'wind_kts', 'storm_lat', 'storm_lon']


def group_speed_kmh(freqs):
    """Deep-water group velocity, km/h."""
    return G / (4 * np.pi * np.asarray(freqs, dtype=float)) * 3.6


def distance_and_bearing(lat, lon, lats, lons):
    """Great-circle km, and bearing in degrees FROM which waves would arrive."""
    p1, p2 = np.radians(lat), np.radians(np.asarray(lats, dtype=float))
    dlon = np.radians(np.asarray(lons, dtype=float) - lon)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dlon / 2) ** 2
    km = 2 * EARTH_KM * np.arcsin(np.sqrt(np.clip(a, 0, 1)))
    bearing = np.degrees(np.arctan2(
        np.sin(dlon) * np.cos(p2),
        np.cos(p1) * np.sin(p2) - np.sin(p1) * np.cos(p2) * np.cos(dlon))) % 360
    return km, bearing


def longest_land_km(lat, lon, km, bearing):
    """Longest unbroken stretch of land on each path from the buoy, km.

    The longest stretch, not the total: swell bends around small islands but not
    around Florida or Cuba.
    """
    km, bearing = np.atleast_1d(km), np.radians(np.atleast_1d(bearing))
    steps = np.arange(PATH_STEP_KM, max(km.max(), PATH_STEP_KM) + PATH_STEP_KM, PATH_STEP_KM)
    d = steps[None, :] / EARTH_KM
    p, b = np.radians(lat), bearing[:, None]
    lats = np.arcsin(np.sin(p) * np.cos(d) + np.cos(p) * np.sin(d) * np.cos(b))
    lons = np.radians(lon) + np.arctan2(np.sin(b) * np.sin(d) * np.cos(p),
                                        np.cos(d) - np.sin(p) * np.sin(lats))
    land = globe.is_land(np.degrees(lats), (np.degrees(lons) + 180) % 360 - 180)
    land &= steps[None, :] <= km[:, None]

    longest = run = np.zeros(len(km))
    for column in land.T:
        run = np.where(column, run + PATH_STEP_KM, 0.0)
        longest = np.maximum(longest, run)
    return longest


def swell_sources(tracks, lat, lon, times, freqs, max_km=3000.0, min_wind_kts=34.0,
                  max_land_km=50.0):
    """One row per (time, frequency, storm) that could have supplied the swell.

    tracks: hurdat_storm_id, timestamp, lat, lon, wind_speed. Start it early enough:
            see max_travel(). Times without a zone are taken as UTC.
    lat, lon: buoy position. times: buoy observation times. freqs: Hz.

    If one storm qualifies from two places at once, the stronger wind is kept.
    """
    t_obs = pd.DatetimeIndex(pd.to_datetime(times, utc=True)).unique().sort_values()
    t_h = (t_obs - pd.Timestamp(0, tz='UTC')) / pd.Timedelta(hours=1)
    t_h = t_h.to_numpy(dtype=float)
    out = []

    for storm_id, track in tracks.groupby('hurdat_storm_id'):
        track = track.sort_values('timestamp')
        left = pd.DatetimeIndex(pd.to_datetime(track['timestamp'], utc=True))
        left = ((left - pd.Timestamp(0, tz='UTC')) / pd.Timedelta(hours=1)).to_numpy(dtype=float)
        s_lat, s_lon, wind = (track[k].to_numpy(dtype=float) for k in ('lat', 'lon', 'wind_speed'))

        km, bearing = distance_and_bearing(lat, lon, s_lat, s_lon)
        usable = (km <= max_km) & (wind >= min_wind_kts)
        if not usable.any():
            continue
        usable[usable] = longest_land_km(lat, lon, km[usable], bearing[usable]) <= max_land_km
        leg = np.flatnonzero(usable[:-1] & usable[1:])
        if not len(leg):
            continue

        for freq, speed in zip(freqs, group_speed_kmh(freqs)):
            arrive = left + km / speed
            a, b = arrive[leg], arrive[leg + 1]
            lo, hi = np.minimum(a, b), np.maximum(a, b)
            i0, i1 = np.searchsorted(t_h, [lo.min(), hi.max()], side='left')
            now = t_h[i0:i1]
            ti, li = np.nonzero((now[:, None] >= lo) & (now[:, None] < hi))
            if not len(ti):
                continue
            f = (now[ti] - a[li]) / (b[li] - a[li])
            k = leg[li]
            mix = {n: v[k] + f * (v[k + 1] - v[k])
                   for n, v in (('wind_kts', wind), ('storm_lat', s_lat), ('storm_lon', s_lon))}
            d, brg = distance_and_bearing(lat, lon, mix['storm_lat'], mix['storm_lon'])
            hit = pd.DataFrame({'timestamp': t_obs[i0 + ti], 'frequency': freq,
                                'hurdat_storm_id': storm_id, 'distance_km': d,
                                'bearing_deg': brg, 'travel_hours': d / speed, **mix})
            out.append(hit.sort_values('wind_kts', ascending=False).drop_duplicates('timestamp'))

    if not out:
        return pd.DataFrame(columns=COLUMNS)
    return (pd.concat(out)[COLUMNS]
            .sort_values(['timestamp', 'frequency', 'distance_km']).reset_index(drop=True))


def max_travel(freqs, max_km=3000.0):
    """How far before the first buoy time the tracks need to start."""
    return pd.Timedelta(hours=float(max_km / group_speed_kmh(freqs).min()))


def summarise_sources(sources):
    """One row per (time, frequency): source count, nearest two, and their angle apart.

    source_angle_deg is what separates two storms on the same bearing, which look
    like one, from two on opposite sides, which make a mixed sea.
    """
    s = sources.sort_values(['timestamp', 'frequency', 'distance_km'])
    keys = ['timestamp', 'frequency']
    rank = s.groupby(keys).cumcount()
    fields = ['hurdat_storm_id', 'distance_km', 'bearing_deg', 'wind_kts']
    first = s[rank == 0].set_index(keys)[fields].add_prefix('nearest_')
    second = s[rank == 1].set_index(keys)[fields].add_prefix('second_')
    out = s.groupby(keys).size().rename('source_count').to_frame().join(first).join(second)
    out['source_angle_deg'] = angle_between(out['nearest_bearing_deg'].astype(float),
                                            out['second_bearing_deg'].astype(float))
    return out.reset_index()


def angle_between(a, b):
    """Unsigned angle between two bearings, 0-180 degrees."""
    return ((a - b + 180) % 360 - 180).abs() if hasattr(a, 'abs') else abs((a - b + 180) % 360 - 180)
