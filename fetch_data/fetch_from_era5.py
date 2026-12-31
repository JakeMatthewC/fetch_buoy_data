import cdsapi
import glob
import math
import netCDF4
import numpy as np
import os
import pandas as pd
import shutil
import tempfile
import xarray as xr
import zipfile

def era5_box(lat, lon, step=0.25):
    """[N, W, S, E] of the ERA5 grid cell around a point.

    The API rejects an area with no grid point inside it, so a buoy's exact
    position cannot be requested directly.
    """
    south, west = math.floor(lat / step) * step, math.floor(lon / step) * step
    return [south + step, west, south, west + step]

def at_buoy(ds, lat, lon):
    """Interpolate a gridded ERA5 dataset to the buoy. Older cached files hold one point."""
    if ds.sizes.get('latitude', 1) == 1 and ds.sizes.get('longitude', 1) == 1:
        return ds
    return ds.interp(latitude=lat, longitude=lon)

def download_era5(months, lat, lon, zip_path):
    """Cache the months that have no file yet, using one request for all of them.

    Uses the hourly time-series dataset: same values as reanalysis-era5-single-levels,
    but it answers in seconds and takes any date range. zip_path(month) names the cache file.
    """
    missing = [m for m in months if not os.path.exists(zip_path(m))]
    if not missing:
        return
    first, last = missing[0], missing[-1] + pd.offsets.MonthEnd(1)
    if last > pd.Timestamp.now() - pd.Timedelta(days=7):
        raise ValueError(f"ERA5 does not cover all of {last:%Y-%m} yet; try again next month.")

    with tempfile.TemporaryDirectory() as tmp:
        raw = os.path.join(tmp, 'era5.zip')
        cdsapi.Client().retrieve(
            'reanalysis-era5-single-levels-timeseries',
            {
                'variable': [
                    '10m_u_component_of_wind',
                    '10m_v_component_of_wind',
                    '10m_wind_gust_since_previous_post_processing',
                    '2m_temperature',
                    'mean_sea_level_pressure',
                ],
                'date': [f"{first:%Y-%m-%d}/{last:%Y-%m-%d}"],
                'area': era5_box(lat, lon),  # [N, W, S, E]
                'data_format': 'netcdf',
            },
            raw
        )
        with zipfile.ZipFile(raw) as z:
            z.extractall(tmp)
        ds = xr.merge([xr.load_dataset(f) for f in glob.glob(os.path.join(tmp, '*.nc'))])

        for m in missing:
            month = ds.sel(valid_time=f"{m:%Y-%m}")
            if month.sizes['valid_time'] != 24 * m.days_in_month:
                raise ValueError(f"ERA5 returned an incomplete {m:%Y-%m}.")
            nc, part = os.path.join(tmp, f"era5_{m:%Y%m}.nc"), zip_path(m) + '.part'
            month.to_netcdf(nc)
            os.makedirs(os.path.dirname(part), exist_ok=True)
            with zipfile.ZipFile(part, 'w', zipfile.ZIP_DEFLATED) as z:
                z.write(nc, os.path.basename(nc))
            os.replace(part, zip_path(m))
    print(f"Fetched ERA5 data for {len(missing)} month(s) from api.")

def fetch_from_era5(station_id, era5_start_time, lat, lon, era5_output_file, era5_zip_output_file):
    download_era5([pd.Timestamp(era5_start_time)], lat, lon, lambda m: era5_zip_output_file)

    # unzip the nc file
    # create a temporary extract folder
    extract_dir = f"{os.path.dirname(era5_output_file)}/extracted"
    with zipfile.ZipFile(era5_zip_output_file, 'r') as zip_ref:
        zip_ref.extractall(extract_dir)

    # Find all .nc files for the month in extract folder
    nc_files = [
        os.path.join(extract_dir, f)
        for f in os.listdir(extract_dir)
        if f.endswith(".nc")
    ]

    if not nc_files:
        raise FileNotFoundError(f"No .nc files found for ERA5 {station_id} {era5_start_time:%Y%m}")

    # load and close files
    datasets = []
    for f in nc_files:
        with xr.open_dataset(f, engine='netcdf4') as ds_tmp:
            datasets.append(ds_tmp.load())

    # merge the files
    ds = at_buoy(xr.merge(datasets), lat, lon)

    # save the combined nc file to the station folder
    ds.to_netcdf(era5_output_file)
    print(f"Saved merged .nc to local drive: {era5_output_file}")

    # Clean up
    shutil.rmtree(extract_dir)

    if ds is not None:
        # Extract raw data
        met_timestamps = pd.to_datetime(ds['valid_time'].values)
        u10 = ds['u10'].values.squeeze()
        v10 = ds['v10'].values.squeeze()
        gst = ds['fg10'].values.squeeze()
        atmp = ds['t2m'].values.squeeze() - 273.15  # K to °C
        pres = ds['msl'].values.squeeze() / 100     # Pa to hPa

        # Combine into DataFrame
        df = pd.DataFrame({
            'datetime': met_timestamps,
            'u10': u10,
            'v10': v10,
            'GST': gst,
            'ATMP': atmp,
            'PRES': pres,
        })

        # Interpolate to 30-minute timesteps
        df.set_index('datetime', inplace=True)
        df_30min = df.resample('30min').interpolate(method='linear')

        # Calculate wind speed and direction
        u = df_30min['u10']
        v = df_30min['v10']
        wspd = np.sqrt(u**2 + v**2)
        wdir = (180 + np.degrees(np.arctan2(u, v))) % 360  # Compass direction

        df_30min['WSPD'] = wspd
        df_30min['WDIR'] = wdir

        # Optional: drop raw components
        df_30min = df_30min.drop(columns=['u10', 'v10']).reset_index()

        # ensure datetime correct format
        df_30min['datetime'] = pd.to_datetime(df_30min['datetime']).dt.tz_localize('UTC')

        return df_30min
