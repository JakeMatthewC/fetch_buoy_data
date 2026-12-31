import pandas as pd

# modules
import config.config as c
import data.query as q
import processes.utils as u
import processes.calc_D as calc_D
import processes.storm_buoy_match as sbm
from fetch_data.fetch_from_rt import fetch_from_rt
from fetch_data.fetch_from_year import fetch_from_year
from fetch_data.fetch_from_api import fetch_from_api
from fetch_data.fetch_from_cdip import fetch_from_cdip


def run(file_station_id, file_type, file_date, cdip_deployments,
        limit_timesteps=None):
    """Ingest one or more buoy deployments.

    Body is unchanged from the original top-level script; it is wrapped in a
    function so scripts/smoke_test.py can drive the real pipeline against a
    throwaway database rather than re-implementing it.

    limit_timesteps: keep only the earliest N timesteps of each deployment.
    Intended for smoke tests and for trialling a new station without committing
    to a full year. Leave as None for a normal ingest.

    The old start_date/end_date/save_is_storm arguments are gone: they only ever
    chose which timesteps were expanded into dirspec.spectra_directional, and
    that table has been dropped in favour of reconstructing D on demand.
    """
    for station_id, f_date, f_type, cdip_deployment in zip(file_station_id, file_date, file_type, cdip_deployments):
        match f_type:
            case 'noaa-rt':
                df_txt, df_data_spec, df_swdir, df_swdir2, df_swr1, df_swr2, deployment_id = fetch_from_rt(station_id, f_date)
            case 'noaa-year':
                df_txt, df_data_spec, df_swdir, df_swdir2, df_swr1, df_swr2, deployment_id = fetch_from_year(station_id, f_date)
            case 'noaa-api':
                df_txt, df_data_spec, df_swdir, df_swdir2, df_swr1, df_swr2, deployment_id = fetch_from_api(station_id)
            case 'cdip':
                df_txt, df_data_spec, df_swdir, df_swdir2, df_swr1, df_swr2, deployment_id = fetch_from_cdip(station_id, cdip_deployment)
            case _:
                raise ValueError(f"Unsupported file_type entry: {f_type}")

        realtime = f_type in ('noaa-rt', 'noaa-api')
        if df_txt.empty:
            print(f"No new timesteps for buoy {station_id}.")
            continue

        if limit_timesteps:
            # trim before the tide/ENSO/storm steps so a smoke test stays cheap and
            # only requests a short date range from the NOAA tide API
            keep = df_txt['datetime'].sort_values().head(limit_timesteps)
            df_txt = df_txt[df_txt['datetime'].isin(keep)].reset_index(drop=True)
            df_data_spec = df_data_spec[df_data_spec['datetime'].isin(keep)].reset_index(drop=True)
            df_swdir = df_swdir[df_swdir['datetime'].isin(keep)].reset_index(drop=True)
            df_swdir2 = df_swdir2[df_swdir2['datetime'].isin(keep)].reset_index(drop=True)
            df_swr1 = df_swr1[df_swr1['datetime'].isin(keep)].reset_index(drop=True)
            df_swr2 = df_swr2[df_swr2['datetime'].isin(keep)].reset_index(drop=True)
            print(f"limit_timesteps={limit_timesteps}: kept {len(df_txt)} timesteps.")

        # perform calcs for bulk parameters at each timestep
        df_txt = u.df_txt_calcs(df_txt, df_data_spec)
        print("Bulk wave parameters calculated.")

        # get ENSO index values for the timesteps
        df_txt = u.get_enso_index(df_txt)
        print("ENSO index values assigned to timesteps.")

        # get tidal values for the timesteps
        df_txt = u.get_tidal_data(df_txt, deployment_id, realtime=realtime)
        print("Tidal values assigned to timesteps.")

        # move processed timesteps to database
        cur = c.conn.cursor()
        if f_type == 'noaa-year':
            removed = q.remove_realtime(cur, station_id, df_txt['datetime'].min(),
                                        df_txt['datetime'].max())
            if removed:
                print(f"Replacing {removed} realtime records with the yearly file.")
        u.insert_time_steps(cur, df_txt, f_type)
        c.conn.commit()
        print("Timesteps uploaded to database if no conflict.")

        # perform storm analysis at each timestep
        df_txt, _storm_dict = sbm.storm_buoy_match(cur, df_txt, 400, deployment_id)
        print("Completed storm-buoy matches.")

        # filter the timesteps to only unprocessed ones
        # check for spectrum ingested flag across timesteps
        unprocessed_timesteps = u.get_unprocessed_timesteps(cur, str(station_id))
        if not unprocessed_timesteps:
            continue

        flat = [row[0] for row in unprocessed_timesteps if row and row[0] is not None]
        dt_index = pd.to_datetime(flat, utc=True)

        # select timesteps from the current data where ingested flag isn't set to true
        df_data_spec = df_data_spec[df_data_spec['datetime'].isin(dt_index)].reset_index(drop=True)
        df_swr1 = df_swr1[df_swr1['datetime'].isin(dt_index)].reset_index(drop=True)
        df_swr2 = df_swr2[df_swr2['datetime'].isin(dt_index)].reset_index(drop=True)
        df_swdir = df_swdir[df_swdir['datetime'].isin(dt_index)].reset_index(drop=True)
        df_swdir2 = df_swdir2[df_swdir2['datetime'].isin(dt_index)].reset_index(drop=True)

        # save the spectra and determine modality (D itself is calculated on the fly)
        calc_D.calc_D(df_data_spec, df_swdir, df_swdir2, df_swr1, df_swr2, station_id, f_type)
        print(f"Completed processing for buoy {station_id}.")


if __name__ == '__main__':
    # file name parameters
    file_station_id = [134]

    file_type = ["cdip"]
    file_date = ["2024"]
    cdip_deployments = [14]

    run(file_station_id, file_type, file_date, cdip_deployments)
