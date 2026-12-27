from math import radians, degrees, sin, cos, sqrt, atan2
import pandas as pd
from sqlalchemy import create_engine, text
from psycopg2.extras import execute_values

import config.db as db

# connects on first query, not at import
engine = create_engine(db.conn_str())

def storm_buoy_match(cur, buoy_df, max_distance_km, deployment_id):
    """Flag a newly ingested deployment's timesteps that were near a storm.

    match_new_storms() is the other direction.
    """
    storm_dict = {}

    # find the start and end timestamps for the buoy data being pulled in
    buoy_timestamps = buoy_df['datetime']
    start_datetime = min(buoy_timestamps)
    end_datetime = max(buoy_timestamps)
    station_id = buoy_df.loc[0,'station_id']

    # get stormtrack timesteps within this timeframe
    storms_within_timestamps = find_storms_within_timestamps(start_datetime, end_datetime)

    for _, storm_row in storms_within_timestamps.iterrows():
        storm_timestamp = storm_row['timestamp']
        
        # query the buoy timestep closest to the stormtrack timestep
        buoy_id = get_buoy_id(station_id)
        buoy_ts = find_buoy_timestamp(storm_timestamp, buoy_id, deployment_id)
        if buoy_ts.empty == False:
            timestamp = buoy_ts['timestamp'].iloc[0]
            buoy_df_timestep = buoy_df[buoy_df['datetime'] == timestamp]

            # check for conditions to set is_storm=True
            for _, buoy_row in buoy_df_timestep.iterrows():
                storm_lat = storm_row['lat']
                storm_lon = storm_row['lon']
                dist = haversine_km(storm_lat, storm_lon, buoy_ts['lat'].iloc[0], buoy_ts['lon'].iloc[0])

                if dist <= max_distance_km:
                    hurdat_storm_id = storm_row['hurdat_storm_id']
                    time_step_id = int(buoy_ts['id'].iloc[0])

                    # update database tables
                    update_storm_match(cur, time_step_id, hurdat_storm_id, dist, storm_timestamp)
                    buoy_df_timestep, storm_name = update_buoy_time_steps(buoy_row, storm_row, dist)
                    update_time_steps_table(cur, buoy_row, storm_name, time_step_id)

                    storm_dict[time_step_id] = True

    return buoy_df, storm_dict

def match_new_storms(cur, storm_df, max_distance_km=400):
    """Flag stored buoy timesteps that were near newly imported storm tracks.

    storm_df: track points with storm_name. Returns the number of matches.
    storm_buoy_match() is the other direction.
    """
    matches = 0
    for _, storm_row in storm_df.iterrows():
        for _, buoy_row in find_buoys_with_timestamp(storm_row['timestamp']).iterrows():
            dist = haversine_km(storm_row['lat'], storm_row['lon'], buoy_row['lat'], buoy_row['lon'])
            if dist <= max_distance_km:
                time_step_id = int(buoy_row['id'])
                update_storm_match(cur, time_step_id, storm_row['hurdat_storm_id'], dist, storm_row['timestamp'])
                row, storm_name = update_buoy_time_steps(buoy_row.copy(), storm_row, dist)
                update_time_steps_table(cur, row, storm_name, time_step_id)
                matches += 1
    return matches

def find_buoys_with_timestamp(storm_timestamp):
    # position belongs to the deployment, not the buoy. DISTINCT ON keeps one row
    # per timestep if two deployments of a station overlap.
    df = pd.read_sql(text("""
        SELECT DISTINCT ON (ts.id) ts.id, ts.timestamp, bd.lat, bd.lon
        FROM dirspec.time_steps ts
        JOIN dirspec.buoy_deployments bd
            ON ts.buoy_id = bd.buoy_id
            AND ts.timestamp BETWEEN bd.start_time AND bd.end_time
        WHERE ts.timestamp BETWEEN (:storm_timestamp - INTERVAL '15 minutes')
                               AND (:storm_timestamp + INTERVAL '15 minutes')
        ORDER BY ts.id, bd.start_time DESC
    """), engine, params={"storm_timestamp": storm_timestamp})
    return df

def get_buoy_id(station_id):
    # Get buoy ID (assumes station_id already inserted in buoys)
    buoy_id = pd.read_sql(text("""SELECT id FROM dirspec.buoys WHERE station_id = :station_id
        """), engine, params={"station_id": station_id})
    return buoy_id.loc[0, 'id']

def find_buoy_timestamp(storm_timestamp, buoy_id, deployment_id):
    df = pd.read_sql(text("""
        SELECT ts.id, ts.timestamp, b.lat, b.lon  
        FROM dirspec.time_steps ts
        JOIN dirspec.buoy_deployments b on ts.buoy_id = b.buoy_id
        WHERE ts.timestamp BETWEEN (:storm_timestamp - INTERVAL '15 minutes')
                               AND (:storm_timestamp + INTERVAL '15 minutes')  
        AND b.buoy_id = :buoy_id  
        AND b.deployment_id = :deployment_id
    """), engine, params={"storm_timestamp": storm_timestamp, "buoy_id": int(buoy_id), "deployment_id": str(deployment_id)})
    return df

def find_storms_within_timestamps(start_datetime,end_datetime):
    df = pd.read_sql(text("""
        SELECT st.*, s.storm_name
        FROM storms.storm_tracks st
        JOIN storms.storms s ON st.hurdat_storm_id = s.hurdat_storm_id
        WHERE st.timestamp BETWEEN (:start_datetime - INTERVAL '15 minutes')
                              AND (:end_datetime + INTERVAL '15 minutes')
    """), engine, params={"start_datetime": start_datetime, "end_datetime": end_datetime})
    return df

def update_storm_match(cur, time_step_id, hurdat_storm_id, dist, storm_timestamp):
    execute_values(cur, """
        INSERT INTO storms.storm_matches
        (time_step_id, hurdat_storm_id, storm_distance_km, storm_track_time)
        VALUES %s
        ON CONFLICT (time_step_id, hurdat_storm_id) DO UPDATE
        SET storm_distance_km = EXCLUDED.storm_distance_km,
            storm_track_time = EXCLUDED.storm_track_time
        WHERE EXCLUDED.storm_distance_km < storm_matches.storm_distance_km;
    """, [(time_step_id, hurdat_storm_id, dist, storm_timestamp)
    ])

def update_buoy_time_steps(buoy_df, storm_row, dist):
    '''for col in ['storm_name', 'storm_type', 'storm_heading_deg', 'storm_speed_kts',
            'storm_distance_km', 'storm_section_9', 'hurdat_storm_id', 'is_storm']:
        if col not in buoy_df.columns:
            buoy_df[col] = None'''

    storm_name = storm_row['storm_name']
    buoy_df['storm_name'] = storm_name
    buoy_df['storm_type'] = storm_row['storm_type']
    buoy_df['storm_heading_deg'] = storm_row['heading']
    buoy_df['storm_speed_kts'] = storm_row['speed']
    buoy_df['storm_distance_km'] = dist
    buoy_df['storm_section_9'] = None
    buoy_df['hurdat_storm_id'] = storm_row['hurdat_storm_id']
    buoy_df['is_storm'] = True
    return buoy_df, storm_name

def haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0  # Earth radius in km
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat/2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon/2)**2
    return 2 * R * atan2(sqrt(a), sqrt(1 - a))  

def calculate_heading(lat1, lon1, lat2, lon2):
    """Bearing from the first point TOWARD the second, degrees from north."""
    dlon = radians(lon2 - lon1)
    lat1, lat2 = radians(lat1), radians(lat2)
    x = sin(dlon) * cos(lat2)
    y = cos(lat1)*sin(lat2) - sin(lat1)*cos(lat2)*cos(dlon)
    return (degrees(atan2(x, y)) + 360) % 360

def update_time_steps_table(cur, row_to_update, storm_name, time_step_id):
    """Label a timestep with this storm unless a closer one is already there.

    Every storm in range stays in storm_matches; dirspec.storm_context
    summarises them.
    """
    cur.execute("""
        UPDATE dirspec.time_steps ts
        SET storm_name = %s,
            storm_type = %s,
            storm_heading_deg = %s,
            storm_speed_kts = %s,
            storm_distance_km = %s,
            storm_section_9 = %s,
            hurdat_storm_id = %s,
            is_storm = %s
        WHERE ts.id = %s
          AND (ts.storm_distance_km IS NULL OR ts.storm_distance_km > %s);
    """, (
        storm_name,
        row_to_update['storm_type'], 
        row_to_update['storm_heading_deg'], 
        row_to_update['storm_speed_kts'],
        row_to_update['storm_distance_km'], 
        row_to_update['storm_section_9'], 
        row_to_update['hurdat_storm_id'], 
        row_to_update['is_storm'],
        time_step_id,
        row_to_update['storm_distance_km']
    ))
