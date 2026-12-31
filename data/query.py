from sqlalchemy import create_engine, text
import pandas as pd

import config.db as db

# connects on first query, not at import
engine = create_engine(db.conn_str())

def get_buoy_id(station_id):
    # Get buoy ID (assumes station_id already inserted in buoys)
    buoy_id = pd.read_sql(text("""SELECT id FROM dirspec.buoys WHERE station_id = :station_id
        """), engine, params={"station_id": station_id})
    return buoy_id

def insert_buoy(cur, meta_buoy):
    cur.execute("""
        INSERT INTO dirspec.buoys (
            station_id, name, project           
        )
        VALUES (%s, %s, %s)
        ON CONFLICT (station_id) DO NOTHING;        
    """, (
        meta_buoy['station_id'], meta_buoy['name'], meta_buoy['project']
    ))

def insert_deployment(cur, buoy_deploy):
    cur.execute("""
        INSERT INTO dirspec.buoy_deployments (
            buoy_id, deployment_id, start_time, end_time, lat, lon, deployment_type, depth
        )  
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (deployment_id, start_time, end_time) DO NOTHING;                 
    """, (
        int(buoy_deploy['buoy_id']), str(buoy_deploy['deployment_id']), buoy_deploy['start_time'], buoy_deploy['end_time'], 
        float(buoy_deploy['latitude']), float(buoy_deploy['longitude']), str(buoy_deploy['deployment_type']), (buoy_deploy['depth'])
    ))

def extend_deployment(cur, buoy_deploy):
    """Add a deployment, or widen it if it is already there.

    For realtime data, where every run brings a new date range for the same station.
    """
    cur.execute("""
        UPDATE dirspec.buoy_deployments
        SET start_time = LEAST(start_time, %s), end_time = GREATEST(end_time, %s)
        WHERE buoy_id = %s AND deployment_id = %s
    """, (buoy_deploy['start_time'], buoy_deploy['end_time'],
          int(buoy_deploy['buoy_id']), buoy_deploy['deployment_id']))
    if cur.rowcount == 0:
        insert_deployment(cur, buoy_deploy)

# Realtime and yearly files can stamp the same observation 10 minutes apart (42055:
# :20 and :50 in realtime, :10 and :40 in the yearly file), so the unique key on
# (buoy_id, timestamp) does not catch the repeat. The two are matched by period
# instead, with this much slack at each end.
REALTIME_SLACK = pd.Timedelta(minutes=15)

def covered_by_year_file(station_id, timestamps):
    """True for each timestamp that falls inside a yearly file already loaded."""
    years = pd.read_sql(text("""
        SELECT date_part('year', ts.timestamp) AS year,
               min(ts.timestamp) AS first, max(ts.timestamp) AS last
        FROM dirspec.time_steps ts
        JOIN dirspec.buoys b ON b.id = ts.buoy_id
        WHERE b.station_id = :station_id AND ts.source = 'noaa-year'
        GROUP BY 1
        """), engine, params={"station_id": str(station_id)})
    covered = pd.Series(False, index=timestamps.index)
    for _, y in years.iterrows():
        covered |= timestamps.between(y['first'] - REALTIME_SLACK, y['last'] + REALTIME_SLACK)
    return covered

def remove_realtime(cur, station_id, start, end):
    """Drop realtime records that a yearly file is about to replace.

    Does not commit, so the old records survive if the yearly insert fails.
    Spectra and storm matches go with them. Returns the number removed.
    """
    buoy_id = int(get_buoy_id(str(station_id)).loc[0, 'id'])
    cur.execute("""
        DELETE FROM dirspec.time_steps
        WHERE buoy_id = %s AND source = 'noaa-rt' AND timestamp BETWEEN %s AND %s
    """, (buoy_id, start - REALTIME_SLACK, end + REALTIME_SLACK))
    removed = cur.rowcount
    if removed:
        # shrink the realtime deployment to what is left, or drop it
        cur.execute("""
            UPDATE dirspec.buoy_deployments bd
            SET start_time = r.first, end_time = r.last
            FROM (SELECT min(timestamp) AS first, max(timestamp) AS last
                  FROM dirspec.time_steps WHERE buoy_id = %s AND source = 'noaa-rt') r
            WHERE bd.buoy_id = %s AND bd.deployment_id = %s AND r.first IS NOT NULL
        """, (buoy_id, buoy_id, f"NOAA-{station_id}-rt"))
        if cur.rowcount == 0:
            cur.execute("""
                DELETE FROM dirspec.buoy_deployments WHERE buoy_id = %s AND deployment_id = %s
            """, (buoy_id, f"NOAA-{station_id}-rt"))
    return removed

def get_station_lat_lon(buoy_id, deployment_id):   
    df = pd.read_sql(text("""
        SELECT b.lat, b.lon
        FROM dirspec.buoy_deployments b
        WHERE b.buoy_id = :buoy_id  
        AND b.deployment_id = :deployment_id    
    """), engine, params={"buoy_id": buoy_id, "deployment_id": deployment_id})  
    return df    
