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

def get_station_lat_lon(buoy_id, deployment_id):   
    df = pd.read_sql(text("""
        SELECT b.lat, b.lon
        FROM dirspec.buoy_deployments b
        WHERE b.buoy_id = :buoy_id  
        AND b.deployment_id = :deployment_id    
    """), engine, params={"buoy_id": buoy_id, "deployment_id": deployment_id})  
    return df    
