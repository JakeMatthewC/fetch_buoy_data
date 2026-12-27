-- Adds dirspec.storm_context: storm count and the nearest two storms per timestep.
--
--   psql -h localhost -U Jacob -d postgres -f scripts/migrate_storm_context.sql
--
-- Safe to re-run. Only creates a view; no stored data is changed.

BEGIN;

CREATE OR REPLACE VIEW dirspec.storm_context AS
 WITH ranked AS (
         SELECT m.time_step_id, m.hurdat_storm_id, m.storm_distance_km, m.storm_track_time,
            row_number() OVER (PARTITION BY m.time_step_id ORDER BY m.storm_distance_km, m.hurdat_storm_id) AS rank,
            count(*) OVER (PARTITION BY m.time_step_id) AS storm_count
           FROM storms.storm_matches m
        )
 SELECT r.time_step_id,
    (max(r.storm_count))::integer AS storm_count,
    max(r.hurdat_storm_id) FILTER (WHERE r.rank = 1) AS nearest_storm_id,
    max(r.storm_distance_km) FILTER (WHERE r.rank = 1) AS nearest_distance_km,
    max(t.wind_speed) FILTER (WHERE r.rank = 1) AS nearest_wind_kts,
    max(t.lat) FILTER (WHERE r.rank = 1) AS nearest_lat,
    max(t.lon) FILTER (WHERE r.rank = 1) AS nearest_lon,
    max(r.hurdat_storm_id) FILTER (WHERE r.rank = 2) AS second_storm_id,
    max(r.storm_distance_km) FILTER (WHERE r.rank = 2) AS second_distance_km,
    max(t.wind_speed) FILTER (WHERE r.rank = 2) AS second_wind_kts,
    max(t.lat) FILTER (WHERE r.rank = 2) AS second_lat,
    max(t.lon) FILTER (WHERE r.rank = 2) AS second_lon
   FROM ranked r
     LEFT JOIN storms.storm_tracks t ON t.hurdat_storm_id = r.hurdat_storm_id AND t."timestamp" = r.storm_track_time
  WHERE r.rank <= 2
  GROUP BY r.time_step_id;

COMMENT ON VIEW dirspec.storm_context IS 'One row per buoy timestep with at least one storm in range: how many storms, and the position, distance and wind of the nearest two. Computed from storms.storm_matches, so it cannot go stale. Timesteps with no storm have no row: LEFT JOIN and treat a missing storm_count as 0. Limited to the match radius used at ingest (400 km).';

COMMENT ON COLUMN dirspec.time_steps.storm_name IS 'Name of the closest storm in range. The other storm_* columns describe the same storm; dirspec.storm_context has the second closest.';

COMMIT;
