-- Corrects column and table descriptions that no longer matched the code.
--
--   psql -h localhost -U Jacob -d postgres -v ON_ERROR_STOP=1 -f scripts/migrate_comments.sql
--
-- Safe to re-run. Only changes descriptions; no stored data or column is touched.
-- migrate_metadata.sql holds the older wording, so run this after it.

BEGIN;

COMMENT ON COLUMN dirspec.time_steps.mwd IS 'Wave direction at the dominant (peak) period, degrees true, direction the waves are coming FROM (NDBC MWD / CDIP waveDp). Not an average over the spectrum. Same convention as spectra_parameters.alpha1.';

COMMENT ON COLUMN dirspec.time_steps.tide_method IS '"auto" = nearest-station lookup with linear time interpolation. "auto-preliminary" = the same, from realtime readings NOAA had not verified yet.';

COMMENT ON COLUMN dirspec.buoy_deployments.deployment_id IS 'Provider''s name for the deployment. "NOAA-<station>-<year>" for NDBC year files, "NOAA-<station>-rt" for NDBC realtime data, the CDIP deployment number for CDIP. CDIP numbers repeat between stations, so use id, or buoy_id as well.';

COMMENT ON COLUMN dirspec.buoy_deployments.end_time IS 'Last timestamp of the deployment, UTC. Never NULL: for realtime data it moves forward with each load.';

COMMENT ON COLUMN dirspec.time_steps.id IS 'Surrogate key. Referenced by spectra_parameters and storms.storm_matches.';

COMMENT ON TABLE dirspec.spectra_parameters IS 'Frequency-binned wave spectrum: energy density plus the first two directional Fourier pairs. This is the authoritative directional spectrum - D(theta) for any timestep, frequency and direction grid is reconstructed from these columns alone and is not stored. 46 rows per timestep on the NDBC bin layout (CDIP data is resampled onto the same bins).';

COMMENT ON COLUMN storms.storm_tracks.radii_34kt IS 'JSON object of 34-knot wind radii by quadrant (NE, SE, SW, NW), NAUTICAL MILES. Not filled by scripts/import_storms.py.';

COMMENT ON COLUMN storms.storm_tracks.rad_max_wind IS 'Radius of maximum wind, NAUTICAL MILES. Not filled by scripts/import_storms.py.';

COMMENT ON COLUMN dirspec.spectra_parameters.energy_density IS 'Non-directional spectral energy density E(f), m^2/Hz. For CDIP, the density itself is linearly interpolated onto the NDBC bins.';

COMMIT;
