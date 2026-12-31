# Data reference

Tables, units and conventions. The full definition, with a comment on every column, is
`scripts/schema_live.sql`. This page is the readable version, plus what the comments miss.

## Tables

```mermaid
erDiagram
    buoys ||--o{ buoy_deployments : "has"
    buoys ||--o{ time_steps : "has"
    time_steps ||--o{ spectra_parameters : "46 rows"
    time_steps ||--o{ storm_matches : "storms in range"
    storms ||--o{ storm_matches : "matched to"
    storms ||--o{ storm_tracks : "every 30 min"

    buoys {
        int id PK
        text station_id UK "42055 or 134"
        text name
        text project
    }
    buoy_deployments {
        int id PK
        int buoy_id FK
        text deployment_id "not unique alone"
        timestamptz start_time
        timestamptz end_time
        float lat
        float lon
        float depth "CDIP only"
    }
    time_steps {
        int id PK
        int buoy_id FK
        timestamptz timestamp "unique with buoy_id"
        text source
        bool is_storm
        bool spectra_ingested
    }
    spectra_parameters {
        int time_step_id PK,FK
        float frequency PK
        float bandwidth
        float energy_density
        float alpha1
        float alpha2
        float r1
        float r2
    }
    storms {
        int id PK
        text hurdat_storm_id UK "AL092021"
        text storm_name
        int season_year
    }
    storm_tracks {
        int id PK
        text hurdat_storm_id FK
        timestamp timestamp "UTC, no zone"
        float lat
        float lon
        float wind_speed
    }
    storm_matches {
        int time_step_id PK,FK
        text hurdat_storm_id PK,FK
        float storm_distance_km
        timestamp storm_track_time
    }
```

`storms`, `storm_tracks` and `storm_matches` are in the `storms` schema, the rest in
`dirspec`. The view `dirspec.storm_context` gives the storm count and nearest two storms for
each timestep that has any.

**A timestep does not store its deployment.** Join on the buoy and the time range:

```sql
SELECT ts.id, ts.timestamp, bd.lat, bd.lon
FROM dirspec.time_steps ts
JOIN dirspec.buoy_deployments bd
  ON ts.buoy_id = bd.buoy_id
 AND ts.timestamp BETWEEN bd.start_time AND bd.end_time;
```

If two deployments of one station overlap, this returns a timestep twice. `DISTINCT ON
(ts.id)` keeps one, as `find_buoys_with_timestamp` does.

## Conventions

| Subject | Rule |
|---|---|
| Wave and wind direction | Compass bearing it comes **from**, degrees clockwise from north |
| Storm heading | The opposite: the bearing it moves **toward** |
| Time | UTC everywhere. `storm_tracks` and `storm_matches` times have no zone, so sessions must run in UTC (`config/db.py`) |
| Missing | `NULL`, never a code such as 99 or 999. A 99 in the database is real |
| Position | Decimal degrees, north and east positive |
| Frequency bins | 46, centred from 0.0325 to 0.485 Hz, covering 0.03-0.495 Hz with no gaps |
| Bin widths | 0.005 Hz up to 0.0925, 0.01 Hz from 0.1 to 0.35, 0.02 Hz from 0.365 |

## `spectra_parameters`: one row per timestep and frequency

| Column | Unit | Meaning |
|---|---|---|
| `frequency` | Hz | Bin centre. Period in seconds is 1 / frequency |
| `bandwidth` | Hz | Bin width. Multiply by `energy_density` before adding bins up |
| `energy_density` | m²/Hz | Wave energy, whatever its direction |
| `alpha1` | degrees | Mean direction |
| `alpha2` | degrees | Principal direction. Repeats every 180°, see below |
| `r1`, `r2` | 0-1 | How tightly directions cluster. Higher is narrower |

These hold the whole measurement. D(θ), the spread of energy over direction, is rebuilt from
them when needed and never stored.

## `time_steps`: one row per observation

| Columns | Unit | Origin |
|---|---|---|
| `wvht` | m | Published wave height |
| `dpd`, `apd` | s | Published peak and average period |
| `mwd` | degrees | Published direction **at the peak period**, not an average over the spectrum |
| `wdir`, `wspd`, `gst` | whole degrees, m/s | Buoy, or ERA5 for CDIP (`met_source`) |
| `pres`, `atmp` | hPa, °C | Buoy, or ERA5 for CDIP |
| `wtmp`, `dewp` | °C | Buoy only |
| `ptdy` | hPa over 3 h | Realtime only; NDBC leaves it out of yearly files |
| `vis` | uncertain | NDBC's yearly file says miles, its documentation nautical miles |
| `tide` | m above MLLW | Nearest gauge, however far (`tide_source` is its ID). Empty more than 90 minutes from a reading |
| `m0`, `m_1` | m², m²·s | Calculated: energy summed over bins, and the same divided by frequency |
| `hm0` | m | Calculated: 4√m0. Should be close to `wvht` |
| `te` | s | Calculated: energy period, m_1 / m0 |
| `p` | kW/m | Calculated: wave power, assuming deep water |
| `enso_mei` | index | Positive is El Niño. January uses the Jan-Feb value, December the Dec-Jan value |
| `dir_concentration_r` | 0-1 | 1 when all frequencies come from one direction |
| `sea_swell_sep_deg` | 0-180° | Angle between waves below the spectral peak and those at or above it |
| `modality_boot` | label | `bimodal` if the two above are under 0.85 and over 45°, otherwise `unimodal`; `undetermined` if either is missing |
| `is_storm` | true/false | A storm track point within 400 km and 15 minutes |
| `storm_name`, `storm_type`, `hurdat_storm_id` | text | Closest storm in range |
| `storm_distance_km`, `storm_speed_kts`, `storm_heading_deg` | km, knots, degrees toward | Same storm |

Never filled: `storm_section_9`, `modality_model`, `modality_conf`, `modality_ver`.

## `storm_tracks`: one row per storm and half hour

| Column | Unit | Meaning |
|---|---|---|
| `wind_speed` | **knots** | Maximum sustained wind. Buoy wind is in m/s; 1 knot is 0.514 m/s |
| `pressure` | hPa | Lowest central pressure |
| `heading`, `speed` | degrees toward, knots | Movement of the storm |
| `storm_type` | code | `HU` hurricane, `TS` tropical storm, `TD` depression, `EX` extratropical |

HURDAT2 is mostly six-hourly. Points in between are straight-line interpolation.

## Traps for a model

- **`alpha2` means the same thing 180° apart**, and the providers differ. NDBC reports it
  near `alpha1` (within 90° in over 99.9% of 2,431 real values from 44014). The CDIP values
  we calculate always fall in 0-90 or 270-360, because of the formula used. The same
  sea can therefore read 141 from one and 321 from the other. D(θ) is unaffected, but use
  cos and sin of 2 × `alpha2`, not the raw number.
- **Directions wrap.** 359° and 1° are 2° apart, so use cos and sin for `alpha1` too.
- **Wind has two origins.** NOAA rows have a measurement at the buoy, CDIP rows a model
  value. A model could learn which provider it is looking at.
- **Quiet bins carry noise.** Directions are stored even where energy is close to zero.
- **High CDIP frequencies are cut** at 0.495 Hz. The effect on energy is in the roadmap.
- **`is_storm = false` is not "no storm influence".** It ignores storms beyond 400 km and
  years HURDAT2 has not published.

## Where the comments in the schema are out of date

The code is right in each case; only the comments in the database need correcting.

| Column | Comment says | Actually |
|---|---|---|
| `time_steps.mwd` | Mean wave direction | Direction at the peak period (NDBC MWD, CDIP `waveDp`) |
| `time_steps.tide_method` | Only `auto` | Also `auto-preliminary`, for realtime tides not verified yet |
| `buoy_deployments.deployment_id` | Yearly and CDIP forms | Also `NOAA-<station>-rt` |
| `buoy_deployments.end_time` | NULL means still open | The column does not allow NULL |
| `time_steps.id`, table `spectra_parameters` | Refer to `spectra_directional` | That table was dropped |
| `storm_tracks.radii_34kt`, `rad_max_wind` | Describe the values | The current importer does not fill them |
