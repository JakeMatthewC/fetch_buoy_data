# Data flow

How a buoy record gets from a download to the database, and later to a training set. For the
parts involved see [architecture.md](architecture.md); for columns and units see
[data-reference.md](data-reference.md).

## From download to training set

```mermaid
flowchart TB
    year["<b>noaa-year</b><br/>fetch_from_year<br/>r1, r2 ÷ 100"]
    rt["<b>noaa-api, noaa-rt</b><br/>fetch_from_api, fetch_from_rt<br/>r1, r2 used as they are"]
    cdip["<b>cdip</b><br/>fetch_from_cdip + fetch_from_era5<br/>resampled to NDBC's 46 bins"]

    tables["<b>Six matching tables</b><br/>one of waves and weather, five of spectra<br/>same times, UTC, missing values blank"]

    calc["<b>1. Wave totals</b> df_txt_calcs<br/>m0, hm0, m_1, te, p"]
    enso["<b>2. ENSO</b> get_enso_index"]
    tide["<b>3. Tide</b> get_tidal_data"]
    replace["<b>4. Yearly file only</b> remove_realtime<br/>delete realtime rows it replaces"]
    insert["<b>5. Save timesteps</b> insert_time_steps"]
    storm["<b>6. Storms</b> storm_buoy_match<br/>within 400 km and 15 minutes"]
    spec["<b>7. Spectra</b> calc_D<br/>46 rows per timestep, sea-state metrics"]

    ts[("dirspec.time_steps")]
    sp[("dirspec.spectra_parameters")]
    sm[("storms.storm_matches")]
    tracks[("storms.storm_tracks")]

    viewer["<b>Viewer</b><br/>rebuilds D(θ) when a<br/>frequency is clicked"]
    train["<b>Training set</b><br/>fixed test stations and storms"]

    year --> tables
    rt --> tables
    cdip --> tables
    tables --> calc --> enso --> tide --> replace --> insert --> storm --> spec
    insert --> ts
    tracks --> storm
    storm --> sm
    storm -->|"closest storm"| ts
    spec --> sp
    spec -->|"metrics, done flag"| ts
    ts --> viewer
    sp --> viewer
    ts -.-> train
    sp -.-> train

    classDef own fill:#cfe2ff,stroke:#2b5fa8,color:#111
    classDef store fill:#d9f0dd,stroke:#2f7d43,color:#111
    classDef plan fill:#fff,stroke:#2b5fa8,stroke-dasharray:6 4,color:#111
    class year,rt,cdip,tables,calc,enso,tide,replace,insert,storm,spec,viewer own
    class ts,sp,sm,tracks store
    class train plan
```

The sources differ only in the top row. Each one returns the same six tables, so everything
below that point is shared. `run()` in `fetch_buoy_data.py` is the numbered list in code.

## What each source needs before it matches the others

| | NDBC yearly | NDBC realtime | CDIP |
|---|---|---|---|
| Stored `source` | `noaa-year` | `noaa-rt` | `cdip` |
| `r1`, `r2` | Divided by 100 | Already 0-1; refused if above 1 | Calculated from `a1, b1, a2, b2` |
| Frequency bins | Drops the 0.02 Hz bin, leaving 46 | Picks the same 46 out of the file | Interpolated onto the same 46 |
| Wind and pressure | Buoy | Buoy | ERA5, interpolated to 30 minutes |
| Water temperature, dew point | Buoy | Buoy | Empty |
| Missing-value codes | A different one per column (`mask_stdmet_sentinels`) | `MM`, and 999.0 in spectra | Handled by `xarray` when the file opens |
| Time matching | Older files stamp spectra 10 minutes after the weather, so `match_stdmet` pairs them | Exact | ERA5 nearest within 15 minutes |
| Tide | Verified hourly heights | Verified, then preliminary | Verified hourly heights |
| Position | NDBC's dated station history | Same | In the file |
| `deployment_id` | `NOAA-44014-2024` | `NOAA-44014-rt` | `14` |

## One real record, start to finish

Station 44014, 17 August 2024 at 02:10 UTC, at 0.0725 Hz (13.8 s), its most energetic
frequency. This came from running the current pipeline on NDBC's real 2024 file, trimmed to
two days, in an empty test database on 31 December 2026.

| Step | Value |
|---|---|
| `.data_spec` file, column `.0725` | `12.51` |
| `.swdir`, `.swdir2` | `141`, `141` |
| `.swr1`, `.swr2` | `98`, `93` |
| `.txt` file: wave height, wind | `2.26` m, `2.6` m/s from `109` |
| Stored `energy_density` | 12.51 m²/Hz |
| Stored `alpha1`, `alpha2` | 141°, 141°: waves come **from** the south-east |
| Stored `r1`, `r2` | 0.98, 0.93 (divided by 100) |
| `m0`, summing density × bin width over 46 bins | 0.3188 m² |
| `hm0` = 4√m0 | 2.259 m. NDBC published 2.26 m, a separate check on the sum |
| `te`, `p` | 12.8 s, 32.1 kW/m |
| Tide, from the Duck gauge 94 km away | 0.465 m above MLLW |
| `enso_mei` | -0.65 |
| `dir_concentration_r`, `sea_swell_sep_deg` | 0.996, 2.5°: one swell, so `unimodal` |
| D(θ) rebuilt for the polar plot | Broad top from 135° to 145°, adding up to 1 over the circle |

The test database had no storm tracks, so step 6 had nothing to match.

`scripts/trace_spectrum.py` prints this kind of trace for any NOAA yearly record.

## Rules that decide which data wins

- **Yearly files replace realtime rows.** Loading a yearly file deletes that station's
  realtime rows in its period, with their spectra and storm matches, in the same transaction
  that adds the new rows. If the load fails there, the old rows stay. Realtime data that
  arrives later for a period already covered is skipped.
- **They are matched by period, not by time**, because NDBC can stamp the same observation 10
  minutes apart in the two files.
- **Existing rows are never updated by a re-run.** Inserts use `ON CONFLICT DO NOTHING`, so
  correcting stored values needs a rebuild with `reingest.py --clear`.
- **An interrupted run can be restarted.** `spectra_ingested` turns true only when a
  timestep's 46 rows are saved. The next run fills in the rest.
- **The closest storm labels the timestep.** `storm_matches` keeps every storm in range.

## Storms arrive from both directions

```mermaid
flowchart LR
    newbuoy["New buoy data<br/>storm_buoy_match"] --> match{"Within 400 km<br/>and 15 minutes?"}
    newstorm["New storm tracks<br/>match_new_storms"] --> match
    match -->|"yes"| both["Add to storm_matches.<br/>If closest so far, label<br/>the timestep too"]
    match -->|"no"| none["Nothing changes:<br/>is_storm stays false"]

    classDef own fill:#cfe2ff,stroke:#2b5fa8,color:#111
    class newbuoy,newstorm,match,both,none own
```

So it does not matter whether the buoy data or the storm is loaded first. HURDAT2 comes out
once a year, so **`is_storm = false` on recent data can mean "not published yet"**.

Swell from storms further away is separate: `processes/swell_sources.py` works it out on
demand and stores nothing.

## The training set (planned)

Not built. These points are already in the [roadmap](../ROADMAP.md):

- The targets are the measured `r1`, `r2`, `alpha1`, `alpha2`, not D(θ), which is derived
  from them.
- Tests hold out whole stations and storms. Stations 171 and 44014 are 1.3 km apart, so they
  stay on the same side.
- "Known limits for the ML dataset" lists records to leave out.

Still for Jacob to decide: the input columns, the test stations and storms, and the file
format. See also "Traps for a model" in the [data reference](data-reference.md#traps-for-a-model).

## Python used along this path

| Where | What it does |
|---|---|
| `match f_type:` in `run()` | Picks a branch by value, like a chain of `if`/`elif`. `case _:` catches everything else. |
| `zip(file_station_id, file_date, ...)` in `run()` | Walks several lists together: the first item of each, then the second. |
| `def __getattr__(name)` in `config/config.py` | Python calls this when a module lacks the name you asked for. Here it opens the database connection the first time `c.conn` is used, so importing the module needs no database. |
| `pd.merge_asof(..., direction='nearest', tolerance=...)` in `match_stdmet` | Joins two tables on the *closest* time instead of an equal one. Both must be sorted by time. |
| `set.intersection(*(set(df['datetime']) for df in dfs))` in `keep_common_times` | Builds one set of times per table. The `*` passes them as separate arguments, leaving only times found in every table. |
| `df[~df['datetime'].isin(times)]` in `match_stdmet` | `isin` gives True or False per row, `~` flips it, and the brackets keep the True rows. |
| `np.exp(1j * a1)` in `directional.py` | `1j` is Python's imaginary unit. Writing a direction as a complex number means 359° and 1° average to 0°, not 180°. |
