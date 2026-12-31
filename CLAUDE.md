# fetch_buoy_data: ingestion pipeline

This is the hub of a two-repo project. **Read `ROADMAP.md` for the direction and
next step before proposing work.**

| Repo | Role |
|---|---|
| `fetch_buoy_data` (here) | NDBC, CDIP, ERA5, tide, ENSO and HURDAT2 storm data into Postgres. Owns the schema. |
| `DirSpec` | Dash viewer; reads the database only |

`fetch_hurdat2_data` was merged into this repo and is retired.

## Flow
`fetch_buoy_data.py: run()` -> `fetch_data/fetch_from_*.py` (raw files, cached under
`BUOY_DATA_ROOT`) -> `processes/utils.py` (bulk parameters, ENSO, tide, insert
`time_steps`) -> `processes/storm_buoy_match.py` -> `processes/calc_D.py`
(`spectra_parameters` and sea-state metrics).

`scripts/import_storms.py` loads storm tracks. Both directions of storm matching are in
`processes/storm_buoy_match.py`: `storm_buoy_match` for a new buoy deployment,
`match_new_storms` for new storms. `time_steps.storm_*` describes the closest storm in
range. `storm_matches` keeps all of them, and the view `dirspec.storm_context` gives the
storm count and the nearest two.

Swell from distant storms is separate: `processes/swell_sources.py` finds, per time and
frequency, which storms up to 3,000 km away could have sent the waves, allowing for
travel time and land. It is computed on demand, not stored. Do not widen `is_storm` to
cover this; it means "a storm was nearby".

Sources: `noaa-year`, `cdip`, and for the last 45 days `noaa-api` (download, save, load)
and `noaa-rt` (load files `noaa-api` saved, by date). Realtime rows have
`source = 'noaa-rt'`; loading the yearly file replaces them. Stations that CDIP runs use
other frequency bins in realtime and are refused; use `cdip`.

`docs/` explains this for people: architecture (C4), data flow and a data reference. Update
it in the same change when the flow, a table or a unit changes.

## Commands
```
pip install -r requirements.txt
python -m pytest                      # no database, network or .env needed
python scripts/smoke_test.py --type cdip --station 134 --deployment 14
python scripts/smoke_test.py --type noaa-api --station 42055
python scripts/validate_spectra.py    # read-only checks on the database
python scripts/check_viewer_parity.py --viewer ../DirSpec/wave_viewer
python scripts/reingest.py --dry-run
python scripts/import_storms.py --dry-run
python scripts/fix_noaa_positions.py --dry-run   # one-off correction, December 2026
python scripts/check_swell_sources.py --station 41010 --start 2024-08-01 --end 2024-11-01
```
The smoke test uses a throwaway database but copies storm tables from the real one,
so it only runs on the owner's PC, where the database and raw files live. Cloud
sessions have neither, and may not be able to reach NDBC. Say so when a check could
not be run on real data.

## Do not break these
Each of these has caused a real bug that produced plausible-looking output.

- **Directions** are compass bearings the waves or wind come FROM, degrees clockwise
  from north. Never rotate them to math angles. Exception: storm heading is TOWARD.
- **`alpha2` is a half angle:** `a2 = r2*cos(2*alpha2)`.
- **`r1`/`r2` are 0-1.** NDBC historical files scale them by 100; the realtime feed
  does not.
- **Realtime and yearly files can stamp the same observation 10 minutes apart** (42055:
  :20/:50 against :10/:40), so match them by period (`remove_realtime` in
  `data/query.py`), never by timestamp.
- **Older yearly files stamp spectra 10 minutes after the matching stdmet row** (:00
  against :50, until 2017-2023 depending on the station). `match_stdmet` pairs them;
  keeping only exact times dropped half of 2015-2023.
- **99 can be real data.** It is a valid bearing and a valid scaled r value. Mask fill
  values per column (`mask_stdmet_sentinels`).
- **Interpolate energy density, never energy per bin** (`processes/resample.py`).
- **All times are UTC.** `storm_tracks.timestamp` has no zone, so every connection must
  come from `config/db.py`, which sets the session to UTC.
- **NOAA positions are dated.** `activestations.xml` has only today's position; use
  `fetch_data/noaa_positions.py`. A deployment has one row per position it had, so
  `deployment_id` can repeat within a station too: match records on buoy and time.
- **ENSO:** the DJ season in row Y covers December of Y-1.
- **CDIP `deployment_id` is only unique within a station.** For CDIP, key on
  `buoy_deployments.id`, or on `buoy_id` as well.
- **D(theta) is never stored, or computed during ingestion.** It is rebuilt on the fly
  from `r1, r2, alpha1, alpha2` with MEM in
  `processes/directional.py`. DirSpec holds a copy of that file: change it here, copy
  it there, run the parity check.
- **Do not count lobes in D(theta) to decide modality.** Use `dir_concentration_r` and
  `sea_swell_sep_deg`.

## Database
Schema: `scripts/schema_live.sql`, a Postgres 17 dump with units on every column.
Regenerate it after a schema change. Default target is the owner's real database;
`PGDIRSPEC_*` variables override it.

Never run `reingest.py --clear`, `create_tables.py --drop-first` or a migration against
the real database without the owner's explicit go-ahead and a backup. A plain re-ingest
skips existing rows, so correcting stored values needs `--clear`.

## Working here
- Work on a branch, one topic each. The owner reviews and merges.
- CI runs the tests and the parity check on every push. To change `directional.py`, use
  the same branch name in both repos so the two branches are compared with each other.
- A bug fix comes with a test that fails on the old code.
- Check science changes against something independent, such as the provider's published
  wave height or direction, not only against our own output.
- The owner decides ML targets, test splits and what counts as physically realistic, and
  wants to stay hands-on with the ML.
