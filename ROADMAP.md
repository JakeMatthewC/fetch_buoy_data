# Roadmap

Covers this repo and DirSpec. Update it when a step is finished or the plan changes.

**Goal:** a reliable, automated directional wave dataset, then a model that infers wave
direction where only wave energy is measured
([DirSpec #10](https://github.com/JakeMatthewC/DirSpec/issues/10)).

## Now: check the December 2026 fixes on real data
Tested on synthetic data only. Two branches, the second built on the first:

- `claude/laughing-tesla-sn7nai` (all three repos): CDIP energy too low above 0.35 Hz,
  December ENSO a year late, -999 stored as ENSO, storm times read as local time, viewer
  mixing stations that share a deployment number, HURDAT2 matching crash.
- `claude/merge-hurdat2` (this repo and `fetch_hurdat2_data`): storm import moved here,
  timesteps labelled with the closest storm, `dirspec.storm_context` view, distant swell
  sources.

Merge both before the rebuild, so the data is only rebuilt once.

- [ ] `python -m pytest` in each repo
- [ ] `SHOW timezone;` in Postgres. If it is not UTC, existing storm labels are hours off.
- [ ] CDIP smoke test, then compare `hm0` with the published `wvht`. The gap should be
      smaller than before, most clearly in short-period seas.
- [ ] Merge `claude/laughing-tesla-sn7nai`, then `claude/merge-hurdat2`
- [ ] `python scripts/import_storms.py --dry-run`. Expect no new storms if the 1851-2024
      file is already loaded.
- [ ] Back up the database
- [ ] Run `scripts/migrate_storm_context.sql` (adds a view, changes no data)
- [ ] `python scripts/reingest.py --clear` (about an hour)
- [ ] `python scripts/validate_spectra.py --sample 5000`
- [ ] `python scripts/check_swell_sources.py` on an Atlantic or Gulf station over a
      hurricane season. "error" should be clearly below "chance". If it is not, do not use
      swell sources as ML inputs.
- [ ] Archive `fetch_hurdat2_data` on GitHub

## Next
1. ~~**Realtime ingestion.**~~ Built and checked on live files from 42055, 41010, 42001 and
   44014 (45 days each). See the decision below.
2. **Automation.** A daily fetch, validate and report job. Undecided: the owner's PC or a
   hosted database, which would also allow an online dashboard.
3. **ML dataset.** One reproducible export with fixed test stations and storms.
4. **Models.** Sea-state types (#11) as exploration, then the direction model (#10)
   against a simple baseline.
   Then test ERA5 wave fields at each buoy as extra inputs (#16), and storm inputs after
   that. Keep only what improves results on held-out stations.

## Later
DirSpec issues #12 (sensor faults), #13 (forecasting), #14 (storm response), #15 (swell
tracing), and the viewer improvements in #1-#8.

## Decisions
- Nearby storms (400 km, `is_storm`) and distant swell sources (3,000 km, by frequency and
  travel time) are kept separate.
- D(theta) is computed on demand, not stored. The stored copy drifted from the viewer.
- ML targets are the measured Fourier values, not D(theta), which is derived from them.
- ML tests hold out whole stations and storms. Neighbouring timesteps are near-copies.
- Realtime records are a stand-in until the yearly file is out. They are stored with
  `source = 'noaa-rt'` under one deployment per station, `NOAA-{station}-rt`. Loading a
  yearly file replaces the realtime records in its period, because it is quality-controlled
  and finer. The same 42055 observations are stamped exactly 10 minutes earlier in the
  yearly file (2,136 records, May-June 2025), so they are matched by period.
