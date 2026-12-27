# Roadmap

Covers this repo and DirSpec. Update it when a step is finished or the plan changes.

**Goal:** a reliable, automated directional wave dataset, then a model that infers wave
direction where only wave energy is measured
([DirSpec #10](https://github.com/JakeMatthewC/DirSpec/issues/10)).

## Now: check the December 2026 fixes on real data
Branch `claude/laughing-tesla-sn7nai` in all three repos. Tested on synthetic data only.

Fixes: CDIP energy too low above 0.35 Hz, December ENSO a year late, -999 stored as
ENSO, storm times read as local time, viewer mixing stations that share a deployment
number, HURDAT2 matching crash.

- [ ] `python -m pytest` in each repo
- [ ] `SHOW timezone;` in Postgres. If it is not UTC, existing storm labels are hours off.
- [ ] CDIP smoke test, then compare `hm0` with the published `wvht`. The gap should be
      smaller than before, most clearly in short-period seas.
- [ ] Merge the branches
- [ ] Back up the database, then `python scripts/reingest.py --clear` (about an hour)
- [ ] `python scripts/validate_spectra.py --sample 5000`

## Next
1. **One pipeline repo.** Done on branch `claude/merge-hurdat2`. Review it after the fixes
   above are merged, run `python scripts/import_storms.py --dry-run` against the real
   database (it should report no new storms), then merge and archive
   `fetch_hurdat2_data` on GitHub.
2. **Realtime ingestion.** Make `noaa-rt` / `noaa-api` return a `deployment_id`, and test
   against live files.
3. **Automation.** A daily fetch, validate and report job. Undecided: the owner's PC or a
   hosted database, which would also allow an online dashboard.
4. **ML dataset.** One reproducible export with fixed test stations and storms.
5. **Models.** Sea-state types (#11) as exploration, then the direction model (#10)
   against a simple baseline.

## Later
DirSpec issues #12 (sensor faults), #13 (forecasting), #14 (storm response), #15 (swell
tracing), and the viewer improvements in #1-#8.

## Decisions
- D(theta) is computed on demand, not stored. The stored copy drifted from the viewer.
- ML targets are the measured Fourier values, not D(theta), which is derived from them.
- ML tests hold out whole stations and storms. Neighbouring timesteps are near-copies.
