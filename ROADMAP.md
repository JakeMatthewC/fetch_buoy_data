# Roadmap

Covers this repo and DirSpec. Update it when a step is finished or the plan changes.

**Goal:** a reliable, automated directional wave dataset, then a model that infers wave
direction where only wave energy is measured
([DirSpec #10](https://github.com/JakeMatthewC/DirSpec/issues/10)).

## Now: finish the December 2026 fixes
Merged and rebuilt on 2026-12-29, and checked on real data.

| Check | Before | After |
|---|---|---|
| CDIP `hm0` vs `wvht`, station 134 | 4.9% low | 1.2% low |
| Same, station 244 (measures up to 1 Hz) | 24% low | 4.4% low |
| December 2020 ENSO | +0.25 | -1.20 |
| Storm matches agreeing with an independent calculation | 2,259 of 2,576 | 2,576 of 2,576 |

Row counts did not change (296,907 timesteps), and NOAA rows changed only in December ENSO.
Station 157 `hm0` is now 0.7% high instead of 1.1% low: CDIP's own spectrum there
integrates to about 1% above its published height.

- [x] Check the ERA5 wind stored with CDIP records. It matches the raw files, and against
      measured wind at nearby NOAA stations the best time shift is 0-1 h (median
      direction error 9-12 degrees), so there is no timezone error.
- [x] Fill the 154 CDIP records with no wind, all at 23:30 on the last day of a month
      (2026-12-30)
- [x] Load the last five CDIP deployments (2026-12-30): 143 d32, 144 d17, 150 d16,
      171 d06, 265 d04. The database now holds 25 deployments and 369,396 timesteps, and
      all 2,880 storm matches agree with the independent calculation.
- [x] Move ERA5 downloads to Copernicus's hourly time-series dataset. A test month was
      identical to the usual dataset and took 18 seconds instead of 4-5 hours.
- [ ] Archive `fetch_hurdat2_data` on GitHub

## Next
1. ~~**Realtime ingestion.**~~ Built and checked on live files from 42055, 41010, 42001 and
   44014 (45 days each). See the decision below.
2. **Documentation.** Once the ERA5 source and realtime ingestion are settled, and before
   the viewer changes: C4 context and container diagrams, a data-flow diagram from raw
   download to training set, and a data reference (tables, units, direction conventions).
   Mermaid, kept in this repo.
3. **Automation.** A daily fetch, validate and report job. Undecided: the owner's PC or a
   hosted database, which would also allow an online dashboard.
4. **ML dataset.** One reproducible export with fixed test stations and storms.
5. **Models.** Sea-state types (#11) as exploration, then the direction model (#10)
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
- Swell sources are left out of the ML inputs for now (2026-12-29). August-October, median
  error against chance: clearly better at 8-13 s on the Atlantic side (44014: 13 vs 33
  degrees at 10.8 s), no better at 42055, worse above about 13 s at 144.
- ERA5 comes from `reanalysis-era5-single-levels-timeseries`, one request per deployment.
  If it becomes unreliable, Open-Meteo is the fallback: it matched on wind, pressure and
  temperature, but its gust averages about 0.3 m/s lower.
- Send Copernicus one request at a time. Parallel or repeated invalid requests can get the
  account disabled.
- Realtime records are a stand-in until the yearly file is out. They are stored with
  `source = 'noaa-rt'` under one deployment per station, `NOAA-{station}-rt`. Loading a
  yearly file replaces the realtime records in its period, because it is quality-controlled
  and finer. The same 42055 observations are stamped exactly 10 minutes earlier in the
  yearly file (2,136 records, May-June 2025), so they are matched by period.
