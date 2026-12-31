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
- [x] Load NOAA yearly files for 2015-2023 at 41008, 41010, 42001, 42055 and 44014
      (2026-12-31): 347,970 records, matching the count expected from the files. The
      database now holds 70 deployments and 717,366 timesteps, and all 6,220 storm matches
      agree with the independent calculation.
- [x] Load the 2025 NOAA yearly files for the same five stations (2026-12-31): 75,962
      records. The database now holds 75 deployments and 793,328 timesteps, and all 6,562
      storm matches agree with the independent calculation.
- [ ] Archive `fetch_hurdat2_data` on GitHub
- [x] Import the 13 storms of 2025 (2026-12-31) from NOAA's 2025 HURDAT2 file. Checked on
      a copy with 41010's 2025 file: all 86 matches agree with an independent calculation.
      2026 storms are not in HURDAT2 until NOAA publishes them.

## Next
1. ~~**Realtime ingestion.**~~ Built and checked on live files from 42055, 41010, 42001 and
   44014 (45 days each). See the decision below.
2. ~~**Documentation.**~~ In [docs/](docs/architecture.md): C4 context and container
   diagrams, the data flow from raw download to training set, and a data reference. Add the
   training set and model when they are built.
3. **Automation.** A daily fetch, validate and report job. Undecided: the owner's PC or a
   hosted database, which would also allow an online dashboard.
4. **ML dataset.** One reproducible export with fixed test stations and storms.
5. **Models.** Sea-state types (#11) as exploration, then the direction model (#10)
   against a simple baseline.
   Then test ERA5 wave fields at each buoy as extra inputs (#16), and storm inputs after
   that. Keep only what improves results on held-out stations.

## Later
DirSpec issues #12 (sensor faults), #13 (forecasting), #14 (storm response), #15 (swell
tracing), and the viewer improvements in #1-#8. Make the wording of `docs/` generic instead
of naming the owner.

## Decisions
- Nearby storms (400 km, `is_storm`) and distant swell sources (3,000 km, by frequency and
  travel time) are kept separate.
- D(theta) is computed on the fly, not stored: the stored copy drifted from the viewer.
  Ingestion does not compute it either (commented out in `calc_D.py`, 2026-12-31).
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
- In older NOAA yearly files the spectra are stamped 10 minutes after the wave height and
  wind they belong with. They are matched to the nearest row within 15 minutes; exact
  matching would have dropped 166,776 of the 2015-2023 records.
- CDIP spectra stay interpolated onto NOAA's bins. On real spectra from five stations the
  energy bias was under 0.1% in the shared range, mean direction moved by under 1 degree in
  most bands (up to 1.6 for swell) and `r1` by at most 0.02. What is lost is the energy
  above about 0.495 Hz: 0.5-8.4% on average, most at station 244.
- Tide is left empty where the gauge has no data. 42055 has none for 2015, 2016 to 14
  December, and January 2018, and its nearest gauge is 535 km away.
- NOAA's 2025 storm file reanalysed 1971-1975 and renumbered some storms. We keep the older
  version of those seasons, since there is no buoy data for them; the importer skips them.

- NOAA positions come from NDBC's dated station history (`stationmetadata.xml`), not its
  current station list. The current list put 42055 up to 18 km off before March 2023, and
  the other stations up to 4.3 km off. A year in which a buoy moved has a row per position.
- The viewer starts from a date and time and shows the buoys with a record within 30 minutes
  of it, because buoys do not report at the same minute (DirSpec PR 18).

## Known limits for the ML dataset
- 171 (CDIP) and 44014 (NOAA) are 1.3 km apart, so they must be on the same side of the
  train/test split. They are also a useful check of one provider against the other.
- 42001, 1-18 June 2019: 416 records with almost no waves (0.08 m at most) and light wind,
  then a week's gap before normal seas. The buoy was probably in port. Leave them out.
- 42001 has no direction data for most of 2015, so only 724 records were loaded that year.
- 42055 has no wind for 6,978 records (parts of 2019, 2020 and 2023). It is missing at NOAA.
- 41008 has no wind for 1,391 records in 2025, also missing at NOAA.
- In 2025, 41010 ends on 31 July and 42001 starts on 13 March, so neither covers the year.
