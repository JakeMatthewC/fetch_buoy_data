# Modular Ingestion and Validation Pipeline for Directional Wave Modeling

This repository contains a modular ingestion and validation pipeline that integrates multi-source environmental data into a relational PostgreSQL database for downstream machine learning and hazard modeling.

---

## Integrated Data Sources

- **NOAA-NDBC** and **CDIP** ocean buoy data (including directional spectra)
- **ERA5** hindcast meteorological data (wind, pressure, temperature)
- **NOAA Tides** from the nearest applicable station
- **ENSO Index** values from the MEIV2 dataset
- **HURDAT2** hurricane tracks

---

## Core Database Layers

1. **`dirspec.time_steps`**: one row per buoy observation, with wave parameters, weather, storm match, tide, ENSO and sea-state metrics (`dir_concentration_r`, `sea_swell_sep_deg`)
2. **`dirspec.spectra_parameters`**: energy density and `r₁, r₂, α₁, α₂` for each of 46 frequency bins
3. **`storms.*`**: HURDAT2 storms and tracks, loaded by `scripts/import_storms.py`

The directional distribution `D(θ)` is not stored. It is calculated on the fly from the four Fourier values when a plot is opened, not during ingestion.

---

## Getting Started

1. `pip install -r requirements.txt`
2. Copy `.env.example` to `.env` and set the paths
3. Create the schema: `python processes/create_tables.py`
4. Import hurricane tracks: `python scripts/import_storms.py`
5. Ingest what is in raw storage: `python scripts/reingest.py --dry-run`, then without `--dry-run`

Run the tests with `python -m pytest`. They need no database or `.env`.

See [ROADMAP.md](ROADMAP.md) for the plan and [CLAUDE.md](CLAUDE.md) for data conventions. How it fits together is in [docs/architecture.md](docs/architecture.md), [docs/data-flow.md](docs/data-flow.md) and [docs/data-reference.md](docs/data-reference.md). Results are viewed in [DirSpec](https://github.com/JakeMatthewC/DirSpec).

---

## Project Goals

This ingestion system forms the foundation for a broader project designed to:

- **Train machine learning models** to infer directional spectra from scalar wave conditions
- **Identify storm-modified sea states** and classify spectral modality (e.g., unimodal vs. bimodal)
- **Support real-time hazard classification**, offshore planning, and event-based wave forecasting
