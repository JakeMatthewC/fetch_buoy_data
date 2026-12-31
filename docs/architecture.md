# Architecture

What the parts of the project are and what passes between them. This follows the top two
levels of the [C4 model](https://c4model.com): system context, then containers (things that
run or store data separately). The two lower levels, components and code, are left out
because they go out of date fastest. For those, read the code.

- [data-flow.md](data-flow.md) follows a record from download to database.
- [data-reference.md](data-reference.md) lists tables, units and conventions.

In every diagram, **dashed boxes are planned and not built**.

## 1. System context

Who uses the system, and which outside services it depends on.

```mermaid
flowchart LR
    ndbc["<b>NOAA NDBC</b><br/>buoy spectra and weather<br/>yearly files, last 45 days"]
    cdip["<b>CDIP</b><br/>buoy spectra<br/>one file per deployment"]
    era5["<b>ERA5 (Copernicus)</b><br/>hourly modelled wind,<br/>pressure, air temperature"]
    tides["<b>NOAA Tides & Currents</b><br/>water level"]
    mei["<b>NOAA PSL</b><br/>ENSO index (MEI v2)"]
    hurdat["<b>HURDAT2 (NOAA NHC)</b><br/>storm tracks, once a year"]

    system["<b>Buoy project</b><br/>stores directional wave spectra<br/>with weather, tide and storms"]
    jacob(["<b>Jacob</b><br/>runs ingestion, explores spectra"])
    model["<b>Direction model</b><br/>infers wave direction<br/>from wave energy"]

    ndbc --> system
    cdip --> system
    era5 --> system
    tides --> system
    mei --> system
    hurdat --> system
    system -->|"plots"| jacob
    system -.->|"training set"| model

    classDef ext fill:#e8e8e8,stroke:#777,color:#222
    classDef own fill:#cfe2ff,stroke:#2b5fa8,color:#111
    classDef plan fill:#fff,stroke:#2b5fa8,stroke-dasharray:6 4,color:#111
    class ndbc,cdip,era5,tides,mei,hurdat ext
    class system,jacob own
    class model plan
```

| Source | Used for | How it arrives |
|---|---|---|
| NDBC | Spectra, waves and weather at NOAA buoys | Six text files per station and year, or per realtime download |
| CDIP | Spectra and waves at CDIP buoys | One netCDF file per deployment, over THREDDS |
| ERA5 | Wind, gust, pressure and air temperature **for CDIP buoys only** | Copernicus API, one request per deployment |
| Tides & Currents | Water level, all buoys | API, from the gauge nearest the buoy |
| MEI v2 | ENSO index, all buoys | `resources/meiv2.data`, updated by hand |
| HURDAT2 | Storm tracks, Atlantic and eastern Pacific | Text file. NOAA renames it each year, so `hurdat2_url` in `config/paths.py` has to be updated |

## 2. Containers

```mermaid
flowchart TB
    sources["<b>Outside services</b><br/>NDBC, CDIP, ERA5, tides"]
    hurdat["<b>HURDAT2</b>"]

    subgraph hub["fetch_buoy_data (this repo)"]
        pipeline["<b>Ingestion pipeline</b><br/>Python: fetch_buoy_data.py<br/>cleans, calculates, matches storms"]
        importer["<b>Storm importer</b><br/>Python: scripts/import_storms.py"]
        checks["<b>Checks</b><br/>scripts/validate_spectra.py"]
        export["<b>Dataset export</b><br/>one row set, fixed test<br/>stations and storms"]
    end

    raw[("<b>Raw storage</b><br/>files under BUOY_DATA_ROOT")]
    db[("<b>Database</b><br/>Postgres 17<br/>schemas dirspec and storms")]

    subgraph viewerrepo["DirSpec repo"]
        viewer["<b>Wave viewer</b><br/>Dash web app, read-only<br/>rebuilds D(θ) for each plot"]
    end

    jacob(["<b>Jacob</b>"])
    model["<b>Direction model</b>"]

    sources -->|"download once"| raw
    raw -->|"read files"| pipeline
    hurdat -->|"track text"| importer
    pipeline -->|"timesteps, spectra,<br/>storm matches"| db
    importer -->|"storms, tracks,<br/>storm matches"| db
    db -->|"read only"| checks
    db -->|"read only"| viewer
    viewer -->|"browser"| jacob
    db -.-> export
    export -.-> model

    classDef ext fill:#e8e8e8,stroke:#777,color:#222
    classDef own fill:#cfe2ff,stroke:#2b5fa8,color:#111
    classDef store fill:#d9f0dd,stroke:#2f7d43,color:#111
    classDef plan fill:#fff,stroke:#2b5fa8,stroke-dasharray:6 4,color:#111
    class sources,hurdat ext
    class pipeline,importer,checks,viewer,jacob own
    class raw,db store
    class export,model plan
```

| Container | Takes in | Passes on | Good to know |
|---|---|---|---|
| **Raw storage** | Downloads | The same files, unchanged | Lets the database be rebuilt without downloading again. NDBC deletes realtime files after 45 days, so for those this is the only copy. Realtime tides are not saved. |
| **Ingestion pipeline** | Raw files, or a download if the file is missing | Rows in `dirspec.*` and `storms.storm_matches` | `run()` handles one buoy deployment at a time. `scripts/reingest.py` calls it for everything in raw storage. |
| **Storm importer** | The HURDAT2 file | Rows in `storms.*`, and storm labels on stored timesteps | Adds only storms that are not stored yet. |
| **Database** | Rows from the two above | Rows to the viewer and checks | This repo owns the schema: `scripts/schema_live.sql`. |
| **Checks** | A sample of stored rows | Pass, warn or fail for each check | Never writes. |
| **Wave viewer** | Database rows | Map, spectrum and polar plots | Its database address is fixed in its `data/query.py`. The `PGDIRSPEC_*` variables that redirect the pipeline do not affect it. |
| **Dataset export** (planned) | Database rows | A reproducible training set | Step 4 of the [roadmap](../ROADMAP.md). |
| **Direction model** (planned) | The training set | `r1`, `r2`, `alpha1`, `alpha2` | Step 5. Not designed yet. |

### The one piece of shared code
The two repos share `directional.py`, which turns the four stored direction values into the
distribution D(θ) seen in the polar plot. The original is `processes/directional.py` here and
the viewer holds a copy. CI in both repos fails if the two differ. An earlier version had two
separate implementations, and the viewer drew spectra mirrored.

### Where it runs
The database, raw storage and viewer are on Jacob's PC. A daily automatic run, and whether to
host the database online, is step 3 of the roadmap and undecided.
