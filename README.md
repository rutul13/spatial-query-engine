# Distributed Geo-Spatial Query Engine

A distributed spatial query engine built on **Apache Spark** and **Apache Sedona**, designed to process **190M+ NYC Taxi trip records** across a 4-node cluster. The engine ingests two eras of NYC taxi data that use entirely different schemas, unifies them into a single spatial format, and runs R-Tree-indexed spatial joins to answer "how many pickups fall inside a given region" — the kind of query that is painfully slow with a naive brute-force approach.

It also includes a real-time streaming component that detects high-traffic hotspots using the **Getis-Ord Gi\*** spatial statistic at a simulated ingestion rate of 50,000 records/second.

![Full engine run](screenshots/spatial_engine.png)

---

## Table of Contents

- [What it does](#what-it-does)
- [Two data schemas, two paths](#two-data-schemas-two-paths)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Key engineering problems solved](#key-engineering-problems-solved)
- [Benchmarks](#benchmarks)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Running the engine](#running-the-engine)
- [Screenshots](#screenshots)
- [Notes and limitations](#notes-and-limitations)

---

## What it does

The NYC Taxi & Limousine Commission (TLC) publishes trip records going back to 2009, but the data format changed fundamentally over the years. Older records store raw GPS coordinates (`pickup_longitude`, `pickup_latitude`); newer records store only a `PULocationID` referencing a predefined taxi zone. On top of that, physical column types drift even within a single year.

This engine:

1. **Auto-routes** each Parquet file down the correct processing path based on its schema (raw-GPS vs. zone-ID).
2. **Unifies** both eras into a single spatial dataset by resolving every record to a taxi-zone geometry.
3. **Runs an indexed spatial join** against a target analysis grid using an R-Tree index, instead of a brute-force Cartesian comparison.
4. **Streams** a simulated high-throughput event feed through a Getis-Ord Gi\* calculation to flag statistically significant pickup hotspots in real time.

---

## Two data schemas, two paths

This is the core of why the engine is structured the way it is, and it reflects a real quirk of the NYC TLC dataset.

When the TLC migrated all its trip data to Parquet in 2022, it **replaced every historical file** with the modern zone-ID schema. The original raw-GPS coordinates were only ever published as CSV, which the TLC has since removed. So the two eras have to be sourced differently:

| Era | Schema | Source | Engine path |
|---|---|---|---|
| Modern (2022–2024) | zone-ID (`PULocationID`) | TLC CloudFront (Parquet) | ID route — equality join on zone ID |
| Legacy (2015) | raw GPS (`pickup_longitude/latitude`) | NYC Open Data / Socrata (CSV → Parquet) | GPS route — `ST_Contains` point-in-polygon |

The downloader (`fetch_data.py`) pulls modern Parquet directly from TLC, and pulls the legacy 2015 data from NYC Open Data's Socrata API as CSV, converting it to Parquet locally. Both land in the same folder, and the engine's schema router sends each file down the right path automatically based on which columns it has.

---

## Architecture

```
              Modern Parquet (TLC)          Legacy CSV->Parquet (NYC Open Data)
               2022 / 2023 / 2024                       2015
                  zone-ID schema                     raw-GPS schema
                        \                                 /
                         \                               /
                          v                             v
                    +---------------------------------------+
                    |   Schema Router                       |
                    |   route_parquet_files()               |
                    +---------------------------------------+
                         |                            |
                 has PULocationID              has pickup_longitude
                         |                            |
                         v                            v
        +------------------------+       +------------------------+
        | process_modern_data()  |       | process_legacy_data()  |
        |                        |       |                        |
        | - per-file schema cast |       | - per-file schema cast |
        | - broadcast join on    |       | - custom spatial       |
        |   zone ID              |       |   partitioning on raw  |
        |                        |       |   GPS points           |
        |                        |       | - ST_Contains          |
        |                        |       |   point-in-polygon     |
        +------------------------+       +------------------------+
                         |                            |
                         +-------------+--------------+
                                       |
                                       v
                              Unified Spatial Dataset
                                       |
                                       v
                    +------------------------------+
                    |  R-Tree Indexed Spatial Join |
                    |  vs. Mutually-Exclusive Grid |
                    +------------------------------+
                                       |
                                       v
                                 Match Counts

           ---------------------------------------------------------

              Separate real-time path (streaming_hotspots.py):

           Rate Source (50k rows/sec) -> Tumbling Windows
                       -> Getis-Ord Gi* -> Hotspot Flags
```

The whole thing runs on a **Spark standalone cluster of 1 master + 4 workers**, orchestrated with Docker Compose.

---

## Tech stack

| Layer | Technology |
|---|---|
| Distributed compute | Apache Spark 3.5.1 (standalone cluster) |
| Spatial extensions | Apache Sedona 1.7.1 (R-Tree indexing, spatial SQL) |
| Language | Python (PySpark) |
| Data formats | Apache Parquet, CSV (Socrata) |
| Geometry / CRS | GeoTools (EPSG:2263 → EPSG:4326 reprojection) |
| Orchestration | Docker + Docker Compose |
| Dataset | NYC TLC Yellow Taxi Trip Records |

---

## Key engineering problems solved

These are the non-obvious problems that shaped the design. They're documented in-line in the code too, but here's the short version.

### 1. Two schemas from two sources

The modern (zone-ID) and legacy (raw-GPS) eras don't just differ in columns — they come from different places entirely, because the TLC removed the original GPS files when it moved to Parquet. The downloader pulls each from its respective source and the engine routes each file by inspecting its schema, so a single unified pipeline handles both without manual sorting.

### 2. Schema drift across files

The TLC quietly changed `PULocationID` from `BIGINT` to `INT32` partway through recent years. Reading all files in one `spark.read.parquet(*files)` call throws a `ClassCastException` when Spark tries to merge the mismatched schemas. The engine reads and casts **each file individually** before unioning, so every file is normalized to a safe common schema first. The fast vectorized Parquet reader is also disabled for the same reason — it throws `SchemaColumnConvertNotSupportedException` on the same drift.

### 3. Record inflation from overlapping grids

An early version fed in 3M records and got **20M matches** back — the spatial join was inflating data instead of filtering it. Two root causes:

- **Full-polygon matching:** joining full zone polygons against the grid meant one zone overlapped several grid boxes, so each record was counted multiple times. Fixed by collapsing each zone to a single representative point with `ST_Centroid`.
- **Overlapping grid boxes:** the target grid's box *width* (0.05°) was five times its *step size* (0.01°), so adjacent boxes overlapped four-fold and a single point landed in ~5 boxes at once. Fixed by making box width equal the step size, producing **mutually exclusive grid cells** that tile the plane exactly.

After both fixes, output count dropped below input count — correct spatial deduplication.

### 4. R-Tree indexing vs. brute-force Cartesian joins

A naive spatial join compares every record against every grid box — an `O(n × m)` Cartesian product. The engine instead builds an **R-Tree spatial index** (explicitly pinned via Sedona config) so the join only tests records against boxes they could plausibly intersect. On the full dataset this cut the join time from ~30 minutes to ~3 minutes — see [Benchmarks](#benchmarks).

### 5. Custom spatial partitioning

Before the expensive point-in-polygon join, GPS records are bucketed into a coarse lat/long grid and repartitioned on that bucket, so physically-nearby points land on the same worker. This is applied to the **raw coordinates before centroid collapse** — an earlier version partitioned *after* the collapse, at which point every record in a zone shares one identical point and the repartition does nothing. Moving it upstream is what actually delivers the locality benefit.

### 6. Broadcast joins to minimize shuffle

The taxi-zone lookup table is tiny (~260 rows) while the taxi table is enormous. Rather than shuffling the huge table across the network for a sort-merge join, the engine **broadcasts** the small zone table to every worker so the big table never moves. Benchmarked against a shuffle join (see [Benchmarks](#benchmarks)).

### 7. Real-time hotspot detection with Getis-Ord Gi\*

The streaming path computes a true **Getis-Ord Gi\*** statistic — not just a global Z-score. It precomputes a spatial-weights matrix (which zones border each other, via `ST_Touches`) and scores each zone by whether it *and its neighbors together* are busier than the citywide expectation. This is what makes the hotspot detection genuinely spatial rather than a per-zone outlier check.

---

## Benchmarks

Measured on the full **191,136,044-record** dataset (119.1M modern zone-ID + 72M legacy raw-GPS), on the 4-worker cluster.

### Full engine run

| Metric | Value |
|---|---|
| Records processed | 191,136,044 |
| Runtime | 2 min 51.69 s |
| Matches inside target grid | 164,303,075 |

Both processing paths run: 119.1M records through the modern ID route and 72M through the heavier legacy GPS point-in-polygon route.

### R-Tree indexed join vs. brute-force Cartesian join

| Join strategy | Full-dataset time |
|---|---|
| Brute-force Cartesian | 29.0 min |
| R-Tree indexed | 2.9 min |
| **Latency reduction** | **90.1%** |

Both strategies return the identical match count — the index changes *how fast* the answer is found, not the answer itself. The brute-force path is forced by disabling Sedona's spatial index and Spark's broadcast; the indexed path is the engine's normal R-Tree + broadcast join. Both run on the same uncached data for a fair comparison.

### Broadcast join vs. shuffle join

Broadcasting the small zone table instead of shuffling the large taxi table across the network gave roughly a **3x** throughput improvement on the same join. (ID route only — the GPS route's `ST_Contains` can't run as a plain shuffle join.)

---

## Project structure

```
spatial-query-engine/
├── docker-compose.yml        # 1 master + 4 worker Spark cluster
├── run.sh                    # wrapper to run any engine script on the cluster
├── data/                     # Parquet files + taxi zone shapefile (gitignored)
├── jars/                     # Sedona + GeoTools JARs (gitignored)
├── screenshots/              # Output screenshots
└── src/
    ├── config.py             # Paths + Spark tuning parameters
    ├── spark_setup.py        # Sedona-configured Spark session factory
    ├── fetch_data.py         # Downloads both data sources (TLC + NYC Open Data)
    ├── spatial_modules.py    # Core reusable logic (routing, joins, partitioning, grid)
    ├── spatial_engine.py     # >>> MAIN batch engine (the full 190M+ run)
    ├── streaming_hotspots.py # Real-time Getis-Ord Gi* hotspot detector
    ├── smoke_test.py         # Small-scale pipeline sanity check (run this first)
    ├── benchmark_cartesian.py# Measures R-Tree vs. brute-force latency
    ├── benchmark_broadcast.py# Measures broadcast vs. shuffle throughput
    └── verify_data.py        # Quick cluster connectivity / data check
```

---

## Getting started

### Prerequisites

- **Docker** and **Docker Compose** installed
- **Python 3** with `pandas` and `pyarrow` — used by `fetch_data.py` to convert the legacy CSV to Parquet. Install with:
  ```bash
  pip install pandas pyarrow
  ```
- ~10 GB free disk for the full dataset (or a few hundred MB for the test set)
- The two JARs in `jars/` (Sedona + GeoTools — see step 3)

### Step 1 — Clone the repository

```bash
git clone https://github.com/rutul13/spatial-query-engine.git
cd spatial-query-engine
chmod +x run.sh
```

### Step 2 — Add the taxi zone shapefile

Download the **Taxi Zone Shapefile** from the [NYC TLC site](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and extract it to:

```
data/sample/taxi_zones/
```

so that the shapefile components (`taxi_zones.shp`, `.dbf`, `.shx`, etc.) live inside that folder. This provides the zone geometry the engine reprojects and joins against.

### Step 3 — Add the Sedona + GeoTools JARs

The engine needs two JARs (Sedona 1.7.1 shaded build for Spark 3.5 / Scala 2.12, plus its GeoTools wrapper). Download them straight from Maven Central into the `jars/` folder:

```bash
mkdir -p jars
wget -P jars https://repo1.maven.org/maven2/org/apache/sedona/sedona-spark-shaded-3.5_2.12/1.7.1/sedona-spark-shaded-3.5_2.12-1.7.1.jar
wget -P jars https://repo1.maven.org/maven2/org/datasyslab/geotools-wrapper/1.7.1-28.5/geotools-wrapper-1.7.1-28.5.jar
```

After this, `jars/` should contain:

```
jars/
├── sedona-spark-shaded-3.5_2.12-1.7.1.jar
└── geotools-wrapper-1.7.1-28.5.jar
```

### Step 4 — Download the trip data

`fetch_data.py` downloads into `data/sample/`. Run it from inside `src/`:

```bash
cd src

# Test set: one file of EACH schema (2024-01 zone-ID + 2015-01 raw-GPS).
# This alone lets the smoke test exercise both engine paths.
python fetch_data.py

# Full dataset: 2022+2023+2024 (modern, from TLC) + all of 2015 (legacy GPS,
# from NYC Open Data). ~191M records total.
python fetch_data.py --full

cd ..
```

Start with the test set. Only pull `--full` once you've confirmed the pipeline works.

### Step 5 — Start the Spark cluster

From the project root:

```bash
docker compose up -d
```

This launches the Spark master and 4 workers. You can watch the cluster at **http://localhost:8080**.

---

## Running the engine

Every engine script runs through the `run.sh` wrapper, which handles the Spark cluster invocation (the Sedona JARs, the container's user/identity setup, and the Ivy cache path) so you don't have to. Just pass the script name:

```bash
./run.sh verify_data          # confirm the cluster can see your data
./run.sh smoke_test           # small-scale dry run across both paths
./run.sh spatial_engine       # the full 190M+ record run
./run.sh streaming_hotspots   # real-time hotspot detector (Ctrl+C to stop)
./run.sh benchmark_cartesian  # R-Tree vs. brute-force benchmark
./run.sh benchmark_broadcast  # broadcast vs. shuffle benchmark
```

### Recommended order

1. **`./run.sh verify_data`** — confirms the cluster is up and can read the data.
2. **`./run.sh smoke_test`** — runs both join paths on a small slice; look for `PASS: Both joins agree on N matches.` before going further.
3. **`./run.sh spatial_engine`** — the full run across all files.
4. **`./run.sh streaming_hotspots`** — the streaming hotspot demo; stop it with `Ctrl+C`.

The two benchmark scripts are one-off measurement runs (they run the full dataset multiple ways and are slow) — use them when you want to reproduce the numbers above, not as part of a normal run.

### Shutting down

```bash
docker compose down
```

---

## Screenshots

**R-Tree vs. brute-force benchmark:**

![Cartesian benchmark](screenshots/benchmark_cartesian.png)

**Real-time hotspot detection (Getis-Ord Gi\*):**

![Streaming hotspots](screenshots/streaming_hotspots.png)

---

## Notes and limitations

A few honest caveats worth knowing:

- **Centroid-level resolution.** Because the modern data only stores zone IDs and not raw GPS, the unified pipeline resolves every record to its zone centroid. The final analysis is therefore zone-level, not individual-point-level — this is the finest granularity available across both data eras.
- **Legacy data is a bounded sample.** The 2015 raw-GPS data is pulled from NYC Open Data at a configurable cap per month (6M/month by default), rather than the full ~12M/month, to keep the download manageable. It's real 2015 GPS data, just not every row.
- **Synthetic target grid.** The 10-cell analysis grid is a hand-placed region of interest over Manhattan, not tied to any external boundary dataset. It's a demonstration target for the join; real neighborhood polygons could be swapped in.
- **Simulated ingestion.** The streaming source uses Spark's built-in rate generator as a stand-in for a real Kafka/Kinesis feed, with randomly-assigned zones to create synthetic hotspots. At 50k rows/sec the Gi\* computation is heavy enough that batches process slightly slower than real time on this hardware; the trigger interval is set accordingly.

---

## Dataset attribution

Trip data courtesy of the [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), via the TLC Trip Record Data portal and NYC Open Data.