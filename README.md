# NYC Taxi Data Engineering Assessment

End-to-end data pipeline for NYC TLC Yellow Taxi Trip Records (2023), built with **dbt + DuckDB**, **Airflow**, and **PySpark**.

---

## Repository Structure

```
.
├── nyc_taxi_project/           # dbt project (Task 1)
│   ├── models/
│   │   ├── staging/            # stg_yellow_trips, stg_taxi_zones
│   │   ├── intermediate/       # int_trips_enriched
│   │   └── marts/              # fct_trips, dim_zones, agg_daily_revenue, agg_zone_performance
│   ├── tests/                  # Custom singular test
│   ├── macros/                 # Custom generic test (in_range)
│   ├── seeds/                  # taxi_zone_lookup.csv
│   ├── dbt_project.yml
│   └── profiles.yml.example
├── dags/                       # Airflow DAG (Task 2)
│   └── nyc_taxi_daily_pipeline.py
├── queries/                    # SQL performance queries (Task 3)
│   ├── q1_top_zones_by_revenue.sql
│   ├── q2_hour_of_day_pattern.sql
│   └── q3_consecutive_gap_analysis.sql
├── spark/                      # PySpark bonus (Task 4)
│   └── process_historical.py
├── docker-compose.yml          # Airflow local dev environment
├── Dockerfile.airflow
├── requirements.txt
└── .gitignore
```

---

## Architecture Overview

### Warehouse Choice: DuckDB

I chose **DuckDB** over a Snowflake trial for several reasons:

- **Zero infrastructure** — runs embedded, no cloud account or network needed
- **Native parquet support** — reads the TLC parquet files directly as a source, no loading step
- **Fully compatible with dbt** via the `dbt-duckdb` adapter
- **Reproducible** — anyone cloning this repo can `dbt run` immediately with a local DuckDB file

### dbt Modelling — 3-Layer Medallion

```
Sources (raw parquet)
  → Staging (clean, rename, cast, deduplicate)
    → Intermediate (join zones, filter invalid records)
      → Marts (fact tables, dimension tables, aggregates)
```

**Materialization strategy:**

| Layer | Materialization | Rationale |
|-------|----------------|-----------|
| Staging (`stg_yellow_trips`) | `table` | 38M rows; view would re-read parquet on every downstream query |
| Staging (`stg_taxi_zones`) | `view` | 265 rows, negligible cost |
| Intermediate | `view` | Only consumed by marts, no need to duplicate |
| Marts | `table` | Queried directly by analysts and dashboards |

**Key modelling decisions:**

- **Surrogate key** on `stg_yellow_trips` using `dbt_utils.generate_surrogate_key` — the raw data has no primary key, so we hash a combination of vendor, timestamps, locations, and amounts to create `trip_id`
- **Deduplication** via `SELECT DISTINCT` in staging — the 2023 dataset contains duplicate rows
- **Zone lookup as a seed** (`seeds/taxi_zone_lookup.csv`) — at 265 rows, this is a perfect fit for `dbt seed`, making the project fully self-contained
- **Computed column** `trip_duration_minutes` added in staging using `DATEDIFF('minute', pickup, dropoff)`

### Data Quality

- **Schema tests**: `not_null` and `unique` on primary keys (`trip_id`, `location_id`)
- **Custom singular test** (`tests/assert_total_gte_fare.sql`): asserts `total_amount >= fare_amount` for all trips
- **Custom generic test** (`macros/test_in_range.sql`): parameterized range check, applied to `trip_duration_minutes` with min=1, max=180

---

## Setup Instructions

### Prerequisites

- Python 3.10+
- [DuckDB CLI](https://duckdb.org/docs/installation/) (optional, for ad-hoc queries)

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Download the Data

```bash
mkdir -p data
for m in $(seq -w 1 12); do
  curl -O --output-dir data \
    https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-$m.parquet
done
curl -o data/taxi_zone_lookup.csv \
  https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
```

### 3. Initialize DuckDB

```bash
duckdb nyc_taxi.duckdb <<'SQL'
CREATE OR REPLACE VIEW yellow_trips AS
SELECT * FROM read_parquet('data/yellow_tripdata_2023-*.parquet');
SQL
```

### 4. Run dbt

```bash
cd nyc_taxi_project

# Copy and edit the profiles file with your local DuckDB path
cp profiles.yml.example profiles.yml
# Edit profiles.yml → set `path:` to your absolute path to nyc_taxi.duckdb

dbt deps          # install dbt_utils
dbt seed          # load taxi_zone_lookup.csv
dbt run           # build all models
dbt test          # run all tests
```

### 5. Run SQL Queries (Task 3)

```bash
# Run any query against the built mart tables
duckdb nyc_taxi.duckdb < queries/q1_top_zones_by_revenue.sql
duckdb nyc_taxi.duckdb < queries/q2_hour_of_day_pattern.sql
duckdb nyc_taxi.duckdb < queries/q3_consecutive_gap_analysis.sql
```

### 6. Run Airflow (Task 2)

```bash
docker compose up -d
# Open http://localhost:8080 — login: admin / admin
# Enable the "nyc_taxi_daily_pipeline" DAG
```

The Docker Compose setup includes:
- PostgreSQL (Airflow metadata DB)
- Airflow webserver + scheduler (LocalExecutor)
- All project files mounted into the container

### 7. Run PySpark (Task 4 — Bonus)

```bash
spark-submit spark/process_historical.py \
  --input "data/yellow_tripdata_*.parquet" \
  --zones "data/taxi_zone_lookup.csv" \
  --output "output/agg_daily_revenue"
```

---

## Brainstormer Answers

### 1. Zone Performance Ranking — Monthly vs. Global (Task 1)

**Implemented: Monthly ranking** (`RANK() OVER (PARTITION BY trip_month)`).

A global rank across the entire year always produces the same static leaderboard — "JFK is #1, Midtown is #2" — which is not actionable. Monthly ranking reveals **trends**: a zone climbing from rank 15 to rank 3 over three months signals something worth investigating (new venue, construction rerouting, seasonal events). It also aligns naturally with the `is_high_volume_zone` flag, which is inherently a monthly metric (>10k trips/month).

### 2. Blue/Green Strategy for Test Failures (Task 2)

If `run_dbt_tests` fails after marts have already been built, downstream consumers may read bad data. To prevent this:

**Approach: Schema-swap (blue/green)**

1. Build mart models into a **staging schema** (e.g., `marts_staging`) instead of the production schema
2. Run all dbt tests against the staging schema
3. If tests pass: atomically swap schemas (`ALTER SCHEMA marts_staging RENAME TO marts; ALTER SCHEMA marts_old RENAME TO marts_staging`)
4. If tests fail: drop the staging schema — production marts remain untouched

In DuckDB this can be done with schema prefixes. In Snowflake, `ALTER SCHEMA ... SWAP WITH` provides a true atomic swap. The current DAG runs tests _after_ building marts (sequential), so in the worst case, there's a window where bad data is visible. The blue/green approach eliminates this window entirely.

An alternative is dbt's `--defer` flag with a `--state` artifact: build into a separate target, test, then promote. This is lighter-weight but less atomic.

### 3. Query 3 Performance on Snowflake (Task 3)

Detailed in the SQL file comments. Key strategies:
- **Clustering key** on `(pickup_location_id, DATE(pickup_datetime))` — directly aligns with the window function's `PARTITION BY`, enabling micro-partition pruning
- **Materialized view** for repeated use — pre-compute the per-zone daily max gap
- **Result caching** — subsequent dashboard runs return in <1s
- **Warehouse scaling** — temporarily scale from X-Small to Small for the initial compute

---

## Shortcuts and Trade-offs

- **DuckDB instead of Snowflake** — chose DuckDB for zero-setup reproducibility. All SQL is written in Snowflake-compatible dialect (with DuckDB fallbacks noted). A Snowflake deployment would only require changing `profiles.yml` and the source definitions.
- **Airflow via Docker Compose** — uses a simple LocalExecutor setup rather than CeleryExecutor/KubernetesExecutor for local development. Production would use managed Airflow (MWAA, Cloud Composer, or Astronomer).
- **PySpark script is untested on a cluster** — written to be correct and well-reasoned, with deployment notes for EMR/Glue, but not validated on actual distributed infrastructure.
- **No incremental models** — all dbt models do full refreshes. For production with daily data, `fct_trips` and staging should be incremental (partitioned by pickup date) to avoid reprocessing 38M rows daily.

---

## AI Tools Used

- **Claude Code (CLI)** — used extensively throughout development for:
  - Planning the dbt model architecture (medallion layers, materialization strategy)
  - Generating dbt SQL models, schema tests, and custom tests
  - Writing the Airflow DAG with proper error handling and backfill support
  - Authoring optimized SQL queries with Snowflake performance commentary
  - Writing the PySpark script with broadcast join and partitioning optimizations
  - Creating Docker Compose setup for local Airflow
  - Generating this README

  Claude Code served as a pair programmer throughout — I described the requirements and architecture decisions, and it generated the implementation. I reviewed, iterated, and validated all output against the DuckDB database. Estimated speedup: **4-5x** compared to writing everything from scratch.
