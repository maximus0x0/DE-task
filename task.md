# Technical Assessment — Data Engineer (Platform)

## Overview

**Role**: Data Engineer (Platform) — Firmable

**Deadline**: 7 days from the date you receive this assessment

**Submission**: Push your solution to a **public GitHub repository** and share the link

**Dataset**: NYC TLC Taxi Trip Records (public, free — details below)

> This assessment is intentionally challenging. We're not looking for a perfect solution — we're looking for how you think, structure code, handle scale, and use AI tools to work fast. Show your work and document your decisions.

---

## The Dataset

You'll work with the **NYC Taxi and Limousine Commission (TLC) Trip Record Data** — one of the most widely used public datasets in data engineering.

**Download**: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

For this assessment, use **Yellow Taxi Trip Records for the full year 2023** (12 monthly Parquet files, ~3–4 GB total, ~38 million rows). Links are also available directly from the AWS Open Data Registry:

```
s3://nyc-tlc/trip data/yellow_tripdata_2023-*.parquet
```

You may use the AWS CLI, Python, or any tool to download the files. You do not need a Snowflake account — you can use a **free Snowflake trial** (30 days) or mock the warehouse layer with DuckDB if needed. Document your choice.

**Schema reference** (key columns):

| Column                  | Type      | Description                              |
| ----------------------- | --------- | ---------------------------------------- |
| `tpep_pickup_datetime`  | TIMESTAMP | Pickup time                              |
| `tpep_dropoff_datetime` | TIMESTAMP | Dropoff time                             |
| `passenger_count`       | INTEGER   | Number of passengers                     |
| `trip_distance`         | FLOAT     | Trip distance in miles                   |
| `PULocationID`          | INTEGER   | Pickup location zone ID                  |
| `DOLocationID`          | INTEGER   | Dropoff location zone ID                 |
| `fare_amount`           | FLOAT     | Base fare                                |
| `tip_amount`            | FLOAT     | Tip                                      |
| `total_amount`          | FLOAT     | Total charged                            |
| `payment_type`          | INTEGER   | 1=Credit, 2=Cash, 3=No charge, 4=Dispute |

Zone lookup table (join on LocationID): https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

---

## Task 1 — DBT: Data Modelling (35 points)

Build a **production-grade DBT project** that models the taxi data into a clean, analytics-ready mart layer.

### Requirements

**Staging Layer** (`models/staging/`)

- Create `stg_yellow_trips.sql` — rename columns to snake_case, cast types, add a `trip_duration_minutes` computed column
- Create `stg_taxi_zones.sql` — load the zone lookup CSV as a seed or source
- Add `sources.yml` with a **freshness check** configured

**Intermediate Layer** (`models/intermediate/`)

- Create `int_trips_enriched.sql` — join trips with zone names for both pickup and dropoff locations
- Filter out invalid records: trips with `trip_distance <= 0`, `fare_amount <= 0`, `passenger_count = 0`, or unreasonable durations (< 1 min or > 3 hours)

**Mart Layer** (`models/marts/`)

- `fct_trips.sql` — fact table with all valid, enriched trips
- `dim_zones.sql` — dimension table for taxi zones
- `agg_daily_revenue.sql` — daily revenue aggregation: total trips, total fare, avg fare, total tips, tip rate (%) per day
- `agg_zone_performance.sql` — per pickup zone: total trips, avg trip distance, avg fare, revenue rank (window function required), and a flag for zones with > 10,000 trips/month

**Data Quality** (`tests/` and `schema.yml`)

- Add at minimum: `not_null` and `unique` tests on primary keys
- Add a **custom singular test**: assert that no trip in `fct_trips` has a `total_amount` less than `fare_amount` (tips and surcharges make total >= fare)
- Add a **custom generic test**: assert that `trip_duration_minutes` is within a configurable min/max range (parametrised)

> **Brainstormer**: The `agg_zone_performance` model needs a revenue rank. Using `RANK()` naively across the whole dataset gives a different result than ranking within each month. Which approach is more useful for the business, and why? Implement the one you believe is correct and justify it in a comment.

---

## Task 2 — Airflow: Pipeline Orchestration (25 points)

Build an **Airflow DAG** that orchestrates the full pipeline.

### Requirements

- DAG ID: `nyc_taxi_daily_pipeline`
- Schedule: runs daily at `02:00 UTC`
- Tasks (in order):
  1. `check_source_freshness` — validate that the source data file for the previous day exists (use a sensor or a Python operator that raises if file is missing)
  2. `run_dbt_staging` — run DBT staging models
  3. `run_dbt_intermediate` — run DBT intermediate models
  4. `run_dbt_marts` — run DBT mart models
  5. `run_dbt_tests` — run all DBT tests; **fail the DAG** if any test fails
  6. `notify_success` — log a success summary (trip count + revenue for the day)
- Configure: `retries=2`, `retry_delay=5 min`, `email_on_failure=True`
- No hardcoded credentials — use Airflow Connections or environment variables
- Handle **backfill**: the DAG should work correctly when triggered for a past date

> **Brainstormer**: If `run_dbt_tests` fails halfway through, do you want the mart models to be visible to downstream consumers? How would you implement a "blue/green" or transactional approach to prevent bad data from reaching the marts? Describe your approach in the README — you don't need to implement it fully, but we want to see you've thought about it.

---

## Task 3 — SQL Performance Challenge (20 points)

Write the following queries directly in SQL (Snowflake dialect preferred, DuckDB acceptable). Save them in a `queries/` folder.

**Q1 — Top 10 pickup zones by revenue in each month of 2023**

Your query must use a window function. It must run in under 30 seconds on a Snowflake X-Small warehouse. Include a comment explaining any clustering or partition pruning strategy you applied.

**Q2 — Hour-of-day demand pattern**

For each hour of the day (0–23), compute: total trips, avg fare, avg tip percentage, and a 3-hour rolling average of trip count. Output should be sorted by hour.

**Q3 — Consecutive trip gap analysis**

For each day in 2023, find the maximum gap (in minutes) between the end of one trip and the start of the next trip that originated from the **same pickup zone**. This tests whether a zone ever had periods of unusually low demand.

> **Brainstormer**: Query 3 could be very slow on 38M rows. What Snowflake-specific features (clustering keys, search optimisation, result caching, materialisation strategy) would you use to make it performant? Add a comment block in your SQL file.

---

## Task 4 — Scale Challenge: Spark (10 points bonus)

The NYC TLC dataset goes back to 2009. Imagine you need to process **all years (2009–2023)** — approximately 1.5 billion rows.

Write a **PySpark script** (`spark/process_historical.py`) that:

1. Reads all Parquet files from a local path or S3 prefix
2. Applies the same cleaning logic as your DBT staging model
3. Computes `agg_daily_revenue` equivalent (daily aggregation)
4. Writes the output as partitioned Parquet files: `partitioned by year, month`
5. Is optimised for large-scale processing — use `repartition`, `cache`, or `broadcast` joins where appropriate, with a comment explaining why

You don't need to run this on a real cluster — the script just needs to be correct and well-reasoned. Include a brief note on how you'd deploy this on AWS EMR or Glue.

---

## Submission Requirements

Your GitHub repository must contain:

```
├── dbt/                    # Full DBT project
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── tests/
│   ├── seeds/
│   ├── dbt_project.yml
│   └── profiles.yml.example
├── dags/
│   └── nyc_taxi_daily_pipeline.py
├── queries/
│   ├── q1_top_zones_by_revenue.sql
│   ├── q2_hour_of_day_pattern.sql
│   └── q3_consecutive_gap_analysis.sql
├── spark/
│   └── process_historical.py   # (bonus)
├── requirements.txt
├── .gitignore                  # must exclude credentials and large data files
└── README.md
```

**README must include:**

- Setup instructions (how to run DBT, Airflow, queries)
- Architecture overview — why you made the modelling decisions you did
- Answer to at least one of the three "Brainstormer" questions
- Any shortcuts or trade-offs you made due to time constraints
- Which AI tools you used and how (we expect this — don't hide it)

---

## Scoring

| Section                                       | Points  |
| --------------------------------------------- | ------- |
| DBT: Staging + Intermediate + Mart models     | 20      |
| DBT: Data quality tests (built-in + custom)   | 15      |
| Airflow DAG: Correctness + robustness         | 25      |
| SQL: Query correctness + performance thinking | 20      |
| Documentation + README quality                | 10      |
| Spark bonus                                   | 10      |
| **Total**                                     | **100** |

**Passing threshold: 65/100**

---

## A note on AI tools

We actively encourage you to use Claude Code, Cursor, GitHub Copilot, or any AI coding tool. In fact, we'll ask you about it — what you used, how you used it, and how much it sped you up. There are no bonus points for doing it manually. Show us what 5× productivity looks like.

---

> **Deadline reminder**: You have **7 days** from the date this is shared with you. Submit your public GitHub link before the deadline. Late submissions will not be reviewed.
