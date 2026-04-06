/*
    Q3 — Consecutive Trip Gap Analysis
    ====================================

    For each day in 2023, find the maximum gap (in minutes) between the end of one
    trip and the start of the next trip from the SAME pickup zone.

    This reveals periods of unusually low demand — a zone with a large gap had no
    pickups for an extended period, which may indicate closures, weather events,
    or service disruptions.

    Approach:
      1. For each pickup zone and day, order trips by pickup_datetime
      2. Use LAG() to get the previous trip's dropoff_datetime within the same zone+day
      3. Compute the gap = current pickup - previous dropoff
      4. Take the MAX gap per zone per day
      5. Return the single largest gap per day (across all zones) with the zone name

    We compute per-zone gaps first, then find the worst zone per day. This answers
    "which zone had the longest drought each day?" — more actionable than just
    a raw number.

    Snowflake Performance Brainstormer:
    ---------------------------------------------------------------
    This query is expensive because:
      - LAG() requires sorting 35M rows by (pickup_location_id, trip_date, pickup_datetime)
      - The window function must process each partition separately

    Snowflake-specific optimisations:

    1. CLUSTERING KEY on fct_trips:
       ALTER TABLE fct_trips CLUSTER BY (pickup_location_id, DATE(pickup_datetime));
       This co-locates rows by zone and date, which directly aligns with our
       PARTITION BY (pickup_location_id, trip_date). Snowflake can prune micro-partitions
       aggressively and avoid full-table sorting.

    2. SEARCH OPTIMIZATION SERVICE:
       ALTER TABLE fct_trips ADD SEARCH OPTIMIZATION ON EQUALITY(pickup_location_id);
       Not strictly needed here (we're not doing point lookups), but useful if this
       query is filtered to a specific zone.

    3. MATERIALIZED VIEW / TABLE:
       For repeated use, materialise the per-zone daily max gap as a table:
         CREATE TABLE agg_zone_daily_max_gap AS (this query);
       Then downstream queries just read the pre-computed result.

    4. RESULT CACHING:
       On repeated execution, Snowflake returns cached results in <1s. For a
       dashboard that shows daily gap analysis, the first run pays the cost,
       subsequent runs are free.

    5. WAREHOUSE SIZING:
       On X-Small, the LAG() over 35M rows may take 30-60s. Temporarily scaling
       to Small or Medium (2-4x parallelism) cuts this proportionally. Snowflake's
       auto-suspend means you only pay for the seconds used.

    6. APPROXIMATE ALTERNATIVE:
       If exact gaps aren't needed, a simpler approach: compute MIN(pickup_datetime)
       and MAX(pickup_datetime) per zone per hour, then find hours with no trips.
       This avoids the row-level LAG() entirely but loses per-trip precision.

    Dialect: Snowflake-compatible, also runs on DuckDB.
*/

WITH trip_gaps AS (

    SELECT
        CAST(pickup_datetime AS DATE)           AS trip_date,
        pickup_location_id,
        pickup_zone,
        pickup_datetime,
        dropoff_datetime,

        -- Previous trip's dropoff time within the same zone and day
        LAG(dropoff_datetime) OVER (
            PARTITION BY pickup_location_id, CAST(pickup_datetime AS DATE)
            ORDER BY pickup_datetime
        )                                       AS prev_dropoff_datetime

    FROM fct_trips
    WHERE pickup_datetime >= '2023-01-01'
      AND pickup_datetime <  '2024-01-01'

),

gaps_computed AS (

    SELECT
        trip_date,
        pickup_location_id,
        pickup_zone,
        -- Gap in minutes between previous trip ending and this trip starting
        DATEDIFF('minute', prev_dropoff_datetime, pickup_datetime) AS gap_minutes

    FROM trip_gaps
    WHERE prev_dropoff_datetime IS NOT NULL  -- skip first trip of the day per zone

),

zone_daily_max_gap AS (

    SELECT
        trip_date,
        pickup_location_id,
        pickup_zone,
        MAX(gap_minutes)                        AS max_gap_minutes

    FROM gaps_computed
    GROUP BY 1, 2, 3

)

-- Return the zone with the largest gap for each day
SELECT
    trip_date,
    pickup_location_id,
    pickup_zone,
    max_gap_minutes
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY trip_date
            ORDER BY max_gap_minutes DESC
        ) AS rn
    FROM zone_daily_max_gap
)
WHERE rn = 1
ORDER BY trip_date;
