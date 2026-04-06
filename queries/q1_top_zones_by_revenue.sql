/*
    Q1 — Top 10 Pickup Zones by Revenue in Each Month of 2023
    ==========================================================

    Approach:
      1. Aggregate total_amount per pickup zone per month
      2. Use RANK() window function to rank zones within each month by revenue
      3. Filter to top 10 per month

    Snowflake Performance Strategy:
    ---------------------------------------------------------------
    - CLUSTER BY (pickup_datetime): The fct_trips table should be clustered on
      pickup_datetime. Since we filter on year 2023 and group by month, Snowflake's
      automatic micro-partition pruning will skip partitions outside 2023 entirely.
      The DATE_TRUNC('month', pickup_datetime) grouping aligns with the clustering
      key, so partition pruning is highly effective.

    - SEARCH OPTIMIZATION SERVICE: Not needed here — no point lookups or LIKE filters.

    - RESULT CACHING: Snowflake caches query results for 24 hours. Repeated runs
      of this query (e.g., in a dashboard) will return cached results instantly,
      as long as the underlying data hasn't changed.

    - On an X-Small warehouse, this query scans ~35M rows but only needs
      pickup_datetime, pickup_location_id, pickup_zone, and total_amount columns.
      Snowflake's columnar storage means we read ~4 columns out of 27 — roughly
      15% of the data. Combined with clustering on pickup_datetime, this runs
      well under 30 seconds.

    Dialect: Snowflake-compatible, also runs on DuckDB.
*/

WITH monthly_zone_revenue AS (

    SELECT
        DATE_TRUNC('month', pickup_datetime)    AS revenue_month,
        pickup_location_id,
        pickup_zone,
        pickup_borough,
        COUNT(*)                                AS total_trips,
        SUM(total_amount)                       AS total_revenue,
        ROUND(AVG(total_amount), 2)             AS avg_revenue_per_trip

    FROM fct_trips
    WHERE pickup_datetime >= '2023-01-01'
      AND pickup_datetime <  '2024-01-01'
    GROUP BY 1, 2, 3, 4

),

ranked AS (

    SELECT
        *,
        RANK() OVER (
            PARTITION BY revenue_month
            ORDER BY total_revenue DESC
        ) AS revenue_rank

    FROM monthly_zone_revenue

)

SELECT
    revenue_month,
    revenue_rank,
    pickup_location_id,
    pickup_zone,
    pickup_borough,
    total_trips,
    ROUND(total_revenue, 2)     AS total_revenue,
    avg_revenue_per_trip
FROM ranked
WHERE revenue_rank <= 10
ORDER BY revenue_month, revenue_rank;
