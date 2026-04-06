/*
    Q2 — Hour-of-Day Demand Pattern
    ================================

    For each hour of the day (0-23), compute:
      - Total trips
      - Average fare
      - Average tip percentage (tip_amount / fare_amount * 100)
      - 3-hour rolling average of trip count

    The rolling average uses a symmetric window: current hour +/- 1 hour (3 rows total).
    This smooths out noise while keeping the trend responsive. Using ROWS BETWEEN
    rather than RANGE BETWEEN ensures exactly 3 rows participate (except at boundaries
    where it's 2), regardless of gaps.

    Dialect: Snowflake-compatible, also runs on DuckDB.
*/

WITH hourly_stats AS (

    SELECT
        EXTRACT(HOUR FROM pickup_datetime)      AS pickup_hour,
        COUNT(*)                                AS total_trips,
        ROUND(AVG(fare_amount), 2)              AS avg_fare,
        -- Tip percentage: exclude zero-fare trips to avoid division by zero
        ROUND(
            AVG(
                CASE
                    WHEN fare_amount > 0
                    THEN (tip_amount / fare_amount) * 100
                    ELSE NULL
                END
            ), 2
        )                                       AS avg_tip_pct

    FROM fct_trips
    GROUP BY 1

)

SELECT
    pickup_hour,
    total_trips,
    avg_fare,
    avg_tip_pct,
    ROUND(
        AVG(total_trips) OVER (
            ORDER BY pickup_hour
            ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
        ), 0
    )                                           AS rolling_3hr_avg_trips

FROM hourly_stats
ORDER BY pickup_hour;
