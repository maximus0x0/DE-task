{{
    config(
        materialized='table'
    )
}}

/*
    Brainstormer — Revenue Rank: RANK() within each month vs. globally

    We rank within each month (PARTITION BY trip_month) because:

    1. Seasonality matters — airport zones (JFK, LaGuardia) spike during holidays;
       Midtown dominates during business travel months. A global rank collapses this
       variation into a single number, always showing "JFK is #1" — not actionable.

    2. Monthly ranking lets analysts detect *trends*: a zone climbing from rank 15
       to rank 3 over three months signals something worth investigating (new venue,
       construction rerouting, events).

    3. The high_volume_flag (>10k trips/month) is inherently monthly, so keeping the
       grain at month level makes the model internally consistent.

    4. Business users can filter to any month and see a meaningful leaderboard,
       rather than a static, unchanging global ranking.
*/

with monthly_stats as (

    select
        date_trunc('month', pickup_datetime) as trip_month,
        pickup_location_id,
        pickup_zone,
        pickup_borough,

        count(*)                as total_trips,
        avg(trip_distance)      as avg_trip_distance,
        avg(fare_amount)        as avg_fare,
        sum(total_amount)       as total_revenue

    from {{ ref('fct_trips') }}
    group by 1, 2, 3, 4

),

ranked as (

    select
        *,
        rank() over (
            partition by trip_month
            order by total_revenue desc
        ) as revenue_rank,

        -- flag zones with more than 10,000 trips in that month
        case
            when total_trips > 10000 then true
            else false
        end as is_high_volume_zone

    from monthly_stats

)

select * from ranked
order by trip_month, revenue_rank
