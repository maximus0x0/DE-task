{{
    config(
        materialized='table'
    )
}}

with daily as (

    select
        cast(pickup_datetime as date)  as trip_date,
        count(*)                       as total_trips,
        sum(fare_amount)               as total_fare,
        avg(fare_amount)               as avg_fare,
        sum(tip_amount)                as total_tips,
        -- tip rate = total tips / total fare * 100, guarded against division by zero
        case
            when sum(fare_amount) > 0
            then round(sum(tip_amount) / sum(fare_amount) * 100, 2)
            else 0
        end                            as tip_rate_pct

    from {{ ref('fct_trips') }}
    group by 1

)

select * from daily
order by trip_date
