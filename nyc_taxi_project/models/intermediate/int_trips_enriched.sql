with trips as (

    select * from {{ ref('stg_yellow_trips') }}

),

pickup_zones as (

    select * from {{ ref('stg_taxi_zones') }}

),

dropoff_zones as (

    select * from {{ ref('stg_taxi_zones') }}

),

joined as (

    select
        t.trip_id,
        t.vendor_id,
        t.pickup_datetime,
        t.dropoff_datetime,
        t.passenger_count,
        t.trip_distance,
        t.rate_code_id,
        t.store_and_fwd_flag,
        t.payment_type,
        t.fare_amount,
        t.extra,
        t.mta_tax,
        t.tip_amount,
        t.tolls_amount,
        t.improvement_surcharge,
        t.total_amount,
        t.congestion_surcharge,
        t.airport_fee,
        t.trip_duration_minutes,

        -- pickup zone
        t.pickup_location_id,
        pz.borough    as pickup_borough,
        pz.zone_name  as pickup_zone,
        pz.service_zone as pickup_service_zone,

        -- dropoff zone
        t.dropoff_location_id,
        dz.borough    as dropoff_borough,
        dz.zone_name  as dropoff_zone,
        dz.service_zone as dropoff_service_zone

    from trips as t
    left join pickup_zones as pz
        on t.pickup_location_id = pz.location_id
    left join dropoff_zones as dz
        on t.dropoff_location_id = dz.location_id

),

filtered as (

    select *
    from joined
    where
        -- remove invalid records per requirements
        trip_distance > 0
        and fare_amount > 0
        and passenger_count > 0
        -- unreasonable durations: less than 1 min or more than 3 hours (180 min)
        and trip_duration_minutes >= 1
        and trip_duration_minutes <= 180

)

select * from filtered
