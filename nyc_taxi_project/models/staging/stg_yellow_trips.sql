{{
    config(
        materialized='table'
    )
}}

with source as (

    -- deduplicate exact duplicate rows in raw data (2 found in 2023 dataset)
    select distinct
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "RatecodeID",
        "store_and_fwd_flag",
        "PULocationID",
        "DOLocationID",
        "payment_type",
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "airport_fee"
    from {{ source('nyc_taxi', 'yellow_trips') }}

),

renamed as (

    select
        -- surrogate key
        {{ dbt_utils.generate_surrogate_key(['"VendorID"', '"tpep_pickup_datetime"', '"tpep_dropoff_datetime"', '"PULocationID"', '"DOLocationID"', '"passenger_count"', '"trip_distance"', '"fare_amount"', '"total_amount"']) }} as trip_id,

        -- identifiers
        cast("VendorID" as integer)            as vendor_id,
        cast("PULocationID" as integer)        as pickup_location_id,
        cast("DOLocationID" as integer)        as dropoff_location_id,

        -- timestamps
        cast("tpep_pickup_datetime" as timestamp)  as pickup_datetime,
        cast("tpep_dropoff_datetime" as timestamp) as dropoff_datetime,

        -- trip info
        cast("passenger_count" as integer)     as passenger_count,
        cast("trip_distance" as double)        as trip_distance,
        cast("RatecodeID" as integer)          as rate_code_id,
        cast("store_and_fwd_flag" as varchar)  as store_and_fwd_flag,

        -- payment
        cast("payment_type" as integer)        as payment_type,
        cast("fare_amount" as double)          as fare_amount,
        cast("extra" as double)                as extra,
        cast("mta_tax" as double)              as mta_tax,
        cast("tip_amount" as double)           as tip_amount,
        cast("tolls_amount" as double)         as tolls_amount,
        cast("improvement_surcharge" as double) as improvement_surcharge,
        cast("total_amount" as double)         as total_amount,
        cast("congestion_surcharge" as double) as congestion_surcharge,
        cast("airport_fee" as double)          as airport_fee,

        -- computed
        datediff('minute', "tpep_pickup_datetime", "tpep_dropoff_datetime") as trip_duration_minutes

    from source

)

select * from renamed
