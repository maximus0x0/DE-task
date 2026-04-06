/*
    Custom singular test:
    Assert that no trip in fct_trips has total_amount < fare_amount.
    Tips and surcharges should make total >= fare.

    This query returns rows that VIOLATE the assertion.
    If any rows are returned, the test fails.
*/

select
    trip_id,
    fare_amount,
    total_amount
from {{ ref('fct_trips') }}
where total_amount < fare_amount
