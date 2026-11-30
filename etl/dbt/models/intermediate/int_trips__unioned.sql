-- One row per trip, every service, on the columns the services share. Columns a service doesn't have
-- are null (passenger_count for fhvhv). Still includes flagged trips; marts decide what to count.
select
    service,
    pickup_ts,
    dropoff_ts,
    pickup_location_id,
    dropoff_location_id,
    passenger_count,
    trip_miles,
    trip_duration_min,
    fare_amount,
    tip_amount,
    tolls_amount,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    is_valid_trip,
    source_month
from {{ ref('stg_silver__yellow') }}

union all by name

select
    service,
    pickup_ts,
    dropoff_ts,
    pickup_location_id,
    dropoff_location_id,
    null::integer as passenger_count,
    trip_miles,
    trip_duration_min,
    fare_amount,
    tip_amount,
    tolls_amount,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    is_valid_trip,
    source_month
from {{ ref('stg_silver__fhvhv') }}
