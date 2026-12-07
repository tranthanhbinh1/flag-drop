-- One row per trip, every service, on the columns the services share. Columns a
-- service doesn't have
-- are null (passenger_count for fhvhv, airport_fee for green). Still includes flagged
-- trips; marts count
-- `is_valid_trip` and use
-- field flags (is_passenger_count_invalid, is_fare_unrecorded) only for metrics built
-- on that field.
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
    is_passenger_count_invalid,
    is_fare_unrecorded,
    is_out_of_period,
    is_valid_trip,
    ds_partition_date
from {{ ref("stg_silver__yellow") }}

union all by name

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
    null::double as airport_fee,
    cbd_congestion_fee,
    is_passenger_count_invalid,
    is_fare_unrecorded,
    is_out_of_period,
    is_valid_trip,
    ds_partition_date
from {{ ref("stg_silver__green") }}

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
    null::boolean as is_passenger_count_invalid,
    false as is_fare_unrecorded,
    is_out_of_period,
    is_valid_trip,
    ds_partition_date
from {{ ref("stg_silver__fhvhv") }}
