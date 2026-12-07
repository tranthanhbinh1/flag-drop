-- One row per trip, every service, on the columns the services share. Columns a
-- service doesn't have
-- are null (passenger_count for fhvhv, airport_fee for green, money and distance for
-- fhv, driver_pay for all but fhvhv). Still includes flagged
-- trips; marts count
-- `is_valid_trip` and use
-- field flags (is_passenger_count_invalid, is_fare_unrecorded, is_distance_invalid)
-- only for metrics built on that field.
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
    null::double as driver_pay,
    is_passenger_count_invalid,
    is_fare_unrecorded,
    is_distance_invalid,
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
    null::double as driver_pay,
    is_passenger_count_invalid,
    is_fare_unrecorded,
    is_distance_invalid,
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
    driver_pay,
    null::boolean as is_passenger_count_invalid,
    false as is_fare_unrecorded,
    is_distance_invalid,
    is_out_of_period,
    is_valid_trip,
    ds_partition_date
from {{ ref("stg_silver__fhvhv") }}

union all by name

-- No money or distance: is_fare_unrecorded and is_distance_invalid are true for every
-- fhv trip, so marts count them in `trips` and never in fare or distance metrics
-- (trips_with_fare = trips_with_distance = 0).
select
    service,
    pickup_ts,
    dropoff_ts,
    pickup_location_id,
    dropoff_location_id,
    null::integer as passenger_count,
    null::double as trip_miles,
    trip_duration_min,
    null::double as fare_amount,
    null::double as tip_amount,
    null::double as tolls_amount,
    null::double as congestion_surcharge,
    null::double as airport_fee,
    null::double as cbd_congestion_fee,
    null::double as driver_pay,
    null::boolean as is_passenger_count_invalid,
    true as is_fare_unrecorded,
    true as is_distance_invalid,
    is_out_of_period,
    is_valid_trip,
    ds_partition_date
from {{ ref("stg_silver__fhv") }}
