{{ config(options=monthly_partition_options("pickup_month")) }}

with
    trips as (
        select
            *,
            is_valid_trip and not coalesce(is_fare_unrecorded, false) as has_fare,
            is_valid_trip and not coalesce(is_distance_invalid, true) as has_distance,
            is_valid_trip
            and not coalesce(is_passenger_count_invalid, true) as has_passenger_count
        from {{ ref("int_trips__unioned") }}
        where {{ partition_window("ds_partition_date") }} and not is_out_of_period
    )

select
    ds_partition_date as pickup_month,
    cast(pickup_ts as date) as pickup_date,
    pickup_location_id,
    service,
    count(*) filter (where is_valid_trip) as trips,
    count(*) filter (where not is_valid_trip) as flagged_trips,
    sum(trip_duration_min) filter (where is_valid_trip) as trip_duration_min,

    count(*) filter (where has_distance) as trips_with_distance,
    sum(trip_miles) filter (where has_distance) as trip_miles,
    sum(trip_duration_min) filter (
        where has_distance
    ) as trip_duration_min_with_distance,

    count(*) filter (where has_fare) as trips_with_fare,
    sum(fare_amount) filter (where has_fare) as fare_amount,
    sum(tip_amount) filter (where has_fare) as tip_amount,
    count(*) filter (where has_fare and tip_amount > 0) as tipped_trips,
    sum(tolls_amount) filter (where has_fare) as tolls_amount,
    sum(congestion_surcharge) filter (where has_fare) as congestion_surcharge,
    sum(airport_fee) filter (where has_fare) as airport_fee,
    sum(cbd_congestion_fee) filter (where has_fare) as cbd_congestion_fee,
    count(*) filter (where has_fare and cbd_congestion_fee > 0) as cbd_charged_trips,

    case
        when service in ('yellow', 'green')
        then count(*) filter (where has_passenger_count)
    end as trips_with_passenger_count,
    sum(passenger_count) filter (where has_passenger_count) as passengers
from trips
group by pickup_month, pickup_date, pickup_location_id, service
