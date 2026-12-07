{{ config(options=monthly_partition_options("pickup_month")) }}

-- Valid trips per pickup day x pickup zone x service. The workhorse aggregate: site
-- marts roll it up
-- to month/borough/service. Only sums and counts, so any roll-up stays exact.
--
-- Partitioned by pickup_month (one Parquet file per month). Each run reads only its
-- Silver months and
-- keeps trips picked up in that month, so a month's file is complete and rerunning it
-- is exact.
-- Out-of-period trips (pickup outside their file's month) are never valid; they are
-- counted in
-- fct_trip_quality_monthly instead, so they can't land in another month's partition.
--
-- Three denominators, one per kind of metric:
-- trips                       volume and minutes (every valid trip)
-- trips_with_distance         miles and minutes per mile: valid trips whose distance
-- is usable (not is_distance_invalid: zero, or faster than 80 mph over the trip)
-- trips_with_fare             money: fare, tips, tolls, fees and the
-- tipped/CBD-charged counts. Excludes
-- trips whose fare wasn't recorded (is_fare_unrecorded): yellow Flex Fare placeholders
-- (~2M in 2025) and every green vendor 6 trip (~10% of green in 2026)
-- trips_with_passenger_count  passengers (yellow and green; null for fhvhv)
-- e.g. average fare = fare_amount / trips_with_fare, CBD-charged share =
-- cbd_charged_trips / trips_with_fare.
--
-- pickup_location_id is null for 2009-2010 yellow (coordinates, not zones) until the
-- v2 spatial join.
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
    ds_partition_date as pickup_month,  -- equal for every row kept above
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

    -- null for fhvhv (no passenger_count)
    case
        when service in ('yellow', 'green')
        then count(*) filter (where has_passenger_count)
    end as trips_with_passenger_count,
    sum(passenger_count) filter (where has_passenger_count) as passengers
from trips
group by pickup_month, pickup_date, pickup_location_id, service
