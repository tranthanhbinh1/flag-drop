-- Valid trips per pickup day x pickup zone x service. The workhorse aggregate: site marts roll it up
-- to month/borough/service. Only sums and counts, so any roll-up stays exact.
--
-- Three denominators, one per kind of metric:
--   trips                       volume, miles, minutes (every valid trip)
--   trips_with_fare             money: fare, tips, tolls, fees and the tipped/CBD-charged counts. Excludes
--                               yellow Flex Fare trips whose fare wasn't recorded (~2M in 2025, is_fare_unrecorded)
--   trips_with_passenger_count  passengers (yellow only; Flex Fare trips never record it)
-- e.g. average fare = fare_amount / trips_with_fare, CBD-charged share = cbd_charged_trips / trips_with_fare.
--
-- Flagged trips are counted separately (`flagged_trips`) and contribute nothing else.
-- pickup_location_id is null for 2009-2010 yellow (coordinates, not zones) until the v2 spatial join.
with trips as (
    select
        *,
        is_valid_trip and not coalesce(is_fare_unrecorded, false) as has_fare,
        is_valid_trip and not coalesce(is_passenger_count_invalid, true) as has_passenger_count
    from {{ ref('int_trips__unioned') }}
)

select
    cast(pickup_ts as date) as pickup_date,
    pickup_location_id,
    service,
    count(*) filter (where is_valid_trip) as trips,
    count(*) filter (where not is_valid_trip) as flagged_trips,
    sum(trip_miles) filter (where is_valid_trip) as trip_miles,
    sum(trip_duration_min) filter (where is_valid_trip) as trip_duration_min,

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
    case when service = 'yellow' then count(*) filter (where has_passenger_count) end as trips_with_passenger_count,
    sum(passenger_count) filter (where has_passenger_count) as passengers
from trips
group by pickup_date, pickup_location_id, service
