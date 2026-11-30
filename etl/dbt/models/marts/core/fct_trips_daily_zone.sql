-- Valid trips per pickup day x pickup zone x service. The workhorse aggregate: site marts roll it up
-- to month/borough/service. Only sums and counts, so any roll-up stays exact (averages = sum / trips).
--
-- Flagged trips are counted separately (`flagged_trips`) and contribute nothing else, so data-quality
-- charts can show them without them leaking into fares or durations.
-- pickup_location_id is null for 2009-2010 yellow (coordinates, not zones) until the v2 spatial join.
select
    cast(pickup_ts as date) as pickup_date,
    pickup_location_id,
    service,
    count(*) filter (where is_valid_trip) as trips,
    count(*) filter (where not is_valid_trip) as flagged_trips,
    -- Yellow only. Flex Fare trips (~28% of 2025 yellow) have no passenger_count: they count as trips but
    -- not here, so passengers per trip = passengers / trips_with_passenger_count, never / trips.
    count(*) filter (where is_valid_trip and not is_passenger_count_invalid) as trips_with_passenger_count,
    sum(passenger_count) filter (where is_valid_trip and not is_passenger_count_invalid) as passengers,
    sum(trip_miles) filter (where is_valid_trip) as trip_miles,
    sum(trip_duration_min) filter (where is_valid_trip) as trip_duration_min,
    sum(fare_amount) filter (where is_valid_trip) as fare_amount,
    sum(tip_amount) filter (where is_valid_trip) as tip_amount,
    count(*) filter (where is_valid_trip and tip_amount > 0) as tipped_trips,
    sum(tolls_amount) filter (where is_valid_trip) as tolls_amount,
    sum(congestion_surcharge) filter (where is_valid_trip) as congestion_surcharge,
    sum(airport_fee) filter (where is_valid_trip) as airport_fee,
    sum(cbd_congestion_fee) filter (where is_valid_trip) as cbd_congestion_fee,
    count(*) filter (where is_valid_trip and cbd_congestion_fee > 0) as cbd_charged_trips
from {{ ref('int_trips__unioned') }}
group by all
