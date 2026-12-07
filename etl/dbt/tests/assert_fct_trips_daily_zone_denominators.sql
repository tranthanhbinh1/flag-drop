-- Sub-denominators never exceed trips, fhvhv always has a recorded fare and fhv never
-- has a fare or a distance.
select *
from {{ ref("fct_trips_daily_zone") }}
where
    trips_with_fare > trips
    or trips_with_passenger_count > trips
    or trips_with_distance > trips
    or (service = 'fhv' and trips_with_distance <> 0)
    or (service = 'fhvhv' and trips_with_fare <> trips)
    or (service = 'fhv' and trips_with_fare <> 0)
