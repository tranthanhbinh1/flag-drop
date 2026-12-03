-- Sub-denominators never exceed trips, and fhvhv always has a recorded fare.
select *
from {{ ref("fct_trips_daily_zone") }}
where
    trips_with_fare > trips
    or trips_with_passenger_count > trips
    or (service = 'fhvhv' and trips_with_fare <> trips)
