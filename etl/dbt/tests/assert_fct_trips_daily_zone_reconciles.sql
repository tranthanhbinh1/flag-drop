-- Every Silver trip lands in the fact exactly once, as a valid or a flagged trip.
with silver as (
    select service, count(*) filter (where is_valid_trip) as valid, count(*) filter (where not is_valid_trip) as flagged
    from {{ ref('int_trips__unioned') }}
    group by all
),
fact as (
    select service, sum(trips) as valid, sum(flagged_trips) as flagged
    from {{ ref('fct_trips_daily_zone') }}
    group by all
)
select *
from silver
full join fact using (service)
where silver.valid is distinct from fact.valid or silver.flagged is distinct from fact.flagged
