-- One row per pickup_month x pickup_hour x day_type x pickup_area x dropoff_area x
-- service.
select
    pickup_month,
    pickup_hour,
    day_type,
    pickup_area,
    dropoff_area,
    service,
    count(*) as n
from {{ ref("fct_trips_hourly_area") }}
group by all
having count(*) > 1
