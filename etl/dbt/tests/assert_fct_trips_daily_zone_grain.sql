-- One row per pickup_date x pickup_location_id x service (null zones count as one
-- zone).
select pickup_date, pickup_location_id, service, count(*) as n
from {{ ref("fct_trips_daily_zone") }}
group by all
having count(*) > 1
