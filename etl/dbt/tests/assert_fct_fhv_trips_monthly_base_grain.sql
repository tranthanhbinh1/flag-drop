select pickup_month, pickup_location_id, dispatching_base_num, count(*) as n
from {{ ref("fct_fhv_trips_monthly_base") }}
group by all
having count(*) > 1
