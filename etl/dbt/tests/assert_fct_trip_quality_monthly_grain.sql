select ds_partition_date, service, count(*) as n
from {{ ref("fct_trip_quality_monthly") }}
group by all
having count(*) > 1
