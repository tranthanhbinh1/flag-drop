-- Full refresh across all file months. Seed changes only rewrite
-- fct_fhv_trips_monthly_classified.
select
    ds_partition_date as pickup_month,
    pickup_location_id,
    upper(trim(dispatching_base_num)) as dispatching_base_num,
    count(*) as trips
from {{ ref("stg_silver__fhv") }}
where is_valid_trip and not is_out_of_period
group by all
