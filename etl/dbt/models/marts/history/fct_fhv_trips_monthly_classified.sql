-- From February 2019 the apps report in fhvhv. Never reuse the historical mapping
-- after the split.
select
    f.pickup_month,
    f.pickup_location_id,
    f.dispatching_base_num,
    case
        when f.pickup_month >= date '2019-02-01'
        then 'other'
        else coalesce(b.class, 'unknown')
    end as class,
    b.company,
    f.trips
from {{ ref("fct_fhv_trips_monthly_base") }} as f
left join
    {{ ref("fhv_bases") }} as b
    on f.dispatching_base_num = b.dispatching_base_num
    and f.pickup_month < date '2019-02-01'
