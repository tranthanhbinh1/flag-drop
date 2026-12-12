select
    z."LocationID" as location_id,
    z."Borough" as borough,
    z."Zone" as zone,
    z.service_zone,
    case
        when z."LocationID" = 264 then 'unknown' else coalesce(c.crz_area, 'outside')
    end as crz_area
from {{ ref("taxi_zone_lookup") }} as z
left join {{ ref("congestion_relief_zone") }} as c on c.location_id = z."LocationID"
