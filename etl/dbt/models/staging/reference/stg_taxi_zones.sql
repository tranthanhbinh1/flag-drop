-- TLC taxi zones (LocationID 1-265). 264 "Unknown" and 265 "Outside of NYC" are real
-- ids that trips use. crz_area: where the zone sits relative to the Congestion Relief
-- Zone (toll from 2025-01-05); see the congestion_relief_zone seed.
select
    z."LocationID" as location_id,
    z."Borough" as borough,
    z."Zone" as zone,
    z.service_zone,
    coalesce(c.crz_area, 'outside') as crz_area
from {{ ref("taxi_zone_lookup") }} as z
left join {{ ref("congestion_relief_zone") }} as c on c.location_id = z."LocationID"
