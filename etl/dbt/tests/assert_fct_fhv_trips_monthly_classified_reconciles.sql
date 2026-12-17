-- Run after the classified file is refreshed, including seed-only rebuilds.
{{ config(meta={"dagster": {"ref": {"name": "fct_fhv_trips_monthly_classified"}}}) }}

with
    classified as (
        select pickup_month, pickup_location_id, sum(trips) as trips
        from {{ ref("fct_fhv_trips_monthly_classified") }}
        group by all
    ),
    daily as (
        select pickup_month, pickup_location_id, sum(trips) as trips
        from {{ ref("fct_trips_daily_zone") }}
        where service = 'fhv'
        group by all
    )
-- Flagged-only groups in the daily fact have zero valid trips and no base rows.
select *
from classified as c
full outer join
    daily as d
    on c.pickup_month = d.pickup_month
    and c.pickup_location_id is not distinct from d.pickup_location_id
where coalesce(c.trips, 0) <> coalesce(d.trips, 0)
