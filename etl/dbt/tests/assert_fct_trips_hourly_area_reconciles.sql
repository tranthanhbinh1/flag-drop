-- Same valid trips, fare trips, distance trips and CBD fees per service and month as
-- fct_trips_daily_zone: the two marts slice one set of trips differently. Months built
-- in only one of them are skipped, so a partial build still passes.
{{ config(meta={"dagster": {"ref": {"name": "fct_trips_hourly_area"}}}) }}

with
    hourly as (
        select
            service,
            pickup_month,
            sum(trips) as trips,
            sum(trips_with_fare) as trips_with_fare,
            sum(trips_with_distance) as trips_with_distance,
            sum(cbd_charged_trips) as cbd_charged_trips
        from {{ ref("fct_trips_hourly_area") }}
        group by all
    ),
    daily as (
        select
            service,
            pickup_month,
            sum(trips) as trips,
            sum(trips_with_fare) as trips_with_fare,
            sum(trips_with_distance) as trips_with_distance,
            sum(cbd_charged_trips) as cbd_charged_trips
        from {{ ref("fct_trips_daily_zone") }}
        group by all
    )
select *
from hourly
join daily using (service, pickup_month)
where
    hourly.trips <> daily.trips
    or hourly.trips_with_fare <> daily.trips_with_fare
    or hourly.trips_with_distance <> daily.trips_with_distance
    or hourly.cbd_charged_trips <> daily.cbd_charged_trips
