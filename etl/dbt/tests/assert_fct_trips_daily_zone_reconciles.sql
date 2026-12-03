-- For every file month built in Gold, each Silver row is accounted for exactly once:
-- quality mart rows = Silver rows; fact trips = Silver valid trips;
-- fact flagged + out-of-period = Silver flagged (out-of-period trips live only in the
-- quality mart).
-- (service, month) pairs not built yet are skipped, so a partial (per-month) build
-- still passes.
-- Match on both: Silver can hold a month for one service that Gold has only built for
-- the other.
-- Reads three models, so dagster-dbt needs `dagster.ref` to load it as an asset check
-- (on the fact) instead of only running it inside `dbt build`.
{{ config(meta={"dagster": {"ref": {"name": "fct_trips_daily_zone"}}}) }}

with
    silver as (
        select
            service,
            ds_partition_date,
            count(*) as n_rows,
            count(*) filter (where is_valid_trip) as valid,
            count(*) filter (
                where not is_valid_trip and not is_out_of_period
            ) as flagged_in_period
        from {{ ref("int_trips__unioned") }}
        where
            (service, ds_partition_date) in (
                select (service, ds_partition_date)
                from {{ ref("fct_trip_quality_monthly") }}
            )
        group by all
    ),
    quality as (
        select service, ds_partition_date, rows as n_rows, valid_trips as valid
        from {{ ref("fct_trip_quality_monthly") }}
    ),
    fact as (
        select
            service,
            pickup_month as ds_partition_date,
            sum(trips) as valid,
            sum(flagged_trips) as flagged_in_period
        from {{ ref("fct_trips_daily_zone") }}
        group by all
    )
select *
from silver
full join quality using (service, ds_partition_date)
full join fact using (service, ds_partition_date)
where
    silver.n_rows is distinct from quality.n_rows
    or silver.valid is distinct from quality.valid
    or silver.valid is distinct from coalesce(fact.valid, 0)
    or silver.flagged_in_period is distinct from coalesce(fact.flagged_in_period, 0)
