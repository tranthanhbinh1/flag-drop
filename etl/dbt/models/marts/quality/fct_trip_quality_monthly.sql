{{ config(options=monthly_partition_options("ds_partition_date")) }}

-- Data quality per TLC file: one row per file month (ds_partition_date) x service,
-- counting every raw
-- row and each Silver flag. Unlike fct_trips_daily_zone this is about the files, not
-- about demand, so
-- it is keyed by the file month and includes out-of-period trips.
--
-- Rates: <flag>_trips / rows. Field flags (passenger_count, unrecorded fare,
-- distance) don't
-- make a trip invalid;
-- they are here so the site can show "missing" separately from "out of range" (see
-- the plan's caveats).
with
    rows as (
        select
            service,
            ds_partition_date,
            is_valid_trip,
            is_non_positive_duration,
            is_non_positive_fare,
            is_out_of_period,
            is_passenger_count_invalid,
            passenger_count is null as is_passenger_count_missing,
            is_fare_unrecorded,
            is_distance_invalid
        from {{ ref("stg_silver__yellow") }}
        where {{ partition_window("ds_partition_date") }}

        union all by name

        select
            service,
            ds_partition_date,
            is_valid_trip,
            is_non_positive_duration,
            is_non_positive_fare,
            is_out_of_period,
            is_passenger_count_invalid,
            passenger_count is null as is_passenger_count_missing,
            is_fare_unrecorded,
            is_distance_invalid
        from {{ ref("stg_silver__green") }}
        where {{ partition_window("ds_partition_date") }}

        union all by name

        select
            service,
            ds_partition_date,
            is_valid_trip,
            is_non_positive_duration,
            is_non_positive_fare,
            is_out_of_period,
            null::boolean as is_passenger_count_invalid,
            null::boolean as is_passenger_count_missing,
            false as is_fare_unrecorded,
            is_distance_invalid
        from {{ ref("stg_silver__fhvhv") }}
        where {{ partition_window("ds_partition_date") }}

        union all by name

        -- No fare column, so no fare flags. Pickup-only records (is_dropoff_unrecorded)
        -- are valid trips; count them in Silver if the site needs that rate.
        select
            service,
            ds_partition_date,
            is_valid_trip,
            is_non_positive_duration,
            null::boolean as is_non_positive_fare,
            is_out_of_period,
            null::boolean as is_passenger_count_invalid,
            null::boolean as is_passenger_count_missing,
            false as is_fare_unrecorded,
            null::boolean as is_distance_invalid
        from {{ ref("stg_silver__fhv") }}
        where {{ partition_window("ds_partition_date") }}
    )

select
    ds_partition_date,
    service,
    count(*) as rows,
    count(*) filter (where is_valid_trip) as valid_trips,
    count(*) filter (where not is_valid_trip) as flagged_trips,
    count(*) filter (where is_non_positive_duration) as non_positive_duration_trips,
    count(*) filter (where is_non_positive_fare) as non_positive_fare_trips,
    count(*) filter (where is_out_of_period) as out_of_period_trips,
    -- taxis only (null for fhvhv, which has no passenger_count)
    case
        when service in ('yellow', 'green')
        then count(*) filter (where is_passenger_count_invalid)
    end as passenger_count_invalid_trips,
    case
        when service in ('yellow', 'green')
        then count(*) filter (where is_passenger_count_missing)
    end as passenger_count_missing_trips,
    count(*) filter (where is_fare_unrecorded) as fare_unrecorded_trips,
    -- null for fhv, which records no distance
    case
        when service <> 'fhv' then count(*) filter (where is_distance_invalid)
    end as distance_invalid_trips
from rows
group by ds_partition_date, service
