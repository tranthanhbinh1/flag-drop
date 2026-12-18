{{ config(options=monthly_partition_options("ds_partition_date")) }}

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
            is_distance_invalid,
            is_dropoff_unrecorded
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
            is_distance_invalid,
            null::boolean as is_dropoff_unrecorded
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
            is_distance_invalid,
            null::boolean as is_dropoff_unrecorded
        from {{ ref("stg_silver__fhvhv") }}
        where {{ partition_window("ds_partition_date") }}

        union all by name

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
            null::boolean as is_distance_invalid,
            is_dropoff_unrecorded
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
    case
        when service in ('yellow', 'green')
        then count(*) filter (where is_passenger_count_invalid)
    end as passenger_count_invalid_trips,
    case
        when service in ('yellow', 'green')
        then count(*) filter (where is_passenger_count_missing)
    end as passenger_count_missing_trips,
    count(*) filter (where is_fare_unrecorded) as fare_unrecorded_trips,
    case
        when service <> 'fhv' then count(*) filter (where is_distance_invalid)
    end as distance_invalid_trips,
    case
        when service in ('yellow', 'fhv')
        then count(*) filter (where is_dropoff_unrecorded)
    end as dropoff_unrecorded_trips
from rows
group by ds_partition_date, service
