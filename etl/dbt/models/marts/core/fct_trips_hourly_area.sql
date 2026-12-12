{{ config(options=monthly_partition_options("pickup_month")) }}

with
    trips as (
        select
            *,
            is_valid_trip and not coalesce(is_fare_unrecorded, false) as has_fare,
            is_valid_trip and not coalesce(is_distance_invalid, true) as has_distance
        from {{ ref("int_trips__unioned") }}
        where
            {{ partition_window("ds_partition_date") }}
            and is_valid_trip
            and not is_out_of_period
    )

select
    t.ds_partition_date as pickup_month,
    hour(t.pickup_ts)::tinyint as pickup_hour,
    case when isodow(t.pickup_ts) >= 6 then 'weekend' else 'weekday' end as day_type,
    coalesce(pu.crz_area, 'unknown') as pickup_area,
    coalesce(dz.crz_area, 'unknown') as dropoff_area,
    t.service,
    count(*) as trips,
    sum(t.trip_duration_min) as trip_duration_min,

    count(*) filter (where t.has_distance) as trips_with_distance,
    sum(t.trip_miles) filter (where t.has_distance) as trip_miles,
    sum(t.trip_duration_min) filter (
        where t.has_distance
    ) as trip_duration_min_with_distance,

    count(*) filter (where t.has_fare) as trips_with_fare,
    sum(t.fare_amount) filter (where t.has_fare) as fare_amount,
    sum(t.tip_amount) filter (where t.has_fare) as tip_amount,
    sum(t.tolls_amount) filter (where t.has_fare) as tolls_amount,
    sum(t.congestion_surcharge) filter (where t.has_fare) as congestion_surcharge,
    sum(t.cbd_congestion_fee) filter (where t.has_fare) as cbd_congestion_fee,
    count(*) filter (
        where t.has_fare and t.cbd_congestion_fee > 0
    ) as cbd_charged_trips,
    sum(t.driver_pay) filter (where t.has_fare) as driver_pay
from trips as t
left join {{ ref("stg_taxi_zones") }} as pu on pu.location_id = t.pickup_location_id
left join {{ ref("stg_taxi_zones") }} as dz on dz.location_id = t.dropoff_location_id
group by all
