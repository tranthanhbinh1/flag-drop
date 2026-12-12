select
    'fhv' as service,
    dispatching_base_num,
    affiliated_base_num,
    pickup_ts,
    dropoff_ts,
    pickup_location_id,
    dropoff_location_id,
    sr_flag,
    trip_duration_min,
    is_non_positive_duration,
    is_out_of_period,
    is_dropoff_unrecorded,
    is_valid_trip,
    ds_partition_date,
    source_file,
    schema_version,
    ingested_at
from {{ source("silver", "fhv") }}
