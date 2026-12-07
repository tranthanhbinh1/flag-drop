"""FHV (for-hire bases: app companies until 2019-01, then black cars and car services) raw -> Silver.

What the raw files look like (schema of every file 2015-01..2026-08, values of every file, 2026-12-07):
- one layout: seven columns, no money, distance or passenger count. Dtype drift only (location IDs Double or
  Int64, always whole numbers; SR_Flag Null/Double/Int64), absorbed by the strict cast.
- Until 2017-05 bases reported pickups only: every dropoff is the sentinel 1989-01-01 00:00:00 and ~98% of
  dropoff zones are null. The sentinel becomes null and the trip gets `is_dropoff_unrecorded`, a field flag:
  it is a real trip whose duration is unknown, so it is exempt from `is_non_positive_duration`.
- Pickup zone is null for 15-33% of trips until 2019-01, ~0% 2019-02..2020-09, then 75-90% from 2020-10.
  Trips count either way; zone-level charts need an "unknown zone" share.
- Until 2019-01 some zone IDs are 0 (192k pickups, 3.55M dropoffs) or -1 (4 pickups): not zones (TLC zones are
  1-265), so they become null like any other unknown zone.
- The app companies (Uber, Lyft, Via, Juno) report here until 2019-01 (23.2M trips that month), then move to
  fhvhv (fhv drops to 1.7M in 2019-02). Which base belongs to which company isn't in the data.
- `SR_Flag` is null or 1-19 (a trip's place in an app shared-ride chain), set only 2017-05..2019-01.
- `dispatching_base_num` has trailing spaces in ~0.4% of 2018 rows; `Affiliated_base_number` also holds
  values that aren't base numbers ('T731679C', 'BX-057'). Both are stripped, nothing else.
"""

from datetime import UTC, datetime

import polars as pl

from .schemas import PARTITION_COLUMN, SILVER_FHV, month_start

RENAME = {
    "Affiliated_base_number": "affiliated_base_num",
    "pickup_datetime": "pickup_ts",
    "dropOff_datetime": "dropoff_ts",
    "PUlocationID": "pickup_location_id",
    "DOlocationID": "dropoff_location_id",
    "SR_Flag": "sr_flag",
}

# What pickup-only records (2015-01..2017-05) put in dropOff_datetime.
DROPOFF_SENTINEL = datetime(1989, 1, 1)

# Zone IDs below 1 (0, -1) mean "unknown zone".
ZONE_COLUMNS = ("pickup_location_id", "dropoff_location_id")


def standardize(raw: pl.DataFrame, source_month: str, source_file: str) -> pl.DataFrame:
    version = SILVER_FHV.schema_version_for(source_month)

    df = raw.rename(RENAME, strict=False)

    schema = SILVER_FHV.schema
    df = df.with_columns(pl.lit(None, dtype=schema[c]).alias(c) for c in schema if c not in df.columns)

    df = df.cast({c: t for c, t in schema.items() if c in df.columns}, strict=True)

    df = (
        df.with_columns(
            pl.col("dispatching_base_num", "affiliated_base_num").str.strip_chars(),
            *(pl.when(pl.col(c) >= 1).then(pl.col(c)).alias(c) for c in ZONE_COLUMNS),
            # A pattern, not a missing value: null inputs mean "no match".
            (pl.col("dropoff_ts") == DROPOFF_SENTINEL).fill_null(False).alias("is_dropoff_unrecorded"),
        )
        .with_columns(
            pl.when(~pl.col("is_dropoff_unrecorded")).then(pl.col("dropoff_ts")).alias("dropoff_ts"),
        )
        .with_columns(
            ((pl.col("dropoff_ts") - pl.col("pickup_ts")).dt.total_microseconds() / 60e6).alias("trip_duration_min"),
        )
        .with_columns(
            # A duration we know wasn't recorded can't be non-positive; any other missing dropoff still counts.
            ((pl.col("trip_duration_min") <= 0).fill_null(True) & ~pl.col("is_dropoff_unrecorded")).alias(
                "is_non_positive_duration"
            ),
            (pl.col("pickup_ts").dt.strftime("%Y-%m") != source_month).fill_null(True).alias("is_out_of_period"),
        )
        .with_columns(
            (~pl.any_horizontal(SILVER_FHV.trip_flags)).alias("is_valid_trip"),
        )
    )

    df = df.with_columns(
        pl.lit(month_start(source_month)).alias(PARTITION_COLUMN),
        pl.lit(source_file).alias("source_file"),
        pl.lit(version).alias("schema_version"),
        pl.lit(datetime.now(UTC), dtype=pl.Datetime("us", "UTC")).alias("ingested_at"),
    )

    return df.select(schema.names())
