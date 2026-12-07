"""Green (street-hail livery, outside the Manhattan core) raw -> Silver. One rename map for every layout.

What the raw files look like (schema of every file 2014-01..2026-09, values of every file, 2026-12-04):
- one layout since 2014-01 apart from added columns (2025-01 `cbd_congestion_fee`, 2026-06 `request_source`)
  and dtype drift, which the strict cast absorbs: RatecodeID/payment_type/trip_type/passenger_count are Double
  2018-07..2023-01 (always whole numbers), and all-null months type `ehail_fee`, `congestion_surcharge` and
  `improvement_surcharge` as Null. TLC's republished files use `VendorID` throughout (no `vendorID` drift),
  and zone IDs even in 2014, so green has no coordinate era.
- From 2018-07, trips without meter details: `passenger_count`, `RatecodeID`, `payment_type`, `trip_type`,
  `store_and_fwd_flag` and `congestion_surcharge` all null, but times, zones and money present. Mostly vendor
  2; up to ~45% of trips in 2020-21, ~10-20% in 2026. Real trips: only `is_passenger_count_invalid` is set.

Vendor 6 never records a metered fare (`is_fare_unrecorded`). Every vendor 6 trip (from 2025-02, ~1-12% of
green trips/month; ~200 in 2020) has null payment_type, passenger_count and trip_type, and `fare_amount` is a
flat small amount (98% of 65.8k trips since 2025 are $3.00, $2.90, $0.00, $1.50, ...), while `total_amount`
looks like the real fare (~$4.80/mile). So the trips are real, `fare_amount` is not a fare: they are valid
trips kept out of money metrics, like yellow's Flex Fare placeholders. Whether such a trip was billable is
judged on `total_amount` instead (~1.5% are <= 0, i.e. refunds/voids).
"""

from datetime import UTC, datetime

import polars as pl

from .schemas import PARTITION_COLUMN, SILVER_GREEN, distance_invalid, month_start

RENAME = {
    "VendorID": "vendor_id",
    "lpep_pickup_datetime": "pickup_ts",
    "lpep_dropoff_datetime": "dropoff_ts",
    "RatecodeID": "rate_code_id",
    "store_and_fwd_flag": "store_and_fwd",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
}

YES_NO = {"Y": True, "N": False}

# TLC vendor 6 (Myle Technologies): its fare_amount is not the metered fare (see module docstring).
VENDOR_FARE_UNRECORDED = 6


def standardize(raw: pl.DataFrame, source_month: str, source_file: str) -> pl.DataFrame:
    version = SILVER_GREEN.schema_version_for(source_month)

    df = raw.rename(RENAME, strict=False)
    # cast first: a month with no flag at all would store it as a Null column, not String.
    df = df.with_columns(
        pl.col("store_and_fwd").cast(pl.String).replace_strict(YES_NO, default=None, return_dtype=pl.Boolean)
    )

    schema = SILVER_GREEN.schema
    df = df.with_columns(pl.lit(None, dtype=schema[c]).alias(c) for c in schema if c not in df.columns)

    df = df.cast({c: t for c, t in schema.items() if c in df.columns}, strict=True)

    df = (
        df.with_columns(
            ((pl.col("dropoff_ts") - pl.col("pickup_ts")).dt.total_microseconds() / 60e6).alias("trip_duration_min"),
            # A pattern, not a missing value: null inputs mean "no match".
            ((pl.col("vendor_id") == VENDOR_FARE_UNRECORDED) & pl.col("payment_type").is_null())
            .fill_null(False)
            .alias("is_fare_unrecorded"),
        )
        .with_columns(
            (pl.col("trip_duration_min") <= 0).fill_null(True).alias("is_non_positive_duration"),
            (pl.col("pickup_ts").dt.strftime("%Y-%m") != source_month).fill_null(True).alias("is_out_of_period"),
            (~pl.col("passenger_count").is_between(1, 6)).fill_null(True).alias("is_passenger_count_invalid"),
            distance_invalid("trip_distance"),
            # Without a recorded fare, the total says whether the trip was billed.
            pl.when(pl.col("is_fare_unrecorded"))
            .then(pl.col("total_amount") <= 0)
            .otherwise(pl.col("fare_amount") <= 0)
            .fill_null(True)
            .alias("is_non_positive_fare"),
        )
        .with_columns(
            (~pl.any_horizontal(SILVER_GREEN.trip_flags)).alias("is_valid_trip"),
        )
    )

    df = df.with_columns(
        pl.lit(month_start(source_month)).alias(PARTITION_COLUMN),
        pl.lit(source_file).alias("source_file"),
        pl.lit(version).alias("schema_version"),
        pl.lit(datetime.now(UTC), dtype=pl.Datetime("us", "UTC")).alias("ingested_at"),
    )

    return df.select(schema.names())
