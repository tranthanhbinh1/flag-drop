"""Silver table contracts: target schema, schema versions, and validation for each Silver Delta table.

Standardize functions (`silver/<dataset>.py`, raw DataFrame -> Silver DataFrame) must return a frame
that passes `validate_silver`. This module says *what* Silver looks like; standardize decides *how*.

Conventions (carried over from the lakehouse `YellowTripsPanderaSchema`):
- snake_case names; `_ts` for timestamps, `_location_id` for taxi zones, `_min`/`_sec` unit suffixes.
- Timestamps are naive `Datetime("us")` in NYC local time, as TLC publishes them (`ingested_at` is UTC).
- Money is Float64 (lakehouse used 32-bit float, which loses cents when summing billions of rows).
- Codes and counts are Int32. TLC's "Y"/"N" columns become Boolean.
- Columns that did not exist yet in a schema version are null, never 0 (e.g. `cbd_congestion_fee` before 2025).
- Derived business columns (has_tip, tip_ratio, year/month) moved to Gold; Silver keeps only what the
  quality flags need (`trip_duration_min`).

Quality flags follow "flag, don't filter": every raw row is kept. There are two kinds:
- trip flags say the record is not a real, billable trip (non-positive duration or fare, pickup outside
  the file's month). `is_valid_trip` is True only when no trip flag is set; marts count these trips.
- field flags say one field is unusable (yellow/green `is_passenger_count_invalid`, `is_distance_invalid`).
  They don't affect `is_valid_trip`; only metrics built on that field (e.g. passengers per trip, miles,
  minutes per mile) exclude them.
  Why: yellow Flex Fare trips (`payment_type = 0`, upfront app pricing) never record passenger_count,
  and they grew from ~5% of trips in 2024-01 to ~28% in 2025-06. Excluding them made 2025 volumes look
  falsely low. Decided 2026-11-30.

Missing data counts as invalid: a flag whose input is null is set to True (`fill_null(True)`), so a
trip with no fare or no timestamps is never `is_valid_trip`, and a trip with no passenger_count is
flagged but still valid. Flags are therefore never null, and a high flag rate can mean "TLC stopped
reporting this field", not "drivers misbehaved". Gold can tell the two apart with `<column> is null`.
(Pattern flags such as yellow `is_fare_unrecorded` are the exception: they match a specific combination
of values, so a null input is simply "no match", i.e. False.)
"""

from dataclasses import dataclass
from datetime import date

import polars as pl

# Technical partition column, named the same on every partitioned lakehouse table (Silver and the Gold
# quality mart): the first day of the raw file's month. Business-facing facts partition by a business
# date instead (e.g. Gold `pickup_month`). Decided 2026-11-30.
PARTITION_COLUMN = "ds_partition_date"


def month_start(month: str) -> date:
    """'YYYY-MM' (how code and Dagster name a month) -> the `ds_partition_date` value stored in Silver."""
    return date(int(month[:4]), int(month[5:7]), 1)


LINEAGE = pl.Schema(
    {
        # First day of the raw file's month (not of the pickup); Delta partition column. A Date, not
        # 'YYYY-MM' text, because Dagster's Delta IO manager selects a month by its start date.
        PARTITION_COLUMN: pl.Date,
        "source_file": pl.String,  # raw filename, e.g. 'yellow_tripdata_2024-01.parquet'
        "schema_version": pl.String,  # first month of the raw layout this row came from, see schema_versions
        "ingested_at": pl.Datetime("us", "UTC"),  # when the Silver partition was written
    }
)


@dataclass(frozen=True)
class SilverTable:
    name: str
    schema: pl.Schema
    # Raw layout changes, as the first month of each layout ('YYYY-MM'), oldest first. A change is any
    # rename/add/remove of a column that conform has to branch on (pure dtype drift is just a cast).
    schema_versions: tuple[str, ...]
    # Row-level quality flags, excluding the `is_valid_trip` roll-up.
    flags: tuple[str, ...]
    # Columns that may never be null (lineage and flags are always added to this list).
    required: tuple[str, ...]
    # The subset of `flags` that only mark one field unusable and so don't affect `is_valid_trip`.
    field_flags: tuple[str, ...] = ()

    @property
    def trip_flags(self) -> tuple[str, ...]:
        """Flags that make a record not a real trip; `is_valid_trip` is "none of these set"."""
        return tuple(f for f in self.flags if f not in self.field_flags)

    @property
    def not_null(self) -> tuple[str, ...]:
        return (*self.required, *LINEAGE.names(), *self.flags, "is_valid_trip")

    def schema_version_for(self, source_month: str) -> str:
        """The raw layout in effect for a month: the latest schema version starting on or before it."""
        started = [v for v in self.schema_versions if v <= source_month]
        if not started:
            raise ValueError(f"{self.name}: no schema version covers {source_month}")
        return started[-1]


# Faster than this over the whole trip, the distance (or the duration) is a recording error: a 9-minute Midtown
# trip recorded as 276,423 miles. ~1,000 yellow trips a month (0.03%) carried 40-50% of yellow's miles, and 0.3%
# of green trips over 80% of green's; fhvhv had <= 26 a month (2024-04, 2025-01, 2026-12-07).
MAX_MPH = 80


def distance_invalid(distance: str) -> pl.Expr:
    """`is_distance_invalid`: a field flag for distance and speed metrics.

    Set when the distance is missing, zero or negative (2.4% of yellow trips 2023-2026 record 0 miles), or
    implies more than MAX_MPH over the trip. A non-positive duration is already a trip flag, so the speed test
    only runs on positive durations.
    """
    miles, minutes = pl.col(distance), pl.col("trip_duration_min")
    too_fast = (minutes > 0) & (miles > MAX_MPH * minutes / 60)
    return ((miles <= 0) | too_fast).fill_null(True).alias("is_distance_invalid")


def _flags(*names: str) -> dict[str, pl.DataType]:
    return {name: pl.Boolean() for name in (*names, "is_valid_trip")}


# --- yellow ---------------------------------------------------------------------------------------
#
# Schema versions (verified against every raw file on 2026-11-24):
#   2009-01  vendor_name, Trip_Pickup_DateTime, Start_Lon/Lat, End_Lon/Lat, Fare_Amt, surcharge, ...
#   2010-01  vendor_id, pickup_datetime (String!), pickup/dropoff_longitude/latitude, rate_code, ...
#   2011-01  VendorID, tpep_*_datetime, PULocationID/DOLocationID (zones replace coordinates), extra, ...
#   2023-02  airport_fee renamed Airport_fee (and IDs become Int32 -- a cast, not a new version)
#   2025-01  + cbd_congestion_fee (Congestion Relief Zone toll, from 2025-01-05)
#   2026-06  + request_source
YELLOW_FLAGS = (
    "is_non_positive_duration",
    "is_non_positive_fare",
    "is_out_of_period",
    "is_passenger_count_invalid",
    "is_fare_unrecorded",
    "is_distance_invalid",
)

SILVER_YELLOW = SilverTable(
    name="silver_yellow",
    schema_versions=("2009-01", "2010-01", "2011-01", "2023-02", "2025-01", "2026-06"),
    flags=YELLOW_FLAGS,
    # Flex Fare trips (payment_type 0) never record passenger_count, and in 2025 vendor 2 wrote ~2M of them
    # with placeholder money fields (see yellow.py). Real trips either way: counted, kept out of those metrics.
    field_flags=("is_passenger_count_invalid", "is_fare_unrecorded", "is_distance_invalid"),
    required=("pickup_ts", "dropoff_ts", "trip_duration_min"),
    schema=pl.Schema(
        {
            "vendor_id": pl.Int32,  # TLC ids; 2009-2010 CMT/VTS -> 1/2, DDS -> 101 (Flag Drop-only)
            "pickup_ts": pl.Datetime("us"),
            "dropoff_ts": pl.Datetime("us"),
            "passenger_count": pl.Int32,
            "trip_distance": pl.Float64,  # miles
            "rate_code_id": pl.Int32,
            "store_and_fwd": pl.Boolean,  # raw store_and_fwd_flag 'Y'/'N'
            "payment_type": pl.Int32,  # 2009-2010 text codes (CASH/CRD/...) map to TLC ids
            # Zones (2011+) and coordinates (2009-2010): each version fills one pair, the other is null.
            "pickup_location_id": pl.Int32,
            "dropoff_location_id": pl.Int32,
            "pickup_longitude": pl.Float64,
            "pickup_latitude": pl.Float64,
            "dropoff_longitude": pl.Float64,
            "dropoff_latitude": pl.Float64,
            "fare_amount": pl.Float64,
            "extra": pl.Float64,  # 2009 calls it surcharge
            "mta_tax": pl.Float64,
            "tip_amount": pl.Float64,
            "tolls_amount": pl.Float64,
            "improvement_surcharge": pl.Float64,
            "congestion_surcharge": pl.Float64,
            "airport_fee": pl.Float64,
            "cbd_congestion_fee": pl.Float64,
            "total_amount": pl.Float64,
            "request_source": pl.String,
            "trip_duration_min": pl.Float64,  # (dropoff_ts - pickup_ts) in minutes; may be <= 0
            **_flags(*YELLOW_FLAGS),
            **LINEAGE,
        }
    ),
)

# --- green ----------------------------------------------------------------------------------------
#
# Schema versions (verified against every raw file 2014-01..2026-09 on 2026-12-04):
#   2014-01  yellow's 2011+ layout with lpep_* timestamps, plus ehail_fee and trip_type, no airport_fee.
#            TLC republished the early files with zone IDs, so green never has coordinates. Dtype drift only
#            (codes and passenger_count stored as Double 2018-07..2023-01; all-null columns typed Null).
#   2025-01  + cbd_congestion_fee
#   2026-06  + request_source
GREEN_FLAGS = (
    "is_non_positive_duration",
    "is_non_positive_fare",
    "is_out_of_period",
    "is_passenger_count_invalid",
    "is_fare_unrecorded",
    "is_distance_invalid",
)

SILVER_GREEN = SilverTable(
    name="silver_green",
    schema_versions=("2014-01", "2025-01", "2026-06"),
    flags=GREEN_FLAGS,
    # Same field flags as yellow, different causes (see green.py): from 2018-07 some trips carry no meter details
    # (passenger_count, payment_type, ... all null), and vendor 6 never records a metered fare.
    field_flags=("is_passenger_count_invalid", "is_fare_unrecorded", "is_distance_invalid"),
    required=("pickup_ts", "dropoff_ts", "trip_duration_min"),
    schema=pl.Schema(
        {
            "vendor_id": pl.Int32,
            "pickup_ts": pl.Datetime("us"),
            "dropoff_ts": pl.Datetime("us"),
            "passenger_count": pl.Int32,
            "trip_distance": pl.Float64,  # miles
            "rate_code_id": pl.Int32,
            "store_and_fwd": pl.Boolean,  # raw store_and_fwd_flag 'Y'/'N'
            "payment_type": pl.Int32,
            "trip_type": pl.Int32,  # 1 street-hail, 2 dispatch
            "pickup_location_id": pl.Int32,
            "dropoff_location_id": pl.Int32,
            "fare_amount": pl.Float64,
            "extra": pl.Float64,
            "mta_tax": pl.Float64,
            "tip_amount": pl.Float64,
            "tolls_amount": pl.Float64,
            "ehail_fee": pl.Float64,  # almost always null (~3k rows ever)
            "improvement_surcharge": pl.Float64,
            "congestion_surcharge": pl.Float64,
            "cbd_congestion_fee": pl.Float64,
            "total_amount": pl.Float64,
            "request_source": pl.String,
            "trip_duration_min": pl.Float64,
            **_flags(*GREEN_FLAGS),
            **LINEAGE,
        }
    ),
)

# --- fhv ------------------------------------------------------------------------------------------
#
# Schema versions (verified against every raw file 2015-01..2026-08 on 2026-12-07):
#   2015-01  one layout throughout: dispatching_base_num, pickup_datetime, dropOff_datetime, PUlocationID,
#            DOlocationID, SR_Flag, Affiliated_base_number. Dtype drift only (location IDs Double/Int64, SR_Flag
#            Null/Double/Int64). The 2017-06 change (bases start reporting dropoffs) is a change of values, not
#            layout: before it the dropoff is a 1989-01-01 sentinel, handled by `is_dropoff_unrecorded`.
# No money, distance or passenger columns. Until 2019-01 the app companies (Uber, Lyft, ...) report here; from
# 2019-02 they are in fhvhv.
FHV_FLAGS = ("is_non_positive_duration", "is_out_of_period", "is_dropoff_unrecorded")

SILVER_FHV = SilverTable(
    name="silver_fhv",
    schema_versions=("2015-01",),
    flags=FHV_FLAGS,
    # Bases didn't have to report dropoffs before 2017-06: a real trip whose duration is unknown.
    field_flags=("is_dropoff_unrecorded",),
    # dropoff_ts and trip_duration_min are null when the dropoff wasn't recorded.
    required=("pickup_ts",),
    schema=pl.Schema(
        {
            "dispatching_base_num": pl.String,  # TLC base license, e.g. 'B02510'; whitespace stripped
            "affiliated_base_num": pl.String,  # as published, stripped (some values aren't base numbers)
            "pickup_ts": pl.Datetime("us"),
            "dropoff_ts": pl.Datetime("us"),
            "pickup_location_id": pl.Int32,
            "dropoff_location_id": pl.Int32,
            # Raw SR_Flag: null, or 1-19 for a trip in an app shared-ride chain (2017-05..2019-01 only).
            "sr_flag": pl.Int32,
            "trip_duration_min": pl.Float64,
            **_flags(*FHV_FLAGS),
            **LINEAGE,
        }
    ),
)

# --- fhvhv ----------------------------------------------------------------------------------------
#
# Schema versions (verified 2026-11-24):
#   2019-02  first file; one layout until 2025 apart from dtype drift (location IDs Int64 -> Int32 in 2023-02)
#   2025-01  + cbd_congestion_fee
FHVHV_FLAGS = ("is_non_positive_duration", "is_non_positive_fare", "is_out_of_period", "is_distance_invalid")

SILVER_FHVHV = SilverTable(
    name="silver_fhvhv",
    schema_versions=("2019-02", "2025-01"),
    flags=FHVHV_FLAGS,
    field_flags=("is_distance_invalid",),
    required=("hvfhs_license_num", "pickup_ts", "dropoff_ts", "trip_duration_min"),
    schema=pl.Schema(
        {
            "hvfhs_license_num": pl.String,  # HV0003 Uber, HV0005 Lyft, ... (seed in Gold)
            "dispatching_base_num": pl.String,
            "originating_base_num": pl.String,
            "request_ts": pl.Datetime("us"),
            "on_scene_ts": pl.Datetime("us"),
            "pickup_ts": pl.Datetime("us"),
            "dropoff_ts": pl.Datetime("us"),
            "pickup_location_id": pl.Int32,
            "dropoff_location_id": pl.Int32,
            "trip_miles": pl.Float64,
            "trip_time_sec": pl.Int32,  # TLC-reported trip time; compare with trip_duration_min
            "base_passenger_fare": pl.Float64,
            "tolls": pl.Float64,
            "bcf": pl.Float64,  # Black Car Fund
            "sales_tax": pl.Float64,
            "congestion_surcharge": pl.Float64,
            "airport_fee": pl.Float64,
            "cbd_congestion_fee": pl.Float64,
            "tips": pl.Float64,
            "driver_pay": pl.Float64,
            # raw *_flag columns 'Y'/'N' -> Boolean (null when blank)
            "shared_request": pl.Boolean,
            "shared_match": pl.Boolean,
            "access_a_ride": pl.Boolean,
            "wav_request": pl.Boolean,
            "wav_match": pl.Boolean,
            "trip_duration_min": pl.Float64,
            **_flags(*FHVHV_FLAGS),
            **LINEAGE,
        }
    ),
)

SILVER_TABLES: dict[str, SilverTable] = {
    "yellow": SILVER_YELLOW,
    "green": SILVER_GREEN,
    "fhv": SILVER_FHV,
    "fhvhv": SILVER_FHVHV,
}


# --- validation -----------------------------------------------------------------------------------


class SilverValidationError(ValueError):
    def __init__(self, table: str, problems: list[str]):
        self.problems = problems
        super().__init__(f"{table}: " + "; ".join(problems))


def validate_silver(df: pl.DataFrame, table: SilverTable, source_month: str) -> None:
    """Check a conformed frame before it is written to Delta. Raises with every problem found.

    1. Exact schema: same columns, same order, same dtypes (catches a missed cast or rename).
    2. No nulls in `table.not_null`.
    3. Every row carries this partition's `ds_partition_date` and the expected `schema_version`.
    4. `is_valid_trip` is exactly "no trip flag set" (field flags don't count).
    """
    problems: list[str] = []

    if df.schema != table.schema:
        expected, actual = table.schema, df.schema
        missing = [c for c in expected if c not in actual]
        extra = [c for c in actual if c not in expected]
        wrong = [f"{c}: {actual[c]} != {expected[c]}" for c in expected if c in actual and actual[c] != expected[c]]
        if missing:
            problems.append(f"missing columns {missing}")
        if extra:
            problems.append(f"unexpected columns {extra}")
        if wrong:
            problems.append(f"wrong dtypes {wrong}")
        if not (missing or extra or wrong):
            problems.append("column order differs from the table schema")
        # Row checks below assume the right columns; stop here.
        raise SilverValidationError(table.name, problems)

    version = table.schema_version_for(source_month)
    any_flag = pl.any_horizontal(*table.trip_flags)
    counts = df.select(
        *[pl.col(c).null_count().alias(f"null:{c}") for c in table.not_null],
        (pl.col(PARTITION_COLUMN) != month_start(source_month)).sum().alias(f"bad:{PARTITION_COLUMN}"),
        (pl.col("schema_version") != version).sum().alias("bad:schema_version"),
        (pl.col("is_valid_trip") == any_flag).sum().alias("bad:is_valid_trip"),
    ).row(0, named=True)

    for check, n in counts.items():
        if n:
            kind, column = check.split(":", 1)
            what = "null values" if kind == "null" else "rows with a wrong value"
            problems.append(f"{n} {what} in {column}")
    if problems:
        raise SilverValidationError(table.name, problems)


def flag_rates(df: pl.DataFrame, table: SilverTable) -> dict[str, float]:
    """Share of rows with each flag set (and share of valid trips), for asset metadata."""
    if df.height == 0:
        return {}
    row = df.select(pl.col([*table.flags, "is_valid_trip"]).mean()).row(0, named=True)
    return {name: round(float(rate), 6) for name, rate in row.items()}
