"""Green standardize on hand-made raw rows: one row per rule, so a failing test names the broken rule.

Runs against three raw layouts: 2014 (Int64 codes, all-null columns typed Null), 2019 (codes and
passenger_count stored as Double) and 2026-06 (Int32 IDs, + cbd_congestion_fee, + request_source).
Tests describe changes with Silver column names.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime

import polars as pl
import pytest

from flag_drop.transformation.silver.green import VENDOR_FARE_UNRECORDED, standardize
from flag_drop.transformation.silver.schemas import SILVER_GREEN, validate_silver

SILVER_TO_RAW = {
    "vendor_id": "VendorID",
    "pickup_ts": "lpep_pickup_datetime",
    "dropoff_ts": "lpep_dropoff_datetime",
    "store_and_fwd": "store_and_fwd_flag",
    "rate_code_id": "RatecodeID",
    "payment_type": "payment_type",
    "trip_type": "trip_type",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "fare_amount": "fare_amount",
    "total_amount": "total_amount",
}


@dataclass(frozen=True)
class Layout:
    month: str  # GOOD trips start on the 15th at 08:00
    schema: pl.Schema

    @property
    def year(self) -> int:
        return int(self.month[:4])

    def ts(self, day: int, hour: int, minute: int) -> datetime:
        return datetime(self.year, int(self.month[5:]), day, hour, minute)

    @property
    def good_trip(self) -> dict:
        trip = {
            "VendorID": 2,
            "lpep_pickup_datetime": self.ts(15, 8, 0),
            "lpep_dropoff_datetime": self.ts(15, 8, 15),
            "store_and_fwd_flag": "N",
            "RatecodeID": 1,
            "PULocationID": 74,
            "DOLocationID": 42,
            "passenger_count": 1,
            "trip_distance": 2.5,
            "fare_amount": 12.1,
            "extra": 0.0,
            "mta_tax": 0.5,
            "tip_amount": 2.0,
            "tolls_amount": 0.0,
            "ehail_fee": None,
            "improvement_surcharge": 1.0,
            "total_amount": 15.6,
            "payment_type": 1,
            "trip_type": 1,
            "congestion_surcharge": 0.0,
            "cbd_congestion_fee": 0.0,
            "request_source": "A",
        }
        # Only this layout's columns; a column TLC typed Null in this layout holds only nulls.
        return {k: (None if self.schema[k] == pl.Null else v) for k, v in trip.items() if k in self.schema}

    def raw(self, *changes: dict) -> pl.DataFrame:
        rows = [self.good_trip | {SILVER_TO_RAW[k]: v for k, v in c.items()} for c in changes]
        return pl.DataFrame(rows, schema=self.schema)

    def run(self, *changes: dict) -> pl.DataFrame:
        return standardize(self.raw(*changes), self.month, f"green_tripdata_{self.month}.parquet")


_RAW_2014 = {
    "VendorID": pl.Int64,
    "lpep_pickup_datetime": pl.Datetime("us"),
    "lpep_dropoff_datetime": pl.Datetime("us"),
    "store_and_fwd_flag": pl.String,
    "RatecodeID": pl.Int64,
    "PULocationID": pl.Int64,
    "DOLocationID": pl.Int64,
    "passenger_count": pl.Int64,
    "trip_distance": pl.Float64,
    "fare_amount": pl.Float64,
    "extra": pl.Float64,
    "mta_tax": pl.Float64,
    "tip_amount": pl.Float64,
    "tolls_amount": pl.Float64,
    "ehail_fee": pl.Null,
    "improvement_surcharge": pl.Float64,
    "total_amount": pl.Float64,
    "payment_type": pl.Int64,
    "trip_type": pl.Float64,
    "congestion_surcharge": pl.Null,  # not charged until 2019
}
_DOUBLE_CODES = {"RatecodeID": pl.Float64, "passenger_count": pl.Float64, "payment_type": pl.Float64}

G2014 = Layout(month="2014-01", schema=pl.Schema(_RAW_2014))
G2019 = Layout(month="2019-06", schema=pl.Schema(_RAW_2014 | _DOUBLE_CODES | {"congestion_surcharge": pl.Float64}))
G2026 = Layout(
    month="2026-07",
    schema=pl.Schema(
        _RAW_2014
        | {
            "VendorID": pl.Int32,
            "PULocationID": pl.Int32,
            "DOLocationID": pl.Int32,
            "ehail_fee": pl.Float64,
            "trip_type": pl.Int64,
            "congestion_surcharge": pl.Float64,
            "cbd_congestion_fee": pl.Float64,
            "request_source": pl.String,
        }
    ),
)
LAYOUTS = [G2014, G2019, G2026]


@pytest.fixture(params=LAYOUTS, ids=[layout.month[:4] for layout in LAYOUTS])
def layout(request) -> Layout:
    return request.param


def flags_set(row: dict) -> set[str]:
    return {f for f in SILVER_GREEN.flags if row[f]}


def test_good_trip_is_valid_and_passes_the_contract(layout: Layout):
    df = layout.run({})
    validate_silver(df, SILVER_GREEN, layout.month)
    row = df.row(0, named=True)
    assert flags_set(row) == set()
    assert row["is_valid_trip"] is True
    assert row["pickup_ts"] == layout.ts(15, 8, 0)
    assert row["trip_duration_min"] == 15.0
    assert (row["vendor_id"], row["rate_code_id"], row["payment_type"], row["trip_type"]) == (2, 1, 1, 1)
    assert (row["pickup_location_id"], row["dropoff_location_id"], row["passenger_count"]) == (74, 42, 1)


def test_lineage(layout: Layout):
    row = layout.run({}).row(0, named=True)
    assert row["ds_partition_date"] == date(layout.year, int(layout.month[5:]), 1)
    assert row["source_file"] == f"green_tripdata_{layout.month}.parquet"
    assert row["schema_version"] == SILVER_GREEN.schema_version_for(layout.month)


def test_columns_that_did_not_exist_yet_are_null():
    row = G2019.run({}).row(0, named=True)
    assert row["cbd_congestion_fee"] is None
    assert row["request_source"] is None
    row = G2026.run({}).row(0, named=True)
    assert (row["cbd_congestion_fee"], row["request_source"]) == (0.0, "A")


def test_null_typed_columns_become_typed_nulls():
    df = G2014.run({})
    assert df.schema["ehail_fee"] == pl.Float64
    assert df["congestion_surcharge"].item() is None


RULES: list[tuple[str, Callable[[Layout], dict], str]] = [
    ("zero-duration", lambda g: {"dropoff_ts": g.ts(15, 8, 0)}, "is_non_positive_duration"),
    ("dropoff-before-pickup", lambda g: {"dropoff_ts": g.ts(15, 7, 50)}, "is_non_positive_duration"),
    ("zero-fare", lambda _: {"fare_amount": 0.0}, "is_non_positive_fare"),
    ("negative-fare", lambda _: {"fare_amount": -3.0, "total_amount": -5.5}, "is_non_positive_fare"),
    ("null-fare", lambda _: {"fare_amount": None}, "is_non_positive_fare"),  # missing counts as invalid
    (
        "pickup-in-previous-month",
        lambda g: {"pickup_ts": datetime(g.year - 1, 12, 31, 23, 50), "dropoff_ts": g.ts(1, 0, 5)},
        "is_out_of_period",
    ),
    ("zero-passengers", lambda _: {"passenger_count": 0}, "is_passenger_count_invalid"),
    ("seven-passengers", lambda _: {"passenger_count": 7}, "is_passenger_count_invalid"),
    ("null-passengers", lambda _: {"passenger_count": None}, "is_passenger_count_invalid"),  # missing = flagged
    # Distance: field flag. The good trip is 2.5 miles in 15 minutes; 25 miles in 15 minutes is 100 mph.
    ("zero-distance", lambda _: {"trip_distance": 0.0}, "is_distance_invalid"),
    ("null-distance", lambda _: {"trip_distance": None}, "is_distance_invalid"),
    ("faster-than-80-mph", lambda _: {"trip_distance": 25.0}, "is_distance_invalid"),
]


@pytest.mark.parametrize(("change", "flag"), [(c, f) for _, c, f in RULES], ids=[i for i, _, _ in RULES])
def test_each_rule_sets_only_its_own_flag(layout: Layout, change: Callable[[Layout], dict], flag: str):
    df = layout.run(change(layout))
    validate_silver(df, SILVER_GREEN, layout.month)  # flagged rows still meet the contract
    row = df.row(0, named=True)
    assert flags_set(row) == {flag}
    assert row["is_valid_trip"] is (flag in SILVER_GREEN.field_flags)


def test_trip_without_meter_details_is_valid(layout: Layout):
    """From 2018-07 some trips have every meter-detail column null; times, zones and money are still there."""
    no_details = {k: None for k in ("passenger_count", "rate_code_id", "payment_type", "trip_type", "store_and_fwd")}
    row = layout.run(no_details).row(0, named=True)
    assert flags_set(row) == {"is_passenger_count_invalid"}
    assert row["is_valid_trip"] is True


VENDOR_6 = {"vendor_id": VENDOR_FARE_UNRECORDED, "payment_type": None, "passenger_count": None, "trip_type": None}


@pytest.mark.parametrize(
    ("change", "flags", "valid"),
    [
        # Flat placeholder fare, real total: a real trip without a recorded fare.
        ({**VENDOR_6, "fare_amount": 3.0, "total_amount": 21.6}, {"is_fare_unrecorded"}, True),
        # Zero placeholder is not a non-positive fare either: the total decides.
        ({**VENDOR_6, "fare_amount": 0.0, "total_amount": 21.6}, {"is_fare_unrecorded"}, True),
        # Total <= 0: not billed (refund/void).
        (
            {**VENDOR_6, "fare_amount": 3.0, "total_amount": -21.6},
            {"is_fare_unrecorded", "is_non_positive_fare"},
            False,
        ),
        ({**VENDOR_6, "fare_amount": 3.0, "total_amount": None}, {"is_fare_unrecorded", "is_non_positive_fare"}, False),
        # Vendor 6 with a payment type would be a normal meter record.
        ({"vendor_id": VENDOR_FARE_UNRECORDED}, set(), True),
        # Another vendor with the same null payment_type is just a trip without meter details.
        ({"payment_type": None, "fare_amount": 0.0, "total_amount": 21.6}, {"is_non_positive_fare"}, False),
    ],
    ids=["placeholder", "zero-placeholder", "refund", "no-total", "vendor6-with-payment", "other-vendor"],
)
def test_vendor_6_fares_are_unrecorded(layout: Layout, change: dict, flags: set[str], valid: bool):
    df = layout.run(change)
    validate_silver(df, SILVER_GREEN, layout.month)
    row = df.row(0, named=True)
    assert flags_set(row) - {"is_passenger_count_invalid"} == flags
    assert row["is_valid_trip"] is valid


def test_rows_are_flagged_not_dropped(layout: Layout):
    df = layout.run({}, {"fare_amount": -1.0, "passenger_count": 0}, {**VENDOR_6, "fare_amount": 0.0})
    assert df.height == 3


@pytest.mark.parametrize(("raw_value", "expected"), [("Y", True), ("N", False), (None, None), ("", None)])
def test_store_and_fwd_becomes_boolean(layout: Layout, raw_value, expected):
    assert layout.run({"store_and_fwd": raw_value})["store_and_fwd"].item() is expected


def test_80_mph_is_still_a_plausible_distance(layout: Layout):
    assert layout.run({"trip_distance": 20.0})["is_distance_invalid"].item() is False  # 20 miles in 15 minutes


def test_a_non_positive_duration_is_not_also_a_distance_error(layout: Layout):
    row = layout.run({"dropoff_ts": layout.ts(15, 8, 0)}).row(0, named=True)
    assert (row["is_non_positive_duration"], row["is_distance_invalid"]) == (True, False)
