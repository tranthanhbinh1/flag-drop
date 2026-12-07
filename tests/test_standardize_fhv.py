"""FHV standardize on hand-made raw rows: one row per rule, so a failing test names the broken rule.

Runs against three raw dtype variants of the one layout: 2015 (Double zones, Null SR_Flag, pickup-only records
with the 1989 dropoff sentinel), 2018 (Double SR_Flag) and 2023 (Int64 zones and SR_Flag).
Tests describe changes with Silver column names.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime

import polars as pl
import pytest

from flag_drop.transformation.silver.fhv import DROPOFF_SENTINEL, standardize
from flag_drop.transformation.silver.schemas import SILVER_FHV, validate_silver

SILVER_TO_RAW = {
    "dispatching_base_num": "dispatching_base_num",
    "affiliated_base_num": "Affiliated_base_number",
    "pickup_ts": "pickup_datetime",
    "dropoff_ts": "dropOff_datetime",
    "pickup_location_id": "PUlocationID",
    "dropoff_location_id": "DOlocationID",
    "sr_flag": "SR_Flag",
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
            "dispatching_base_num": "B02510",
            "pickup_datetime": self.ts(15, 8, 0),
            "dropOff_datetime": self.ts(15, 8, 15),
            "PUlocationID": 161,
            "DOlocationID": 236,
            "SR_Flag": None,
            "Affiliated_base_number": "B02510",
        }
        return {k: (None if self.schema[k] == pl.Null else v) for k, v in trip.items()}

    def raw(self, *changes: dict) -> pl.DataFrame:
        rows = [self.good_trip | {SILVER_TO_RAW[k]: v for k, v in c.items()} for c in changes]
        return pl.DataFrame(rows, schema=self.schema)

    def run(self, *changes: dict) -> pl.DataFrame:
        return standardize(self.raw(*changes), self.month, f"fhv_tripdata_{self.month}.parquet")


_RAW_2015 = {
    "dispatching_base_num": pl.String,
    "pickup_datetime": pl.Datetime("us"),
    "dropOff_datetime": pl.Datetime("us"),
    "PUlocationID": pl.Float64,
    "DOlocationID": pl.Float64,
    "SR_Flag": pl.Null,
    "Affiliated_base_number": pl.String,
}
F2015 = Layout(month="2015-03", schema=pl.Schema(_RAW_2015))
F2018 = Layout(month="2018-06", schema=pl.Schema(_RAW_2015 | {"SR_Flag": pl.Float64}))
F2023 = Layout(
    month="2023-04",
    schema=pl.Schema(_RAW_2015 | {"PUlocationID": pl.Int64, "DOlocationID": pl.Int64, "SR_Flag": pl.Int64}),
)
LAYOUTS = [F2015, F2018, F2023]


@pytest.fixture(params=LAYOUTS, ids=[layout.month[:4] for layout in LAYOUTS])
def layout(request) -> Layout:
    return request.param


def flags_set(row: dict) -> set[str]:
    return {f for f in SILVER_FHV.flags if row[f]}


def test_good_trip_is_valid_and_passes_the_contract(layout: Layout):
    df = layout.run({})
    validate_silver(df, SILVER_FHV, layout.month)
    row = df.row(0, named=True)
    assert flags_set(row) == set()
    assert row["is_valid_trip"] is True
    assert row["trip_duration_min"] == 15.0
    assert (row["pickup_location_id"], row["dropoff_location_id"]) == (161, 236)
    assert row["dispatching_base_num"] == "B02510"


def test_lineage(layout: Layout):
    row = layout.run({}).row(0, named=True)
    assert row["ds_partition_date"] == date(layout.year, int(layout.month[5:]), 1)
    assert row["source_file"] == f"fhv_tripdata_{layout.month}.parquet"
    assert row["schema_version"] == "2015-01"


def test_pickup_only_record_is_a_valid_trip_without_duration(layout: Layout):
    """Until 2017-05 bases reported pickups only; the dropoff is a 1989 sentinel."""
    df = layout.run({"dropoff_ts": DROPOFF_SENTINEL})
    validate_silver(df, SILVER_FHV, layout.month)
    row = df.row(0, named=True)
    assert flags_set(row) == {"is_dropoff_unrecorded"}
    assert row["is_valid_trip"] is True
    assert row["dropoff_ts"] is None
    assert row["trip_duration_min"] is None


RULES: list[tuple[str, Callable[[Layout], dict], str]] = [
    ("zero-duration", lambda f: {"dropoff_ts": f.ts(15, 8, 0)}, "is_non_positive_duration"),
    ("dropoff-before-pickup", lambda f: {"dropoff_ts": f.ts(15, 7, 50)}, "is_non_positive_duration"),
    # Only the sentinel means "not recorded": any other bogus or missing dropoff is still invalid.
    ("other-old-dropoff", lambda _: {"dropoff_ts": datetime(1999, 1, 1)}, "is_non_positive_duration"),
    ("null-dropoff", lambda _: {"dropoff_ts": None}, "is_non_positive_duration"),
    (
        "pickup-in-previous-month",
        lambda f: {"pickup_ts": datetime(f.year - 1, 12, 31, 23, 50), "dropoff_ts": f.ts(1, 0, 5)},
        "is_out_of_period",
    ),
]


@pytest.mark.parametrize(("change", "flag"), [(c, f) for _, c, f in RULES], ids=[i for i, _, _ in RULES])
def test_each_rule_sets_only_its_own_flag(layout: Layout, change: Callable[[Layout], dict], flag: str):
    df = layout.run(change(layout))
    validate_silver(df, SILVER_FHV, layout.month)
    row = df.row(0, named=True)
    assert flags_set(row) == {flag}
    assert row["is_valid_trip"] is False


def test_trip_without_zone_is_valid(layout: Layout):
    row = layout.run({"pickup_location_id": None}).row(0, named=True)
    assert row["is_valid_trip"] is True
    assert row["pickup_location_id"] is None


@pytest.mark.parametrize("zone", [0, -1])
def test_non_zone_ids_become_null(layout: Layout, zone: int):
    row = layout.run({"pickup_location_id": zone, "dropoff_location_id": zone}).row(0, named=True)
    assert (row["pickup_location_id"], row["dropoff_location_id"]) == (None, None)
    assert row["is_valid_trip"] is True


def test_base_numbers_are_stripped(layout: Layout):
    row = layout.run({"dispatching_base_num": "B02627      ", "affiliated_base_num": " T731679C "}).row(0, named=True)
    assert (row["dispatching_base_num"], row["affiliated_base_num"]) == ("B02627", "T731679C")


def test_shared_ride_position_is_kept():
    assert F2018.run({"sr_flag": 3.0})["sr_flag"].item() == 3
    assert F2015.run({})["sr_flag"].item() is None  # Null-typed column becomes a typed null
    assert F2015.run({}).schema["sr_flag"] == pl.Int32


def test_rows_are_flagged_not_dropped(layout: Layout):
    df = layout.run({}, {"dropoff_ts": DROPOFF_SENTINEL}, {"dropoff_ts": None})
    assert df.height == 3
    assert df["is_valid_trip"].to_list() == [True, True, False]
