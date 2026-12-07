"""Run the Silver assets through Dagster: Bronze from a file-backed fake bucket, Silver to a local Delta table."""

from dataclasses import replace
from datetime import date
from pathlib import Path

import dagster as dg
import polars as pl
import pytest
import test_standardize_fhv as fhv_rows
import test_standardize_fhvhv as fhvhv_rows
import test_standardize_green as green_rows
from dagster_deltalake import LocalConfig
from dagster_deltalake_polars import DeltaLakePolarsIOManager
from fakes import FakeObjectStore
from test_standardize_yellow import Y2009, Y2024, Layout

from flag_drop.assets.silver import IO_MANAGER_KEY, build_silver_asset
from flag_drop.resources import SilverTables
from flag_drop.transformation.silver import fhv, fhvhv, green, yellow
from flag_drop.transformation.silver.schemas import SILVER_FHV, SILVER_FHVHV, SILVER_GREEN, SILVER_YELLOW
from flag_drop.utils.tlc import raw_relpath


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    """Stands in for MinIO: `raw/` is the Bronze bucket, `silver/` the Delta tables."""
    return tmp_path / "lake"


def raw_store(lake: Path) -> FakeObjectStore:
    return FakeObjectStore(endpoint_url=str(lake), access_key="k", secret_key="s", bucket="raw")


def upload_raw(
    lake: Path,
    layout: Layout | fhv_rows.Layout | fhvhv_rows.Layout | green_rows.Layout,
    *changes: dict,
    dataset: str = "yellow",
) -> None:
    store = raw_store(lake)
    path = store.path(store.key(raw_relpath(dataset, layout.month)))
    path.parent.mkdir(parents=True, exist_ok=True)
    layout.raw(*changes).write_parquet(path)


ASSETS = {
    "yellow": build_silver_asset(
        "yellow", SILVER_YELLOW, yellow.standardize, yellow.rename_for, ignored_raw_columns=yellow.IGNORED_RAW_COLUMNS
    ),
    "fhvhv": build_silver_asset("fhvhv", SILVER_FHVHV, fhvhv.standardize, lambda _: fhvhv.RENAME),
    "green": build_silver_asset("green", SILVER_GREEN, green.standardize, lambda _: green.RENAME),
    "fhv": build_silver_asset("fhv", SILVER_FHV, fhv.standardize, lambda _: fhv.RENAME),
}


def materialize(
    lake: Path, month: str, raise_on_error: bool = True, dataset: str = "yellow"
) -> dg.ExecuteInProcessResult:
    return dg.materialize(
        [ASSETS[dataset]],
        partition_key=f"{month}-01",
        resources={
            "raw_store": raw_store(lake),
            "silver_tables": SilverTables(root_uri=str(lake)),
            IO_MANAGER_KEY: DeltaLakePolarsIOManager(root_uri=str(lake), storage_options=LocalConfig()),
        },
        raise_on_error=raise_on_error,
    )


def silver(lake: Path, dataset: str = "yellow") -> pl.DataFrame:
    return pl.read_delta(str(lake / "silver" / dataset))


def test_month_is_written_with_metadata(lake: Path):
    upload_raw(lake, Y2024, {}, {"fare_amount": -3.0}, {}, {})

    [mat] = materialize(lake, "2024-01").asset_materializations_for_node("silver__yellow")

    df = silver(lake)
    assert df.schema == SILVER_YELLOW.schema  # Delta round-trip keeps the contract's dtypes
    assert df.height == 4
    meta = mat.metadata
    assert meta["raw_uri"].value == "s3://raw/data/2024/yellow_tripdata_2024-01.parquet"
    assert meta["dagster/row_count"].value == 4
    assert meta["schema_version"].value == "2023-02"
    assert meta["rate_is_non_positive_fare"].value == 0.25
    assert meta["rate_is_valid_trip"].value == 0.75
    # Added by the IO manager. (Its num_rows/size_bytes stats fail on deltalake 1.x in dagster-deltalake
    # 0.29.31 -- "Cannot convert arro3...Table to pyarrow RecordBatch" -- and are skipped with a warning.)
    assert meta["table_uri"].value == str(lake / "silver" / "yellow")
    assert "table_columns" in meta


def test_rerun_replaces_the_month_and_keeps_others(lake: Path):
    upload_raw(lake, Y2009, {}, {})
    upload_raw(lake, Y2024, {}, {}, {})
    materialize(lake, "2009-01")
    materialize(lake, "2024-01")

    upload_raw(lake, Y2024, {})  # the January file changed upstream
    materialize(lake, "2024-01")

    counts = dict(silver(lake).group_by("ds_partition_date").len().iter_rows())
    assert counts == {date(2009, 1, 1): 2, date(2024, 1, 1): 1}


def test_missing_bronze_file_fails_without_writing(lake: Path):
    result = materialize(lake, "2024-01", raise_on_error=False)

    assert not result.success
    assert not (lake / "silver").exists()


def test_fhvhv_month_is_written_next_to_yellow(lake: Path):
    upload_raw(lake, Y2024, {})
    upload_raw(lake, fhvhv_rows.F2025, {}, {"base_passenger_fare": 0.0}, dataset="fhvhv")
    materialize(lake, "2024-01")

    [mat] = materialize(lake, "2025-03", dataset="fhvhv").asset_materializations_for_node("silver__fhvhv")

    df = silver(lake, "fhvhv")
    assert df.schema == SILVER_FHVHV.schema
    assert df["is_valid_trip"].to_list() == [True, False]
    assert mat.metadata["schema_version"].value == "2025-01"
    assert mat.metadata["rate_is_non_positive_fare"].value == 0.5
    assert silver(lake).height == 1  # yellow untouched


def test_green_month_round_trips_through_delta(lake: Path):
    """The 2019 layout stores codes as Double; Silver must still come back with the contract's dtypes."""
    upload_raw(lake, green_rows.G2019, {}, {**green_rows.VENDOR_6, "fare_amount": 0.0}, dataset="green")

    [mat] = materialize(lake, "2019-06", dataset="green").asset_materializations_for_node("silver__green")

    df = silver(lake, "green")
    assert df.schema == SILVER_GREEN.schema
    assert df["is_valid_trip"].to_list() == [True, True]
    assert df["is_fare_unrecorded"].to_list() == [False, True]
    assert mat.metadata["schema_version"].value == "2014-01"


def test_pickup_only_fhv_month_round_trips_through_delta(lake: Path):
    """A 2015 month has no dropoffs at all: an all-null dropoff_ts column must still keep its Datetime type."""
    sentinel = {"dropoff_ts": fhv_rows.DROPOFF_SENTINEL}
    upload_raw(lake, fhv_rows.F2015, sentinel, {**sentinel, "pickup_location_id": None}, dataset="fhv")

    [mat] = materialize(lake, "2015-03", dataset="fhv").asset_materializations_for_node("silver__fhv")

    df = silver(lake, "fhv")
    assert df.schema == SILVER_FHV.schema
    assert df["dropoff_ts"].null_count() == 2
    assert df["is_valid_trip"].to_list() == [True, True]
    assert mat.metadata["rate_is_dropoff_unrecorded"].value == 1.0


def check_results(result: dg.ExecuteInProcessResult) -> dict[str, dg.AssetCheckEvaluation]:
    return {e.check_name: e for e in result.get_asset_check_evaluations()}


def test_partition_checks_pass_on_a_normal_month(lake: Path):
    upload_raw(lake, Y2024, {}, {}, {}, {"fare_amount": -3.0})  # 1 of 4 invalid: over the 5% limit
    results = check_results(materialize(lake, "2024-01"))

    assert set(results) == {"raw_columns_carried", "invalid_share", "rows_vs_previous_month"}
    assert results["raw_columns_carried"].passed
    assert not results["invalid_share"].passed
    assert results["invalid_share"].severity == dg.AssetCheckSeverity.WARN
    assert results["invalid_share"].metadata["invalid_share"].value == 0.25
    assert results["rows_vs_previous_month"].passed  # no previous month in the table
    assert all(r.partition == "2024-01-01" for r in results.values())


def test_rows_are_compared_with_the_previous_month(lake: Path):
    february = replace(Y2024, month="2024-02")
    upload_raw(lake, Y2024, *([{}] * 4))
    upload_raw(lake, february, *([{}] * 10))
    materialize(lake, "2024-01")

    results = check_results(materialize(lake, "2024-02"))
    rows = results["rows_vs_previous_month"]
    assert not rows.passed  # x2.5
    assert (rows.metadata["previous_month_rows"].value, rows.metadata["ratio"].value) == (4, 2.5)

    upload_raw(lake, february, *([{}] * 5))  # rerun with a corrected file: compared with January, not itself
    assert check_results(materialize(lake, "2024-02"))["rows_vs_previous_month"].passed


def test_a_new_raw_column_is_reported(lake: Path):
    store = raw_store(lake)
    path = store.path(store.key(raw_relpath("yellow", Y2024.month)))
    path.parent.mkdir(parents=True, exist_ok=True)
    Y2024.raw({}).with_columns(pl.lit(1.0).alias("new_fee")).write_parquet(path)

    carried = check_results(materialize(lake, "2024-01"))["raw_columns_carried"]
    assert not carried.passed
    assert carried.metadata["dropped_raw_columns"].value == ["new_fee"]


def test_a_column_added_to_the_contract_is_added_to_the_table(lake: Path):
    """Tables written before `is_distance_invalid` existed get it on the next run; other months read null."""
    upload_raw(lake, Y2009, {})
    upload_raw(lake, Y2024, {"trip_distance": 0.0})
    materialize(lake, "2009-01")
    uri = str(lake / "silver" / "yellow")  # rewritten as it was before the flag existed
    without_flag = pl.read_delta(uri).drop("is_distance_invalid")
    without_flag.write_delta(uri, mode="overwrite", delta_write_options={"schema_mode": "overwrite"})

    materialize(lake, "2024-01")

    flags = dict(silver(lake).select("ds_partition_date", "is_distance_invalid").iter_rows())
    assert flags == {date(2009, 1, 1): None, date(2024, 1, 1): True}
