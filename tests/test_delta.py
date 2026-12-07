from datetime import date
from pathlib import Path

import polars as pl
from deltalake import DeltaTable, write_deltalake

from flag_drop.utils.delta import add_missing_columns, ensure_table

SCHEMA = pl.Schema({"x": pl.Int64, "ds_partition_date": pl.Date})


def test_creates_an_empty_partitioned_table_once(tmp_path: Path):
    uri = str(tmp_path / "silver" / "t")

    assert ensure_table(uri, SCHEMA, ["ds_partition_date"]) is True
    assert ensure_table(uri, SCHEMA, ["ds_partition_date"]) is False

    dt = DeltaTable(uri)
    assert dt.version() == 0  # the second call did not commit anything
    assert dt.metadata().partition_columns == ["ds_partition_date"]
    df = pl.read_delta(uri)
    assert df.schema == SCHEMA
    assert df.height == 0


def test_table_accepts_a_date_partition_overwrite(tmp_path: Path):
    """The write the IO manager does after ensure_table: predicate on the partition's start date."""
    from deltalake import write_deltalake

    uri = str(tmp_path / "t")
    ensure_table(uri, SCHEMA, ["ds_partition_date"])
    for month, rows in [(date(2024, 1, 1), 3), (date(2024, 2, 1), 2), (date(2024, 1, 1), 5)]:
        df = pl.DataFrame({"x": range(rows), "ds_partition_date": [month] * rows}, schema=SCHEMA)
        write_deltalake(uri, df, mode="overwrite", predicate=f"ds_partition_date = '{month:%Y-%m-%d}'")

    counts = dict(pl.read_delta(uri).group_by("ds_partition_date").len().iter_rows())
    assert counts == {date(2024, 1, 1): 5, date(2024, 2, 1): 2}


def test_partition_values_lists_months_and_tolerates_a_missing_table(tmp_path: Path):
    from deltalake import write_deltalake

    from flag_drop.utils.delta import partition_values

    uri = str(tmp_path / "t")
    assert partition_values(uri, "ds_partition_date") == set()
    ensure_table(uri, SCHEMA, ["ds_partition_date"])
    assert partition_values(uri, "ds_partition_date") == set()  # created but empty
    for month in (date(2024, 1, 1), date(2024, 2, 1)):
        df = pl.DataFrame({"x": [1], "ds_partition_date": [month]}, schema=SCHEMA)
        write_deltalake(uri, df, mode="append")
    assert partition_values(uri, "ds_partition_date") == {"2024-01-01", "2024-02-01"}


def _replace_month_twice(uri: str) -> None:
    from deltalake import write_deltalake

    for rows in (3, 5):
        df = pl.DataFrame({"x": range(rows), "ds_partition_date": [date(2024, 1, 1)] * rows}, schema=SCHEMA)
        write_deltalake(uri, df, mode="overwrite", predicate="ds_partition_date = '2024-01-01'")


def _data_files(uri: str) -> set[str]:
    return {str(p.relative_to(uri)) for p in Path(uri).rglob("*.parquet") if "_delta_log" not in p.parts}


def test_new_tables_keep_replaced_files_for_seven_days(tmp_path: Path):
    from flag_drop.utils.delta import RETENTION_PROPERTY

    uri = str(tmp_path / "t")
    ensure_table(uri, SCHEMA, ["ds_partition_date"])
    assert DeltaTable(uri).metadata().configuration[RETENTION_PROPERTY] == "interval 7 days"


def test_vacuum_keeps_replaced_files_inside_the_retention(tmp_path: Path):
    from flag_drop.utils.delta import vacuum_table

    uri = str(tmp_path / "t")
    ensure_table(uri, SCHEMA, ["ds_partition_date"])
    _replace_month_twice(uri)
    before = _data_files(uri)

    assert vacuum_table(uri) == []  # the replaced file is minutes old, not 7 days
    assert _data_files(uri) == before
    assert pl.read_delta(uri).height == 5


def test_vacuum_deletes_only_unreferenced_files_past_the_retention(tmp_path: Path):
    from flag_drop.utils.delta import RETENTION_PROPERTY, vacuum_table

    uri = str(tmp_path / "t")
    ensure_table(uri, SCHEMA, ["ds_partition_date"])
    _replace_month_twice(uri)
    live = {str(Path(f).relative_to(uri)) for f in DeltaTable(uri).file_uris()}
    replaced = _data_files(uri) - live
    assert replaced  # the first write of the month is still in storage

    deleted = vacuum_table(uri, properties={RETENTION_PROPERTY: "interval 0 seconds"})

    assert set(deleted) == replaced
    assert _data_files(uri) == live
    assert pl.read_delta(uri).height == 5


def test_vacuum_sets_the_retention_on_older_tables(tmp_path: Path):
    from deltalake import write_deltalake

    from flag_drop.utils.delta import RETENTION_PROPERTY, vacuum_table

    uri = str(tmp_path / "t")
    write_deltalake(uri, pl.DataFrame(schema=SCHEMA), partition_by=["ds_partition_date"])  # no properties
    vacuum_table(uri)
    assert DeltaTable(uri).metadata().configuration[RETENTION_PROPERTY] == "interval 7 days"


def test_missing_columns_are_added_and_old_rows_read_null(tmp_path):
    uri = str(tmp_path / "t")
    old = pl.Schema({"a": pl.Int64, "ds": pl.Date})
    write_deltalake(uri, pl.DataFrame({"a": [1], "ds": [date(2024, 1, 1)]}, schema=old), partition_by=["ds"])
    contract = pl.Schema({"a": pl.Int64, "flag": pl.Boolean, "ds": pl.Date})

    assert add_missing_columns(uri, contract) == ["flag"]
    assert add_missing_columns(uri, contract) == []  # already there: nothing to do

    # A partition overwrite with the new column now matches the table (columns are matched by name).
    pl.DataFrame({"a": [2], "flag": [True], "ds": [date(2024, 2, 1)]}).write_delta(uri, mode="append")
    rows = pl.read_delta(uri).sort("ds")
    assert rows["flag"].to_list() == [None, True]
