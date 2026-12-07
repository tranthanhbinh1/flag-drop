"""Silver check rules (transformation/silver/checks.py) and the weekly latest-month check."""

from datetime import UTC, date, datetime
from pathlib import Path

import dagster as dg
import polars as pl
import pytest
from deltalake import write_deltalake

from flag_drop.assets.silver import build_latest_month_check, silver_freshness_checks
from flag_drop.definitions import defs
from flag_drop.resources import SilverTables
from flag_drop.transformation.silver import checks, yellow
from flag_drop.transformation.silver.schemas import SILVER_TABLES, SILVER_YELLOW


def test_every_raw_column_of_each_known_layout_is_carried():
    # Raw column names of 2009-01, 2010-02 (with the pandas index) and 2025-01 yellow files.
    assert checks.dropped_raw_columns(yellow.RENAME_2009, yellow.rename_for("2009-01"), SILVER_YELLOW) == []
    raw_2010 = [*yellow.RENAME_2010, "__index_level_0__"]
    assert (
        checks.dropped_raw_columns(raw_2010, yellow.rename_for("2010-02"), SILVER_YELLOW, yellow.IGNORED_RAW_COLUMNS)
        == []
    )
    assert checks.dropped_raw_columns(["cbd_congestion_fee", "new_fee"], {}, SILVER_YELLOW) == ["new_fee"]


@pytest.mark.parametrize(("ratio", "ok"), [(1.0, True), (0.5, True), (1.75, True), (0.49, False), (2.0, False)])
def test_row_ratio_band(ratio: float, ok: bool):
    assert checks.row_ratio_in_band(ratio) is ok


@pytest.mark.parametrize(
    ("latest", "today", "behind"),
    [
        (date(2026, 11, 1), date(2026, 12, 7), 0),
        (date(2026, 9, 1), date(2026, 12, 7), 2),
        (date(2026, 8, 1), date(2027, 1, 2), 4),
    ],
)
def test_months_behind(latest: date, today: date, behind: int):
    assert checks.months_behind(latest, today) == behind


def test_invalid_share():
    assert checks.invalid_share(pl.DataFrame({"is_valid_trip": [True, False, True, True]})) == 0.25
    assert checks.invalid_share(pl.DataFrame({"is_valid_trip": []}, schema={"is_valid_trip": pl.Boolean})) == 0.0


def _run_latest_month_check(tmp_path: Path, months: list[date]) -> dg.AssetCheckEvaluation:
    tables = SilverTables(root_uri=str(tmp_path))
    if months:
        write_deltalake(
            tables.uri("fhv"),
            pl.DataFrame({"x": range(len(months)), "ds_partition_date": months}),
            partition_by=["ds_partition_date"],
        )
    check = build_latest_month_check("fhv")
    job = dg.define_asset_job("latest_month", selection=dg.AssetSelection.checks(check))
    definitions = dg.Definitions(asset_checks=[check], jobs=[job], resources={"silver_tables": tables})
    result = definitions.resolve_job_def("latest_month").execute_in_process()
    [evaluation] = result.get_asset_check_evaluations()
    return evaluation


def test_latest_month_check_warns_when_a_month_is_late(tmp_path: Path):
    stale = _run_latest_month_check(tmp_path, [date(2020, 1, 1), date(2020, 2, 1)])
    assert not stale.passed
    assert stale.severity == dg.AssetCheckSeverity.WARN
    assert stale.metadata["latest_month"].value == "2020-02"


def test_latest_month_check_passes_with_last_month(tmp_path: Path):
    today = datetime.now(UTC).date()
    last_month = date(today.year - (today.month == 1), 12 if today.month == 1 else today.month - 1, 1)
    fresh = _run_latest_month_check(tmp_path, [last_month])
    assert fresh.passed
    assert fresh.metadata["months_behind"].value == 0


def test_latest_month_check_warns_on_a_missing_table(tmp_path: Path):
    assert not _run_latest_month_check(tmp_path, []).passed


def test_freshness_checks_cover_every_silver_table_and_run_weekly():
    assert {key for check in silver_freshness_checks for key in check.check_keys} == {
        dg.AssetCheckKey(dg.AssetKey(["silver", d]), "latest_month_recent") for d in SILVER_TABLES
    }
    schedule = defs.resolve_schedule_def("silver_freshness_schedule")
    assert (schedule.job_name, schedule.cron_schedule) == ("silver_freshness", "0 6 * * 1")
