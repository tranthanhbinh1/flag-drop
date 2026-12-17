import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from flag_drop.partitions import DATASETS, gold_monthly_partitions
from flag_drop.resources import SilverTables
from flag_drop.utils.delta import partition_values

DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "dbt"

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()


class FlagDropDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            return super().get_asset_key(dbt_resource_props)
        return dg.AssetKey(["gold", dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        return "gold"


MONTHLY = "tag:monthly"
HISTORY = "tag:fhv_history"


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    exclude=f"{MONTHLY} {HISTORY}",
    dagster_dbt_translator=FlagDropDbtTranslator(),
    pool="duckdb",
)
def gold_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    select=HISTORY,
    dagster_dbt_translator=FlagDropDbtTranslator(),
    pool="duckdb",
)
def fhv_history_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    select=MONTHLY,
    # dbt selects tests indirectly through either parent. Only history owns this check.
    exclude="assert_fct_fhv_trips_monthly_classified_reconciles",
    partitions_def=gold_monthly_partitions(),
    backfill_policy=dg.BackfillPolicy.single_run(),
    dagster_dbt_translator=FlagDropDbtTranslator(),
    pool="duckdb",
)
def gold_monthly_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource, silver_tables: SilverTables):
    args = ["build"]
    if context.has_partition_key or context.has_partition_key_range:
        window = context.partition_time_window
        min_date, max_date = f"{window.start:%Y-%m-%d}", f"{window.end:%Y-%m-%d}"
        if not silver_months_between(silver_tables, min_date, max_date):
            # dbt-duckdb's `external` materialization turns an empty result into one all-NULL row (written to
            # __HIVE_DEFAULT_PARTITION__, which then fails not_null) and rebuilds the mart's view with
            # "every column is not null", hiding real rows. So never hand dbt a window with no Silver data.
            context.log.info(f"No Silver partitions in [{min_date}, {max_date}): skipping dbt, nothing to build.")
            return
        args += ["--vars", json.dumps({"min_date": min_date, "max_date": max_date})]
    yield from dbt.cli(args, context=context).stream()


def silver_months_between(silver_tables: SilverTables, min_date: str, max_date: str) -> set[str]:
    months: set[str] = set()
    for dataset in DATASETS:
        uri = silver_tables.uri(dataset)
        months |= partition_values(uri, "ds_partition_date", silver_tables.storage_options())
    return {m for m in months if min_date <= m < max_date}


gold_assets = [gold_dbt_assets, gold_monthly_dbt_assets, fhv_history_dbt_assets]

refresh_fhv_history = dg.define_asset_job(
    "refresh_fhv_history",
    selection=dg.AssetSelection.assets(fhv_history_dbt_assets, "gold/stg_silver__fhv", "gold/fhv_bases"),
)


@dg.sensor(
    job=refresh_fhv_history,
    minimum_interval_seconds=60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def fhv_history_sensor(context: dg.SensorEvaluationContext):
    """Coalesce changes and wait for daily Gold to catch up on every changed FHV month.

    Ordering is by when materializations were recorded, not by what each run read. A daily run that
    finishes after a concurrent Silver rewrite counts as caught up; reconciliation then fails loudly.
    """
    event = dg.DagsterEventType.ASSET_MATERIALIZATION
    changed = context.instance.get_latest_storage_id_by_partition(
        dg.AssetKey(["silver", "fhv"]), event, after_cursor=int(context.cursor or 0)
    )
    if not changed:
        return dg.SkipReason("No new FHV Silver materializations.")
    daily = context.instance.get_latest_storage_id_by_partition(
        dg.AssetKey(["gold", "fct_trips_daily_zone"]), event, partitions=set(changed)
    )
    pending = sorted(month for month, update in changed.items() if daily.get(month, 0) <= update)
    if pending:
        return dg.SkipReason(f"Waiting for daily Gold for {len(pending)} FHV months, starting {pending[0]}.")
    latest = max(changed.values())
    context.update_cursor(str(latest))
    return dg.RunRequest(run_key=f"fhv-history-{latest}")
