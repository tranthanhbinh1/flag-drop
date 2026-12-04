"""Gold: the dbt project in etl/dbt as Dagster assets (models, seeds; dbt tests become asset checks).

dbt sources map to the Silver assets through `meta.dagster.asset_key` in `_silver__sources.yml`, so the
graph runs raw_<dataset> -> silver/<dataset> -> gold/<model> in one lineage.

Two asset definitions over one dbt project:
- `gold_dbt_assets`: seeds, staging and intermediate. Views over Silver (or a tiny seed): nothing to
  partition, rebuilding them is instant.
- `gold_monthly_dbt_assets`: the marts (dbt tag `monthly`), one Parquet file per month on MinIO. Dagster
  passes the run's months as dbt vars (`min_date` inclusive, `max_date` exclusive; see
  macros/partition_window.sql). A backfill runs as one dbt invocation over the whole range.

The manifest (etl/dbt/target/manifest.json) is built by `dbt parse`: automatically under `dg dev`
(`prepare_if_dev`), by `make defs` and CI before loading definitions, and in the Docker image at build time.
"""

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

# profiles.yml lives in the project and reads MINIO_* / SILVER_ROOT_URI / GOLD_ROOT_URI from the environment.
dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()


class FlagDropDbtTranslator(DagsterDbtTranslator):
    """Models and seeds become gold/<name>, matching silver/<dataset>; sources keep their meta asset keys."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            return super().get_asset_key(dbt_resource_props)
        return dg.AssetKey(["gold", dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        return "gold"


MONTHLY = "tag:monthly"


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    exclude=MONTHLY,
    dagster_dbt_translator=FlagDropDbtTranslator(),
    pool="duckdb",  # one DuckDB writer at a time (limit 1, see `make pools`)
)
def gold_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    select=MONTHLY,
    partitions_def=gold_monthly_partitions(),
    backfill_policy=dg.BackfillPolicy.single_run(),
    dagster_dbt_translator=FlagDropDbtTranslator(),
    pool="duckdb",
)
def gold_monthly_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource, silver_tables: SilverTables):
    args = ["build"]
    # A check-only run (e.g. "Execute" on a check in the UI) has no partition: dbt then only runs the
    # selected tests, which read whatever months are built, so no month window is needed.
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
    """Silver partitions (any dataset) with min_date <= ds_partition_date < max_date, as 'YYYY-MM-DD'."""
    months: set[str] = set()
    for dataset in DATASETS:
        uri = silver_tables.uri(dataset)
        months |= partition_values(uri, "ds_partition_date", silver_tables.storage_options())
    return {m for m in months if min_date <= m < max_date}


gold_assets = [gold_dbt_assets, gold_monthly_dbt_assets]
