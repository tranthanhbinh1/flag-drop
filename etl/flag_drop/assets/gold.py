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

from flag_drop.partitions import gold_monthly_partitions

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
def gold_monthly_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    args = ["build"]
    # A check-only run (e.g. "Execute" on a check in the UI) has no partition: dbt then only runs the
    # selected tests, which read whatever months are built, so no month window is needed.
    if context.has_partition_key or context.has_partition_key_range:
        window = context.partition_time_window
        month_vars = {"min_date": f"{window.start:%Y-%m-%d}", "max_date": f"{window.end:%Y-%m-%d}"}
        args += ["--vars", json.dumps(month_vars)]
    yield from dbt.cli(args, context=context).stream()


gold_assets = [gold_dbt_assets, gold_monthly_dbt_assets]
