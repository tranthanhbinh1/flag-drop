"""The dbt project as Dagster assets: keys, lineage to Silver, pool. Needs etl/dbt/target/manifest.json
(`dbt parse`; CI runs it before the tests)."""

import dagster as dg

from flag_drop.definitions import defs


def graph():  # the project's real definitions (EnvVars are resolved at run time, not here)
    return defs.resolve_asset_graph()


def key(s: str) -> dg.AssetKey:
    return dg.AssetKey.from_user_string(s)


def test_staging_reads_the_silver_assets():
    g = graph()
    assert g.get(key("gold/stg_silver__yellow")).parent_keys == {key("silver/yellow")}
    assert g.get(key("gold/stg_silver__fhvhv")).parent_keys == {key("silver/fhvhv")}
    assert g.get(key("gold/stg_silver__green")).parent_keys == {key("silver/green")}
    assert g.get(key("gold/stg_silver__fhv")).parent_keys == {key("silver/fhv")}


def test_models_and_seeds_are_gold_assets_in_the_duckdb_pool():
    g = graph()
    gold = {k for k in g.get_all_asset_keys() if k.path[0] == "gold"}
    assert key("gold/fct_trips_daily_zone") in gold
    assert key("gold/taxi_zone_lookup") in gold  # seed
    for k in gold:
        assert g.get(k).group_name == "gold", k
        assert g.get(k).pools == {"duckdb"}, k


def test_dbt_tests_become_asset_checks():
    checks = {c.name for c in graph().asset_check_keys if c.asset_key == key("gold/fct_trips_daily_zone")}
    assert {"assert_fct_trips_daily_zone_grain", "not_null_fct_trips_daily_zone_trips"} <= checks


def test_multi_model_reconciliation_test_is_a_check_on_the_fact():
    """It reads three models; without `dagster.ref` meta dagster-dbt would only run it, never show it."""
    checks = {c.name for c in graph().asset_check_keys if c.asset_key == key("gold/fct_trips_daily_zone")}
    assert "assert_fct_trips_daily_zone_reconciles" in checks


def test_marts_are_monthly_partitions_and_views_are_not():
    g = graph()
    fact = g.get(key("gold/fct_trips_daily_zone"))
    assert isinstance(fact.partitions_def, dg.MonthlyPartitionsDefinition)
    assert fact.partitions_def.get_first_partition_key() == "2009-01-01"
    assert g.get(key("gold/fct_trip_quality_monthly")).partitions_def == fact.partitions_def
    for view in ("gold/stg_silver__yellow", "gold/int_trips__unioned", "gold/stg_taxi_zones"):
        assert g.get(key(view)).partitions_def is None, view


def silver_month(root, dataset: str, month: str) -> None:
    from datetime import date

    import polars as pl
    from deltalake import write_deltalake

    df = pl.DataFrame({"x": [1], "ds_partition_date": [date.fromisoformat(month)]})
    write_deltalake(f"{root}/silver/{dataset}", df, mode="append", partition_by=["ds_partition_date"])


def test_silver_months_between_spans_every_dataset(tmp_path):
    from flag_drop.assets.gold import silver_months_between
    from flag_drop.resources import SilverTables

    silver_month(tmp_path, "yellow", "2024-01-01")
    silver_month(tmp_path, "green", "2024-03-01")
    tables = SilverTables(root_uri=str(tmp_path))  # fhv, fhvhv: no table yet
    assert silver_months_between(tables, "2024-01-01", "2024-03-01") == {"2024-01-01"}
    assert silver_months_between(tables, "2024-02-01", "2024-04-01") == {"2024-03-01"}
    assert silver_months_between(tables, "2024-04-01", "2024-05-01") == set()


def test_monthly_marts_skip_dbt_for_a_window_without_silver(tmp_path):
    """dbt-duckdb would write an all-NULL placeholder row for an empty month; the run must not call dbt."""
    from dagster_dbt import DbtCliResource

    from flag_drop.assets.gold import dbt_project, gold_monthly_dbt_assets
    from flag_drop.resources import SilverTables

    class NoDbt(DbtCliResource):
        def cli(self, *args, **kwargs):
            raise AssertionError("dbt must not run for an empty window")

    silver_month(tmp_path, "yellow", "2024-01-01")
    result = dg.materialize(
        [gold_monthly_dbt_assets],
        partition_key="2024-02-01",
        resources={"dbt": NoDbt(project_dir=dbt_project), "silver_tables": SilverTables(root_uri=str(tmp_path))},
    )
    assert result.success
    assert result.get_asset_materialization_events() == []
