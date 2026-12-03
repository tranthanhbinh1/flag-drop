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
