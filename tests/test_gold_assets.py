import dagster as dg

from flag_drop.assets.gold import fhv_history_sensor, gold_monthly_dbt_assets
from flag_drop.definitions import defs


def graph():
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
    assert key("gold/taxi_zone_lookup") in gold
    for k in gold:
        assert g.get(k).group_name == "gold", k
        assert g.get(k).pools == {"duckdb"}, k


def test_dbt_tests_become_asset_checks():
    checks = {c.name for c in graph().asset_check_keys if c.asset_key == key("gold/fct_trips_daily_zone")}
    assert {"assert_fct_trips_daily_zone_grain", "not_null_fct_trips_daily_zone_trips"} <= checks


def test_multi_model_reconciliation_test_is_a_check_on_the_fact():
    checks = {c.name for c in graph().asset_check_keys if c.asset_key == key("gold/fct_trips_daily_zone")}
    assert "assert_fct_trips_daily_zone_reconciles" in checks


def test_monthly_marts_and_unpartitioned_history():
    g = graph()
    fact = g.get(key("gold/fct_trips_daily_zone"))
    assert isinstance(fact.partitions_def, dg.MonthlyPartitionsDefinition)
    assert fact.partitions_def.get_first_partition_key() == "2009-01-01"
    assert g.get(key("gold/fct_trip_quality_monthly")).partitions_def == fact.partitions_def
    assert g.get(key("gold/fct_trips_hourly_area")).partitions_def == fact.partitions_def
    for view in ("gold/stg_silver__yellow", "gold/int_trips__unioned", "gold/stg_taxi_zones"):
        assert g.get(key(view)).partitions_def is None, view

    base = key("gold/fct_fhv_trips_monthly_base")
    classified = key("gold/fct_fhv_trips_monthly_classified")
    assert g.get(base).partitions_def is None
    assert g.get(classified).partitions_def is None
    assert g.get(base).parent_keys == {key("gold/stg_silver__fhv")}
    assert g.get(classified).parent_keys == {base, key("gold/fhv_bases")}
    check = "assert_fct_fhv_trips_monthly_classified_reconciles"
    assert check in {c.name for c in g.asset_check_keys if c.asset_key == classified}
    assert check not in {c.name for c in gold_monthly_dbt_assets.check_keys}
    assert defs.resolve_job_def("refresh_fhv_history").asset_layer.executable_asset_keys == {
        base,
        classified,
        key("gold/stg_silver__fhv"),
        key("gold/fhv_bases"),
    }


def test_history_sensor_waits_for_all_changed_fhv_months():
    with dg.DagsterInstance.ephemeral() as instance:

        def emit(asset, month):
            instance.report_runless_asset_event(dg.AssetMaterialization(asset_key=key(asset), partition=month))

        def tick(cursor=None):
            with dg.build_sensor_context(instance=instance, cursor=cursor) as context:
                return fhv_history_sensor.evaluate_tick(context)

        daily = "gold/fct_trips_daily_zone"
        jan, feb = "2019-01-01", "2019-02-01"
        emit(daily, jan)
        assert not tick().run_requests
        emit("silver/fhv", jan)
        emit("silver/fhv", feb)
        emit(daily, feb)
        assert not tick().run_requests
        emit(daily, jan)
        first = tick()
        assert first.run_requests and len(first.run_requests) == 1
        emit(daily, "2012-01-01")
        assert not tick(first.cursor).run_requests
        emit("silver/fhv", jan)
        assert not tick(first.cursor).run_requests
        emit(daily, jan)
        second = tick(first.cursor)
        assert second.run_requests and len(second.run_requests) == 1
        assert second.run_requests[0].run_key != first.run_requests[0].run_key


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
    tables = SilverTables(root_uri=str(tmp_path))
    assert silver_months_between(tables, "2024-01-01", "2024-03-01") == {"2024-01-01"}
    assert silver_months_between(tables, "2024-02-01", "2024-04-01") == {"2024-03-01"}
    assert silver_months_between(tables, "2024-04-01", "2024-05-01") == set()


def test_monthly_marts_skip_dbt_for_a_window_without_silver(tmp_path):
    from dagster_dbt import DbtCliResource

    from flag_drop.assets.gold import dbt_project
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
