"""Exercise the actual model SQL with a tiny local DuckDB catalog and no MinIO."""

import duckdb
from jinja2 import StrictUndefined, Template

from flag_drop.utils.explore import DBT_DIR, _gold_views


def render(path: str) -> str:
    # Fixture relations have the same names as their dbt refs.
    return Template((DBT_DIR / path).read_text(), undefined=StrictUndefined).render(
        ref=lambda name: name, config=lambda **kwargs: ""
    )


def test_fhv_history_and_seed_refresh(tmp_path):
    path = tmp_path / "catalog.duckdb"
    target = tmp_path / "fct_fhv_trips_monthly_classified.parquet"
    with duckdb.connect(str(path)) as con:
        con.execute("""
            create table stg_silver__fhv as from (values
                (date '2019-01-01', null, ' b02510 ', true, false),
                (date '2019-01-01', null, 'B02510', true, false),
                (date '2019-01-01', 1, null, true, false),
                (date '2019-01-01', 2, 'B99999', true, false),
                (date '2019-01-01', 2, 'B99999', false, false),
                (date '2019-01-01', 2, 'B99999', true, true),
                (date '2019-02-01', 3, 'B02510', true, false)
            ) t(ds_partition_date, pickup_location_id, dispatching_base_num, is_valid_trip, is_out_of_period);
            create table fhv_bases as select 'B02510' dispatching_base_num, 'app' as class, 'Lyft' company;
        """)
        fact = render("models/marts/history/fct_fhv_trips_monthly_base.sql")
        classified = render("models/marts/history/fct_fhv_trips_monthly_classified.sql")
        con.execute(f"create table fct_fhv_trips_monthly_base as {fact}")
        con.execute("drop table stg_silver__fhv")

        def refresh():
            con.execute(f"copy ({classified}) to '{target}' (format parquet)")

        refresh()
        con.execute(f"create view fct_fhv_trips_monthly_classified as from read_parquet('{target}')")
        rows = con.execute("""
            select pickup_location_id, class, company, trips
            from fct_fhv_trips_monthly_classified order by pickup_location_id nulls first
        """).fetchall()
        assert rows == [
            (None, "app", "Lyft", 2),
            (1, "unknown", None, 1),
            (2, "unknown", None, 1),
            (3, "other", None, 1),
        ]
        con.execute("""
            create table fct_trips_daily_zone as
            select pickup_month, pickup_location_id, 'fhv' as service, trips
            from fct_fhv_trips_monthly_base
        """)
        check = render("tests/assert_fct_fhv_trips_monthly_classified_reconciles.sql")
        assert not con.execute(check).fetchall()
        con.execute("delete from fct_trips_daily_zone where pickup_location_id is null")
        assert len(con.execute(check).fetchall()) == 1
        con.execute("insert into fhv_bases values ('B99999', 'other', null)")

        refresh()
        con.execute("insert into fhv_bases values (' b01234 ', 'other', null)")
        assert con.execute(render("tests/assert_fhv_bases_normalized.sql")).fetchall() == [(" b01234 ",)]

        # Publication uses independent Parquet reads even while the writer holds the catalog.
        folder = tmp_path / "daily" / "pickup_month=2019-01-01"
        folder.mkdir(parents=True)
        con.execute(f"copy (select 1 as trips) to '{folder}/part.parquet' (format parquet)")
        with duckdb.connect() as reader:
            reader.execute("create schema gold")
            assert set(_gold_views(reader, str(tmp_path))) == {"gold.fct_fhv_trips_monthly_classified", "gold.daily"}
            assert reader.execute("select typeof(pickup_month) from gold.daily").fetchone() == ("DATE",)
            query = "select sum(trips) from gold.fct_fhv_trips_monthly_classified where class='other'"
            assert reader.execute(query).fetchone() == (2,)
