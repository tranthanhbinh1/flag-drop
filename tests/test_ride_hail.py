from datetime import date

import duckdb
import pytest

from flag_drop.ride_hail import (
    citywide_ride_hail,
    coverage,
    gates,
    monthly,
    ride_hail_share_by_borough,
    yellow_by_borough,
)

JAN, FEB, MAR = date(2019, 1, 1), date(2019, 2, 1), date(2019, 3, 1)
NEWARK, QUEENS, BRONX = 1, 2, 3


def catalog(daily: list[tuple], classified: list[tuple]) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("""
        create schema gold;
        create schema ref;
        create table gold.fct_trips_daily_zone (
            pickup_month date, pickup_location_id integer, service varchar, trips bigint
        );
        create table gold.fct_fhv_trips_monthly_classified (
            pickup_month date, pickup_location_id integer, class varchar, trips bigint
        );
        create table ref.taxi_zones as from (values
            (1, 'EWR'), (2, 'Queens'), (3, 'Bronx'), (264, 'Unknown'), (265, 'N/A')
        ) t(location_id, borough);
    """)
    for table, rows in (("fct_trips_daily_zone", daily), ("fct_fhv_trips_monthly_classified", classified)):
        if rows:
            con.executemany(f"insert into gold.{table} values (?, ?, ?, ?)", rows)
    return con


@pytest.fixture
def con() -> duckdb.DuckDBPyConnection:
    return catalog(
        daily=[
            (JAN, NEWARK, "yellow", 10),
            (JAN, QUEENS, "yellow", 80),
            (JAN, 264, "yellow", 5),
            (JAN, 265, "yellow", 5),
            (JAN, BRONX, "green", 10),
            (JAN, BRONX, "fhv", 999),
            (FEB, QUEENS, "yellow", 50),
            (FEB, BRONX, "fhvhv", 100),
            (MAR, QUEENS, "yellow", 10),
            (MAR, QUEENS, "green", 0),
            (MAR, QUEENS, "fhvhv", 10),
        ],
        classified=[
            (JAN, QUEENS, "app", 60),
            (JAN, None, "app", 20),
            (JAN, BRONX, "unknown", 20),
            (FEB, QUEENS, "other", 5),
        ],
    )


def test_monthly_counts_shares_and_coverage(con):
    rows = {row[0]: row[1:] for row in monthly(con).fetchall()}
    assert rows[JAN] == (80, 20, 0.2, 0.9, 1.0, 0.75)
    assert rows[FEB] == (100, None, None, 1.0, None, 1.0)
    assert rows[MAR] == (10, None, None, 1.0, None, 1.0)


def test_coverage_marks_missing_periods_with_null_trips(con):
    green = {row[0]: row for row in coverage(con, "month", since=JAN).fetchall() if row[1] == "green"}
    assert green[FEB][2:5] == (0, 1, None)
    assert green[MAR][2:5] == (1, 1, 0)


def test_borough_shares_start_at_the_split_and_leave_out_newark_and_other(con):
    assert ride_hail_share_by_borough(con).fetchall() == [
        (FEB, "Bronx", 100, 100, 100.0),
        (FEB, "Queens", 0, 50, 0.0),
        (MAR, "Queens", 10, 20, 50.0),
    ]


def test_yellow_by_borough_counts_nyc_zones_only(con):
    assert yellow_by_borough(con).fetchall() == [(2019, "Queens", 140)]


def test_monthly_gate_fails_low_missing_and_zero_denominator_services(con):
    rows = [row for row in gates(con, "month").fetchall() if row[0] >= JAN]
    assert rows == [(JAN, False, "yellow,app"), (FEB, False, "green"), (MAR, False, "green")]


def test_monthly_gate_passes_when_every_service_clears_the_threshold(con):
    assert gates(con, "month", threshold=0.7).fetchall()[-3][1:] == (True, "")


def yellow_year(year: int, months: int, known: int, unknown: int, bad_month: int | None = None) -> list[tuple]:
    rows = []
    for month in range(1, months + 1):
        known_trips = 0 if month == bad_month else known
        rows += [(date(year, month, 1), QUEENS, "yellow", known_trips), (date(year, month, 1), 264, "yellow", unknown)]
    return rows


def test_annual_gate_pools_months_and_needs_all_twelve():
    con = catalog(
        daily=yellow_year(2013, 12, known=99, unknown=1, bad_month=5)
        + yellow_year(2014, 12, known=90, unknown=10)
        + yellow_year(2015, 11, known=99, unknown=1),
        classified=[],
    )
    rows = gates(con, "year", ("yellow",), since=date(2013, 1, 1)).fetchall()
    assert rows == [
        (date(2013, 1, 1), True, ""),
        (date(2014, 1, 1), False, "yellow"),
        (date(2015, 1, 1), False, "yellow"),
    ]


def test_citywide_range_brackets_pre_split_months_and_meets_after(con):
    rows = {row[0]: row[1:] for row in citywide_ride_hail(con).fetchall()}
    low, high, share_low, share_high = rows[JAN]
    assert (low, high) == (80, 100)
    assert share_low == pytest.approx(100 * 80 / 190)
    assert share_high == pytest.approx(100 * 100 / 210)
    assert share_low <= share_high


def test_citywide_range_is_unavailable_when_a_service_month_is_missing(con):
    rows = {row[0]: row[1:] for row in citywide_ride_hail(con).fetchall()}
    assert rows[FEB] == (100, 100, None, None)
    assert rows[MAR] == (10, 10, 50.0, 50.0)
