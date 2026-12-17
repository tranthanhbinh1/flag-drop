import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from flag_drop.site_data import (
    AFTER_YEAR,
    BEFORE_YEAR,
    EXTRACTS,
    HOURLY_SERVICES,
    SITE_EXTRACTS_DIR,
    congestion_hourly,
    congestion_monthly,
    congestion_zones,
    monthly_trips,
    write_json,
)

GOLD_TABLES = """
    create schema gold;
    create table gold.fct_trips_daily_zone (
        pickup_month date, pickup_date date, pickup_location_id integer, service varchar, trips bigint
    );
    create table gold.fct_fhv_trips_monthly_classified (
        pickup_month date, pickup_location_id integer, class varchar, trips bigint
    );
"""


@pytest.fixture
def con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(GOLD_TABLES)
    con.executemany(
        "insert into gold.fct_trips_daily_zone values (?, ?, ?, ?, ?)",
        [
            (date(2025, 2, 1), date(2025, 2, 3), 161, "yellow", 5),
            (date(2025, 1, 1), date(2025, 1, 1), 161, "yellow", 10),
            (date(2025, 1, 1), date(2025, 1, 2), 161, "yellow", 15),
            (date(2025, 1, 1), date(2025, 1, 1), 161, "fhvhv", 100),
            (date(2025, 1, 1), date(2025, 1, 1), 161, "green", 7),
            (date(2019, 1, 1), date(2019, 1, 1), 161, "fhv", 20),
            (date(2019, 2, 1), date(2019, 2, 1), 161, "fhv", 2),
            (date(2019, 2, 1), date(2019, 2, 1), 161, "fhvhv", 30),
            (date(2025, 1, 1), date(2025, 1, 1), 161, "fhv", 3),
        ],
    )
    con.executemany(
        "insert into gold.fct_fhv_trips_monthly_classified values (?, ?, ?, ?)",
        [
            (date(2019, 1, 1), 161, "app", 12),
            (date(2019, 1, 1), 161, "unknown", 8),
            (date(2019, 2, 1), 161, "other", 2),
            (date(2025, 1, 1), 161, "other", 3),
        ],
    )
    return con


def test_monthly_trips_splits_fhv_by_class_before_the_handover(con):
    payload = monthly_trips(con)
    assert payload["rows"] == [
        {"month": "2019-01", "series": "ride_hail", "trips": 12},
        {"month": "2019-01", "series": "unknown_base", "trips": 8},
        {"month": "2019-02", "series": "car_service", "trips": 2},
        {"month": "2019-02", "series": "ride_hail", "trips": 30},
        {"month": "2025-01", "series": "car_service", "trips": 3},
        {"month": "2025-01", "series": "green", "trips": 7},
        {"month": "2025-01", "series": "ride_hail", "trips": 100},
        {"month": "2025-01", "series": "yellow", "trips": 25},
        {"month": "2025-02", "series": "yellow", "trips": 5},
    ]
    assert (payload["first_month"], payload["last_month"]) == ("2019-01", "2025-02")


def test_monthly_trips_keeps_the_headline_total(con):
    extract = sum(row["trips"] for row in monthly_trips(con)["rows"])
    assert extract == con.execute("select sum(trips) from gold.fct_trips_daily_zone").fetchone()[0]


def test_monthly_trips_refuses_a_stale_history_mart(con):
    con.execute("delete from gold.fct_fhv_trips_monthly_classified where class = 'unknown'")
    with pytest.raises(ValueError, match="2019-01"):
        monthly_trips(con)


def test_empty_fact_refuses_to_export():
    con = duckdb.connect()
    con.execute(GOLD_TABLES)
    with pytest.raises(ValueError, match="empty"):
        monthly_trips(con)


def test_written_file_round_trips(con, tmp_path):
    payload = monthly_trips(con)
    path = tmp_path / "extracts" / "monthly_trips.json"
    write_json(payload, path)
    assert json.loads(path.read_text()) == payload


HOURLY_COLUMNS = (
    "pickup_month date, pickup_hour tinyint, day_type varchar, pickup_area varchar, dropoff_area varchar, "
    "service varchar, trips bigint, trips_with_distance bigint, trip_miles double, "
    "trip_duration_min_with_distance double, trips_with_fare bigint, "
    "fare_amount double, driver_pay double, cbd_congestion_fee double, cbd_charged_trips bigint"
)


@pytest.fixture
def story() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"create schema gold; create table gold.fct_trips_hourly_area ({HOURLY_COLUMNS})")
    filler = [
        (date(y, m, 1), 3, "weekend", "outside", "outside", "green", 1, 1, 1.0, 3.0, 1, 5.0, None, None, 0)
        for y in (2024, 2025)
        for m in range(1, 13)
    ]
    rows = [
        (date(2022, 12, 1), 8, "weekday", "inside", "inside", "yellow", 50, 50, 50.0, 400.0, 50, 600.0, None, None, 0),
        (date(2025, 1, 1), 8, "weekday", "inside", "inside", "yellow", 10, 9, 10.0, 75.5, 10, 120.4, None, 7.5, 10),
        (date(2025, 1, 1), 8, "weekday", "outside", "inside", "fhvhv", 20, 20, 80.0, 400.0, 20, 500.0, 350.0, 30.0, 20),
        (date(2025, 1, 1), 9, "weekday", "boundary", "inside", "fhvhv", 5, 5, 10.0, 60.0, 5, 90.0, 60.0, 7.5, 5),
        (date(2025, 1, 1), 8, "weekday", "inside", "boundary", "fhvhv", 4, 4, 8.0, 40.0, 4, 60.0, 40.0, 6.0, 4),
        (date(2025, 1, 1), 8, "weekday", "outside", "unknown", "fhvhv", 3, 3, 9.0, 30.0, 3, 45.0, 30.0, 0.0, 0),
        (date(2024, 1, 1), 8, "weekday", "outside", "inside", "fhvhv", 7, 7, 28.0, 120.0, 7, 140.0, 100.0, None, 0),
    ]
    con.executemany(f"insert into gold.fct_trips_hourly_area values ({', '.join('?' * 15)})", filler + rows)
    con.execute(
        "create table gold.fct_trips_daily_zone (pickup_month date, pickup_location_id integer, service varchar, "
        "trips bigint)"
    )
    con.executemany(
        "insert into gold.fct_trips_daily_zone values (?, ?, ?, ?)",
        [
            (date(2024, 3, 1), 161, "yellow", 10),
            (date(2024, 4, 1), 161, "yellow", 5),
            (date(2025, 3, 1), 161, "yellow", 12),
            (date(2025, 3, 1), 161, "fhvhv", 40),
            (date(2023, 3, 1), 161, "yellow", 99),
            (date(2025, 3, 1), 264, "yellow", 8),
            (date(2025, 3, 1), None, "yellow", 8),
        ],
    )
    return con


def test_congestion_monthly_sums_by_flow(story):
    payload = congestion_monthly(story)
    jan = {(r["service"], r["flow"]): r for r in payload["rows"] if r["month"] == "2025-01"}

    assert payload["first_month"] == "2024-01"
    assert set(jan) == {
        ("yellow", "within"),
        ("fhvhv", "into"),
        ("fhvhv", "out_of"),
        ("fhvhv", "elsewhere"),
        ("green", "elsewhere"),
    }
    assert jan["fhvhv", "into"]["trips"] == 25
    assert jan["fhvhv", "into"]["cbd_fee"] == 38
    assert jan["fhvhv", "out_of"]["trips"] == 4
    assert jan["yellow", "within"]["trip_minutes"] == 76
    assert (jan["yellow", "within"]["trips"], jan["yellow", "within"]["trips_with_distance"]) == (10, 9)
    assert jan["yellow", "within"]["driver_pay"] is None


def test_congestion_hourly_compares_full_years(story):
    payload = congestion_hourly(story)
    rows = payload["rows"]

    assert (payload["first_month"], payload["last_month"]) == ("2024-01", "2025-12")
    assert {r["service"] for r in rows} == {"yellow", "fhvhv"}
    assert {r["year"] for r in rows} == {2024, 2025}
    into_8am = [r for r in rows if (r["year"], r["hour"], r["flow"], r["service"]) == (2025, 8, "into", "fhvhv")]
    assert [r["trips"] for r in into_8am] == [20]


def test_congestion_hourly_refuses_an_incomplete_year(story):
    story.execute("delete from gold.fct_trips_hourly_area where pickup_month = '2025-12-01'")
    with pytest.raises(ValueError, match="isn't complete"):
        congestion_hourly(story)


def test_congestion_zones_puts_the_years_side_by_side(story):
    rows = congestion_zones(story)["rows"]
    assert rows == [
        {"location_id": 161, "service": "fhvhv", "trips_before": None, "trips_after": 40},
        {"location_id": 161, "service": "yellow", "trips_before": 15, "trips_after": 12},
    ]


def test_every_extract_has_a_builder_and_a_deploy_check():
    check = (Path(__file__).resolve().parents[1] / "tools" / "check_site_extracts.mjs").read_text()
    for name in EXTRACTS:
        assert f"site/extracts/{name}" in check


def _committed(name: str) -> list[dict]:
    return json.loads((SITE_EXTRACTS_DIR / name).read_text())["rows"]


def test_committed_congestion_extracts_agree():
    """The page derives one story from two files: both years complete, and the same trips in each."""
    monthly, hourly = _committed("congestion_monthly.json"), _committed("congestion_hourly.json")
    flows = ("into", "within", "out_of", "elsewhere")
    for service in HOURLY_SERVICES:
        for year in (BEFORE_YEAR, AFTER_YEAR):
            for flow in flows:
                key = (service, year, flow)
                months = [r for r in monthly if (r["service"], int(r["month"][:4]), r["flow"]) == key]
                hours = [r for r in hourly if (r["service"], r["year"], r["flow"]) == key]
                assert sorted(r["month"][5:] for r in months) == [f"{m:02d}" for m in range(1, 13)], key
                for day in ("weekday", "weekend"):
                    assert sorted(r["hour"] for r in hours if r["day_type"] == day) == list(range(24)), (key, day)
                assert sum(r["trips"] for r in months) == sum(r["trips"] for r in hours), key
