"""Site extract on a tiny in-memory Gold fact: grouping, ordering, and a file that parses back."""

import json
from datetime import date

import duckdb
import pytest

from flag_drop.site_data import monthly_trips, write_json


@pytest.fixture
def con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("create schema gold")
    con.execute(
        "create table gold.fct_trips_daily_zone (pickup_month date, pickup_date date, service varchar, trips bigint)"
    )
    con.executemany(
        "insert into gold.fct_trips_daily_zone values (?, ?, ?, ?)",
        [
            (date(2025, 2, 1), date(2025, 2, 3), "yellow", 5),
            (date(2025, 1, 1), date(2025, 1, 1), "yellow", 10),
            (date(2025, 1, 1), date(2025, 1, 2), "yellow", 15),  # two days -> one month
            (date(2025, 1, 1), date(2025, 1, 1), "fhvhv", 100),
            (date(2025, 1, 1), date(2025, 1, 1), "green", 7),
            # fhv is ride-hail through 2019-01 and joins fhvhv's series there; later it's car services.
            (date(2019, 1, 1), date(2019, 1, 1), "fhv", 20),
            (date(2019, 2, 1), date(2019, 2, 1), "fhv", 2),
            (date(2019, 2, 1), date(2019, 2, 1), "fhvhv", 30),
            (date(2025, 1, 1), date(2025, 1, 1), "fhv", 3),
        ],
    )
    return con


def test_monthly_trips_sums_days_into_months_by_series(con):
    payload = monthly_trips(con)
    assert payload["rows"] == [
        {"month": "2019-01", "series": "ride_hail", "trips": 20},
        {"month": "2019-02", "series": "car_service", "trips": 2},
        {"month": "2019-02", "series": "ride_hail", "trips": 30},
        {"month": "2025-01", "series": "car_service", "trips": 3},
        {"month": "2025-01", "series": "green", "trips": 7},
        {"month": "2025-01", "series": "ride_hail", "trips": 100},
        {"month": "2025-01", "series": "yellow", "trips": 25},
        {"month": "2025-02", "series": "yellow", "trips": 5},
    ]
    assert (payload["first_month"], payload["last_month"]) == ("2019-01", "2025-02")


def test_empty_fact_refuses_to_export():
    con = duckdb.connect()
    con.execute(
        "create schema gold; create table gold.fct_trips_daily_zone (pickup_month date, service varchar, trips bigint)"
    )
    with pytest.raises(ValueError, match="empty"):
        monthly_trips(con)


def test_written_file_round_trips(con, tmp_path):
    payload = monthly_trips(con)
    path = tmp_path / "extracts" / "monthly_trips.json"
    write_json(payload, path)
    assert json.loads(path.read_text()) == payload
