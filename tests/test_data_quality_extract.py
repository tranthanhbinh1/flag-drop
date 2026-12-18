from datetime import date

import duckdb
import pytest

from flag_drop.site_data import data_quality_monthly

QUALITY_COLUMNS = (
    "ds_partition_date date, service varchar, rows bigint, valid_trips bigint, flagged_trips bigint, "
    "non_positive_duration_trips bigint, non_positive_fare_trips bigint, out_of_period_trips bigint, "
    "passenger_count_invalid_trips bigint, passenger_count_missing_trips bigint, fare_unrecorded_trips bigint, "
    "distance_invalid_trips bigint, dropoff_unrecorded_trips bigint"
)
JAN, FEB = date(2025, 1, 1), date(2025, 2, 1)


@pytest.fixture
def gold() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"create schema gold; create table gold.fct_trip_quality_monthly ({QUALITY_COLUMNS})")
    con.execute("create table gold.fct_trips_daily_zone (pickup_month date, service varchar, trips bigint)")
    con.executemany(
        f"insert into gold.fct_trip_quality_monthly values ({', '.join('?' * 13)})",
        [
            (JAN, "yellow", 100, 90, 10, 6, 5, 1, 30, 20, 4, 8, 3),
            (JAN, "fhv", 50, 49, 1, 1, None, 0, None, None, 0, None, 7),
            (FEB, "yellow", 80, 80, 0, 0, 0, 0, 0, 0, 0, 0, 0),
        ],
    )
    con.executemany(
        "insert into gold.fct_trips_daily_zone values (?, ?, ?)",
        [(JAN, "yellow", 60), (JAN, "yellow", 30), (JAN, "fhv", 49), (FEB, "yellow", 80)],
    )
    return con


def test_rows_split_passenger_counts_into_missing_and_out_of_range(gold):
    payload = data_quality_monthly(gold)
    assert (payload["first_month"], payload["last_month"]) == ("2025-01", "2025-02")
    assert payload["rows"][1] == {
        "month": "2025-01",
        "service": "yellow",
        "rows": 100,
        "valid_trips": 90,
        "non_positive_duration": 6,
        "non_positive_fare": 5,
        "out_of_period": 1,
        "passenger_count_missing": 20,
        "passenger_count_out_of_range": 10,
        "fare_unrecorded": 4,
        "distance_invalid": 8,
        "dropoff_unrecorded": 3,
    }


def test_flags_a_service_never_records_stay_null(gold):
    fhv = data_quality_monthly(gold)["rows"][0]
    assert fhv["service"] == "fhv"
    assert (fhv["non_positive_fare"], fhv["passenger_count_missing"], fhv["distance_invalid"]) == (None, None, None)


def test_refuses_valid_trips_that_drift_from_the_daily_fact(gold):
    gold.execute("delete from gold.fct_trips_daily_zone where service = 'fhv'")
    with pytest.raises(ValueError, match="2025-01 fhv"):
        data_quality_monthly(gold)


def test_refuses_more_missing_passenger_counts_than_invalid_ones(gold):
    gold.execute("update gold.fct_trip_quality_monthly set passenger_count_missing_trips = 31 where rows = 100")
    with pytest.raises(ValueError, match="flags changed"):
        data_quality_monthly(gold)
