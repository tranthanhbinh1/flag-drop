import json
from collections import defaultdict
from collections.abc import Sequence
from datetime import date

import duckdb
import pytest

from flag_drop.site_data import (
    SITE_EXTRACTS_DIR,
    main,
    recovery_monthly,
    ride_hail_share_monthly,
    ride_hail_yellow_annual,
)

QUEENS, BRONX, UNKNOWN_ZONE = 2, 3, 264


def catalog(daily: Sequence[tuple], classified: Sequence[tuple] = ()) -> duckdb.DuckDBPyConnection:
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
        create table ref.taxi_zones (location_id integer, borough varchar);
    """)
    con.executemany(
        "insert into ref.taxi_zones values (?, ?)",
        [(1, "EWR"), (QUEENS, "Queens"), (BRONX, "Bronx"), (UNKNOWN_ZONE, "Unknown")],
    )
    for table, rows in (("fct_trips_daily_zone", daily), ("fct_fhv_trips_monthly_classified", classified)):
        if rows:
            con.executemany(f"insert into gold.{table} values (?, ?, ?, ?)", rows)
    return con


def yellow(year: int, months: range, queens: int, bronx: int = 0, unknown: int = 0) -> list[tuple]:
    rows = []
    for month in months:
        start = date(year, month, 1)
        rows += [
            (start, QUEENS, "yellow", queens),
            (start, BRONX, "yellow", bronx),
            (start, UNKNOWN_ZONE, "yellow", unknown),
        ]
    return rows


@pytest.fixture
def annual() -> duckdb.DuckDBPyConnection:
    return catalog(
        yellow(2011, range(1, 13), queens=9, bronx=1)
        + yellow(2012, range(1, 12), queens=10)
        + yellow(2013, range(1, 5), queens=10)
        + yellow(2013, range(5, 6), queens=7, unknown=3)
        + yellow(2013, range(6, 13), queens=10)
    )


def by_key(payload: dict, *keys: str) -> dict:
    return {tuple(row[k] for k in keys): row for row in payload["rows"]}


def test_yellow_annual_flags_years_by_their_own_grain(annual):
    rows = by_key(ride_hail_yellow_annual(annual), "year", "geography")
    assert rows[2011, "citywide"] == {"year": 2011, "geography": "citywide", "trips": 120, "usable": True}
    assert rows[2011, "Bronx"]["trips"] == 12
    assert not rows[2012, "citywide"]["usable"]
    assert not rows[2012, "Queens"]["usable"]
    assert rows[2013, "citywide"]["usable"]
    assert rows[2013, "Queens"] == {"year": 2013, "geography": "Queens", "trips": 117, "usable": True}


def test_yellow_annual_counts_pickups_without_a_zone_citywide_only(annual):
    rows = by_key(ride_hail_yellow_annual(annual), "year", "geography")
    boroughs = sum(row["trips"] for (year, geography), row in rows.items() if year == 2013 and geography != "citywide")
    assert (rows[2013, "citywide"]["trips"], boroughs) == (120, 117)


def test_yellow_annual_rows_put_citywide_first_each_year(annual):
    geographies = [row["geography"] for row in ride_hail_yellow_annual(annual)["rows"] if row["year"] == 2011]
    assert geographies == ["citywide", "Bronx", "Queens"]


def test_yellow_annual_refuses_a_zone_in_two_boroughs(annual):
    annual.execute("insert into ref.taxi_zones values (?, ?)", [QUEENS, "Brooklyn"])
    with pytest.raises(ValueError, match="exceed the citywide total"):
        ride_hail_yellow_annual(annual)


def test_yellow_annual_refuses_a_citywide_total_that_drifts_from_the_fact(annual, monkeypatch):
    def drifted(con, grain, since):
        return con.sql("select date '2011-01-01' as period, 'yellow' as series, 12, 12, 119, 119, 1.0")

    monkeypatch.setattr("flag_drop.site_data.coverage", drifted)
    with pytest.raises(ValueError, match="citywide yellow differs"):
        ride_hail_yellow_annual(annual)


JAN, FEB, MAR = date(2019, 1, 1), date(2019, 2, 1), date(2019, 3, 1)


@pytest.fixture
def shares() -> duckdb.DuckDBPyConnection:
    return catalog(
        daily=[
            (JAN, QUEENS, "yellow", 50),
            (JAN, QUEENS, "green", 10),
            (FEB, QUEENS, "yellow", 50),
            (FEB, BRONX, "yellow", 10),
            (FEB, QUEENS, "green", 10),
            (FEB, BRONX, "green", 0),
            (FEB, QUEENS, "fhvhv", 40),
            (FEB, BRONX, "fhvhv", 40),
            (MAR, QUEENS, "yellow", 10),
            (MAR, UNKNOWN_ZONE, "yellow", 10),
            (MAR, QUEENS, "green", 5),
            (MAR, QUEENS, "fhvhv", 20),
        ],
        classified=[(JAN, QUEENS, "app", 30), (JAN, QUEENS, "unknown", 10)],
    )


def test_share_monthly_is_a_citywide_range_before_the_handover(shares):
    row = by_key(ride_hail_share_monthly(shares), "month", "geography")["2019-01", "citywide"]
    assert (row["ride_hail_low"], row["ride_hail_high"], row["usable"]) == (30, 40, True)
    assert row["share_low_pct"] == pytest.approx(100 * 30 / 90)
    assert row["share_high_pct"] == pytest.approx(100 * 40 / 100)


def test_share_monthly_has_single_borough_values_from_the_handover(shares):
    rows = by_key(ride_hail_share_monthly(shares), "month", "geography")
    assert not any(month == "2019-01" and geography != "citywide" for month, geography in rows)
    assert rows["2019-02", "citywide"]["share_low_pct"] == rows["2019-02", "citywide"]["share_high_pct"]
    bronx = rows["2019-02", "Bronx"]
    assert (bronx["ride_hail_low"], bronx["share_low_pct"], bronx["share_high_pct"], bronx["usable"]) == (
        40,
        80.0,
        80.0,
        True,
    )


def test_share_monthly_nulls_borough_shares_that_fail_the_gate_but_keeps_counts(shares):
    rows = by_key(ride_hail_share_monthly(shares), "month", "geography")
    queens = rows["2019-03", "Queens"]
    assert (queens["ride_hail_low"], queens["share_low_pct"], queens["share_high_pct"], queens["usable"]) == (
        20,
        None,
        None,
        False,
    )
    assert rows["2019-03", "citywide"]["share_low_pct"] == pytest.approx(100 * 20 / 45)


def test_share_monthly_marks_a_month_missing_a_service_unusable(shares):
    row = by_key(ride_hail_share_monthly(shares), "month", "geography")["2015-01", "citywide"]
    assert (row["share_low_pct"], row["usable"]) == (None, False)


def _committed(name: str) -> list[dict]:
    return json.loads((SITE_EXTRACTS_DIR / name).read_text())["rows"]


def test_committed_story_2_extracts_agree_with_monthly_trips():
    monthly = defaultdict(int)
    for row in _committed("monthly_trips.json"):
        monthly[row["month"], row["series"]] += row["trips"]

    for row in _committed("ride_hail_share_monthly.json"):
        if row["geography"] != "citywide":
            continue
        month = row["month"]
        assert row["ride_hail_low"] == monthly[month, "ride_hail"], month
        assert row["ride_hail_high"] == monthly[month, "ride_hail"] + monthly[month, "unknown_base"], month

    yellow_by_year, months_by_year = defaultdict(int), defaultdict(set)
    for (month, series), trips in monthly.items():
        if series == "yellow":
            yellow_by_year[int(month[:4])] += trips
            months_by_year[int(month[:4])].add(month)
    for row in _committed("ride_hail_yellow_annual.json"):
        if row["geography"] == "citywide":
            year = row["year"]
            assert row["trips"] == yellow_by_year[year], year
            assert row["usable"] == (len(months_by_year[year]) == 12), year


def test_committed_recovery_extract_agrees_with_monthly_trips():
    monthly = {(row["month"], row["series"]): row["trips"] for row in _committed("monthly_trips.json")}
    rows = _committed("recovery_monthly.json")
    for row in rows:
        if row["geography"] == "citywide":
            assert row["trips"] == monthly.get((row["month"], row["service"])), (row["month"], row["service"])
        if not row["usable"]:
            assert row["index"] is None, (row["month"], row["service"], row["geography"])
    breaks = {(row["month"], row["service"]) for row in rows if row["series_break"]}
    assert breaks == {("2026-06", "yellow")}


JAN19, FEB19, JAN20, FEB20 = date(2019, 1, 1), date(2019, 2, 1), date(2020, 1, 1), date(2020, 2, 1)


@pytest.fixture
def recovery() -> duckdb.DuckDBPyConnection:
    return catalog(
        daily=[
            (JAN19, QUEENS, "yellow", 3100),
            (JAN19, QUEENS, "green", 3100),
            (JAN19, QUEENS, "fhv", 6200),
            (FEB19, QUEENS, "yellow", 2800),
            (FEB19, QUEENS, "green", 2800),
            (FEB19, QUEENS, "fhvhv", 5600),
            (JAN20, QUEENS, "yellow", 6200),
            (JAN20, QUEENS, "green", 3100),
            (JAN20, QUEENS, "fhvhv", 3100),
            (FEB20, QUEENS, "yellow", 2900),
            (FEB20, BRONX, "green", 2900),
            (FEB20, QUEENS, "fhvhv", 2900),
        ],
        classified=[(JAN19, QUEENS, "app", 6200)],
    )


def test_recovery_rows_run_by_month_then_service_with_citywide_first(recovery):
    keys = [(r["month"], r["service"], r["geography"]) for r in recovery_monthly(recovery)["rows"]]
    assert keys[:4] == [
        ("2020-01", "yellow", "citywide"),
        ("2020-01", "yellow", "Bronx"),
        ("2020-01", "yellow", "Queens"),
        ("2020-01", "green", "citywide"),
    ]
    assert len(keys) == 2 * 3 * 3
    assert keys[-1] == ("2020-02", "ride_hail", "Queens")


def test_recovery_extract_carries_the_index_and_flags(recovery):
    payload = recovery_monthly(recovery)
    rows = by_key(payload, "month", "service", "geography")
    assert (payload["first_month"], payload["last_month"]) == ("2020-01", "2020-02")
    assert rows["2020-01", "yellow", "citywide"]["index"] == pytest.approx(200)
    assert rows["2020-01", "ride_hail", "citywide"]["index"] == pytest.approx(50)
    assert rows["2020-02", "green", "Queens"] == {
        "month": "2020-02",
        "service": "green",
        "geography": "Queens",
        "trips": 0,
        "index": 0,
        "usable": True,
        "series_break": False,
    }


def test_recovery_extract_refuses_citywide_trips_that_drift_from_monthly_trips(recovery, monkeypatch):
    def drifted(con):
        return {"rows": [{"month": "2020-01", "series": "yellow", "trips": 61}]}

    monkeypatch.setattr("flag_drop.site_data.monthly_trips", drifted)
    with pytest.raises(ValueError, match="recovery citywide trips differ"):
        recovery_monthly(recovery)


def test_main_rejects_unknown_extract_names_before_connecting():
    with pytest.raises(SystemExit, match="unknown extracts"):
        main(["recovery_monthy.json"])
