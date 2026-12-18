"""Ride-hail publication measurements for stories 2 and 3 (plan M4.0, M4.1c), computed from Gold at extract time.

Run as a module to compare with the M4.1a notebook tables in notebooks/fhv_review/.
"""

import sys
from datetime import date
from pathlib import Path
from typing import Literal

import duckdb

from flag_drop.utils.explore import connect

Grain = Literal["month", "year"]

SPLIT_MONTH = date(2019, 2, 1)
RIDE_HAIL_FIRST_MONTH = date(2015, 1, 1)
YELLOW_FIRST_MONTH = date(2011, 1, 1)
GATE_THRESHOLD = 0.95
PARTICIPANTS = ("yellow", "green", "app")
RECOVERY_FIRST_MONTH = date(2020, 1, 1)
BASELINE_YEAR = 2019
YELLOW_SERIES_BREAK = date(2026, 6, 1)
MIN_BASELINE_TRIPS = 1000
PUBLISHED_SERVICE = {"yellow": "yellow", "green": "green", "app": "ride_hail"}
NOTEBOOK_TABLES = Path(__file__).resolve().parents[2] / "notebooks" / "fhv_review"

SERIES = """
    select pickup_month as month, pickup_location_id as zone, class as series, sum(trips) as trips
    from gold.fct_fhv_trips_monthly_classified
    group by all
    union all
    select
        pickup_month,
        pickup_location_id,
        if(service = 'fhvhv', 'app', service),
        sum(trips)
    from gold.fct_trips_daily_zone
    where service in ('yellow', 'green') or (service = 'fhvhv' and pickup_month >= $split)
    group by all
"""

COVERAGE = f"""
    with
        series as ({SERIES}),
        periods as (
            select distinct date_trunc($grain, month::date)::date as period
            from (
                select unnest(generate_series(
                    $since::timestamp, (select max(month) from series)::timestamp, interval 1 month
                )) as month
            )
        ),
        observed as (
            select
                date_trunc($grain, month)::date as period,
                series,
                count(distinct month) as months_present,
                sum(trips) as trips,
                coalesce(sum(trips) filter (where zone between 1 and 263), 0) as known_trips
            from series
            where month >= $since
            group by all
        )
    select
        period,
        series,
        coalesce(months_present, 0) as months_present,
        if($grain = 'year', 12, 1) as months_in_period,
        trips,
        known_trips,
        known_trips / nullif(trips, 0) as known_share
    from periods
    cross join (select distinct series from series)
    left join observed using (period, series)
"""


def coverage(
    con: duckdb.DuckDBPyConnection, grain: Grain, since: date = RIDE_HAIL_FIRST_MONTH
) -> duckdb.DuckDBPyRelation:
    """Known pickup share (zones 1-263, Newark included) per period and series, with every calendar period
    from `since` to the latest month present. A missing period has null `trips`; `months_present` counts the
    months of the period that have data."""
    return con.sql(
        f"{COVERAGE} order by period, series",
        params={"split": SPLIT_MONTH, "grain": grain, "since": since},
    )


def monthly(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyRelation:
    """Monthly app and unknown-base trips, unknown share (null from SPLIT_MONTH, where M4.0 leaves it undefined)
    and known pickup share for yellow, green and app."""
    return con.sql(
        f"""
        with coverage as ({COVERAGE})
        select
            period as month,
            sum(trips) filter (where series = 'app') as app_trips,
            sum(trips) filter (where series = 'unknown') as unknown_trips,
            if(
                period < $split,
                sum(trips) filter (where series = 'unknown')
                / nullif(sum(trips) filter (where series in ('app', 'other', 'unknown')), 0),
                null
            ) as unknown_share,
            max(known_share) filter (where series = 'yellow') as yellow_coverage,
            max(known_share) filter (where series = 'green') as green_coverage,
            max(known_share) filter (where series = 'app') as app_coverage
        from coverage
        group by period
        order by period
        """,
        params={"split": SPLIT_MONTH, "grain": "month", "since": RIDE_HAIL_FIRST_MONTH},
    )


def gates(
    con: duckdb.DuckDBPyConnection,
    grain: Grain,
    services: tuple[str, ...] = PARTICIPANTS,
    threshold: float = GATE_THRESHOLD,
    since: date = RIDE_HAIL_FIRST_MONTH,
) -> duckdb.DuckDBPyRelation:
    """The M4.0 pickup gate: one row per period, ordered by period, with `period`, `usable` (bool) and `failed`
    (the failing services in `services` order, comma-separated, '' when none).

    A service fails a period when its known pickup share is below `threshold` (unrounded), when its share is
    null (no trips or a zero denominator), or when the period is missing any of its months. `usable` is true
    only when no service fails.
    """
    return con.sql(
        f"""
        with
            coverage as ({COVERAGE}),
            checked as (
                select
                    p.period,
                    s.service,
                    coalesce(
                        c.known_share >= $threshold and c.months_present = c.months_in_period, false
                    ) as passes
                from (select distinct period from coverage) as p
                cross join unnest($services) as s(service)
                left join coverage as c on c.period = p.period and c.series = s.service
            )
        select
            period,
            bool_and(passes) as usable,
            coalesce(
                string_agg(service, ',' order by list_position($services, service)) filter (where not passes),
                ''
            ) as failed
        from checked
        group by period
        order by period
        """,
        params={
            "split": SPLIT_MONTH,
            "grain": grain,
            "since": since,
            "services": list(services),
            "threshold": threshold,
        },
    )


def citywide_ride_hail(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyRelation:
    """Story 2.3, monthly from RIDE_HAIL_FIRST_MONTH, ordered by month: `month`, `ride_hail_low` (A),
    `ride_hail_high` (A + U), `share_low_pct` (100 A / D) and `share_high_pct` (100 (A + U) / (D + U)).

    A is app trips, U unknown-base FHV trips (none from SPLIT_MONTH, so the bounds meet) and D yellow + green + A,
    over all pickups, known zone or not. A month missing yellow, green or app is unavailable: shares are null,
    never computed from a partial denominator. A measured zero is data.
    """
    return con.sql(
        f"""
        with
            coverage as ({COVERAGE}),
            totals as (
                select
                    period as month,
                    count(trips) filter (where series in ('yellow', 'green', 'app')) = 3 as available,
                    sum(trips) filter (where series = 'app') as app,
                    coalesce(sum(trips) filter (where series = 'unknown'), 0) as unknown,
                    sum(trips) filter (where series in ('yellow', 'green', 'app')) as denominator
                from coverage
                group by period
            )
        select
            month,
            app as ride_hail_low,
            app + unknown as ride_hail_high,
            if(available, 100 * app / nullif(denominator, 0), null) as share_low_pct,
            if(available, 100 * (app + unknown) / nullif(denominator + unknown, 0), null) as share_high_pct
        from totals
        order by month
        """,
        params={"split": SPLIT_MONTH, "grain": "month", "since": RIDE_HAIL_FIRST_MONTH},
    )


def ride_hail_share_by_borough(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyRelation:
    """Story 2.4, monthly from SPLIT_MONTH: ride-hail trips, the yellow + green + ride-hail denominator and the
    share by NYC pickup borough (zones 2-263, Newark excluded). Join `gates(con, 'month')` before publishing."""
    return con.sql(
        f"""
        with series as ({SERIES})
        select
            s.month,
            z.borough,
            sum(if(s.series = 'app', s.trips, 0)) as ride_hail_trips,
            sum(if(s.series in ('yellow', 'green', 'app'), s.trips, 0)) as all_trips,
            100 * ride_hail_trips / nullif(all_trips, 0) as ride_hail_share_pct
        from series as s
        join ref.taxi_zones as z on s.zone = z.location_id
        where s.month >= $split and z.location_id between 2 and 263
        group by all
        order by s.month, z.borough
        """,
        params={"split": SPLIT_MONTH},
    )


def yellow_by_borough(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyRelation:
    """Story 2.2: annual yellow pickups by NYC borough from YELLOW_FIRST_MONTH. Join
    `gates(con, 'year', ('yellow',), since=YELLOW_FIRST_MONTH)` before publishing."""
    return con.sql(
        """
        select year(d.pickup_month) as year, z.borough, sum(d.trips) as trips
        from gold.fct_trips_daily_zone as d
        join ref.taxi_zones as z on d.pickup_location_id = z.location_id
        where d.service = 'yellow' and d.pickup_month >= $since and z.location_id between 2 and 263
        group by all
        order by year, z.borough
        """,
        params={"since": YELLOW_FIRST_MONTH},
    )


RECOVERY_COUNTS = f"""
    with
        series as ({SERIES}),
        participants as (select * from series where series in ('yellow', 'green', 'app')),
        present as (select distinct month, series from participants),
        months as (
            select unnest(generate_series(
                make_date($baseline_year, 1, 1)::timestamp,
                (select max(month) from participants)::timestamp,
                interval 1 month
            ))::date as month
        ),
        geographies as (
            select 'citywide' as geography
            union
            select borough from ref.taxi_zones where location_id between 2 and 263
        ),
        counted as (
            select month, series, 'citywide' as geography, sum(trips) as trips
            from participants
            group by all
            union all
            select p.month, p.series, z.borough, sum(p.trips)
            from participants as p
            join ref.taxi_zones as z on p.zone = z.location_id
            where z.location_id between 2 and 263
            group by all
        ),
        grid as (
            select
                m.month,
                s.series,
                g.geography,
                if(p.series is null, null, coalesce(c.trips, 0)) as trips,
                day(last_day(m.month)) as days
            from months as m
            cross join unnest(['yellow', 'green', 'app']) as s(series)
            cross join geographies as g
            left join present as p on p.month = m.month and p.series = s.series
            left join counted as c on c.month = m.month and c.series = s.series and c.geography = g.geography
        )
    select
        current.month,
        current.series,
        current.geography,
        current.trips,
        current.days,
        baseline.trips as baseline_trips,
        baseline.days as baseline_days
    from grid as current
    join grid as baseline
        on baseline.series = current.series
        and baseline.geography = current.geography
        and baseline.month = make_date($baseline_year, month(current.month), 1)
    where current.month >= $first
"""


def recovery_counts(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyRelation:
    """Story 3 inputs, monthly from RECOVERY_FIRST_MONTH for yellow, green and app, citywide (every pickup) and
    by NYC borough (zones 2-263): trips and calendar days in the month and in the same month of BASELINE_YEAR.
    `trips` is null when the service has no data that month and 0 when it has data but none in the geography."""
    return con.sql(
        f"{RECOVERY_COUNTS} order by current.month, current.series, current.geography",
        params={"split": SPLIT_MONTH, "baseline_year": BASELINE_YEAR, "first": RECOVERY_FIRST_MONTH},
    )


def daily_rate_index(trips: int | None, days: int, baseline_trips: int | None, baseline_days: int) -> float | None:
    if trips is None or not baseline_trips:
        return None
    return 100 * (trips / days) / (baseline_trips / baseline_days)


def recovery_index(con: duckdb.DuckDBPyConnection) -> list[dict]:
    """Story 3 rows: month x published service x geography. Citywide rows are always `usable`; a borough row is
    usable only when the service's own pickup gate passes in the month and in its baseline month and the
    baseline month has at least MIN_BASELINE_TRIPS trips; its `index` is null otherwise. `series_break` marks the
    first yellow month after the 2026-06 reporting change."""
    usable = {
        (series, period): passes
        for series in PUBLISHED_SERVICE
        for period, passes, _ in gates(con, "month", (series,), since=date(BASELINE_YEAR, 1, 1)).fetchall()
    }
    rows = []
    for month, series, geography, trips, days, baseline_trips, baseline_days in recovery_counts(con).fetchall():
        baseline_month = date(BASELINE_YEAR, month.month, 1)
        gated = geography == "citywide" or (
            usable.get((series, month), False)
            and usable.get((series, baseline_month), False)
            and (baseline_trips or 0) >= MIN_BASELINE_TRIPS
        )
        rows.append(
            {
                "month": month,
                "service": PUBLISHED_SERVICE[series],
                "geography": geography,
                "trips": trips,
                "index": daily_rate_index(trips, days, baseline_trips, baseline_days) if gated else None,
                "usable": gated,
                "series_break": series == "yellow" and month == YELLOW_SERIES_BREAK,
            }
        )
    return rows


def mismatches(
    con: duckdb.DuckDBPyConnection,
    actual: duckdb.DuckDBPyRelation,
    expected_csv: Path,
    keys: dict[str, str],
    exact: dict[str, str],
    approx: dict[str, str],
    expected_filter: str = "true",
) -> int:
    """Rows that differ between `actual` and a notebook CSV, joined on `keys` (actual -> CSV column names), over
    the CSV's months only. `exact` columns compare as text with null equal to ''; `approx` within 1e-12."""
    actual.create_view("actual", replace=True)
    on = " and ".join(f"a.{a} is not distinct from e.{e}" for a, e in keys.items())
    differs = [f"coalesce(a.{a}::varchar, '') <> coalesce(e.{e}::varchar, '')" for a, e in exact.items()] + [
        f"(a.{a} is null) <> (e.{e} is null) or abs(a.{a} - e.{e}) > 1e-12" for a, e in approx.items()
    ]
    month = next(iter(keys))
    [(count,)] = con.execute(
        f"""
        with expected as (select * from read_csv($path, header = true) where {expected_filter})
        select count(*)
        from (select * from actual where {month} between (select min(m) from expected)
                                                       and (select max(m) from expected)) as a
        full join expected as e on {on}
        where a.{month} is null or e.m is null or {" or ".join(differs)}
        """,
        {"path": str(expected_csv)},
    ).fetchall()
    return count


def main() -> None:
    con = connect(verbose=False)
    checks = {
        "monthly.csv": mismatches(
            con,
            monthly(con),
            NOTEBOOK_TABLES / "monthly.csv",
            keys={"month": "m"},
            exact={"app_trips": "app", "unknown_trips": "unresolved"},
            approx={
                "unknown_share": "unknown_share",
                "yellow_coverage": "yellow_cov",
                "green_coverage": "green_cov",
                "app_coverage": "app_cov",
            },
        ),
        "gates.csv (0.95)": mismatches(
            con,
            gates(con, "month"),
            NOTEBOOK_TABLES / "gates.csv",
            keys={"period": "m"},
            exact={"usable": "usable", "failed": "failed"},
            approx={},
            expected_filter="threshold = 0.95",
        ),
        "boroughs.csv (from 2019-02)": mismatches(
            con,
            ride_hail_share_by_borough(con),
            NOTEBOOK_TABLES / "boroughs.csv",
            keys={"month": "m", "borough": "borough"},
            exact={"ride_hail_trips": "a", "all_trips": "d"},
            approx={"ride_hail_share_pct": "lower_pct"},
            expected_filter=f"m >= date '{SPLIT_MONTH}'",
        ),
    }
    for name, count in checks.items():
        print(f"{name}: {count} mismatched rows")
    if any(checks.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
