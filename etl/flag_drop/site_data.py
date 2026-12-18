import json
import sys
from pathlib import Path

import duckdb

from flag_drop.ride_hail import (
    PUBLISHED_SERVICE,
    SERIES,
    SPLIT_MONTH,
    YELLOW_FIRST_MONTH,
    citywide_ride_hail,
    coverage,
    gates,
    recovery_index,
    ride_hail_share_by_borough,
    yellow_by_borough,
)
from flag_drop.utils.explore import connect

SITE_EXTRACTS_DIR = Path(__file__).resolve().parents[2] / "site" / "extracts"


MONTHLY_TRIPS = f"""
    with series as ({SERIES})
    select
        strftime(month, '%Y-%m') as month,
        case series
            when 'app' then 'ride_hail'
            when 'unknown' then 'unknown_base'
            when 'other' then 'car_service'
            else series
        end as series,
        sum(trips)::bigint as trips
    from series
    group by all
"""


def monthly_trips(con: duckdb.DuckDBPyConnection) -> dict:
    """Valid trips per pickup month and chart series, reconciled to the Gold fact month by month.

    Series: `yellow`, `green`, `ride_hail` (classified app trips before SPLIT_MONTH, then fhvhv), `unknown_base`
    (fhv trips from unidentified dispatch bases, before SPLIT_MONTH only) and `car_service` (fhv from SPLIT_MONTH:
    counted in totals, not charted). Plan M4.0 and M4.2.
    """
    params = {"split": SPLIT_MONTH}
    rows = con.execute(f"{MONTHLY_TRIPS} order by month, series", params).fetchall()
    if not rows:
        raise ValueError("gold.fct_trips_daily_zone is empty: build Gold before exporting site data")
    unreconciled = con.execute(
        f"""
        with
            extract as (select month, sum(trips) as trips from ({MONTHLY_TRIPS}) group by month),
            daily as (
                select strftime(pickup_month, '%Y-%m') as month, sum(trips) as trips
                from gold.fct_trips_daily_zone
                group by month
            )
        select month
        from extract
        full join daily using (month)
        where coalesce(extract.trips, 0) <> coalesce(daily.trips, 0)
        order by month
        """,
        params,
    ).fetchall()
    if unreconciled:
        months = ", ".join(m for (m,) in unreconciled)
        raise ValueError(
            f"monthly_trips differs from gold.fct_trips_daily_zone in {months}: "
            "refresh the FHV history marts (refresh_fhv_history) and rerun"
        )
    return {
        "source": "NYC TLC trip records via Flag Drop Gold (fct_trips_daily_zone, fct_fhv_trips_monthly_classified)",
        "first_month": rows[0][0],
        "last_month": rows[-1][0],
        "rows": [{"month": m, "series": s, "trips": t} for m, s, t in rows],
    }


BEFORE_YEAR, AFTER_YEAR = 2024, 2025
CONGESTION_MONTHLY_FROM = "2023-01"
HOURLY_SERVICES = ("yellow", "fhvhv")

FLOW = """
    case
        when pickup_area = 'inside' and dropoff_area = 'inside' then 'within'
        when dropoff_area = 'inside' then 'into'
        when pickup_area = 'inside' then 'out_of'
        else 'elsewhere'
    end
"""


def _payload(source: str, first_month: str, last_month: str, columns: list[str], rows: list[tuple]) -> dict:
    if not rows:
        raise ValueError(f"{source} returned no rows: build Gold before exporting site data")
    return {
        "source": f"NYC TLC trip records via Flag Drop Gold ({source})",
        "first_month": first_month,
        "last_month": last_month,
        "rows": [dict(zip(columns, row, strict=True)) for row in rows],
    }


def _query(con: duckdb.DuckDBPyConnection, sql: str, params: dict) -> tuple[list[str], list[tuple]]:
    result = con.execute(sql, params)
    return [d[0] for d in result.description], result.fetchall()


def congestion_monthly(con: duckdb.DuckDBPyConnection) -> dict:
    """Month x service x flow, CONGESTION_MONTHLY_FROM onward: sums only, so the page divides them itself.

    Miles and their minutes cover trips_with_distance only (minutes per mile = trip_minutes / trip_miles; none
    for fhv); average fare, fee and driver pay are over trips_with_fare.
    Money and distance are rounded to whole units (sums of thousands of trips or more, mostly).
    """
    columns, rows = _query(
        con,
        f"""
        select
            strftime(pickup_month, '%Y-%m') as month,
            service,
            {FLOW} as flow,
            sum(trips)::bigint as trips,
            sum(trips_with_distance)::bigint as trips_with_distance,
            round(sum(trip_miles))::bigint as trip_miles,
            round(sum(trip_duration_min_with_distance))::bigint as trip_minutes,
            sum(trips_with_fare)::bigint as trips_with_fare,
            round(sum(fare_amount))::bigint as fare,
            round(sum(driver_pay))::bigint as driver_pay,
            round(sum(cbd_congestion_fee))::bigint as cbd_fee,
            sum(cbd_charged_trips)::bigint as cbd_charged_trips
        from gold.fct_trips_hourly_area
        where pickup_month >= cast($from || '-01' as date)
        group by all
        order by month, service, flow
        """,
        {"from": CONGESTION_MONTHLY_FROM},
    )
    first, last = (rows[0][0], rows[-1][0]) if rows else ("", "")
    return _payload("fct_trips_hourly_area", first, last, columns, rows)


def congestion_hourly(con: duckdb.DuckDBPyConnection) -> dict:
    """BEFORE_YEAR vs AFTER_YEAR x weekday/weekend x pickup hour x service x flow.

    Trips, and miles with their minutes over trips_with_distance (as in congestion_monthly).
    """
    months = con.execute(
        "select count(distinct pickup_month) from gold.fct_trips_hourly_area where year(pickup_month) = $year",
        {"year": AFTER_YEAR},
    ).fetchone()
    if not months or months[0] < 12:
        raise ValueError(f"{AFTER_YEAR} isn't complete in gold.fct_trips_hourly_area: the years wouldn't compare")
    columns, rows = _query(
        con,
        f"""
        select
            year(pickup_month)::int as year,
            day_type,
            pickup_hour::int as hour,
            service,
            {FLOW} as flow,
            sum(trips)::bigint as trips,
            sum(trips_with_distance)::bigint as trips_with_distance,
            round(sum(trip_miles))::bigint as trip_miles,
            round(sum(trip_duration_min_with_distance))::bigint as trip_minutes
        from gold.fct_trips_hourly_area
        where year(pickup_month) in ($before, $after) and list_contains($services, service)
        group by all
        order by year, day_type, hour, service, flow
        """,
        {"before": BEFORE_YEAR, "after": AFTER_YEAR, "services": list(HOURLY_SERVICES)},
    )
    return _payload("fct_trips_hourly_area", f"{BEFORE_YEAR}-01", f"{AFTER_YEAR}-12", columns, rows)


def congestion_zones(con: duckdb.DuckDBPyConnection) -> dict:
    """Pickups per taxi zone and service, BEFORE_YEAR and AFTER_YEAR side by side, for the map.

    Zones 1-263 only: 264/265 (unknown, outside NYC) have no outline.
    """
    columns, rows = _query(
        con,
        """
        select
            pickup_location_id as location_id,
            service,
            sum(trips) filter (where year(pickup_month) = $before)::bigint as trips_before,
            sum(trips) filter (where year(pickup_month) = $after)::bigint as trips_after
        from gold.fct_trips_daily_zone
        where year(pickup_month) in ($before, $after) and pickup_location_id between 1 and 263
        group by all
        order by location_id, service
        """,
        {"before": BEFORE_YEAR, "after": AFTER_YEAR},
    )
    return _payload("fct_trips_daily_zone", f"{BEFORE_YEAR}-01", f"{AFTER_YEAR}-12", columns, rows)


CITYWIDE = "citywide"


def _geography_order(row: tuple) -> tuple:
    return row[0], row[1] != CITYWIDE, row[1]


def ride_hail_yellow_annual(con: duckdb.DuckDBPyConnection) -> dict:
    """Story 2.1 and 2.2: annual yellow pickups, citywide and by NYC borough, from YELLOW_FIRST_MONTH.

    `usable` is the M4.0 rule at the published grain: all 12 months for citywide, the annual pickup gate for a
    borough. Citywide counts every pickup, known zone or not, and is reconciled to the daily fact before writing.
    """
    citywide = {
        period.year: (trips, months == 12)
        for period, series, months, _, trips, _, _ in coverage(con, "year", since=YELLOW_FIRST_MONTH).fetchall()
        if series == "yellow"
    }
    direct = dict(
        con.execute(
            """
            select year(pickup_month), sum(trips)
            from gold.fct_trips_daily_zone
            where service = 'yellow' and pickup_month >= $since
            group by 1
            """,
            {"since": YELLOW_FIRST_MONTH},
        ).fetchall()
    )
    unreconciled = sorted(y for y in citywide.keys() | direct.keys() if citywide.get(y, (None,))[0] != direct.get(y))
    if unreconciled:
        raise ValueError(f"citywide yellow differs from gold.fct_trips_daily_zone in {unreconciled}")

    usable_years = {
        period.year: usable
        for period, usable, _ in gates(con, "year", ("yellow",), since=YELLOW_FIRST_MONTH).fetchall()
    }
    boroughs = yellow_by_borough(con).fetchall()
    for year, total in direct.items():
        in_boroughs = sum(trips for y, _, trips in boroughs if y == year)
        if in_boroughs > total:
            raise ValueError(f"yellow borough trips exceed the citywide total in {year}")

    rows = sorted(
        [(year, CITYWIDE, trips, usable) for year, (trips, usable) in citywide.items()]
        + [(year, borough, trips, usable_years.get(year, False)) for year, borough, trips in boroughs],
        key=_geography_order,
    )
    last_month = con.execute(
        "select strftime(max(pickup_month), '%Y-%m') from gold.fct_trips_daily_zone where service = 'yellow'"
    ).fetchall()[0][0]
    return _payload(
        "fct_trips_daily_zone",
        f"{YELLOW_FIRST_MONTH:%Y-%m}",
        last_month,
        ["year", "geography", "trips", "usable"],
        rows,
    )


def ride_hail_share_monthly(con: duckdb.DuckDBPyConnection) -> dict:
    """Story 2.3 and 2.4: ride-hail share of yellow + green + ride-hail trips, monthly.

    Citywide from 2015 as a range (`*_low` counts classified app trips, `*_high` adds unidentified bases; they meet
    from the handover), unusable only when a service month is missing. Boroughs from the handover, single values,
    `usable` from the monthly pickup gate. Shares are null whenever a row is unusable (plan M4.0).
    """
    citywide = [
        (f"{month:%Y-%m}", CITYWIDE, low, high, share_low, share_high, share_low is not None)
        for month, low, high, share_low, share_high in citywide_ride_hail(con).fetchall()
    ]
    usable_months = {period: usable for period, usable, _ in gates(con, "month").fetchall()}
    boroughs = []
    for month, borough, ride_hail, _, share in ride_hail_share_by_borough(con).fetchall():
        usable = usable_months.get(month, False)
        published = share if usable else None
        boroughs.append((f"{month:%Y-%m}", borough, ride_hail, ride_hail, published, published, usable))
    rows = sorted(citywide + boroughs, key=_geography_order)
    return _payload(
        "fct_trips_daily_zone, fct_fhv_trips_monthly_classified",
        rows[0][0] if rows else "",
        rows[-1][0] if rows else "",
        ["month", "geography", "ride_hail_low", "ride_hail_high", "share_low_pct", "share_high_pct", "usable"],
        rows,
    )


SERVICE_ORDER = list(PUBLISHED_SERVICE.values())


def recovery_monthly(con: duckdb.DuckDBPyConnection) -> dict:
    """Story 3: the recovery index by month, service (yellow, green, ride_hail) and geography (plan M4.0, M4.4).

    `index` is null where the month can't be compared or a borough fails its own service's gate in the month or
    its 2019 baseline; `series_break` marks the first yellow month after the 2026-06 reporting change. Citywide
    trips are reconciled to `monthly_trips` per month and service before writing.
    """
    expected = {(r["month"], r["series"]): r["trips"] for r in monthly_trips(con)["rows"]}
    rows = [{**r, "month": f"{r['month']:%Y-%m}"} for r in recovery_index(con)]
    unreconciled = sorted(
        f"{r['month']} {r['service']}"
        for r in rows
        if r["geography"] == CITYWIDE and r["trips"] != expected.get((r["month"], r["service"]))
    )
    if unreconciled:
        raise ValueError(f"recovery citywide trips differ from monthly_trips in {', '.join(unreconciled)}")
    columns = ["month", "service", "geography", "trips", "index", "usable", "series_break"]
    ordered = sorted(
        (tuple(r[c] for c in columns) for r in rows),
        key=lambda row: (row[0], SERVICE_ORDER.index(row[1]), row[2] != CITYWIDE, row[2]),
    )
    return _payload(
        "fct_trips_daily_zone, fct_fhv_trips_monthly_classified",
        ordered[0][0] if ordered else "",
        ordered[-1][0] if ordered else "",
        columns,
        ordered,
    )


def data_quality_monthly(con: duckdb.DuckDBPyConnection) -> dict:
    """Rows and Silver quality flags per TLC file month and service, for the "How this is built" page.

    Trip flags remove a row from every count; field flags only keep it out of that field's metrics. A flag is
    null where the service never records the field. Passenger counts split missing from out of range (plan §5).
    Valid trips are reconciled to fct_trips_daily_zone per month and service before writing.
    """
    columns, rows = _query(
        con,
        """
        select
            strftime(ds_partition_date, '%Y-%m') as month,
            service,
            rows,
            valid_trips,
            non_positive_duration_trips as non_positive_duration,
            non_positive_fare_trips as non_positive_fare,
            out_of_period_trips as out_of_period,
            passenger_count_missing_trips as passenger_count_missing,
            passenger_count_invalid_trips - passenger_count_missing_trips as passenger_count_out_of_range,
            fare_unrecorded_trips as fare_unrecorded,
            distance_invalid_trips as distance_invalid,
            dropoff_unrecorded_trips as dropoff_unrecorded
        from gold.fct_trip_quality_monthly
        order by month, service
        """,
        {},
    )
    out_of_range = columns.index("passenger_count_out_of_range")
    if any(row[out_of_range] is not None and row[out_of_range] < 0 for row in rows):
        raise ValueError("passenger_count_invalid_trips is below passenger_count_missing_trips: the flags changed")
    daily = {
        (month, service): trips
        for month, service, trips in con.execute(
            """
            select strftime(pickup_month, '%Y-%m'), service, sum(trips)
            from gold.fct_trips_daily_zone
            group by all
            """
        ).fetchall()
    }
    quality = {(row[0], row[1]): row[3] for row in rows}
    unreconciled = sorted(
        f"{m} {s}" for m, s in quality.keys() | daily.keys() if quality.get((m, s)) != daily.get((m, s))
    )
    if unreconciled:
        raise ValueError(f"valid trips differ from fct_trips_daily_zone in {', '.join(unreconciled)}")
    first, last = (rows[0][0], rows[-1][0]) if rows else ("", "")
    return _payload("fct_trip_quality_monthly", first, last, columns, rows)


TOLL_START = "2025-01-05"
CARD_SERVICES = {"congestion": ("yellow", "fhvhv"), "recovery": ("ride_hail", "yellow")}


def congestion_card(monthly: dict) -> dict:
    """Story 1: inbound trips per service, BEFORE_YEAR vs AFTER_YEAR, as `annual().inbound` sums them on the page."""
    inbound = [r for r in monthly["rows"] if r["flow"] == "into"]

    def trips(service: str, year: int) -> int:
        return sum(r["trips"] for r in inbound if r["service"] == service and int(r["month"][:4]) == year)

    return {
        "story": "congestion",
        "before_year": BEFORE_YEAR,
        "after_year": AFTER_YEAR,
        "toll_start": TOLL_START,
        "inbound": {
            s: {"before": trips(s, BEFORE_YEAR), "after": trips(s, AFTER_YEAR)} for s in CARD_SERVICES["congestion"]
        },
        "thumbnail": [{"month": r["month"], "trips": r["trips"]} for r in inbound if r["service"] == "yellow"],
    }


def ride_hail_card(share: dict) -> dict:
    """Story 2: the citywide share in its first month and its latest usable month, as the lede reads them."""
    points = [
        {
            "month": r["month"],
            "low": r["share_low_pct"] if r["usable"] else None,
            "high": r["share_high_pct"] if r["usable"] else None,
        }
        for r in share["rows"]
        if r["geography"] == CITYWIDE
    ]
    latest = next((p for p in reversed(points) if p["low"] is not None), None)
    if latest is None:
        raise ValueError("ride_hail_share_monthly has no usable citywide month")
    return {"story": "ride_hail", "first": points[0], "latest": latest, "thumbnail": points}


def recovery_card(recovery: dict) -> dict:
    """Story 3: the latest published citywide index per service and yellow's low, read as the story's lede does.

    The thumbnail keeps `series_break` for the gap.
    """
    citywide = [r for r in recovery["rows"] if r["geography"] == CITYWIDE and r["service"] in CARD_SERVICES["recovery"]]
    points = [
        {
            "month": r["month"],
            "service": r["service"],
            "index": r["index"] if r["usable"] else None,
            "series_break": r["series_break"],
        }
        for r in citywide
    ]
    published = {
        service: [(p["month"], p["index"]) for p in points if p["service"] == service and p["index"] is not None]
        for service in CARD_SERVICES["recovery"]
    }
    for service, series in published.items():
        if not series:
            raise ValueError(f"recovery_monthly has no published citywide {service} index")
    latest = {service: dict(zip(("month", "index"), series[-1], strict=True)) for service, series in published.items()}
    low_month, low_index = min(published["yellow"], key=lambda point: point[1])
    low = {"month": low_month, "index": low_index}
    return {"story": "recovery", "latest": latest, "low": low, "thumbnail": points}


CARD_INPUTS = {
    "congestion_monthly.json": congestion_card,
    "ride_hail_share_monthly.json": ride_hail_card,
    "recovery_monthly.json": recovery_card,
}


def cards_from_extracts(extracts: dict[str, dict]) -> dict:
    """The home page's story cards, in story order, from the story extracts' payloads (never from new SQL)."""
    inputs = [extracts[name] for name in CARD_INPUTS]
    return {
        "source": "Flag Drop story extracts (" + ", ".join(CARD_INPUTS) + ")",
        "first_month": min(p["first_month"] for p in inputs),
        "last_month": max(p["last_month"] for p in inputs),
        "rows": [build(extracts[name]) for name, build in CARD_INPUTS.items()],
    }


def story_cards(con: duckdb.DuckDBPyConnection) -> dict:
    return cards_from_extracts({name: EXTRACTS[name](con) for name in CARD_INPUTS})


EXTRACTS = {
    "monthly_trips.json": monthly_trips,
    "ride_hail_yellow_annual.json": ride_hail_yellow_annual,
    "ride_hail_share_monthly.json": ride_hail_share_monthly,
    "recovery_monthly.json": recovery_monthly,
    "congestion_monthly.json": congestion_monthly,
    "congestion_hourly.json": congestion_hourly,
    "congestion_zones.json": congestion_zones,
    "story_cards.json": story_cards,
    "data_quality_monthly.json": data_quality_monthly,
}


def write_json(payload: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = ",\n    ".join(json.dumps(r, separators=(",", ":")) for r in payload["rows"])
    head = json.dumps({k: v for k, v in payload.items() if k != "rows"}, indent=2)[:-2]
    path.write_text(f'{head},\n  "rows": [\n    {rows}\n  ]\n}}\n')


def main(names: list[str]) -> None:
    unknown = sorted(set(names) - EXTRACTS.keys())
    if unknown:
        raise SystemExit(f"unknown extracts {unknown}; choose from {sorted(EXTRACTS)}")
    con = connect(verbose=False)
    for name in names or EXTRACTS:
        payload = EXTRACTS[name](con)
        path = SITE_EXTRACTS_DIR / name
        write_json(payload, path)
        span = f"{payload['first_month']}..{payload['last_month']}"
        print(f"Wrote {len(payload['rows'])} rows ({span}, {path.stat().st_size / 1024:.0f} KB) to {path}")


if __name__ == "__main__":
    main(sys.argv[1:])
