import json
from pathlib import Path

import duckdb

from flag_drop.ride_hail import SERIES, SPLIT_MONTH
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


EXTRACTS = {
    "monthly_trips.json": monthly_trips,
    "congestion_monthly.json": congestion_monthly,
    "congestion_hourly.json": congestion_hourly,
    "congestion_zones.json": congestion_zones,
}


def write_json(payload: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = ",\n    ".join(json.dumps(r, separators=(",", ":")) for r in payload["rows"])
    head = json.dumps({k: v for k, v in payload.items() if k != "rows"}, indent=2)[:-2]
    path.write_text(f'{head},\n  "rows": [\n    {rows}\n  ]\n}}\n')


def main() -> None:
    con = connect(verbose=False)
    for name, build in EXTRACTS.items():
        payload = build(con)
        path = SITE_EXTRACTS_DIR / name
        write_json(payload, path)
        span = f"{payload['first_month']}..{payload['last_month']}"
        print(f"Wrote {len(payload['rows'])} rows ({span}, {path.stat().st_size / 1024:.0f} KB) to {path}")


if __name__ == "__main__":
    main()
