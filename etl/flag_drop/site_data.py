"""Export the small, public extracts the static site reads: `make site-extracts`.

The site is deployed by Cloudflare Workers Builds, which can't reach the homelab MinIO, so the extracts are committed
under site/extracts/, kept apart from the repo-root /data/ (local-only, gitignored). They are tiny aggregates
of public TLC data (a few KB), safe to publish. Re-run after a Gold backfill and commit the diff; the deploy
build ships it on the next push to main (and shows it in the branch Preview before that).
"""

import json
from pathlib import Path

import duckdb

from flag_drop.utils.explore import connect

SITE_EXTRACTS_DIR = Path(__file__).resolve().parents[2] / "site" / "extracts"


# The app companies report in fhv until this month, then move to fhvhv (fhv 23.2M trips in 2019-01 -> 1.7M in
# 2019-02). Later fhv trips are black cars and car services only (plan decision 2026-12-07).
FHV_RIDE_HAIL_LAST_MONTH = "2019-01"


def monthly_trips(con: duckdb.DuckDBPyConnection) -> dict:
    """Valid trips per pickup month and chart series, from the Gold fact (out-of-period trips already excluded).

    Series: `yellow`, `green`, `ride_hail` (fhv through FHV_RIDE_HAIL_LAST_MONTH, then fhvhv) and `car_service`
    (fhv after that: counted in totals, not charted as ride-hail).
    """
    rows = con.execute(
        """
        select
            strftime(pickup_month, '%Y-%m') as month,
            case
                when service = 'fhvhv' then 'ride_hail'
                when service = 'fhv' and month <= $last then 'ride_hail'
                when service = 'fhv' then 'car_service'
                else service
            end as series,
            sum(trips)::bigint as trips
        from gold.fct_trips_daily_zone
        group by all
        order by month, series
        """,
        {"last": FHV_RIDE_HAIL_LAST_MONTH},
    ).fetchall()
    if not rows:
        raise ValueError("gold.fct_trips_daily_zone is empty: build Gold before exporting site data")
    return {
        "source": "NYC TLC trip records via Flag Drop Gold (fct_trips_daily_zone)",
        "first_month": rows[0][0],
        "last_month": rows[-1][0],
        "rows": [{"month": m, "series": s, "trips": t} for m, s, t in rows],
    }


def write_json(payload: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # One row per line: readable diffs when a new month lands.
    rows = ",\n    ".join(json.dumps(r, separators=(",", ":")) for r in payload["rows"])
    head = json.dumps({k: v for k, v in payload.items() if k != "rows"}, indent=2)[:-2]
    path.write_text(f'{head},\n  "rows": [\n    {rows}\n  ]\n}}\n')


def main() -> None:
    payload = monthly_trips(connect(verbose=False))
    path = SITE_EXTRACTS_DIR / "monthly_trips.json"
    write_json(payload, path)
    print(f"Wrote {len(payload['rows'])} rows ({payload['first_month']}..{payload['last_month']}) to {path}")


if __name__ == "__main__":
    main()
