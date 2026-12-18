# Flag Drop

**Every New York taxi and ride-hail trip since 2009, rebuilt from the city's public records and told as data
stories.** About 4.4 billion trips, from raw monthly files to a static site, on one home server.

**Live site: https://flag-drop.tranngocthanhbinh01.workers.dev/** ·
[How it's built](https://flag-drop.tranngocthanhbinh01.workers.dev/how-its-built/) ·
[dbt docs](https://flag-drop.tranngocthanhbinh01.workers.dev/dbt/)

[![Flag Drop home page: three story cards and headline numbers](docs/screenshots/home.png)](https://flag-drop.tranngocthanhbinh01.workers.dev/)

## The stories

**[Congestion pricing, one year on](https://flag-drop.tranngocthanhbinh01.workers.dev/congestion/).** New York
began tolling traffic into lower Manhattan in January 2025. Yellow taxi trips into the zone rose that year
while ride-hail trips fell, and the story checks when, where and at what price.

![Monthly trips into the congestion zone, yellow taxi and ride-hail, 2023 to 2026](docs/screenshots/congestion.png)
![Map of the change in pickups by taxi zone, 2024 to 2025](docs/screenshots/congestion-map.png)

**[The rise of ride-hail](https://flag-drop.tranngocthanhbinh01.workers.dev/ride-hail/).** App trips went from
a minority of taxi and ride-hail trips in 2015 to most of them. Before February 2019 the city didn't publish
app trips on their own, so the share is shown as a range until then, not a guess.

![Ride-hail share of trips citywide, a range until 2019 and a line after](docs/screenshots/ride-hail.png)

**[COVID and recovery](https://flag-drop.tranngocthanhbinh01.workers.dev/recovery/).** Each service's daily
trips compared with the same month in 2019. Ride-hail is back above its 2019 level; yellow and green taxis
are not.

![Daily trips as a share of 2019, by service, 2020 to 2026](docs/screenshots/recovery.png)

## How it's built

![Pipeline: Bronze raw files, Silver clean trips, Gold aggregates, site extracts, website](docs/screenshots/how-its-built.png)

| Layer | What it holds | Engine |
|---|---|---|
| Bronze | The city's monthly Parquet files (598 files), stored as published | MinIO |
| Silver | One Delta table per service; each raw file becomes one partition with one schema and row-level quality flags | Polars → Delta Lake (delta-rs) on MinIO |
| Gold | Trips by day and zone, by hour and congestion area, and data quality by file | dbt + DuckDB → Parquet on MinIO |
| Extracts | Small JSON files the pages read, reconciled with Gold before they are written | Python, committed to Git |
| Site | Plain HTML and Observable Plot, no backend | Cloudflare Workers (static assets) |

[Dagster](https://dagster.io/) orchestrates everything as assets partitioned by service and month: one month
can be rebuilt on its own, and a backfill runs many months in parallel. The dbt models are Dagster assets
too, so the lineage runs unbroken from a raw file to a mart, and dbt's tests run as asset checks.

**Why two engines.** Fifteen years of files change format many times: columns are renamed, retyped, added
and dropped. Bringing each file to one schema is easiest as tested Python, so Polars owns Bronze → Silver.
Joins and sums are easiest as SQL, so dbt owns Gold. Silver is Delta Lake because each monthly partition is
overwritten atomically, so many months can be written at once; DuckDB only computes Gold, which is small.

**Why no cluster.** The whole Silver history (about 4.4 billion rows) rebuilds in about 35 minutes on one
machine with 62 GB of memory. Running cost is $0 a month: the site is static on Cloudflare's free tier and
the data is public.

### How the data is checked

- **Silver schema.** Every raw file is cast to a fixed schema per service, so a renamed or retyped column
  stops the run instead of slipping through.
- **Quality flags, not deletes.** Silver keeps every record and flags its problems. Some flags remove a trip
  from every count (zero or negative duration or fare, pickup outside the file's month); others only keep
  it out of the figures that use that field. Removal rates by service and year are
  [published on the site](https://flag-drop.tranngocthanhbinh01.workers.dev/how-its-built/#quality).
- **Dagster asset checks** on every Silver month: no raw column lost, at most 5% of records flagged, and the
  record count within range of the previous month. A weekly check that each service's data is fresh.
- **dbt.** Enforced contracts on all five marts, so a column changing name or type fails the build before
  anything is written. Tests for not-null, accepted values, unique keys and zone relationships, plus SQL
  tests that check each mart's grain and reconcile Gold totals with Silver.
- **Site.** Each extract is reconciled with Gold before it is written, every number on the pages is covered
  by Node tests, and CI runs pytest, the Node tests, linting and type checks on every push.

An example of where this mattered: since December 2024 one yellow taxi vendor has stamped every trip with
the same pickup and dropoff time, so the duration rule was silently removing about 1.3% of yellow trips.
Those trips now count, but stay out of trip-length and speed figures
([details in the plan](docs/flag_drop_plan.md)).

## Why I built this

I work with Databricks and large-scale data daily, and wanted to get back to the modern stack, so I built this:
kind of my lakehouse at home.

## Running it locally

Flag Drop expects a MinIO bucket and a Postgres database for Dagster (here they come from a separate homelab
stack). Python 3.12 and [uv](https://docs.astral.sh/uv/) are required.

```bash
uv sync                    # Python dependencies from uv.lock
cp .env.example .env       # MinIO, Postgres and raw-data settings
make up                    # Dagster in Docker Compose: http://localhost:3000
make check                 # lint, type checks and pytest
make test-site             # Node tests for every page's numbers
make site                  # preview the static site on http://localhost:8080
make help                  # every target
```

Runs are launched from the Dagster UI. After a Gold rebuild, `make site-extracts` writes the site's JSON
files and the dbt docs; they are committed, and Cloudflare Workers Builds deploys `main`. More in
[deploy/README.md](deploy/README.md).

## Repository layout

```
etl/flag_drop/          Python package: Dagster assets, Silver transforms, site extract export
etl/dbt/                dbt project (Gold): staging, intermediate, marts, seeds, tests
site/                   static site; site/extracts/ holds the committed JSON
tests/                  pytest and Node tests
deploy/                 Docker Compose stack for Dagster
docs/flag_drop_plan.md  plan and decision log
docs/adr/               architecture decisions
```

## Data and licence

Trip data: [NYC Taxi & Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
used under the city's terms. Flag Drop is not affiliated with the TLC or the City of New York.

Code: [MIT](LICENSE).
