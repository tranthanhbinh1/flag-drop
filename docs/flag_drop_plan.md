# Flag Drop — Project Plan

> **Flag Drop: 15 years of NYC trips, in data.** Successor to the `lakehouse` (Spark/Iceberg/Airflow) thesis project.
> Status: **M4 done 2026-12-18: v1 live** at https://flag-drop.tranngocthanhbinh01.workers.dev/; M5 (data explorer with a read-only query API) next, see §11.
> Written 2026-11-23; stack revised 2026-11-23 (see §14).

## 1. Goal

Build a public website that tells data stories about 15+ years of NYC for-hire mobility, backed by a
small, production-grade lakehouse stack (Polars + Delta Lake → DuckDB + dbt, orchestrated by Dagster)
that is visible and explained on the site.

Portfolio positioning — this project should demonstrate what the day job (Spark at scale) does not:

- Analytics engineering: layered dbt models, tests, contracts, documentation.
- Lakehouse fundamentals without a cluster: Delta Lake tables (ACID partition overwrites, time travel,
  schema enforcement, OPTIMIZE/VACUUM) written by Polars via delta-rs. Directly transferable to Databricks.
- Choosing the right engine per layer: dataframe code for messy per-file conformance, SQL for modeling.
- Asset-based orchestration with partitions, backfills, and data quality checks (Dagster).
- Cost-aware architecture: single-node compute, static hosting for the stories, a self-hosted API,
  near-zero running cost (a domain at roughly $10/year from M5).
- Product thinking: a site people actually read, with a point of view. The M5 explorer is curated, with
  guardrails on what the data can support, not a generic dashboard.
- Serving layer (v2): a small read-only query API over a versioned Gold snapshot, with the guardrails
  enforced on the server, request validation, caching keyed by data version, and its own deploy path.

### Non-goals

- No Spark, no distributed compute. Single-node compute is a feature (Delta via delta-rs, no JVM).
  Deployment moves from Compose to the homelab k3s cluster (§10 Phase 3, decided 2026-12-21); that changes
  where services run, not the single-node compute model: a pipeline run still fits on one machine.
- No live/streaming data. TLC publishes monthly with a ~2-month lag; batch is correct.
- No backend API for the website in v1. Everything served is precomputed. v2 (M5) adds a read-only query
  API for the explorer only ([ADR 0002](adr/0002-explorer-serving.md)); story pages stay static.
- No accounts, saved views or other writes from visitors: nothing in a public, read-only study needs them.
- No ML in v1 (forecasting can be a later story).

## 2. Data inventory (MinIO `raw` bucket, verified 2026-11-24 after the top-up)

> Every month TLC has published is materialized by the `raw_<dataset>` assets: 598 files, 81.9 GB.
> The asset metadata (row count, schema fingerprint) is the live inventory; this table is a snapshot.

| Dataset | Coverage | Notes |
|---|---|---|
| yellow | 2009-01 → 2026-09 (213 files) | ~14M rows/month (2009) → ~3.5M (2025) |
| green | 2014-01 → 2026-09 (153) | Street-hail outside Manhattan core |
| fhv | 2015-01 → 2026-08 (140) | Sparse schema; base-level FHV |
| fhvhv | 2019-02 → 2026-09 (92) | Uber/Lyft/Via; ~20M rows/month, ~1.5B rows total — the heavy one |

Found during the top-up: 9 archive files in `lakehouse/data` (and their MinIO copies) were CloudFront 403
error pages saved as `.parquet` (yellow 2015-07…12 and 2025-10…12), and yellow 2009-04 was missing.
All were re-downloaded into `data/landing/` and re-uploaded; `data/landing` holds 67 files (8.4 GB).
The 9 broken copies were deleted from `lakehouse/data` the same day. Downstream steps must still read raw
files through `RawFiles.candidates` (landing first) or from MinIO, since those months exist only there.

Source URL pattern (for re-download / new months):
`https://d37ci6vzurychx.cloudfront.net/trip-data/{dataset}_tripdata_{YYYY-MM}.parquet`

### Done: top-up download to latest published month (2026-11-24)

Gaps to fill: green after 2025-09, fhv after 2025-08, fhvhv after 2025-09, yellow after 2025-12,
through whatever TLC has published in 2026 (~2-month lag).

- [x] Implement as the `raw_<dataset>` Dagster assets (download-if-missing per monthly
      partition), not a one-off script, so the same code handles future months via the sensor.
- [x] Start from `lakehouse/scripts/bootstrap/initial_load.py`, fixing its known issues:
  - its URLs use `{dataset}_trip_data_` but TLC files are `{dataset}_tripdata_` (match the local filenames);
  - the yellow fetch has no `raise_for_status()`, so a 403 error body would be saved as `.parquet`;
  - downloads load the whole file into memory; stream to a temp file and atomically rename instead.
- [x] Treat HTTP 403 as "not published yet" (TLC's response for missing months), not as a failure.
- [x] Validate each new file (readable by Polars, row count > 0, schema fingerprint) before it counts as materialized.
- [x] Write new files into `data/landing/{year}/` (owned by Flag Drop, same naming). `data/raw` (the
      lakehouse archive) stays read-only; `RawFiles.candidates` prefers `landing/` over `raw/` and skips invalid copies. MinIO holds the union.
- [x] **Prerequisite:** run the MinIO defined in `infra-homelab/docker-composes/backend` (holds the data).
      Done 2026-11-24 (orphaned `golden-retriever-minio-1` removed).
- [x] Upload to the existing layout: bucket `raw`, key `data/{year}/{dataset}_tripdata_{YYYY-MM}.parquet`.
      As of 2026-11-23 it already holds all local files from 2011–2025 (517 objects); missing are yellow
      2009 (11) + 2010 (12) and every newly downloaded month. Skip objects that already exist with the same size.
      New months: upload as part of `raw_<dataset>` so local and MinIO stay in sync.
- [x] Use a dedicated MinIO access key for Flag Drop (user `flag-drop`, read/write on `raw` + `flag-drop`), not the root user. The S3 API
      (boto3 or `obstore`) gets endpoint/credentials from env vars, never committed.
- [x] Refresh the coverage table above once done.

### Schema versions (yellow) — handled explicitly in the Silver conform step (Polars)

| Schema version | Columns | Location |
|---|---|---|
| 2009 | `vendor_name`, `Trip_Pickup_DateTime`, `Fare_Amt`, `Start_Lon/Lat`, `End_Lon/Lat`, … | raw lat/lon |
| 2010 | `vendor_id`, `pickup_datetime`, `pickup_longitude/latitude`, … | raw lat/lon |
| 2011+ | `VendorID`, `tpep_pickup_datetime`, `PULocationID`, `DOLocationID`, … | taxi zone IDs |
| 2023-02+ | `airport_fee` becomes `Airport_fee`; IDs Int64 → Int32 | taxi zone IDs |
| 2025+ | adds `cbd_congestion_fee` | taxi zone IDs |
| 2026-06+ | adds `request_source` | taxi zone IDs |

The authoritative schema-version list per dataset (incl. fhvhv: 2019-02, 2025-01) lives in `etl/flag_drop/transformation/silver/schemas.py`.

Key wrinkle: **2009–2010 trips have coordinates, everything after has zone IDs only.** Silver keeps
both (nullable lat/lon and nullable zone IDs in one yellow table). Unifying them requires a spatial
join of points to taxi zone polygons, done in the Gold layer with the DuckDB `spatial` extension
(Polars' geo support is not mature enough). This is a deliberate, write-up-worthy engineering problem (v2 scope).

Other known issues to handle: column-name casing drift across years (`Airport_fee` vs `airport_fee`; the
`vendorID` vs `VendorID` drift once seen in green is gone from TLC's republished files, checked 2026-12-04), type drift (int vs double for IDs/passenger counts), out-of-range
timestamps (trips stamped in the wrong month/year), negative fares, zero-duration trips.

Reference data needed (dbt seeds):
- `taxi_zone_lookup.csv` (LocationID → borough, zone, service_zone) from TLC.
- Taxi zone shapefile/GeoJSON from TLC (for maps and the 2009–2010 spatial join).
- `cbd_zones.csv` — taxi zones inside the Congestion Relief Zone (Manhattan south of 60th St). Hand-built
  from the MTA definition; document the method.
- `hvfhs_license_num` → company (HV0003 Uber, HV0005 Lyft, etc.).
- `vendors.csv` — yellow/green `vendor_id` → name: TLC's ids (1 Creative Mobile Technologies, 2 VeriFone/Curb,
  3–7 later vendors) plus Flag Drop's own ids from 100 up for vendors TLC never numbered. So far only
  101 = DDS (Digital Dispatch Systems), which appears as a text code in 2009–2010 only.

**Data caveats to surface in the analytics** (story footnotes and the "How this is built" page):
- **2010 payment type "NA"** (~35k trips/month, Jan–Jul 2010) is kept as null `payment_type`, not mapped to
  TLC's 5 = "Unknown". Any payment-mix chart covering 2010 should say so, or count null and 5 together as
  "unknown".
- **Missing vs out-of-range in flag rates**: see the Silver null rule in §5; a quality-rate jump can be a
  field TLC stopped filling, not worse trips.
- **Yellow Flex Fare trips** (`payment_type = 0`, upfront app pricing) never record `passenger_count`:
  ~5% of yellow trips in 2024-01, ~28% in 2025-06. They count as trips; passengers per trip must divide
  by `trips_with_passenger_count`, and the share of trips with a known group size falls from 89% (2024)
  to 78% (2025).
- **Yellow Flex Fare trips without a recorded fare**: in 2025-01..11 vendor 2 wrote ~2M Flex Fare trips
  (2–6% of yellow per month; ~0.1–0.5% in 2024) with placeholder money fields (fare = minus the
  surcharges, total ≈ $1.40/mile, no tip). They count as trips but not in any money metric, so averages
  and shares divide by `trips_with_fare`, not `trips`.
- **Yellow tips** are card tips only (cash tips aren't recorded); FHVHV tips are in-app. Tip rates are not
  comparable across services as-is.
- **DDS vendor** exists only in 2009–2010; vendor-share charts over time will show it vanish in 2011.
- **Green trips without meter details**: from 2018-07 some green trips (mostly vendor 2; ~37–39% in 2020–21,
  ~16% in 2026) have null passenger_count, payment type, rate code and trip type. They count as trips; green
  passenger and payment-mix charts have the same denominator caveat as yellow Flex Fare.
- **Green vendor 6 has no metered fare**: every vendor 6 trip (from 2025-02; ~5% of green trips in 2025, ~10% in
  2026) has a flat placeholder `fare_amount` ($3.00, $2.90, $0.00, …) and the real money only in `total_amount`.
  They are flagged `is_fare_unrecorded`: counted as trips, kept out of fare metrics (`trips_with_fare`).
- **fhv is pickups only until 2017-05**: bases didn't report dropoffs (the raw dropoff is a 1989-01-01 sentinel),
  so those trips have no duration (`is_dropoff_unrecorded`, still valid trips). fhv never has fare or distance.
- **fhv pickup zones are often missing**: 15–33% of trips until 2019-01, ~0% 2019-02..2020-09, 75–90% from
  2020-10. Borough/zone charts of fhv need an "unknown zone" share; trip totals are unaffected.
  Zone IDs 0 and -1 (until 2019-01; 192k pickups, 3.55M dropoffs) aren't zones and become null in Silver.
- **The app trips move from fhv to fhvhv in 2019-02** (fhv 23.2M trips in 2019-01 → 1.7M in 2019-02). Per the
  2026-12-07 decision fhv counts as ride-hail only through 2019-01 (so pre-2019 ride-hail includes black cars
  and car services); from 2019-02 the remaining ~1–2M fhv trips/month are only those and stay off the
  ride-hail line.

## 3. Stories (the website)

Each story is a page. v1 ships the first three.

1. **Congestion pricing, one year on** (flagship). Starting 2025-01-05, Manhattan below 60th St
   charges a toll; `cbd_congestion_fee` appears in 2025 data. Compare 2025 vs 2024 by zone, hour,
   and service (yellow vs high-volume ride-hail): trip volumes into/out of the zone, fares, trip times,
   recorded fees and changes in ride-hail driver pay.
2. **The rise of ride-hail.** Yellow 2011→2025 citywide and by borough, ride-hail's citywide rise from
   2015 (a range until 2019-01, see M4.0), and market share by borough from 2019-02.
   Where did yellow cabs stop going?
3. **COVID and recovery.** March 2020 collapse, recovery curves by service and borough against 2019,
   what never came back.
4. *(v2)* **2009 vs today on a map.** Uses the coordinate-era data joined to zones.
5. *(v2)* **Tipping and payments.** Cash→card shift, tip ratio by zone/time, effect of in-cab screens.
6. *(v2)* **Airports.** JFK/LGA/EWR flows, airport fees, ride-hail vs taxi share.

Plus a permanent **"How this is built"** page: architecture diagram, lineage, data quality results,
dbt docs link, and costs. For a hiring manager this page matters as much as the stories.

After v1, a **data explorer** (M5) lets visitors slice the published Gold aggregates themselves. Each
slice carries the same coverage rules as the stories, so unsupported combinations are shown as ranges
or disabled, not as numbers.

## 4. Architecture

Medallion layout with an engine per layer: **Polars owns Bronze → Silver, DuckDB owns Gold.**

```
TLC CloudFront ──► BRONZE  raw parquet files, as published (data/raw/{year}/…)
                        │      immutable landing zone; never rewritten
                        │
                 Dagster  (dataset × month partitions, sensors for new months)
                        │
                        ▼  Polars: one raw file → one Silver partition
                   SILVER  Delta Lake tables on MinIO, one per dataset (s3://flag-drop/silver/{dataset}/)
                        │      partitioned by ds_partition_date; conformed schema across versions,
                        │      typed, row-level quality flags; partition overwrite per run
                        │
                        ▼  dbt-duckdb reads Silver via delta_scan()
                   GOLD    marts as files on MinIO (s3://flag-drop/gold/...); DuckDB is compute only
                             staging       thin 1:1 views over Silver sources
                             intermediate  unified trips across services, zone/CBD enrichment
                             marts         small, story-shaped aggregates, contracts enforced
                        │
                        ├──► site extracts: small JSON committed to site/extracts/ (stories)
                        │
                        └──► explorer snapshot (v2, M5): serving/explorer/<snapshot_id>/ + current.json
                                   │   immutable Parquet tables, written by a Dagster asset
                                   ▼
                             query API: Quarkus + in-memory DuckDB, read-only (ADR 0002)
                        │
                 Website on Cloudflare Workers: static story pages; /explorer/ fetches JSON from the API
```

Why the split: per-file schema conformance across 15 years of drift is easiest as tested Python
(Polars); joins/aggregates/contracts are easiest as SQL (dbt). Delta gives each monthly partition
an atomic, idempotent overwrite, so Dagster backfills can run in parallel — a single DuckDB file
allows only one writer, which would have serialized the FHVHV backfill. DuckDB then only holds Gold,
which stays small.

### Technology decisions

| Concern | Choice | Why |
|---|---|---|
| Env / packaging | uv, Python 3.12, ruff; deps in `pipeline` + `dev` groups, pinned `==` | Same conventions as `lakehouse`; bump versions deliberately |
| Bronze → Silver compute | Polars (lazy/streaming where possible) | Per-file conform logic in plain, unit-testable Python; fast single-node |
| Silver storage | Delta Lake via `deltalake` (delta-rs) | ACID partition overwrite, schema enforcement, time travel; same format as Databricks |
| Silver validation | Native Polars (strict cast to a target `pl.Schema`, expression checks) + Delta schema enforcement + Dagster asset checks | No extra dependency; checks show up in the Dagster UI |
| Gold compute | DuckDB (compute; marts written to MinIO, local file only as scratch/catalog) | Handles 1.5B-row FHVHV aggregations on one machine; zero cost |
| Gold transform | dbt-core + dbt-duckdb | Industry-standard modeling; tests, contracts and docs for free |
| Orchestration | Dagster + dagster-dbt | Polars assets and dbt models in one lineage graph; partitions, backfills, asset checks |
| Ingestion | Dagster asset with plain `httpx` download | Files are already clean parquet; dlt adds little here (revisit if adding API sources) |
| Serving data | Stories: small JSON extracts committed to `site/extracts/`. Explorer: versioned Parquet snapshot read by the query API (ADR 0002) | Stories stay static; the explorer gets a few KB per view instead of a 9–13 MB download |
| Query API (v2) | Java 25, Quarkus 4.0.x, DuckDB embedded over JDBC, JVM mode; read-only (ADR 0002) | Same engine and dialect as Gold; rules and constants arrive in the snapshot's catalog; modern Java is a learning goal |
| Hosting | Cloudflare Workers (static assets); explorer API self-hosted on the homelab k3s cluster behind a Cloudflare Tunnel at `api.<domain>` (ADR 0002) | Static, no egress fees; the API reads MinIO directly, no open ports, no platform bill; Workers over Pages per Cloudflare's guidance for new projects |
| Frontend | Plain HTML + Observable Plot, one page per story, no build step (ADR 0001; explorer ADR 0002) | Simplest thing that fits this phase; the M1 page already works this way |

### Serving size budget

The website must never touch trip-level data. Rule of thumb: each mart exported for the site
should be < 10 MB compressed, the full site payload < 50 MB.

- zone × month × service: ~265 zones × ~200 months × 4 services ≈ 210k rows — fine.
- hour × day-of-week × month × service: ≈ 135k rows — fine.
- zone × zone × month: ≈ 14M rows per service — **too big**; precompute top-N OD pairs or
  aggregate to borough × borough instead.

This budget is for files the browser downloads. The explorer snapshot lives behind the API, so its limit is
the API's memory (the M5 snapshot is ~16 MB); what reaches the browser is bounded per response instead (M5
acceptance criteria). Trip-level data still never reaches a visitor.

## 5. Data model

### Silver (Delta, written by Polars)

One Delta table per dataset: `silver/yellow`, `silver/green`, `silver/fhv`, `silver/fhvhv`.

- **Partition column `ds_partition_date`** (Date, first day of the raw file's month) = the month of the raw
  file, *not* the pickup month. This keeps
  one Dagster partition = one raw file = one Delta partition, so overwrites are exact and idempotent.
  Trips stamped outside their file's month are kept and flagged (`is_out_of_period`).
- **Write mode:** overwrite only the run's partition (`mode="overwrite"` with a
  `ds_partition_date = '<month start>'` predicate, i.e. replaceWhere). Never append.
- **Conformed schema per dataset:** canonical snake_case names, fixed types, schema-version differences resolved
  (rename maps per version, casts, `Airport_fee` → `airport_fee`). Yellow keeps nullable
  `pickup_longitude/latitude` (2009–2010) alongside nullable `pu_location_id` (2011+).
- **Lineage columns:** `ds_partition_date`, `source_file`, `schema_version`, `ingested_at`.
- **Row-level quality flags** (computable from the row alone), in two kinds:
  - *trip flags* — `is_non_positive_duration`, `is_non_positive_fare`, `is_out_of_period` — say the record
    is not a real, billable trip. `is_valid_trip` = no trip flag set. `<= 0` on purpose: a $0 fare or
    0-minute trip is not a real trip.
  - *field flags* — yellow `is_passenger_count_invalid` (outside 1–6 or missing) and `is_fare_unrecorded`
    (Flex Fare placeholder money fields), and yellow/green/fhvhv `is_distance_invalid` (distance zero,
    missing, or faster than 80 mph over the trip) — say one field is unusable. They don't affect `is_valid_trip`; only metrics on that field exclude them
    (`SilverTable.field_flags`).
- **Missing data counts as invalid.** A flag whose input is null is True (`fill_null(True)`), so flags
  are never null: a trip missing fare/timestamps is never `is_valid_trip`, and a trip missing
  passenger_count is flagged but still counted. Caveat for the site: a rising flag rate can be TLC no
  longer reporting a field rather than bad trips. Data-quality charts should split "missing"
  (`<column> is null`) from "out of range".
- Standardize logic lives in pure functions (`raw DataFrame → Silver DataFrame`), separate from Dagster,
  with unit tests on small fixtures.
- Table maintenance: a weekly `VACUUM` of every Silver table (`silver_vacuum`, §6) deletes data files that
  replaced versions left behind, once they are older than the table's `delta.deletedFileRetentionDuration`
  (7 days, set explicitly when `ensure_table` creates the table). No `OPTIMIZE`: each write replaces a whole
  month in one commit, so partitions hold 1–7 files of ~100 MB and nothing accumulates (see §14, 2026-12-07).

### Gold (dbt-duckdb, reading Silver)

```
models/
  staging/
    silver/
      _silver__sources.yml          # sources with external_location: delta_scan('s3://flag-drop/silver/<dataset>') (DuckDB S3 secret for MinIO)
      stg_silver__yellow.sql        # thin: select/rename to project conventions, no schema-version logic
      stg_silver__green.sql
      stg_silver__fhv.sql
      stg_silver__fhvhv.sql
    reference/
      stg_taxi_zones.sql
  intermediate/
    int_trips__unioned.sql          # common grain: one row per trip, all services
    int_trips__enriched.sql         # zone/borough/CBD joins, duration, speed, enrichment flags
  marts/
    core/
      dim_zone.sql
      dim_date.sql
      dim_service.sql
      fct_trips_daily_zone.sql      # day x pickup zone x service, sums only; partitioned by pickup_month
    quality/
      fct_trip_quality_monthly.sql  # file month x service: rows and each Silver flag; ds_partition_date
    stories/
      mart_congestion_pricing__zone_month.sql
      mart_congestion_pricing__hourly.sql
      mart_rideshare_share__borough_month.sql
      mart_covid_recovery__service_week.sql
    ops/
      mart_data_quality__month.sql  # feeds the "How this is built" page
```

Conventions:
- **Flag, don't filter.** Row-level flags are set in Silver; flags that need joins (e.g. unknown zone)
  are added in `int_trips__enriched`. Nothing upstream of marts drops rows; marts decide. (The thesis
  Spark job filtered `passenger_count` to 1–6 in staging, which silently dropped rows — don't repeat that.)
- Marts are monthly-partitioned external Parquet with the same months as Dagster partitions: Dagster passes
  `--vars '{min_date: 2024-03-01, max_date: 2024-04-01}'` (`macros/partition_window.sql`), the model reads
  only those Silver months, and `PARTITION_BY` + `OVERWRITE_OR_IGNORE` rewrites just those months' files, so
  reruns are idempotent. `delta_scan` filters on `ds_partition_date` prune Silver files (verified in M1).
- Partition names: technical tables (Silver, the quality mart) use `ds_partition_date`; business facts use a
  business date (`fct_trips_daily_zone.pickup_month`).
- `int_trips__unioned` stays a view over Silver; materialize only `fct_trips_daily_zone` and the marts.
  Measure before optimizing.
- Contracts (`contract: enforced`) on all marts consumed by the website.

## 6. Orchestration (Dagster)

- Partition definition: one `MonthlyPartitionsDefinition` per dataset, starting at its first published
  month (yellow 2009-01, green 2014-01, fhv 2015-01, fhvhv 2019-02; `partitions.py`). Decided in M1:
  a shared multi-partition would contain combinations that can never exist (green 2009).
- Assets:
  - `raw_<dataset>` (Bronze, partitioned; `assets/ingest.py`): use the local file or download it,
    verify row count > 0 and record a schema fingerprint, upload to MinIO if missing or a different size.
    A month TLC has not published (HTTP 403) yields no materialization rather than a failure.
  - `silver/<dataset>` (partitioned; `assets/silver.py`): Polars standardize of one raw file, validated,
    returned to `DeltaLakePolarsIOManager`, which overwrites that month's partition (predicate on the
    partition start date) in `{root}/silver/<dataset>`. Emits row count and per-flag rates. The key matches
    dagster-dbt's default for dbt source `silver.<dataset>`.
  - dbt assets via `@dbt_assets` (`assets/gold.py`): every model and seed is `gold/<name>`, group `gold`,
    pool `duckdb`; dbt tests become asset checks. dbt sources map to the `silver/<dataset>` asset keys
    (`meta.dagster.asset_key`), so lineage is one graph. Views and seeds are unpartitioned; marts (dbt tag
    `monthly`) are monthly partitions from 2009-01 with a single-run backfill policy.
  - `site_exports`: writes Parquet for each website mart, uploads to R2. *Not built:* M1 uses
    `make site-extracts` (`flag_drop/site_data.py`) to write committed JSON instead (see §14, 2026-12-03).
  - `serving/explorer_snapshot` (M5, unpartitioned, downstream of the Gold marts it reads): builds every
    explorer table with coverage flags, reconciles them against Gold and `ride_hail.py`, writes them to
    `serving/explorer/<snapshot_id>/`, then replaces `serving/explorer/current.json` on MinIO, where the
    self-hosted API reads it (ADR 0002). With M6's monthly sensor, a new TLC month reaches the explorer
    without a deploy.
  - `silver_vacuum` job on a weekly schedule (also run by hand after a backfill): `DeltaTable.vacuum` per
    Silver table with the table's 7-day retention, then `cleanup_metadata`. Nothing reads old versions (Gold
    reads the latest), so the 7 days are only a window to roll back a bad rerun. Full mode (`full=True`):
    delta-rs's default "lite" mode only sees files removed since the last checkpoint. Built 2026-12-07
    (`flag_drop/maintenance.py`, `utils/delta.vacuum_table`); the schedule starts running on deploy.
- Concurrency: Silver partitions run in parallel (pool `silver`, limit 4; fhvhv in its own pool `silver_fhvhv`,
  limit 2, because one fhvhv month peaks at ~15 GB RSS against ~4 GB for yellow, measured 2026-11-26). Verified 2026-11-26 with
  12 parallel writer processes (delta-rs 1.7, local FS): writes to disjoint partitions of an existing table
  all commit; racing to *create* the table fails (`CommitFailedError: Protocol changed`), so
  `utils/delta.ensure_table` creates it from the target schema first and treats losing that race as success.
  dbt (DuckDB writer) runs with a pool of 1.
- Asset checks (all WARN; the asset itself already fails on a broken contract or a changed row count, so
  Bronze vs Silver row equality and the Silver schema are guards, not checks). Thresholds and the history they
  come from: `transformation/silver/checks.py`.
  - Per Silver partition, computed on each materialization from the frame in memory (`check_specs` with the
    asset's `partitions_def`, a Dagster preview feature): `raw_columns_carried` (every raw column, after the
    standardizer's renames, lands in a Silver column; yellow's 2010 pandas index is ignored), `invalid_share`
    (≤ 5%), `rows_vs_previous_month` (×0.5–×1.75, previous count from the Delta log's file stats).
  - Per Silver table, weekly (`silver_freshness` job, Mondays 06:00 UTC): `latest_month_recent` (newest month
    at most 2 months behind last month).
  - Built 2026-12-07. Months written before then have no partition check results until they are rerun.
- Sensor/schedule: monthly check of TLC for newly published months → materialize new partitions → rebuild exports.
- Deployment: see §10 (`dagster dev` first, Docker Compose from M2, the homelab k3s cluster under a separate
  migration plan). The site does not depend on Dagster being up.

## 7. Data quality

Carry over from the thesis (`nyc_tlc_silver_quality.py`) and translate:

| Thesis check | New home |
|---|---|
| `partition_row_count` | Dagster asset check on raw, Silver and fct partitions |
| `is_valid_trip_derivation` (duration > 0) | Silver flag column (Polars) + asset check on flag rate |
| Pandera schema validation | Silver: strict cast to the target `pl.Schema` per dataset (fails on drift) + Delta schema enforcement on write; Gold: dbt contracts + `not_null`/`accepted_range` |

New: per-month invalid-trip rate published to `fct_trip_quality_monthly` and rendered on the site (M4.6).

## 8. Repository layout

```
flag-drop/
  pyproject.toml / uv.lock
  Makefile                        # `make help`: dagster, up/down, dbt, site-extracts, site, check
  README.md
  wrangler.jsonc                  # Cloudflare Worker `flag-drop`: serves site/ (Workers Builds deploys it)
  etl/                            # the whole pipeline: Python package + dbt project
    dg.toml                       # dg project root (`make dagster` runs from here)
    flag_drop/                    # Python package; only assets/, resources, partitions, definitions import Dagster
      definitions.py
      assets/{ingest,silver,gold}.py
      transformation/silver/
        schemas.py                # Silver contracts: pl.Schema, schema versions, validation
        {yellow,green,fhv,fhvhv}.py  # pure Polars standardize functions + rename maps
      utils/                      # TLC download + raw validation, Delta helpers, explore.connect() for notebooks
      site_data.py                # `make site-extracts`: Gold -> site/extracts/*.json
      partitions.py
      resources.py
    dbt/                          # dbt project (Gold), its own root
      dbt_project.yml
      profiles.yml                # env vars only, no secrets
      models/ seeds/ macros/ tests/
  api/                            # M5 query API (ADR 0002): Quarkus app, its own Maven project and Dockerfile
  tests/                          # pytest: standardize functions, assets, site extracts, API
  notebooks/                      # Jupyter exploration over Silver/Gold on MinIO (explore.ipynb)
  site/                           # static site: plain HTML + Observable Plot (docs/adr/0001-frontend.md)
    extracts/                     # committed, published data the page reads (not under /data)
  tools/check_site_extracts.mjs   # Workers Builds build command: fail if extracts are missing/empty
  deploy/                         # docker-compose.yaml, dagster.yaml, Dockerfile (phase 2); k8s manifests
                                  # in phase 3, where the migration plan puts them
  docs/                           # this plan, ADRs, write-ups
  data/                           # local only, gitignored (`/data/`)
    raw/                          # Bronze archive (symlink to lakehouse/data, read-only)
    landing/                      # Bronze months downloaded by Flag Drop
    flag_drop.duckdb              # DuckDB scratch/catalog (Silver and Gold live on MinIO)
  .github/workflows/ci.yml
```

## 9. Frontend decision (M3)

| Option | Pros | Cons |
|---|---|---|
| Evidence.dev | SQL + Markdown pages, DuckDB built in, fastest to ship | Less control over custom maps/interactions |
| Observable Framework | Data loaders, Observable Plot, DuckDB-WASM, flexible | More JS; check project maintenance status before committing |
| Vite + React + DuckDB-WASM + MapLibre/deck.gl | Full control, most impressive maps | Most work; risk of frontend eating the project |

**Decided 2026-12-07: plain HTML + Observable Plot** ([ADR 0001](adr/0001-frontend.md)). The original
recommendation was to prototype in Evidence first; release activity at decision time turned against it
(open-source package last shipped 2026-02; Observable Framework quiet since 2026-05), and the M1 page already
works this way. The zone map is a Plot `geo` mark over simplified taxi-zone outlines. Revisit with a small
build step (Vite) if hand-written pages stop scaling; MapLibre only for a story that needs a zoomable map.
The M5 explorer keeps this frontend and fetches its data from a query API ([ADR 0002](adr/0002-explorer-serving.md)).

## 10. Deployment and CI/CD

### Runtime environment

Everything runs on the main workstation (20 cores, 62 GB RAM, ~1.1 TB free as of 2026-11-23).
Shared infra comes from `~/projects/infra-homelab/docker-composes/backend` (canonical; other projects'
MinIO/Postgres containers must not hold its ports):

| Service | Used for | Address (host / in-network) |
|---|---|---|
| MinIO | Bronze copy (`raw` bucket, `data/{year}/…`); Silver Delta tables (`flag-drop` bucket, `silver/<dataset>`) | `localhost:9000` / `minio:9000` |
| Postgres (`postgres_container`) | Dagster run/event/schedule storage (phase 2) | `localhost:5432` / `postgres:5432` |

Prerequisite (one-time, **done 2026-11-24**): remove the orphaned empty `golden-retriever-minio-1` and start the
infra-homelab MinIO:

```bash
docker rm -f golden-retriever-minio-1
cd ~/projects/infra-homelab/docker-composes/backend && docker compose up -d minio postgres
```

All endpoints and credentials come from env vars (`.env`, gitignored; `.env.example` committed). The code
never hardcodes `localhost` vs `minio`, so the same code runs in both phases. Flag Drop gets its own
MinIO access key (read/write on `raw`) and its own Postgres user/database, never the root credentials.

### Phase 1 (M0–M1): `dagster dev`

- `uv run dagster dev` from the repo root (`[tool.dagster]` in `pyproject.toml` points at `flag_drop.definitions`).
- `DAGSTER_HOME=~/.dagster/flag-drop` (persistent, outside the repo) with default SQLite storage.
- Bronze on local disk under `data/` (copy in MinIO); Silver in MinIO (`SILVER_ROOT_URI`); MinIO at `localhost:9000`.
- Good enough for iteration and the M1 thin slice; not intended to run unattended for months.

### Phase 2 (M2+): Docker Compose in this repo

`deploy/docker-compose.yaml` with three services, joining the infra-homelab network as external
(network `backend_infra`, verified). **Status: running the full pipeline since 2026-12-01** (scaffolded
2026-11-24 with an empty code location); see `deploy/README.md`:

```
code_location    image built from this repo (uv sync --group pipeline); gRPC code server
dagster_daemon   schedules, sensors, backfills, QueuedRunCoordinator; runs execute here as
                 subprocesses (DefaultRunLauncher launches from the dequeuing process)
webserver        UI on :3000
```

- `dagster.yaml`: Postgres storage (database `dagster` on `postgres_container`), `QueuedRunCoordinator`
  with `max_concurrent_runs: 8`, and pools: `silver` = 4, `silver_fhvhv` = 2 (one FHVHV month peaks at ~15 GB RSS),
  `duckdb` = 1 (single writer), `minio_upload` = 4.
- Run launcher: **DefaultRunLauncher**, not DockerRunLauncher. No Docker socket, no per-run images,
  data volumes mounted into every service (same image). Per-run isolation isn't worth it for a single-user pipeline.
- Bind mounts into all three services: `data/raw` (resolved symlink target, read-only),
  `data/landing` and the `data/flag_drop.duckdb` scratch dir (Silver and Gold live in MinIO, not mounted).
- `mem_limit: 40g`, `cpus: 12` on `dagster_daemon` (where runs execute; first deployed on `code_location`,
  corrected 2026-12-01 when dbt couldn't find `data/` in the daemon), leaving headroom for the desktop and other stacks.
- Backfills: Silver runs one run per partition (fits Delta partition overwrite, easy retry); Gold marts use
  `BackfillPolicy.single_run` (one `dbt build` over the whole range, pool `duckdb` = 1).
- Code changes: `make up` (rebuilds the image and recreates the services; runs execute in the daemon, so it
  must pick up the new code too).

### Phase 3 (planned): homelab k3s cluster, under a separate migration plan

Decided 2026-12-21: every Flag Drop service moves off Compose onto the homelab k3s cluster. This is one
part of a larger homelab migration with its own plan (_to be written; link it here_). That plan owns the
cluster, shared infra (MinIO, Postgres, still in `infra-homelab` Compose today), registry, GitOps and the
order of moves. This section records only what Flag Drop needs from it and what the move must carry over.

- **Cluster:** k3s; server `tb24-mininode1` (192.168.1.131), this workstation as an agent; kube context
  `homelab` (`~/.kube/homelab.yaml`). Down on 2026-12-21 (server unreachable, the workstation's `k3s-agent`
  retrying); brought up before any of this runs.
- **Flag Drop workloads:** Dagster webserver, daemon and code location; the M5 explorer API and
  `cloudflared` (ADR 0002).
- **Order:** the explorer API goes first (M5): it holds no data of its own and is small, so it pilots the
  registry, namespaces, Secrets and the tunnel. Dagster moves when the migration plan reaches it; Compose
  stays the pipeline's deployment until then.

What the Dagster move must carry over from Phase 2:

- **Memory and placement.** One FHVHV month peaks at ~15 GB RSS; the daemon runs with `mem_limit: 40g`,
  `cpus: 12` today. Runs need memory requests and limits and must land on a node that has the RAM (the
  workstation has 62 GB; the mininode's capacity is to be recorded).
- **Run launcher.** DefaultRunLauncher (runs in the daemon) or K8sRunLauncher (a pod per run, with per-run
  resources and an image per deploy). The migration plan decides; pools and `max_concurrent_runs` carry over
  either way.
- **Local data.** The bind mounts become volumes pinned to the workstation: the read-only `data/raw` archive,
  `data/landing`, and the DuckDB scratch catalog. The catalog's single-writer rule still applies, so host
  `make dbt` and cluster dbt runs still can't overlap.
- **Images and config.** Images come from a registry the cluster can pull from, not a local build; `.env`
  values become ConfigMaps and Secrets. The code already reads every endpoint from env vars (no hardcoded
  `localhost` vs `minio`), so no code changes for addresses.
- **Dev loop.** `make up`/`down`/`logs` get k8s equivalents, and `dagster dev` stays for local iteration.

One-time Postgres setup for phase 2:

```sql
CREATE USER dagster WITH PASSWORD '...';   -- from .env
CREATE DATABASE dagster OWNER dagster;
```

### CI/CD

- On PR (live): pre-commit (ruff, ruff format, pyrefly, sqlfmt), `dbt parse`, `pytest`, `dg check defs`, with
  placeholder env vars at job level. Planned: fixture Silver Delta tables from 1 sampled month per dataset
  and a `dbt build` against them; `dbt docs generate`.
- On main: build site from committed/exported marts, Cloudflare Workers Builds deploys the `flag-drop` Worker (static assets), with a Preview per branch; publish dbt docs as a static subpath.
- Full backfills run locally (too large for CI), triggered via Dagster.

## 11. Milestones

| # | Milestone | Exit criteria | Status |
|---|---|---|---|
| M0 | Scaffold | Repo with uv/ruff/pytest; empty Dagster code location loads; dbt project compiles; Polars → Delta → `delta_scan` smoke test passes; CI green | Done 2026-11-27 |
| M1 | Thin slice | `raw_<dataset>` assets top up all datasets to the latest 2026 month (§2 TODO); yellow + fhvhv 2024–2025: raw → Silver (Polars, Delta) → dbt → `fct_trips_daily_zone` via Dagster partitions; tests pass; parallel Silver writes and `delta_scan` partition pruning verified | Done 2026-12-03, past scope: yellow and fhvhv over their full history (2009-01 and 2019-02 to 2026-09), Gold reconciled against Silver, placeholder page live on Workers |
| M2 | Full history | Phase 2 Compose deployment live (§10); all datasets, all schema versions from 2011 in Silver; backfill runtime, Silver size and DuckDB size recorded; asset checks live; weekly Silver VACUUM job | Done 2026-12-07, see below |
| M3 | First story online | Congestion pricing page deployed; frontend choice made and written up as an ADR | Done 2026-12-13 (ADR 0001; story live at `/congestion/`) |
| M4 | v1 launch | Stories 2 (trimmed 2026-12-17) and 3 + "How this is built" page + public dbt docs; README with screenshots | Done 2026-12-18 (PRs #9, #11, #12, #13), see below |
| M5 | Data explorer + query API | Self-service explorer served by a read-only query API over a versioned Gold snapshot; guardrails enforced on the server (per-cell coverage flags, unsupported requests rejected, ranges shown); data refresh without a site deploy; hour-of-day drill-down; ADR 0002 | Rescoped 2026-12-21 (was static), see below |
| M6 | v2 | 2009–2010 coordinate era via spatial join; monthly auto-update sensor; one v2 story | |

Keep M1 deliberately small: one dataset pair, two years, end to end to a deployed placeholder
page beats complete models with no site.

### M2 status (done 2026-12-07)

| Exit criterion | Status |
|---|---|
| Compose deployment live | Done (2026-12-01) |
| All datasets in Silver | yellow 213 months (1.86B rows) and fhvhv 92 months (1.67B rows) done; **green** done (153 months, 84.5M rows; backfilled and Gold re-synced by 2026-12-07); **fhv** done 2026-12-07 (140 months, 812M rows; backfilled and Gold re-synced; zone IDs 0/-1 nulled after the `relationships` test caught them); the site shows green and fhv-as-ride-hail through 2019-01. Bronze is topped up to 2026-09 (fhv 2026-08) |
| Backfill metrics recorded | Done 2026-12-07, below |
| Asset checks live | Done 2026-12-07: dbt tests (incl. Silver↔Gold reconciliation) plus the Silver checks in §6 (three per partition, a weekly latest-month check). First run: fhv warns, 2026-08 is 3 months behind (TLC hasn't published 2026-09) |
| Weekly Silver VACUUM job | Done 2026-12-07 (`silver_vacuum`, Sundays 05:00 UTC; OPTIMIZE dropped, see §14 2026-12-07). On 2026-12-07, 265 files (22.4 GB of 114 GB) were unreferenced, all younger than the 7-day retention |

Done 2026-12-04: a Gold run over a window with no Silver rows used to write one all-null placeholder row
(dbt-duckdb `external` on an empty result) into `__HIVE_DEFAULT_PARTITION__`, which failed `not_null` (seen
2026-12-01, deleted by hand). `gold_monthly_dbt_assets` now skips dbt when no Silver table has a partition in
the window (see §14).

#### Backfill metrics (measured 2026-12-07)

Runtimes from the Dagster run history (Compose/Postgres from 2026-12-01; the Bronze download in the phase 1
SQLite instance). Wall clock is from the first run's start to the last run's end, queueing included; one run
per month, pools `silver` = 4 and `silver_fhvhv` = 2 in parallel, on the 62 GB homelab box.

| Backfill | Months | Rows | Wall clock | Per month (median / max) |
|---|---|---|---|---|
| Bronze download + upload, all datasets (2026-11-24) | 592 | | 16 min | 1 s / 39 s (most files were already local) |
| Silver yellow + fhvhv together (2026-12-01) | 213 + 92 | 1.86B + 1.67B | 19 min | yellow 11 s / 48 s, fhvhv 13 s / 39 s |
| Silver green (2026-12-07) | 153 | 84.5M | 7 min | 3 s / 4 s |
| Bronze + Silver fhv (2026-12-07) | 140 | 812M | 7 min | 6 s / 20 s |
| Silver fhv rerun 2015-01..2019-01 (zone fix) | 49 | ~770M | 3 min | 7 s / 11 s |
| Gold `fct_trips_daily_zone`, all months, one run | 213 | | ~110 s | |
| Gold `fct_trip_quality_monthly`, all months, one run | 213 | | ~25 s | |

So the full Silver history (4.43B rows) rebuilds in about 35 minutes and Gold in about 2 minutes. 2 of 215
yellow and 2 of 94 fhvhv runs failed in the 2026-12-01 backfill and succeeded on rerun.

| Layer | Size | Notes |
|---|---|---|
| Bronze (MinIO `raw`) | 81.9 GB, 598 files | yellow 32.4, fhvhv 41.9, fhv 6.2, green 1.3 |
| Silver, current version | 96.6 GB, 1,307 files | yellow 39.8, fhvhv 47.2, fhv 7.7, green 1.9; ×1.18 Bronze (flag and lineage columns) |
| Silver, replaced files awaiting VACUUM | 22.4 GB, 265 files | fhvhv 14.0, fhv 5.6, yellow 2.8; deleted by `silver_vacuum` after 7 days |
| Gold (MinIO `flag-drop/gold`) | 132 MB, 426 files | `fct_trips_daily_zone` 131.9 MB, `fct_trip_quality_monthly` 0.4 MB |
| DuckDB file (`data/flag_drop.duckdb`) | 0.5 MB | views and seeds only; marts are external Parquet |

### M3 plan (2026-12-07)

Story 1 (§3): congestion pricing, one year on. The toll started 2025-01-05; compare 2025 (and 2026 so far)
with 2024.

| Step | What | Status |
|---|---|---|
| 1. Frontend decision | Plain HTML + Observable Plot ([ADR 0001](adr/0001-frontend.md)) | Done 2026-12-07 |
| 2. Congestion zone seed | `congestion_relief_zone` seed → `stg_taxi_zones.crz_area` (inside / boundary / outside). From the share of same-zone trips charged the CBD fee (fhvhv + yellow, 2025-02..2026-09): 38 zones inside (80–99%), 6 boundary zones at 59th St (13–50%), the rest ≤ 3%. Cross-check on fhvhv: trips touching an inside zone are charged 98–99.6% of the time, outside→outside 1.2% (through-trips) | Done 2026-12-07 |
| 3. Story mart | `fct_trips_hourly_area` (marts/core): month × pickup hour × weekday/weekend × pickup area × dropoff area (`crz_area`: inside / boundary / outside / unknown) × service, with trips, miles, minutes, fares, fees, CBD-charged trips and fhvhv `driver_pay` (added to `int_trips__unioned`). Built for every month, not only from 2024: the areas are fixed geography, and a date filter would make pre-2024 months empty (the dbt-duckdb placeholder bug). ~2,250 rows / ~100 KB per month; reconciles with `fct_trips_daily_zone` (trips, fare trips, CBD-charged trips per service and month). Check on 2025-01/02: average fee per charged trip $1.50 fhvhv, $0.75 yellow, the published tolls | Done 2026-12-07 (213 months, 336k rows; totals match `fct_trips_daily_zone` for all 598 service-months) |
| 4. Site data | `make site-extracts` writes three story extracts to `site/extracts/`: `congestion_monthly` (2023-01 on, month × service × flow, sums only), `congestion_hourly` (2024 vs 2025 × weekday/weekend × hour × flow, yellow + fhvhv) and `congestion_zones` (pickups per zone and service, 2024 and 2025). Flow: within / into / out_of the zone / elsewhere; boundary zones count as outside. `make site-zones` writes `taxi_zones.geojson` (263 zones with `crz_area`, simplified 100 ft, 214 KB, 53 KB gzipped) with DuckDB spatial: GeoJSON, not TopoJSON, so no Node tool and no client library. All extracts ~600 KB raw. Found while checking: yellow and green trip distances are unusable on a few trips (below) | Done 2026-12-12 (regenerated after the distance fix) |
| 5. Page | `site/congestion/` linked from home, with trip trends, hourly profiles, minutes per mile, recorded fees, fares, ride-hail driver pay and a pickup map. See 5a–5c below. | Done 2026-12-13 (locally; review items resolved) |
| 6. Deploy | Merge to `main`; Workers Builds deploys it | Done 2026-12-13: `main` at `9d71571`, https://flag-drop.tranngocthanhbinh01.workers.dev/congestion/. Verified on production: home link, direct load of `/congestion/`, all four `extracts/*` files and `taxi_zones.geojson` return 200, every section renders in headless Chrome, latest section 03 wording live |

#### M3 story implementation and release (2026-12-13)

Step 5 is complete locally. Step 6 remains before M4. The page uses the committed extracts and ADR 0001's static page pattern.
No new mart or backfill is needed for the comparisons below.

**5a. Verify the lead and define the measures.** Compare calendar years 2024 and 2025. The January
2025 total includes four pre-toll days. Show 2023 as context and compare 2026 only with the same
months of prior years. Use yellow and high-volume ride-hail (`fhvhv`) throughout.

| Trips classified as `into` | 2024 | 2025 | Change |
|---|---:|---:|---:|
| Yellow | 5,954,835 | 7,037,221 | +18.2% |
| High-volume ride-hail | 19,731,371 | 18,975,308 | −3.8% |

These counts agree across the committed monthly and hourly extracts. Lead with the divergence.
(Figures since 2026-12-18 count yellow vendor 7, see M4.6; before that: 5,954,802, 6,955,989, +16.8%.)
In `etl/flag_drop/site_data.py`, `into` means an inside dropoff with a pickup classified as outside,
boundary or unknown. The extracts cannot isolate confirmed crossings. Explain the fee-based zone
classification and avoid attributing changes to the toll. TLC records omit private cars and transit.

**5b. Build `site/congestion/index.html` and link it from `site/index.html`.** Keep calculations
in a small testable module. Derive the text figures and charts from the same totals.

1. Show annual counts and monthly trends by service. Follow with weekday and weekend pickup-hour
   profiles from `congestion_hourly.json`. Divide each hour's inbound count by the corresponding
   year, service and day type's total inbound trips so each profile sums to 100%.
2. For trips with both endpoints inside (`within`), plot monthly minutes per mile using summed
   `trip_minutes` divided by summed `trip_miles`. Both fields exclude invalid distances.
3. Across all flows, show recorded CBD fees and charged-trip counts by service. Compare average
   fare and, for ride-hail, average driver pay using `trips_with_fare`. Divide totals after
   aggregation. Show unavailable measures and zero denominators as missing. These aggregates
   cannot establish who absorbed the fee.
4. Join `congestion_zones.json` to `taxi_zones.geojson` by zone ID. Map the absolute change in
   **all pickups** by service with a diverging scale centered on zero. Show both annual counts
   on selection. Give missing rows and null years a distinct no-data fill. Each service has 261
   rows for 263 outlines and one yellow row lacks a 2025 count. Unmapped pickups mean the map
   totals will differ from citywide totals.

**5c. Verify before release.** `tests/test_site_data.py::test_committed_congestion_extracts_agree` checks
the committed extracts: both years complete, all 24 hours per profile, and monthly versus hourly trip totals
by year, service and flow. `make test-site` (`node --test tests/congestion.test.mjs`, part of `make check`
and CI) covers unequal denominators, nulls and missing zones. `tools/check_site_extracts.mjs` stays the
deploy build's presence check only, independent of the page's code. Preview with `make site`. Local Chrome checks
covered widths of 320, 375, 768 and 1200 px, navigation both ways, day and service changes, map
selection by simulated touch and keyboard, and a visible error on a missing hourly extract.

**6. Release and close M3.** Check the Workers branch preview against the table above. After merge
to `main`, verify the production home link, direct load of `/congestion/`, charts, map and extract
requests. Record the production URL, commit and verification date here before marking M3 done.
Then start M4 with the 2015–2016 pickup-zone coverage check for story 2 (§14; done, see M4 plan).

**Implausible trip distances (found 2026-12-07; fixed 2026-12-12).** ~1,000 yellow trips a month
(0.03%) imply more than 80 mph and carried 40–50% of yellow's miles (a 9-minute Midtown trip recorded as 276,423
miles); in green 0.3% of trips carried over 80% of the miles; fhvhv ≤ 26 a month. Yellow inside the zone read
3–5 min/mile, 7–9 without them (fhvhv 6.5–8). Fix: Silver field flag `is_distance_invalid` (decision log). Applied
2026-12-12: Silver rerun (all months; flag set on 0.81% of valid yellow trips, 1.72% green, 0.05% fhvhv),
Gold rebuilt (trip totals unchanged, facts still reconcile). Yellow inside the zone now reads 7.1–9.0 min/mile
and follows fhvhv's seasonal pattern. Lesson: after adding a Silver column, rebuild the dbt views on the way up
too (`+key:"gold/int_trips__unioned" and group:"gold"` in the UI); a bare `+` also selects raw and Silver.

### M4 plan (approved 2026-12-15, story 2 trimmed 2026-12-17)

**Pickup-zone coverage check (done 2026-12-15).** Share of valid fhv trips whose pickup zone is null or
264/265, from `gold.fct_trips_daily_zone` and `silver.fhv`:

| Year | fhv, all bases | fhv, 9 known Uber/Lyft bases | fhv, other bases | yellow |
|---|---:|---:|---:|---:|
| 2015 | 29.4% | 0.1% | 76.9% | 1.6% |
| 2016 | 30.9% | 0.1% | 54.6% | 1.5% |
| 2017 | 22.2% | 0.0% | 33.9% | 1.6% |
| 2018 | 14.5% | 0.0% | 23.1% | 1.6% |

The gaps come from whole bases: many report no location at all (100% unknown), and they form a long tail
(none holds more than 9% of the gaps). The 9 app bases checked (B02510, B02512, B02598, B02617, B02682,
B02764, B02765, B02835, B02836) have zones from 2015 on. That list is incomplete: "other bases" still
held 14.0M trips in 2019-01, but all of fhv fell to 1.7M in 2019-02, so most of them are app trips under
bases not listed (affiliated Uber bases, Via, Juno, Gett). Consequence: the 2026-12-07 rule (all fhv
through 2019-01 counts as ride-hail) overstates the ride-hail line before 2019-02, and 2015–2016 borough
splits miss about a third of trips, and not at random.

Plan v3, approved 2026-12-15 after two reviews. Steps run in order unless noted; M4.0 is written down before
any code.

**M4.0 Methodology (documented 2026-12-15).**

Use the population in `fct_trips_daily_zone.trips` throughout. Count valid trips in the file month
(`ds_partition_date`), excluding out-of-period records. Keep trips with missing pickup zones in service
totals. A missing month is unavailable, never a measured zero.

**Historical classification.** From 2015-01 through 2019-01, count only `app` trips from `fhv`
as ride-hail. From 2019-02 use `fhvhv` alone. Before 2015, leave ride-hail unavailable.

- Classes: `app` (with company), `other`, `unknown`. Every fhv trip lands in exactly one.
  Keep missing or unmatched dispatching bases in `unknown`. A trip must never match multiple seed rows.
- Rule approved 2026-12-15. Accept a unique February–March 2019 dispatch licence match as
  `app` for the historical window unless contradicted by dispatch evidence. Keep unmatched
  and conflicting bases `unknown`. Vehicle affiliations and guide-only matches provide context
  but cannot assign a class under this rule.
- Temporal assumption: a base keeps one class for 2015-01..2019-01. The seed gets effective dates only if
  the evidence shows a base switching company.
- Volume continuity across 2019-01/02 is per day and only a diagnostic, never the acceptance test.

**Coverage and publication.** Compute both diagnostics before filtering to a borough.

| Monthly measure | Numerator | Denominator |
|---|---|---|
| Unknown base share | Valid fhv trips classified as `unknown` | All valid fhv trips that month |
| Known pickup share by service | Service trips with a pickup zone in the lookup from 1 through 263 | All valid trips for that service that month, including unknown pickups |

For historical ride-hail, measure pickup coverage among classified app trips. Null, unmapped, 264
and 265 pickups lack a usable zone. Zone 1 (Newark Airport) has a known location outside the five
NYC boroughs. Report it separately from missing locations and exclude it from borough shares.

- Citywide counts and shares never depend on pickup coverage. They include trips with missing pickups.
- Borough comparisons use a 95% gate (set 2026-12-17). Each participating service needs a known pickup
  share of at least 95% over the published period, compared unrounded. Otherwise suppress that period's
  borough comparison and show the gap in the series. A missing or zero denominator fails.
- The gate follows the grain of the published figure (decided 2026-12-17). Monthly analyses (story 2.4,
  story 3) gate each month. Annual analyses (story 2.2) gate the year's pooled coverage, and also require
  all 12 months present. A year with one bad week passes; a year with low coverage overall still fails.
  Name any month below 95% inside a published year in the page limitations.
- Why 95%: M4.1a found every month from 2019-02 passes at 90%, 95% and 98% for yellow, green and
  FHVHV, so from then on the gate guards against regressions, not a filter. The threshold matters only
  for 2019-01, story 3's January baseline: it passes at 95% (app 95.5%, yellow 97.9%) and fails at 98%.
  Yellow alone reached at least 97.9% in every month from 2015.
- Yellow 2011–2014 (measured 2026-12-17 from `fct_trips_daily_zone`): all 48 months present, monthly
  coverage 96.9%–99.0% except May 2013 at 94.83%. On 21–26 May 2013, pickups in zones 264 and 265 rose
  from about 3% to 22% of daily trips, then returned to normal on 27 May. That is about 550k trips without
  a usable zone, 0.3% of 2013's 171M. 2013's annual coverage is 98.1%, so it passes the annual gate.
  The loss was spread across boroughs. Compared with the average of the weeks two weeks before and after,
  zoned trips fell 16–23% in every borough with volume (Manhattan −23%, Queens −21%, Bronx −19%, Brooklyn
  −16%; Memorial Day weekend explains part of this). So small boroughs are not distorted: the Bronx's 2013
  total (96,516) is understated by about 280 trips.
- Explain on the page that missing pickups cannot be assigned to boroughs and may be concentrated
  in particular boroughs even when citywide coverage is high.

**Analysis windows (2026-12-17).**

| Analysis | Window | Metric | Why |
|---|---|---|---|
| Story 2.1: citywide yellow | 2011–2025, annual | Trip counts | 2025 is the last complete year; 2026 is unavailable under the twelve-month rule |
| Story 2.2: yellow by borough | 2011–2025, annual | Trip counts, annual gate | Same; all 15 years pass (2013 at 98.1%) |
| Story 2.3: citywide ride-hail vs yellow | 2015 → latest month | Range until 2019-01, then one value | Ride-hail is unavailable before 2015 |
| Story 2.4: ride-hail share by borough | 2019-02 → latest month | Share of yellow + green + ride-hail | Borough ranges before 2019-02 are too wide |
| Story 3: COVID and recovery | 2020 → latest month | Recovery index against the same month in 2019 | Monthly, so not limited to complete years |

Yellow appears in both stories with different jobs. Story 2 shows the long arc in counts. Story 3
explains the COVID break and the recovery with the index, for all services. Only story 3 publishes
recovery figures, so the same number never appears in two forms.

**Story 2 (trimmed 2026-12-17).** Four analyses:

1. Annual citywide yellow trips, 2011–2025, independent of pickup coverage. Require a reported count
   for every file month from January through December. If any month is missing, mark the year
   unavailable and omit comparisons that depend on it.
2. Annual yellow pickups by borough, 2011–2025, for years that pass the annual gate with yellow as
   the only participating service. All 15 years pass. The limitations note the May 2013 recording gap.

3. Citywide ride-hail against yellow, monthly from 2015. Let `A` be ride-hail trips, `U` unknown-base
   FHV trips and `D` the sum of yellow, green and ride-hail. Through 2019-01, publish ride-hail as the
   range `A` to `A + U`, and its share as `100 × A / D` to `100 × (A + U) / (D + U)`. Explain that the
   range assumes the assigned classes are correct and that `U` may include car services. From 2019-02,
   FHVHV gives a single value. Claim a rise only if the later lower bound exceeds the earlier upper
   bound. If the ranges overlap, show the uncertainty and withhold a direction of change.
4. Ride-hail share by pickup borough from 2019-02 only: `100 × A / D` for months that pass the gate,
   published only when `D > 0`. The page says why borough shares start there: before 2019-02, unknown
   bases (8.5–43.8% of FHV trips a month) and app pickup coverage of 92–95% from mid-2016 leave the
   ranges too wide (Bronx, January 2015: 16% to 66%).

For analyses 1 and 2, mark 2020 as a break in the charts and split the claims. Story 2 explains
2011→2019, the decline as ride-hail grew. It describes 2019→2025 only in counts and links to story 3
for the recovery and to story 1 for 2025 in the congestion zone. It never compares 2011 directly
with 2025, which would mix the ride-hail decline with the COVID collapse.

Dropped 2026-12-17: borough ride-hail shares before 2019-02, their unknown-base bounds and the
1,000-trip floor (decision log).

**Story 3.** From 2020 to the latest month, for yellow, green and ride-hail. Within each service and
geography, divide monthly trips by calendar days in the month,
including leap days. Divide this daily rate by the daily rate for the same calendar month in 2019
and multiply by 100. An index of 100 means equal daily volume. Require usable data in both periods
and a positive baseline. A measured zero in the comparison month gives an index of zero. Apply
the 95% gate to both periods for borough comparisons, each service on its own pickup coverage. A borough index
also needs at least 1,000 trips in its 2019 baseline month (added 2026-12-18): only Staten Island's yellow and
green taxis fall short (about 150–400 trips a month), and they are not published.

January 2019 ride-hail was verified in M4.2 (2026-12-17), so January recovery points are published like
any other month. The January baseline uses app trips only, a lower bound: unidentified bases added 9.3%
on top. The app-only figure is still the better estimate. App trips run on smoothly into February's FHVHV
(+4.85% a day, against +1.35% for yellow). Counting the unidentified bases as apps would instead show a
4.1% step down at the handover, against a rising trend. Describe unrecovered volumes as "still below 2019 levels as of <latest comparable month>".

**M4.1a Classification research (completed 2026-12-15).** Run the
[notebook](../notebooks/fhv_base_classification.ipynb) with the project kernel to regenerate
[review tables](../notebooks/fhv_review/) and check the [seed](../etl/dbt/seeds/fhv_bases.csv).
No Gold models changed.

- Historical Silver and the classified counts each reconcile exactly to Gold by file month and
  pickup zone, including null zones. Across 49 months, 541,584,005 of 671,838,210 valid trips
  matched an app. The remaining 130,254,205 are unknown, including 169 trips with invalid or
  missing dispatch identifiers. No bases were positively identified as `other`.
- Of 34 dispatchers with a [high-volume licence](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_hvfhs.pdf)
  in February–March 2019, 33 appeared in the historical window. B02844 did not. The seed has
  33 app bases and 922 unknowns. No dispatcher had multiple licences in those two months.
  Earlier FHV records cannot establish uninterrupted ownership.
- The [FHV dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_fhv.pdf)
  identifies affiliation as a vehicle attribute. Of 89,996,921 historical B02510 dispatches,
  75,179,074 involved a vehicle base linked to a different licence. Using affiliation to infer the
  dispatching company would mislabel these trips. The [TLC guide](https://www.nyc.gov/assets/tlc/downloads/pdf/trip_record_user_guide.pdf)
  links B02907, B02908, B02404 and B02598 to apps. Their 5,867,720 trips remain unknown under
  the direct-match rule.
- The daily handover comparison is 683,592 classified app trips in January 2019 versus 716,754
  FHVHV trips in February. Historical unknown shares ranged from 8.50% to 43.78% by month.
  January 2015 Bronx ride-hail share ranges from 16.03% to 66.30% among known pickups.
  A citywide pickup gate alone cannot support a claim of a borough majority.

| Pickup gate | Months passing, Jan 2015–Sep 2026 | Borough-months passing | Also requiring D ≥ 1,000 |
|---|---:|---:|---:|
| 90% | 141 | 705 | 705 |
| 95% | 111 | 555 | 555 |
| 98% | 108 | 540 | 540 |

All three first pass in January 2015. At 95%, app coverage excludes July 2016 through December
2018. See [monthly failures](../notebooks/fhv_review/gates.csv) and
[borough bounds](../notebooks/fhv_review/boroughs.csv). The smallest denominator was 1,056
in Staten Island. The 1,000-trip floor would change no results. Select the pickup threshold and
confirm the publication rule for uncertain shares before releasing comparisons.
(Resolved 2026-12-17 by trimming story 2; see M4.0.)

**M4.1b Gold (built and verified 2026-12-16).**
- `fct_fhv_trips_monthly_base`: month × pickup zone (nulls kept) × dispatching base, full fhv history.
  Use the M4.0 population. Count only `is_valid_trip and not is_out_of_period` and group by
  `ds_partition_date` as the file month, pickup zone and dispatching base.
  Both history marts use the `fhv_history` tag and run unpartitioned in `fhv_history_dbt_assets`.
- The seed joins downstream in `fct_fhv_trips_monthly_classified.parquet`, so a seed edit never rescans Silver.
  Left join on `upper(trim(dispatching_base_num))` and retain unmatched trips as `unknown`.
  Apply the historical mapping only through January 2019. From February 2019 onwards, label
  remaining FHV trips `other` and take app trips from FHVHV.

The live build wrote one `fct_fhv_trips_monthly_base.parquet` file with 1,274,399 rows covering
140 file months (2015-01 through 2026-08). All 811,955,773 valid trips reconciled to the daily
fact by month and zone, including 226,843,179 with null pickup zones. Historical app and unknown
counts matched M4.1a. The post-handover FHV total was 140,117,563.

- Rebuild the Compose code location to load the job and sensor. By default `fhv_history_sensor`
  checks Dagster materializations every minute. It batches FHV Silver changes and waits until
  the daily fact has a newer materialization for every affected month. The first tick considers
  all recorded FHV months. It does not launch monthly runs or detect writes outside Dagster.
- With the daily fact available, launch `refresh_fhv_history` for a manual retry, or run
  `make dbt ARGS="build -s fhv_bases stg_silver__fhv tag:fhv_history"` for a direct rebuild.
  The sensor advances its cursor when requesting a run. Retry failed runs in Dagster.
  Reconciliation belongs to `gold/fct_fhv_trips_monthly_classified`. The monthly Dagster selection
  explicitly excludes this test. For standalone monthly dbt builds use
  `--select tag:monthly --exclude assert_fct_fhv_trips_monthly_classified_reconciles`.
- For a seed-only refresh, `make dbt ARGS="build -s fhv_bases+"` rewrites only the classified
  file and runs reconciliation. Seed keys must match `B[0-9]{5}`.
- Publication uses `flag_drop.utils.explore.connect()` to read `gold.fct_fhv_trips_monthly_classified`
  and `gold.fct_trips_daily_zone` directly from MinIO. The scratch catalog is shared via the
  Compose bind mount and only needed for dbt builds. A January 2012 backfill passed in an
  isolated catalog without history models.
- DuckDB allows one writer per catalog file. Because the host and Compose share it, a host
  `make dbt` fails with a lock error while a Dagster dbt run holds it, and vice versa. Stop
  `fhv_history_sensor` before host dbt builds and start it again afterwards.
- The sensor compares when materializations were recorded, not which Silver version each run
  read. If FHV Silver is rewritten while a monthly Gold run is in progress, that run can count
  as caught up. History is then rebuilt from newer Silver and reconciliation fails. Rerun the
  monthly partition and then `refresh_fhv_history`.

**M4.1c Publication checks (scope cut 2026-12-17; done 2026-12-17).** Reproduce the measurements story 2 and story 3
still need, from Gold, in code the extracts reuse.
- `etl/flag_drop/ride_hail.py` takes a `connect()` connection and returns DuckDB relations that
  `site_data.py` imports in M4.3 and M4.4. Computing at extract time means it can't go stale: a dbt mart
  would read daily Gold, but the history sensor only watches FHV Silver.
- Inputs: classified FHV before 2019-02, and daily yellow, green and FHVHV, each aggregated to
  month × zone × series, then combined with `UNION ALL`, so daily and base rows never multiply.
- Outputs: monthly app and unknown trips, unknown share (null from 2019-02, where M4.0 does not define
  it), known pickup share by service, the 95% gate with failing services, the citywide ride-hail
  range, yellow by borough, and ride-hail share by borough from 2019-02.
- Offline pytest on a small DuckDB fixture: a missing service-month and a zero denominator fail the
  gate; null, 264 and 265 pickups count as unknown; Newark is known but left out of boroughs; the
  lower bound never exceeds the upper bound; the unknown share is null after the split.
- `make ride-hail-check` runs against MinIO and compares with `notebooks/fhv_review/`: all 141 rows of
  `monthly.csv`, the 0.95 rows of `gates.csv`, and `boroughs.csv` from 2019-02 (where `U` = 0). Counts
  must match exactly and shares within 1e-12.
- Yellow's 2011–2014 coverage is recorded in M4.0. `gates()` takes the grain as a parameter: monthly
  for 2.4 and story 3, annual for 2.2. The fixture includes a year with one failing month that passes
  annually, and a year whose pooled coverage fails.

Results (2026-12-17). `ride_hail.py` and 9 offline tests are in place (full suite 376 passed).
`make ride-hail-check` against MinIO found 0 mismatched rows in `monthly.csv` (141 months), `gates.csv`
and `boroughs.csv` from 2019-02. The gate also matched at 0.90 and 0.98, not only at 0.95. The annual
yellow gate passes every year from 2011 to 2025, 2013 included; 2026 fails with 9 of 12 months, as the
twelve-month rule requires.

The citywide range is available in all 141 months, and no lower bound exceeds its upper bound:

| Month | Ride-hail share of yellow + green + ride-hail |
|---|---|
| 2015-01 | 10.3%–16.1% |
| 2017-01 | 49.2%–55.9% |
| 2018-12 | 71.0%–72.9% |
| 2019-01 | 71.7%–73.5% |
| 2019-02 | 72.4% (FHVHV) |
| 2026-09 | 84.5% |

The rise passes the M4.0 claim rule: the 2017 lower bound is above the 2015 upper bound. The handover is
continuous: 2019-02's FHVHV share falls inside January 2019's range, which independently supports the
seed classification.

**M4.2 Reconcile, then switch the home page (done 2026-12-17).** From 2015-01 to 2019-01 the ride-hail
line drops from all FHV trips to classified app trips (2015-01: 2.72M to 1.63M). Headline numbers don't
change: the total includes every series, and the app-to-yellow multiple uses 2025, after the split.

1. One source for the split rule. `monthly_trips()` reads `ride_hail.SERIES` instead of its own `case` on
   `service`. `site_data.py` imports `SPLIT_MONTH` from `ride_hail.py`; `FHV_RIDE_HAIL_LAST_MONTH` goes.

   | Extract series | From SERIES | Home chart |
   |---|---|---|
   | `yellow`, `green` | unchanged | lines |
   | `ride_hail` | `app`: FHV app bases before 2019-02, FHVHV from 2019-02 | line |
   | `unknown_base` | `unknown`, before 2019-02 only | band above the ride-hail line |
   | `car_service` | `other`: FHV from 2019-02 | not drawn; counted in the total |

2. Reconcile before writing. `monthly_trips()` raises if any month's extract total differs from
   `sum(trips)` in `fct_trips_daily_zone`. This catches a stale history mart (the M4.1b sensor note)
   at export time, before it reaches the site.
3. Tests in `test_site_data.py`. The fixture gains `fct_fhv_trips_monthly_classified`. Cover the series
   mapping, totals equal to the daily fact per month and overall, and the reconcile check raising on a
   stale mart.
4. Home page. Draw a light ride-hail band from `ride_hail` to `ride_hail + unknown_base`, 2015-01 to
   2019-01, with one `Plot.areaY` mark under the line; it meets the line at the handover. Tooltip shows
   the range before 2019-02. Rewrite the note "What does the purple line include before 2019?": app trips
   come from dispatch bases matched to app licences, and the band covers bases that could not be
   identified, which may include car services. Legend and aria-label describe the band. Chrome checks at
   320/375/768/1200 px, keyboard, and a visible error on a missing extract.
5. Verify January 2019 (done 2026-12-17). Three checks, all consistent with no step at the handover:
   - Daily app trips rose from 683,592 in January to 716,754 FHVHV in February (+4.85%). Yellow, the
     seasonal control, rose 1.35% per day over the same two months.
   - App trips per yellow trip rose 3.5% from January to February. Month-to-month changes from 2018-08
     to 2019-01 ranged from −3.8% to +6.6%, and the two months before the handover were +4.2% and +3.8%.
   - The 2019-02 share (72.4%) falls inside January's range (71.7%–73.5%).

   January's unidentified bases (63,472 a day) are within 10% of the 2018 level (70,000–72,000 a day),
   so no app volume moved into them just before the handover. The January ride-hail exclusion is removed
   from M4.0's story 3 rules and from M4.4.
6. Decision log (done 2026-12-17). The 2026-12-04 and 2026-12-07 rules carry "Revised 2026-12-17" lines,
   and a new entry records app-only ride-hail with the unknown-base band.
7. Release (done 2026-12-17). Extract committed in `985d81b`; branch preview checked; merged to `main`
   in PR #6 (`a9a4bad`), Workers Builds and `check` passed. Production verified at
   https://flag-drop.tranngocthanhbinh01.workers.dev/: `/`, `/congestion/` and the extracts return 200;
   the page and `monthly_trips.json` are byte-identical to the commit (647 rows, 49 `unknown_base` months
   2015-01..2019-01, total 4,412,927,908); the chart shows the band and the headline numbers are
   unchanged (4.41 billion, −73%, 5.2×, −96%).

**Verification, three layers (M4.2–M4.4).**
- dbt: `app` + `other` + `unknown` = fhv trips in `fct_trips_daily_zone` per month and pickup zone,
  null zones included.
- Extract generation: `site_data.py` checks each extract's aggregates against its source mart before
  writing.
- CI (offline): committed extracts internally consistent, complete, coverage rule satisfied.
- Per story page: `node --test` for calculations, nulls, zero denominators and gated months;
  `tools/check_site_extracts.mjs` extended to the new files; Chrome checks at 320/375/768/1200 px,
  keyboard use, visible error on a missing extract; a limitations section; branch preview, then
  production verified and recorded here.

**Story pages, shared rules (planned 2026-12-17).** Story 2 ships first: its measures already exist in
`ride_hail.py` and it explains the home page's new band. Story 3 follows.
- Python computes every published value: counts, shares, ranges, the recovery index and a `usable` flag
  from `gates()`. The page's `metrics.mjs` only selects rows, formats numbers and applies the claim rule.
  This departs from M3, whose page divided raw sums, so the range and gate rules live in one language.
  The M5 explorer reads the same values and flags.
- Each page follows the M3 layout: `site/<story>/` with `index.html`, `story.js`, `story.css` and
  `metrics.mjs`. It has a lede computed from the extracts, a methodology and limitations section, and links
  to the other stories.
- New extracts go into `site_data.EXTRACTS`, `tools/check_site_extracts.mjs` and
  `test_every_extract_has_a_builder_and_a_deploy_check`. Each is reconciled to its source before writing.
  A pytest on the committed files checks citywide totals against `monthly_trips.json`.
- Release as in M4.2: Chrome at 320/375/768/1200 px and keyboard, a visible error on a missing extract,
  `node --test` in `make test-site`, branch preview, then production verified and recorded here.

**M4.3 Story 2, "The rise of ride-hail".** The four analyses in M4.0.
1. Extracts. `ride_hail_yellow_annual.json`: year × geography (citywide and the five boroughs), trips,
   and `usable` from the annual yellow gate. `ride_hail_share_monthly.json`: month × geography, ride-hail
   low and high counts and shares, and `usable` from the monthly gate (citywide is always usable). The
   citywide yellow total is reconciled to `fct_trips_daily_zone` before writing.
2. pytest: builders on fixtures, plus committed-extract agreement with `monthly_trips.json` for citywide
   yellow and ride-hail per month.
3. `metrics.mjs` and node tests:
   - the claim rule: a rise only when the later lower bound exceeds the earlier upper bound;
   - percentage change split at 2020: 2011→2019 explained, 2019→2025 described, never 2011→2025;
   - borough-months that fail the gate are skipped and shown as gaps.
4. Page sections:
   - Lede.
   - Yellow 2011–2025, annual, with the 2020 break.
   - Where yellow stopped going: borough small multiples, each panel on its own y-scale and labelled with
     its 2011→2019 change, since Manhattan (155M yellow trips in 2013) and the Bronx (96,516) can't share
     an axis.
   - Citywide ride-hail share: the band until 2019-01, then a line.
   - Ride-hail share by borough from 2019-02.
   - Limitations: unidentified bases, the pickup gate, the May 2013 recording gap, Newark, and green
     taxis. Green taxis started serving street hails outside Manhattan in August 2013, so part of
     yellow's outer-borough decline after 2013 went to green, not to ride-hail.
5. Release.

Done 2026-12-18.
- Steps 1–2 committed in `24821dd`.
- Step 3: `site/ride-hail/metrics.mjs` and `tests/ride_hail.test.mjs` (13 tests, run by `make test-site`).
  `shareDirection` returns `rise`, `fall` or `null`: a fall mirrors the rise rule, touching ranges and
  gated points give `null`. `yellowChangePct` throws on a change from before 2019 to 2020 or later.
- Step 4: the page at `/ride-hail/`, checked in Chrome at 375 and 1200 px. Every figure, the lede
  included, comes from the extracts. Borough share panels share one 0–100% scale; the yellow panels each
  have their own. The yellow line breaks at 2020. The yellow colour is below 3:1 contrast on the
  background, so a "Show the numbers" table holds the annual counts. The citywide share chart has one
  too (each January plus the latest month), so the pre-2019 ranges can be read without hovering.
- Step 5, release. Merged to `main` in PR #7 (`37d0a9d`). Local checks before the push: Chrome at
  320/375/768/1200 px with no horizontal overflow; chapter links size to their labels below 540 px so none
  wrap; 19 tab stops in reading order, each with a visible outline, and the tables open with Enter; with
  `ride_hail_share_monthly.json` removed the page hides the story and shows the error; no console errors.
  Production verified at https://flag-drop.tranngocthanhbinh01.workers.dev/ride-hail/: the page, its
  four files, both new extracts, `monthly_trips.json`, `/` and `/congestion/` return 200 and are
  byte-identical to `main`; all 12 charts render with no console errors; the lede reads −52% (2011→2019),
  10.3%–16.1% (2015-01) and 84.5% (2026-09), the peak note 94.1% (2020-04), the lowest borough share
  Manhattan at 69.3%.
- Left for later: the link to story 3 (when M4.4 ships), a home page link (M4.5), the header brand
  wrapping at 320 px on both story pages, and moving the copied CSS, table helper and chapter tracking
  into shared files (M4.5).

Findings while writing the page (2026-12-18), from `monthly_trips.json`, Gold and yellow Silver:
- The citywide share peaks at 94.1% in April 2020 because yellow fell faster than apps (−97% and −80%
  against April 2019), not because apps grew. The page says so in one sentence, which appears only while
  the peak month falls in 2020, and gives only the share. The percentage changes belong to story 3.
- Bronx yellow (about 0.2% of citywide yellow) follows how trips were booked, not street-hail demand,
  and the page's limitations say so:
  - 2020–21: vendor 2's Bronx pickups stayed at 10–14k a month while its citywide trips fell 97%, then
    dropped to about 1.3k a month by early 2022. That is why Bronx 2020 (146,435) is close to 2019
    (174,796), and it also inflates the 2019 endpoint of the Bronx 2011→2019 change (Bronx yellow rose
    90% from 2017 to 2019).
  - 2024–25: Flex Fare (`payment_type = 0`) Bronx pickups rose from about 300 a month in mid-2023 to
    26,473 in March 2025; metered pickups went from about 4.8k to 8k. The steps in 2024-03 and
    2025-02/03 are Flex Fare. The growth is spread across zones (top zone 8.9% in 2025, similar to 2019).
- From 2026-05 to 2026-06, vendor 1's metered yellow pickups fell 99% in the Bronx (21,884 to 317), 96% in
  Brooklyn, 36% in Queens and 16% in Manhattan, while vendor 2 and Flex Fare barely moved. 2026 is outside
  story 2's yellow window, but the drop raises borough ride-hail shares from 2026-06 (Bronx 99.2% in
  2026-09). Resolved 2026-12-18 as a source reporting change; see "Yellow series break at 2026-06" in M4.4.

**M4.4 Story 3, "COVID and recovery".** Recovery index by service (yellow, green, ride-hail) and
geography, 2020 to the latest month, as defined in M4.0.
1. Computation. `recovery_index(con)` builds on `ride_hail.SERIES` and `gates()`. Borough rows need the
   gate to pass both in the month and in its 2019 baseline.
2. pytest. Feb 2020 and Feb 2024 have 29 days against 28 in Feb 2019. A measured zero gives an index of 0;
   a missing month, a zero baseline or a gated borough-month gives null.
3. Extract. `recovery_monthly.json`, about 1.5k rows. Citywide trips must equal `monthly_trips.json`.
4. Page sections:
   - Lede: the April 2020 collapse and the latest index by service.
   - Citywide recovery curves, with a reference line at 100.
   - Borough small multiples.
   - "Still below 2019 levels as of <latest month>".
   - Limitations, including the January baseline note in M4.0.
5. Release.

Done 2026-12-18.
- Steps 1–3 committed (`bb33629`, `037ac57`): `recovery_counts`, `daily_rate_index` and `recovery_index` in
  `ride_hail.py`; `recovery_monthly.json` (1,458 rows, 2020-01..2026-09) reconciled to `monthly_trips`;
  `make site-extracts ARGS="name.json ..."` rebuilds selected extracts only.
- Baseline floor: `MIN_BASELINE_TRIPS = 1000` nulls 162 rows, Staten Island yellow and green in every month.
- Step 4: the page at `/recovery/`. Citywide curves with a dashed line at 100, end labels, and the yellow
  break drawn as a gap and a dotted rule; borough small multiples on one shared scale; a "Where trips stand"
  table and sentences built from `claimPoint`, with Bronx and Brooklyn yellow anchored on 2026-05 and marked
  †. Services use yellow #cc8500, green #00856e and ride-hail #644bc4; the palette passes every pair for
  colour-blind separation (green #2f8f4e failed against yellow, ΔE 5.7 protan). Values within 0.5 of 100
  show one decimal so a rounded "100" never sits beside "still below".
- Checks: 22 Node tests and 401 pytest tests pass; Chrome at 320/375/768/1200 px with no overflow; the
  81-row numbers table opens from the keyboard; a missing extract shows the error; no console errors.
- Story 2 now links to story 3 in its header and footer.
- Latest values (2026-09, citywide): ride-hail 105, yellow 58, green 10. Bronx and Brooklyn yellow stand at
  248 and 167 before the break (Flex Fare; see the M4.3 findings), so the page says "at or above 2019
  levels" for them instead of "still below".
- Step 5, release. Merged to `main` in PR #8 (`c03588b`, page commit `849cc8c`). The dev preview was checked
  first: files byte-identical to `849cc8c`, copy matching local. Production verified at
  https://flag-drop.tranngocthanhbinh01.workers.dev/recovery/: the page, its four files,
  `recovery_monthly.json`, `monthly_trips.json`, `/ride-hail/`, `/` and `/congestion/` return 200 and are
  byte-identical to `main`; all 6 charts render with no console errors; no overflow at 320 or 768 px; the
  81-row table opens with Enter; the lede reads 3% and 20% (2020-04) and 105, 58 and 10 (2026-09); the
  standing note names May 2026 for the anchored values; `/ride-hail/` links to `/recovery/` in its header and
  footer.
- Left for later: shared story CSS and JS (M4.5), the header brand wrapping at 320 px on all three story
  pages, the 2026-06 FHV car-service dip, and the vendor-volume Silver check.

**Yellow series break at 2026-06 (investigated and decided 2026-12-18).** Vendor 1 stopped reporting most of
its metered trips outside Manhattan from the 2026-06 file on. Our pipeline reproduces the raw file exactly.
- Raw files: vendor 1 rows fell from 805,221 (2026-05) to 613,145 (2026-06) and 595,928 (2026-07); its
  outer-borough metered rows went from 137,736 to 40,557. Silver keeps every raw row (about 0.1% flagged
  invalid), so the pipeline is not the cause.
- It is a step on the first day of the file: vendor 1 metered outer-borough pickups were 5,461 on Tuesday
  26 May and 1,365 on Tuesday 2 June. No other vendor, Flex Fare or green picked the trips up.
- The same file adds `request_source` (§2), set only on Flex Fare trips: `HV0003` (Uber's HVFHS licence)
  1.67M of about 1.98M Flex Fare trips in 2026-06..07, then `A` (about 298k), e-hail licences
  `EH0004`/`EH0010`, and `CC`. Metered trips always have it null.
- The records can't say whether the trips stopped or stopped being reported. Vendor 1's metered Bronx
  pickups had risen from about 6.5k a month (early 2025) to 23k (2026-04) before falling to 317, so the
  rise may have been the unusual part. Only the TLC can confirm.
- Effect: citywide yellow steps down about 4–5% in 2026-06; Bronx and Brooklyn yellow are not comparable
  across the boundary; story 2's borough shares from 2026-06 move slightly.

Rule for story 3 (and the M5 explorer):
- Yellow rows carry a `series_break` flag computed in Python, true for 2026-06, so the boundary lives in
  one place. The page draws a gap in every yellow line before that month, like story 2's 2020 break.
- The index is still published after the break, citywide and by borough.
- Any "still below 2019 levels" claim for Bronx or Brooklyn yellow names the latest month before the
  break, not the latest month.
- Limitations: "From June 2026, one yellow taxi vendor reports far fewer metered trips outside Manhattan.
  Yellow figures before and after that month can't be compared directly."
- pytest: the flag is set for yellow only and only for the break month; a borough claim never anchors
  on a month after the break.

Also seen, not investigated: FHV car-service trips dip in 2026-06 (2.42M in May, 1.89M in June, 2.14M in
July; outer-borough pickups about halved). Car services are outside every share and index, so this only
affects the home page total.

Follow-up: a Silver asset check on vendor volume (flag a vendor × borough × service month that moves more
than 50% against its trailing mean). The pickup gate measures zone coverage, so it can't catch missing rows.

**M4.5 Home page story index (planned 2026-12-18).** Cards (number, title, one-line finding, thumbnail) above
the citywide chart, plus three fixes found while planning:
- The home stat "−73%, yellow taxi trips, 2011 to 2025" compares across the 2020 break, which story 2 never
  does (story 2: −52%, 2011→2019).
- The home stat "−96%, February to April 2020" publishes the COVID collapse in a second form; M4.0 gives
  recovery figures to story 3 alone.
- The home page's yellow #c98a00 and green #2f8f4e are the pair that failed colour-blind separation in M4.4
  (ΔE 5.7 protan).

Decisions (2026-12-18): cards read a new Python-built `story_cards.json`, not the story extracts; the home
stats align with the stories; shared assets cover the three story pages only, and the home page keeps its own
design system and dark mode.

1. Shared story assets. Move the code copied across `/congestion/`, `/ride-hail/` and `/recovery/` into
   `site/shared/story.css` (base styles) and `site/shared/story.mjs` (`load`, `table`, chapter tracking, the
   load-error message). Each page keeps only its own styles and charts. Fix the header brand wrapping at
   320 px in the shared stylesheet. Done when screenshots of all three pages at 320/375/768/1200 px match
   pixel for pixel before and after, apart from the header fix, and the node tests pass.
2. `story_cards.json`. Built in `site_data.py` from the same functions as the story extracts, never from new
   SQL. Each story gets its headline values and a small thumbnail series:
   - 01 congestion: yellow and ride-hail inbound change, 2024→2025; thumbnail: monthly inbound yellow trips
     with the toll start.
   - 02 ride-hail: the citywide share range in the first month (2015-01) and the latest value; thumbnail:
     the citywide share, band then line.
   - 03 recovery: the latest citywide index for ride-hail and yellow; thumbnail: both citywide index lines and
     the line at 100.
   pytest: builders on fixtures, and the committed cards agree with the committed story extracts value for
   value. Registered in `EXTRACTS` and `tools/check_site_extracts.mjs`.
3. Home cards. Three cards replace the single "Read the story" link, above the stats. Card wording and number
   formatting move into `site/cards.mjs` with node tests; the home page's inline script imports it. Each card
   is a plain link rendered in the HTML, so navigation works when the data fails to load: only the finding
   and thumbnail need the extract. Thumbnails are small Plot charts using the home page's colour variables,
   redrawn when the colour scheme changes.
4. Home stats and palette. Yellow 2011→2019 (matching story 2) replaces 2011→2025; the COVID stat goes
   (the story 3 card carries the collapse). Total trips and the 2025 app-to-yellow multiple stay. Home green
   becomes #00856e, with a dark-mode variant checked by the palette validator against the dark background.
5. Checks and release. Node tests in `make test-site`; Chrome at 320/375/768/1200 px in light and dark mode;
   keyboard through the cards; with `story_cards.json` missing the cards still link and the rest of the page
   loads; branch preview, then production verified and recorded here.

Progress (2026-12-18):
- Step 1 committed (`e75b109`): shared story CSS and JS; header brand fix at 320 px.
- Step 2 committed (`8c6904c`): `congestion_card`, `ride_hail_card` and `recovery_card` in `site_data.py` take
  the story extract payloads, never a connection, so the cards can't drift from the stories. pytest rebuilds
  the cards from the committed extracts and compares them with the committed `story_cards.json`.
- Step 3 committed (`585680d`, layout `d3125d1`): three card links in the HTML; finding and thumbnail from
  `story_cards.json`. `site/cards.mjs` reuses the stories' `formatShare`, `formatIndex` and `breakMonth`. The
  recovery thumbnail shows the 2026-06 yellow break as a gap and a dashed "Yellow series break" rule. The
  recovery card carries yellow's April 2020 low (3% of 2019), so the collapse lives on card 03 alone. Cards
  sit in one column or three, never two plus one.
- Step 4 committed (`438c0d8`): yellow 2011→2019 (−52%) via story 2's `yellowChangePct`; `yellowFirstYear`
  moves to `ride-hail/metrics.mjs`, shared by story 2 and the home page; the COVID stat is gone.
  Palette, validator with all pairs: light green #00856e (protan ΔE 6.4 → 12.5). Dark mode needed more than
  green: yellow #f2b632 (L 0.81) and ride-hail #9d90ff (L 0.71) were above the dark band's 0.70 ceiling, so
  dark is now yellow #cc901c, green #2bb39a, ride-hail #8f80f5, every check passing (worst protan ΔE 13.6).
  `--accent` stays #f2b632 for text. Light yellow #c98a00 keeps a contrast WARN (2.83:1, legend and hover
  values as relief).
- Step 5 checks: 34 Node tests and 407 pytest tests pass. Chrome over DevTools at 320/375/768/1200 px in
  light and dark mode: no horizontal overflow, no console errors, three findings and thumbnails, three
  stats, thumbnail colours match the scheme and redraw when it changes. Tab reaches the three cards in order
  with a visible focus ring; Enter follows the link. With `story_cards.json` answering 404 the cards keep
  their links and draw nothing, and the stats, chart and lede load. Branch preview at
  https://develop-flag-drop.tranngocthanhbinh01.workers.dev/: every changed file byte-identical to `d3125d1`
  and the same checks pass; story 2's lede unchanged.
- Released: merged to `main` in PR #9 (`5f9edd2`). Production verified at
  https://flag-drop.tranngocthanhbinh01.workers.dev/: all 25 files under `site/` return 200 and are
  byte-identical to `main`; the step 5 Chrome checks pass unchanged (both modes, four widths, keyboard,
  `story_cards.json` missing); the cards read +16.8%/−3.8%, 10.3%–16.1% to 84.5%, and 3% (April 2020) to
  105/58 (September 2026); the stats read 4.41 billion, −52% (2011 to 2019) and 5.2× (2025); `/congestion/`,
  `/ride-hail/` and `/recovery/` render their charts, and story 2's lede is unchanged.

**M4.6 "How this is built" and public dbt docs.**
- Page: architecture, lineage, data quality results and costs (§3).
- `make site-dbt-docs`: `dbt docs generate` locally, static export to `site/dbt/`, committed
  (`target/` is gitignored and Workers Builds can't reach the homelab).
- Before committing, scan the files for hostnames, MinIO endpoints, local paths and `.env` values.
- Refreshed with each extracts regeneration; the build check fails if `site/dbt/index.html` is missing.

Plan (2026-12-18). Trial `dbt docs generate --static` (dbt 1.12.7): one self-contained `static_index.html`,
2.7 MB, manifest and catalog embedded. Its scan found `root_path: /home/tb24/...` three times (seeds) and
`s3://flag-drop/silver/...` in the staging models' compiled SQL (a bucket name, no endpoint). No endpoint,
IP, password or secret key. The only `.env` matches were the access key ID (`flag-drop`, the bucket name)
and common words. `fct_trip_quality_monthly` reconciles to `fct_trips_daily_zone`: `valid_trips` equals
trips in all 598 service-months.

Decisions (2026-12-18): costs state the marginal cost only ($0 a month: Workers free tier, workers.dev, no
R2; the homelab was already owned, so no electricity figure). Data quality shows flag rates from a new
extract plus a list of the checks; no test-run results (dbt test rescans billions of rows, and asset-check
results live in Dagster's Postgres).

1. `make site-dbt-docs` (`flag_drop/site_dbt_docs.py`): `dbt docs generate --static` into a temporary
   target, replace the absolute project path, then refuse to write if the home directory, the MinIO
   endpoint host or any secret `.env` value is still in the file. Writes `site/dbt/index.html`. pytest on
   the clean-up and the refusal. `check_site_extracts.mjs` fails without `site/dbt/index.html`.
   `make site-extracts` (all extracts) rebuilds the docs too, so they refresh together.
2. `data_quality_monthly.json` from `fct_trip_quality_monthly`: file month × service, rows, valid trips,
   and each flag's count. Trip flags (non-positive duration or fare, out of period) remove a trip; field
   flags (passenger count missing or invalid, fare unrecorded, distance invalid) only keep it out of that
   field's metrics, and missing passenger counts stay apart from invalid ones (§5). Reconciled to
   `fct_trips_daily_zone` before writing; registered in `EXTRACTS` and the build check.
3. Page `/how-its-built/`: architecture (an inline SVG of §4's layers), lineage (Dagster assets and dbt
   models, linking to the dbt docs' graph), data quality (share of rows removed per service and year, a
   table of reasons, the checks and what each guards), backfill runtimes and sizes from M2, and costs.
   Shared story CSS; numbers from the extract, prose in the HTML. Node tests for its calculations.
4. Links: home notes and each story's footer link to the page; the page links to `/dbt/`.
5. Checks and release, as M4.5: node tests and pytest, Chrome at 320/375/768/1200 px in light and dark,
   keyboard, the page with its extract missing, the leak scan on the committed docs, branch preview, then
   production verified and recorded here.

Progress (2026-12-18, committed in `a673bf1`):
- Step 1: `make site-dbt-docs` writes `site/dbt/index.html` (2.7 MB) with `root_path` made relative; it refuses
  to write while the home directory, the endpoint's host:port, `MINIO_SECRET_KEY`, `DAGSTER_PG_PASSWORD` or
  `RAW_DATA_DIR` is in the file (a bare "localhost" is in the docs' own JavaScript, hence host:port).
  `site/dbt/` is excluded from the whitespace, end-of-file and large-file hooks; `detect-private-key` still
  scans it. Each regeneration is a fresh 2.7 MB diff (dbt stamps a time and run id).
- Step 2: `data_quality_monthly.json`, 598 rows, 153 KB, reconciled to `fct_trips_daily_zone`. The yellow
  passenger-count flag counts missing values as invalid, so the extract publishes missing and out-of-range
  apart, and refuses to export if invalid is ever below missing.
- Step 3: `/how-its-built/` with pipeline, lineage, data quality (one panel per service on a shared scale:
  no fourth colour passed the validator beside the story palette), checks, runtimes, sizes and cost. dbt
  facts from the manifest: 55 tests, 11 models, 3 seeds, 4 sources, no enforced contracts at the time (§4 and §7
  claimed them; the page didn't). Contracts were added afterwards, see below.
- Step 4: home notes and all three story footers link to the page; the home notes also link `/dbt/`.
- Step 5 local: 39 Node and 415 pytest tests; Chrome at 320/375/768/1200 px in light and dark on the page
  and the home page with no overflow or console errors; Tab reaches the chapter links in order; with the
  extract missing the page keeps its prose and says the figures couldn't load.
- Released: branch preview checked first (all 31 site files byte-identical to `a673bf1`, both Chrome checks
  passing, leak scan of the served `/dbt/` clean). Merged to `main` in PR #11 (`ec5c6ec`; PR #10 was opened
  in reverse, `main` into `develop`, and is empty). Production verified at
  https://flag-drop.tranngocthanhbinh01.workers.dev/how-its-built/: all 31 files return 200 and are
  byte-identical to `main`; the page and home checks pass at 320/375/768/1200 px in light and dark; `/dbt/` is
  2.7 MB with no leaks; the three stories render and link to the page. During the first minutes of the rollout
  some edges still served the old version (`/dbt/` and the new extract 404, two story pages without the new
  link); a second pass a few minutes later was clean. Check production twice, a few minutes apart.

**Yellow vendor 7 records zero durations (found 2026-12-18 while building the data-quality section).** Vendor 7
first appears in the 2024-12 file (230 trips), grows to 50–67k trips a month by mid-2025, and every one of its
trips has pickup time equal to dropoff time, so `is_non_positive_duration` removes all of them. Other vendors:
10,951 zero-duration trips of 61.7M since 2025-06 (0.02%). Effect: yellow 2025 onward undercounts by about
1.3% in every story and on the home page (e.g. story 1's 2025 yellow inbound change). Yellow's zero or negative
fares also rose from 0.49% (2021) to 2.03% (2025) and fell to about 0.5% in 2026, not traced. Options, not yet
considered: keep removing them, or treat a vendor-wide zero duration as a field problem (count the trips,
exclude them from duration and speed metrics), like `is_dropoff_unrecorded` for early fhv.

**Decided 2026-12-18: count them.** Silver yellow sets `is_dropoff_unrecorded` (a field flag) on trips with
dropoff = pickup when at least 99% of that vendor's trips in the file do so and the vendor has at least 100
trips there; those trips get a null `trip_duration_min` and no `is_non_positive_duration`. Over the whole history
only vendor 7 (2024-12..2026-09, 22 vendor-files, all at 100%) matches; green has none. The existing distance
rule marks a null duration as distance-invalid, so these trips stay out of both `trip_miles` and
`trip_duration_min_with_distance`, and no mart or page divides `trip_duration_min` by `trips`.
- Silver yellow backfill `eozbknsm` (213 months, ~16 min): rows unchanged at 1,860,540,041; valid trips
  +951,144 to 1,853,615,347; the flag is set on exactly those 951,144 rows.
- Gold: unpartitioned run `b74ce576` and monthly marts backfill `ssszqagq` (213 partitions each of the three
  monthly marts); all 55 dbt checks succeeded, including both Silver↔Gold reconciliations.
- Published figures that moved: story 1 yellow inbound 2025 6,955,989 → 7,037,221 (+16.8% → **+18.2%**; 2024
  +33 trips); card 02 latest ride-hail share 84.5% → **84.3%**; card 03 yellow index 58 → **59**. Before 2024-12
  nothing changed (−52% for 2011→2019, the April 2020 low of 3%). The quality mart and extract carry
  `dropoff_unrecorded`, and the page says these trips count.

**dbt contracts added 2026-12-18.** All five marts (`fct_trips_daily_zone`, `fct_trips_hourly_area`,
`fct_trip_quality_monthly`, `fct_fhv_base_monthly`, `fct_fhv_trips_classified`) set `contract: enforced` and
declare every column's `data_type` (types from DuckDB's `describe` of each compiled model; 33 columns were
undocumented before). dbt-duckdb's `external` materialization builds a temp table through `create_table_as`,
which checks the contract before the Parquet `COPY`, so a drifted column fails the run before anything is
written. Verified by the Gold runs above. The contract claims in §1, §4, §5 and §7 now hold.

Released 2026-12-18 in PR #12 (`dfdc291`, from `15273d6`) after the branch preview passed. Production: all 31
site files return 200 and are byte-identical to `main` on two passes three minutes apart; home and
How-it's-built Chrome checks pass at 320/375/768/1200 px in light and dark; the stories render; the home cards
read +18.2%, 84.3% and 59%; the served dbt docs show the enforced contracts.

**M4.7 Release.** Production verification, screenshots, README.

Planned 2026-12-18. Readers: hiring managers and reviewers landing on the GitHub repo, who decide in about a
minute whether to open the site or the code.
1. **CI gap.** CI runs only `tests/congestion.test.mjs`; the card, ride-hail, recovery and How-it's-built tests
   never run on GitHub. CI calls `make test-site` instead.
2. **Licence.** MIT for the code (decided 2026-12-18); the README says TLC data has its own terms.
3. **Screenshots.** `docs/screenshots/`: home, one view per story and How-it's-built, captured from production
   with headless Chrome at 1280 px in light mode, each under 300 KB.
4. **README.** What it is and the live link first; the three findings with screenshots; architecture
   (Bronze → Silver → Gold → extracts → site, with the why per layer); how quality is checked (flags, asset
   checks, contracts, 55 dbt tests, reconciliations); running cost and rebuild times; how to run it locally;
   repo layout; a section in the owner's own words. Figures that change with data refreshes link to the site
   instead of being repeated. No claim the code doesn't back.
5. **Production verification.** Every page at 320/375/768/1200 px in light and dark, all files byte-identical
   to `main`, checked twice a few minutes apart.

Progress 2026-12-18:
- Step 1: CI runs `make test-site` (all five Node test files) before the extract check.
- Step 2: `LICENSE` (MIT, holder `tranthanhbinh1`).
- Step 3: six screenshots in `docs/screenshots/` (home, congestion trips and map, ride-hail share, recovery,
  How-it's-built pipeline), 89–170 KB each, from production at 1280 px, light mode, after the vendor 7 release.
- Step 4: README rewritten. Findings are described without figures that move with a data refresh; the
  screenshots carry the numbers as of their capture. The "Why I built this" section is in the owner's
  words. Every claim checked against the code and CI; all links return 200.
- Released: CI on `develop` ran all 39 Node tests (previously the congestion file only). Merged in PR #13
  (`7182bf8`, from `e267aa4`); CI on `main` passed. Production: all 31 site files return 200 and are
  byte-identical to `main` on two passes several minutes apart; home and How-it's-built checks pass at
  320/375/768/1200 px in light and dark; the three stories pass at the same widths and schemes (charts drawn,
  no overflow, no console errors, no load-failure message). The README renders on GitHub with its screenshots.

| Step | Status |
|---|---|
| M4.0 Methodology | Documented 2026-12-15; story 2 trimmed 2026-12-17. 95% gate at the published grain; citywide range before 2019-02. |
| M4.1a Classification research | Done 2026-12-15. Silver notebook, evidence tables and tested historical seed. |
| M4.1b Gold mart and seed join | Done 2026-12-16. Live dbt build and reconciliation passed. |
| M4.1c Publication checks | Done 2026-12-17. `ride_hail.py` reproduces M4.1a exactly; `make ride-hail-check` passes. |
| M4.2 Home page switch | Done 2026-12-17. Live in production (PR #6). |
| M4.3 Story 2 | Done 2026-12-18. Live at `/ride-hail/` (PR #7). |
| M4.4 Story 3 | Done 2026-12-18. Live at `/recovery/` (PR #8). |
| M4.5 Home story index | Done 2026-12-18. Live in production (PR #9). |
| M4.6 How it's built, dbt docs | Done 2026-12-18. Live in production (PR #11). |
| M4.7 Release | Done 2026-12-18. Live in production (PR #13). |

### M5 plan: data explorer + query API (rescoped 2026-12-21; first drafted static the same day; outlined 2026-12-17)

**Goal.** Let visitors answer their own questions from the published Gold aggregates, with the same
guardrails the stories use, served by a read-only query API. The API is also the project's backend learning
track, so each part has to pass one test: a visitor would notice if it were static. Three use cases pass:

1. **Explorer query API.** A few KB per view instead of a 9–13 MB DuckDB-WASM + Parquet download, and
   guardrails enforced on the server instead of in editable browser code.
2. **Drill-down beyond the browser budget.** Hour-of-day by area (`fct_trips_hourly_area`, 10.41 MB) in
   M5; trip-level Silver later (M6 candidate, needs per-request cost limits).
3. **Freshness tied to the pipeline.** A Dagster-written snapshot reaches the explorer without a site
   deploy; its id is the ETag and the cache key.

**Serving (ADR 0002, proposed 2026-12-21).** See [ADR 0002](adr/0002-explorer-serving.md). Java 25 +
Quarkus with an in-memory DuckDB over an immutable snapshot (`serving/explorer/<snapshot_id>/` + `current.json`), self-hosted
on the homelab k3s cluster and published at `api.<domain>` through a Cloudflare Tunnel (owner's choice
2026-12-21; a domain is rented for it; the API is the cluster's first workload, §10 Phase 3).
Frontend stays plain HTML/ESM + Observable Plot. The first draft's static DuckDB-WASM design is option 1 there.

**Building the API:** [m5_api_guide.md](m5_api_guide.md) breaks M5.3 (and spike M5.1 (a)) into ordered steps with
test cases, and lists the contract questions to settle first.

**API surface (draft; finalized in M5.2).** All `GET`, JSON, versioned under `/api/v1/`:

| Endpoint | Returns | Use case |
|---|---|---|
| `/api/v1/catalog` | Metrics, dimensions, supported combinations, constants, zone lookup | 1 |
| `/api/v1/series` | One metric over time for one service and place: value or range, `usable`, `reason_code`, `series_break` per period | 1 |
| `/api/v1/map` | One metric for every zone or borough in one period, same cell fields | 1 |
| `/api/v1/hourly` | Hour-of-day profile by area | 2 |
| `/api/v1/status` | Current `snapshot_id`, latest month per service, when it was built | 3 |

Liveness and readiness use Quarkus's health endpoints, for the cluster only, not the public hostname.

Malformed input and unsupported combinations are both a `400` naming the rule; supported requests always return `200`, with
suppressed cells marked, never dropped or zeroed. Data responses carry `ETag: <snapshot_id>`.

#### M5.0 Semantic layer

Everything below is derived from existing Gold marts (`fct_trips_daily_zone`,
`fct_fhv_trips_monthly_classified`, `stg_taxi_zones`) with **no Silver rescan** and **no new dbt mart**.

**Unified series taxonomy** (identical to `ride_hail.SERIES` and `monthly_trips.json`):

| `series` | Source | Active window | Role in explorer |
|---|---|---|---|
| `yellow` | `fct_trips_daily_zone` (`service = 'yellow'`) | 2009-01 → latest (zones from 2011-01) | Selectable service; counted in `D` |
| `green` | `fct_trips_daily_zone` (`service = 'green'`) | 2014-01 → latest | Selectable service; counted in `D` |
| `ride_hail` | `fct_fhv_trips_monthly_classified` (`class = 'app'`) through 2019-01, then `fct_trips_daily_zone` (`service = 'fhvhv'`) | 2015-01 → latest | Selectable service; counted in `D` |
| `unknown_base` | `fct_fhv_trips_monthly_classified` (`class = 'unknown'`) | 2015-01 → 2019-01 only | Never selectable alone; forms upper bound of `ride_hail` and `trips` totals |
| `car_service` | `fct_fhv_trips_monthly_classified` (`class = 'other'`) | 2019-02 → latest | Counted in `all_services` total trips; excluded from `ride_hail` share `D` and recovery index |

Where `D = yellow + green + ride_hail` (matches M4.0).

**Dimensions & grains:**

| Dimension | Values | Notes |
|---|---|---|
| Time grain | `month` (default), `quarter`, `year` | `quarter` requires all 3 months present; `year` requires all 12 months present for complete-period counts, shares and coverage gates (M4.0) |
| Date range | `start`..`end` (months, `YYYY-MM`) | Synced to URL query string; default `2015-01` → latest |
| Geography | `citywide`, `borough`, `crz_area`, `zone` | `citywide` keeps all trips (incl. null, 1, 264, 265); `borough` covers zones 2–263 (excludes Newark zone 1, noted separately); `crz_area` uses `stg_taxi_zones.crz_area` (`inside`, `boundary`, `outside`, `unknown`); `zone` covers mapped outlines 1–263 |
| Service | `all` (every trip: yellow, green, ride-hail, `car_service` from 2019-02, `unknown_base` before; `missing_period` if any service active in the period has no data), `yellow`, `green`, `ride_hail` | `car_service` is never selectable alone; it counts only in `all`, for trip-count metrics |

**Allowed metrics** (additive sums + exact ratios over matching row populations):

| Metric ID | Formula | Supported services | Supported geographies | Caveats / rules |
|---|---|---|---|---|
| `trips` | `sum(trips)` | `all`, `yellow`, `green`, `ride_hail` | all | Pre-2019-02 `ride_hail` citywide is range `[A, A+U]`; `yellow` 2020 and 2026-06 breaks marked |
| `trips_per_day` | `trips / calendar_days` | `all`, `yellow`, `green`, `ride_hail` | all | Uses actual calendar days incl. leap days; incomplete periods suppressed |
| `ride_hail_share_pct` | `100 × A / D` (citywide pre-2019-02: `[100×A/D, 100×(A+U)/(D+U)]`) | `ride_hail` (fixed numerator) | `citywide` (2015-01+); `borough`, `crz_area`, `zone` (2019-02+ only) | 95% gate across all 3 participants (`yellow`, `green`, `ride_hail`) at period grain |
| `service_share_pct` | `100 × S / D` | `yellow`, `green`, `ride_hail` | `citywide` (2015-01+); `borough`, `crz_area`, `zone` (2019-02+ only) | Same `D` and range caveat as `ride_hail_share_pct` |
| `recovery_index` | `100 × (trips / days) / (baseline_trips / baseline_days)` vs 2019 | `yellow`, `green`, `ride_hail` | `citywide`, `borough` (`month` grain, 2020-01+) | Per-service 95% gate in both month and 2019 baseline; `baseline_trips >= 1000` for boroughs; `yellow` break at 2026-06 |
| `avg_distance_mi` | `sum(trip_miles) / nullif(sum(trips_with_distance), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all (zones 2011-01+) | Excludes `is_distance_invalid` (missing, ≤0, >80 mph); `fhv` records no distance |
| `min_per_mile` | `sum(trip_duration_min_with_distance) / nullif(sum(trip_miles), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all (zones 2011-01+) | Matching population (`has_distance`); yellow 2025 Flex Fare mix caveat from story 1 |
| `avg_duration_with_distance_min` | `sum(trip_duration_min_with_distance) / nullif(sum(trips_with_distance), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all (zones 2011-01+) | Explicitly labeled *distance-valid trips only* (avoids `is_dropoff_unrecorded` bias) |
| `avg_fare` | `sum(fare_amount) / nullif(sum(trips_with_fare), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all (zones 2011-01+) | Excludes `is_fare_unrecorded` (yellow Flex Fare placeholders, green vendor 6) |
| `avg_tip` | `sum(tip_amount) / nullif(sum(trips_with_fare), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all (zones 2011-01+) | Card tips only (yellow/green) vs in-app tips (FHVHV); not comparable across services |
| `tip_share_pct` | `100 × sum(tipped_trips) / nullif(sum(trips_with_fare), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all (zones 2011-01+) | Same cash-tip caveat |
| `avg_cbd_fee` | `sum(cbd_congestion_fee) / nullif(sum(trips_with_fare), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all | 2025-01+ only (toll started 2025-01-05) |
| `cbd_charged_share_pct` | `100 × sum(cbd_charged_trips) / nullif(sum(trips_with_fare), 0)` | `yellow`, `green`, `ride_hail` (2019-02+) | all | 2025-01+ only |
| `avg_tolls` / `avg_congestion_surcharge` / `avg_airport_fee` | `sum(<col>) / nullif(sum(trips_with_fare), 0)` | `yellow`, `green` (no `airport_fee`), `ride_hail` (2019-02+) | all | Fee eras noted in footnote |
| `avg_passengers` | `sum(passengers) / nullif(sum(trips_with_passenger_count), 0)` | `yellow`, `green` | all (zones 2011-01+) | Excludes Flex Fare & meterless green; `fhvhv`/`fhv` record none |

**Explicitly excluded metrics (and why):**
- **Medians / percentiles (e.g., median fare per mile):** cannot be computed from pre-aggregated sums; would
  require raw or histogrammed Gold marts.
- **Average fare per mile (`sum(fare_amount) / sum(trip_miles)`):** `has_fare` and `has_distance` are
  independent flags in `fct_trips_daily_zone`, so numerator and denominator can cover different trips.
- **Unconditioned average duration (`sum(trip_duration_min) / sum(trips)`):** `fct_trips_daily_zone` lacks
  `trips_with_duration`, so `fhv` (before 2017-06, 268.3M trips) and `yellow` vendor 7 (from 2024-12, 951k
  trips) would silently understate duration.
- **Hour-of-day / CRZ flow (`fct_trips_hourly_area`) from the main explorer view:** it has no zone or
  borough grain, so it can't share the zone-month controls. It gets its own endpoint and view in M5.6
  (10.41 MB, over §4's browser budget, which no longer applies behind the API).
- **Origin-destination pairs (zone × zone):** ~14M rows/service, exceeds the §4 budget.

**Coverage, suppression and break rules (encoded as data, evaluated by the API, never in the browser):**

The gate applies to boroughs, areas and zones, never citywide. When several codes apply, the most permanent wins:
`coordinate_era_no_zones`, `field_not_recorded`, `pre_handover_borough_share`, `missing_period`, `incomplete_period`,
`below_95_pickup_gate`, `baseline_below_1000`, `zero_denominator`, then `low_volume_zone`.

Every API response cell carries `usable` (bool), `reason_code`, `is_range` (bool), and `series_break` (bool)
alongside the measure. The UI reads `/api/v1/catalog` to disable unsupported control combinations up front
and renders suppressed cells as gaps with the reason string (never zeros):

| `reason_code` | Trigger |
|---|---|
| `ok` | All rules satisfied; publish point (or range when `is_range = true`) |
| `missing_period` | Service has no data in the period (e.g., `green` 2013) |
| `incomplete_period` | `months_present < months_in_period` for `quarter` or `year` |
| `below_95_pickup_gate` | Participating service's unrounded `known_share < 0.95` over the period (evaluated at the period's own grain per M4.0: `month`, `quarter` or `year`) |
| `pre_handover_borough_share` | `ride_hail_share_pct` or `service_share_pct` on `borough`/`crz_area`/`zone` before `2019-02` |
| `coordinate_era_no_zones` | `yellow` 2009-01..2010-12 on any non-citywide geography (`pickup_location_id` is null) |
| `field_not_recorded` | Distance/money on pre-2019-02 `ride_hail` (`fhv`), `passengers` on `ride_hail`, `airport_fee` on `green` |
| `baseline_below_1000` | `recovery_index` on `borough` when 2019 baseline month has `< 1,000` trips (Staten Island yellow/green) |
| `zero_denominator` | Denominator is `0` or null |
| `low_volume_zone` | Advisory flag (not suppressed, marked) for `zone` ratios with `< 50` denominator trips |

Series breaks carried as metadata: `yellow` at `2020-01` (COVID break in count views, matching story 2) and
`yellow` at `2026-06` (vendor 1 reporting change, matching story 3).

**Snapshot contents (sizes measured 2026-12-21 against live Gold):**
- `zone_month.parquet` — `pickup_month × pickup_location_id × series` combining `fct_trips_daily_zone` and
  `fct_fhv_trips_monthly_classified`, ZSTD Parquet: **~5.0 MB** (~170k rows; the `fct_trips_daily_zone`
  rollup alone is 4.96 MB for 146,463 rows; the classified `fhv` rollup is 0.21 MB for 49,457 rows), with
  per-month coverage columns for the period-grain gates.
- `hourly_area.parquet` — `fct_trips_hourly_area` as is: **10.41 MB**, 336,501 rows (M5.6).
- `catalog.json` — metric catalog, zone lookup (`location_id`, `borough`, `zone`, `crz_area`) and constants
  (`SPLIT_MONTH`, `GATE_THRESHOLD`, `MIN_BASELINE_TRIPS`, `YELLOW_SERIES_BREAK`, `BASELINE_YEAR`). The
  snapshot builder writes them from `ride_hail.py`, so the Java API reads them as data and never redefines them.
- Zone maps keep using the static `site/extracts/taxi_zones.geojson` (214 KB).
- Reconciled before the pointer moves: monthly totals per series match `monthly_trips.json` and
  `fct_trips_daily_zone`; coverage matches `ride_hail.py`. A failed check leaves `current.json` on the old
  snapshot.
- ~16 MB in all, loaded into the API's memory; nothing in it is trip-level.

**Acceptance criteria (owner to set before M5.2; they size the hosting and the cache):**

| Criterion | Target | Why it matters |
|---|---|---|
| Uncached `/api/v1/series` latency, p95, warm instance | _TBD_ | Decides whether queries run per request or need precomputation |
| Edge cache hit ratio for data responses | _TBD_ | How much traffic reaches the workstation at all, and how much of the explorer survives it being down |
| Largest response body (`/api/v1/map` at zone grain) | _TBD_ | Bounds what reaches the browser now that §4's file budget doesn't apply |
| Edge cache lifetime for data responses, and for `/api/v1/status` | _TBD_ | How long a new snapshot takes to show up vs how often the origin is hit |
| Rate limit per client | _TBD_ | Protects a single small instance from one noisy client |
| Behaviour when the API is down | _TBD_ | What `/explorer/` shows; story pages must be unaffected |

**Steps:**
- **M5.0** Semantic layer (above), [ADR 0002](adr/0002-explorer-serving.md) and the acceptance criteria —
  **ADR rewritten 2026-12-21, awaiting approval**; hosting chosen 2026-12-21 (self-hosted, rented domain);
  Java 25 + Quarkus chosen 2026-12-22.
- **M5.1** Two spikes before writing the API. They are independent; (a) needs no cluster or domain.
  (a) **Quarkus + DuckDB:** one endpoint over a synthetic 170k-row table, built in JVM and native modes and run
  with a read-only root filesystem. Record memory, startup, query time and image size against the FastAPI
  baseline (137 MB RSS, 3.5 ms per query; ADR 0002). Decides native mode or the JVM fallback.
  **Done 2026-12-25 except query time: JVM mode chosen**, results in ADR 0002; measure query time with `/series`.
  (b) **Cluster, domain and tunnel:** k3s cluster up (§10 Phase 3); an image
  registry the cluster can pull from; rent the domain and add it to Cloudflare; a hello-world Deployment and
  Service in the API's namespace, published at `api.<domain>` by a `cloudflared` Deployment; add the Cache
  Rule; confirm from a branch Preview URL that a `fetch` passes CORS, that a second request is a cache `HIT`,
  and that a cached response is still served with the Deployment scaled to zero (`stale-if-error`).
- **M5.2** Snapshot: `serving/explorer_snapshot` Dagster asset writing `zone_month.parquet` and
  `catalog.json` to `serving/explorer/<snapshot_id>/`, reconciliation as above, then `current.json`. Offline
  pytest fixtures plus live reconciliation.
- **M5.3** API ([guide](m5_api_guide.md)): `api/` Quarkus app (Maven, own Dockerfile): requests validated against the catalog, the
  endpoints above except `/hourly`, an in-memory DuckDB loaded from `current.json` and swapped when it changes,
  ETag and `Cache-Control` from the snapshot id, structured logs, metrics, health checks. Tests on a fixture
  snapshot: `@QuarkusTest` for every `reason_code`, 400s for malformed and unsupported requests and concurrent requests
  during a snapshot swap; `@QuarkusIntegrationTest` for the packaged app; pytest over HTTP for
  equivalence with `ride_hail.py` and the story extracts. CI gains JDK 25 and the Maven build; Dependabot gains
  Maven. Deployed to k3s with readiness gated on a loaded snapshot, memory limits from measurement, the MinIO
  key as a Secret; runs locally in Quarkus dev mode.
- **M5.4** Explorer page: `site/explorer/` (`index.html`, `explorer.css`, `explorer.js`, `state.mjs`,
  `api.mjs`): controls built from `/api/v1/catalog`, URL query-state sync (`history.replaceState`),
  Observable Plot time series / bar / zone choropleth, "Show the numbers" table, CSV download of the current
  view, active caveats footnote, loading and API-down states; linked from home nav.
- **M5.5** Verification and release: `node --test` (URL round-trip and sanitization, response rendering,
  range formatting), pytest, a short load test against the acceptance criteria, Chrome at 320/375/768/1200 px
  in light and dark, keyboard navigation, API-down state; branch preview verified, merged to `main`,
  production verified twice a few minutes apart, recorded here with the measured latencies (plus README link).
- **M5.6** Hour-of-day drill-down (use case 2): `hourly_area.parquet` in the snapshot, `/api/v1/hourly`, its
  own view on `/explorer/`, released like M5.5.

## 12. Carry-over from `lakehouse`

- Symlink raw parquet from `lakehouse/data/` as `data/raw` — no need to re-download 68 GB.
- Port the column rename maps in `src/etl/jobs/nyc_tlc_stg_trip_data.py` into `transformation/silver/*.py`
  (Python dict → Python dict; Spark `withColumnRenamed` → Polars `rename`).
- Translate the Pandera schemas in `src/etl/schemas/nyc_tlc_silver_quality_schemas.py` into target
  `pl.Schema` definitions + Polars check expressions (no Pandera dependency), and check definitions from `src/etl/jobs/nyc_tlc_silver_quality.py`.
- Archive `lakehouse` with a README pointing to the thesis and to this project.

## 13. Open questions

- The workers.dev subdomain is the account default; pick a custom subdomain or domain (see "Domain name").
- Should Silver live on R2 later (shareable dataset, future API)? Delta on object storage needs
  conditional-write support; check delta-rs + R2 at that point. Not needed for M5: the self-hosted API reads
  MinIO directly, including Silver for a later trip-level drill-down.
- Domain name: being rented for the M5 API (2026-12-21). Whether the site moves to it too is still open.
- Image registry for k3s (GHCR or one in the cluster): needed by M5.1; the migration plan may decide it first.
- Homelab migration plan: link it from §10 Phase 3 once written.

## 14. Decision log

- **2026-11-23 — Project name: Flag Drop** (was working name `nyc-mobility`).
- **2026-11-23 — Silver on Delta Lake written by Polars; DuckDB only for Gold.** Replaces "DuckDB +
  dbt for every layer, DuckLake as stretch". Reasons: per-file schema-version conformance is clearer as tested
  Python; Delta partition overwrites make Silver idempotent and allow parallel backfills (single-writer
  DuckDB would serialize them); Delta skills transfer to Databricks. Costs accepted: two engines and
  dialects, Silver tests as Polars expressions/asset checks instead of dbt, Delta table maintenance.
- **2026-11-23 — No Pandera.** Silver validation uses native Polars (strict cast to a target
  `pl.Schema`, expression-based checks) plus Delta schema enforcement, surfaced as Dagster asset checks.
  Trade-off: no built-in failure-case reporting; acceptable since rows are flagged, not dropped.
- **2026-11-23 — Dagster deployment: `dagster dev` for M0–M1, then Docker Compose (code location +
  daemon + webserver, DefaultRunLauncher) on the workstation, using infra-homelab's MinIO and Postgres.**
  Rejected: DockerRunLauncher (socket access, per-run images, volume sprawl for no single-user benefit);
  systemd processes (less reproducible, less portfolio value).
- **2026-11-24 — Raw assets: one asset per dataset (`raw_yellow`, …) with its own monthly partitions;
  new downloads go to `data/landing/`, not into the lakehouse directory.** Keeps impossible partitions
  out of the UI, maps 1:1 to `silver_<dataset>`, and lets Compose mount the old archive read-only.
- **2026-11-24 — `orchestration/` renamed `etl/`, holding both the Python package (`etl/flag_drop`) and the
  dbt project (`etl/dbt`).** The package does far more than orchestration (download, conform, validation);
  one folder for the whole pipeline, with dbt in its own subfolder so dbt's `tests/`, `target/` and
  packages do not mix with Python. Rejected: `worker/` (clashes with Dagster's run worker), dbt files flat in `etl/`.
- **2026-11-26 — Medallion names in code and docs: Bronze (raw files) → Silver → Gold; "standardize" is the
  verb for what Silver does.** `transformation/standardized/` became `transformation/silver/` (contracts are
  `SilverTable`, `SILVER_YELLOW`, …; functions stay `standardize`). Rejected: raw → standardized → insight
  (the day-job naming; clearer to insiders, but medallion is what readers of a public portfolio recognise).
- **2026-11-26 — Silver writes via `dagster-deltalake-polars` (`DeltaLakePolarsIOManager`), not a custom writer.**
  Less code to own, and future Dagster assets can load Silver months as inputs. Consequences: `source_month`
  is a Date (the IO manager matches a partition by its start date); assets are keyed `silver/<dataset>`;
  pyarrow becomes a dependency. Sharp edges found in 0.29.31's source: if it cannot open the table it falls
  back to an *unpredicated* overwrite (would wipe other months when parallel runs create the table), so
  assets call `utils/delta.ensure_table` first; its partition stats (`num_rows`, `size_bytes`) fail on
  deltalake 1.x and are skipped with a warning. `dagster-polars` rejected: last release 0.27.12, behind Dagster.
- **2026-11-26 — Silver lives on MinIO (`s3://flag-drop/silver/<dataset>`, env `SILVER_ROOT_URI`), not
  `data/silver`.** One object store for every layer the site and other tools read, and the setup carries
  over to R2. Concurrency verified on the infra-homelab MinIO: 3 rounds × 20 parallel writers, no lost
  commits with delta-rs 1.7 defaults (`aws_conditional_put=etag` made no difference, and dagster-deltalake's
  `S3Config` silently drops unknown keys, so it could not be passed anyway). Re-test before moving to R2.
  Consequence for Gold: DuckDB needs an S3 secret (endpoint, keys, `USE_SSL false`, path-style URLs) for
  `delta_scan` on MinIO.
- **2026-11-26 — Flag Drop is a lakehouse: every layer lives on object storage (MinIO now, R2 later).**
  Bronze `s3://raw/data/...`, Silver `s3://flag-drop/silver/<dataset>`, Gold marts `s3://flag-drop/gold/...`.
  Local disk is only a download area (`data/landing`, plus the read-only old archive that `raw_<dataset>`
  validates and uploads from). Silver assets read Bronze from the bucket (`RawObjectStore.read_parquet`),
  never from local copies; DuckDB is the Gold compute engine, not its storage.
- **2026-11-27 — dbt reads Silver in place; partition pruning verified.** Sources use
  `external_location: delta_scan('{SILVER_ROOT_URI}/silver/{name}')` and staging models are views, so nothing
  is copied into DuckDB. With DuckDB 2.0.1 a `source_month = ...` filter scans 6/150 fhvhv files and 1/33
  yellow files, also through the staging views (M1 exit criterion). DuckDB 2.0.1 can also *write* Delta
  (`COPY ... (FORMAT delta)`), but dbt-duckdb 1.11.1's `external` materialization only supports
  parquet/csv/json, so Delta Gold would need a custom materialization; Parquet is the default unless a mart
  needs Delta's partition overwrite. `profiles.yml` is in the repo with no secrets (env vars only), and CI runs
  `dbt parse` with placeholder values.
- **2026-11-30 — Gold marts are Parquet files on MinIO, rebuilt in full.** dbt `materialized='external'`
  writes `s3://flag-drop/gold/<model>.parquet` (`GOLD_ROOT_URI`) and leaves a DuckDB view over it for
  downstream refs. External models can't be incremental, and they don't need to be yet:
  `fct_trips_daily_zone` aggregates ~600M M1 trips (yellow + fhvhv 2024-2025) in 14 s into a 15 MB file.
  Revisit (Delta via a custom materialization, or month-partitioned Parquet) if the full-history rebuild
  gets slow. The fact counts flagged trips on their pickup day, so out-of-period trips create a few
  zero-trip rows on stray dates (e.g. 2002); site marts filter to the service's date range.
- **2026-11-30 — Field flags don't invalidate trips.** Silver flags split into trip flags (duration, fare,
  out of period → `is_valid_trip`) and field flags (yellow `is_passenger_count_invalid`, which only
  excludes a trip from passenger metrics). Prompted by Flex Fare trips (`payment_type = 0`), which never
  record passenger_count and grew to ~28% of yellow trips by mid-2025: counting only "no flag set" made
  2025 yellow volume look flat against 2024 (35.5M vs 36.1M valid trips) when it actually grew 12%
  (45.3M vs 40.4M). A date-based rule was rejected: the cause is the trip type, not the year. Yellow
  Silver re-run for the M1 months; `fct_trips_daily_zone` gains `passengers` and
  `trips_with_passenger_count`.
  Follow-up the same day: see "Flex Fare placeholder fares" below.
- **2026-11-30 — Flex Fare placeholder fares are real trips without a fare.** ~200k yellow Flex Fare
  trips/month in 2025 had `fare_amount` < 0 and `total_amount` > 0. Checked against an outside explanation
  ("net-billed upfront trips; use total_amount for revenue" / "reversal pairs"): only vendor 2 writes them
  (19% of its Flex Fare trips); the fare is exactly minus the surcharges (-$4.75 in 2025, -$1.00 in 2024);
  totals are ~$1.40/mile with no tips, so total_amount is unusable too; they have no offsetting twin (3.2%
  near-twin rate vs 3.0% for normal Flex Fare trips); the pattern jumps in 2025-01 and stops in 2025-12
  while Flex Fare volume keeps growing. Decision: new yellow field flag `is_fare_unrecorded`
  (`payment_type = 0 and fare_amount < 0 and total_amount > 0`), which also exempts the row from
  `is_non_positive_fare`. Gold counts these trips but excludes them from money via `trips_with_fare`.
  Effect: yellow 2025 vs 2024 valid trips 47.2M vs 40.5M (+16%; +12% before, ~flat before the
  passenger_count fix). Adding the column required rebuilding `silver/yellow`: the Delta IO manager can't
  add a column during a partition overwrite (`overwrite_schema` replaces the whole schema), so any new Silver
  column means re-running every partition of that table.
- **2026-11-30 — dbt runs as Dagster assets.** `@dbt_assets` over `etl/dbt` with a translator that names
  models and seeds `gold/<name>` (matching `silver/<dataset>`) and puts them in group `gold`, pool `duckdb`
  (limit 1). The manifest is built by `dbt parse`: `prepare_if_dev` under `dg dev`, `make defs` and CI before
  loading definitions, and the Docker build (placeholder env vars; `target/` is dockerignored so it's never
  stale). Verified with `dg launch --assets group:gold`: 6 assets materialized, 12 dbt tests reported as
  asset checks, all passing; the image loads all 6 gold assets.
- **2026-11-30 — Partition naming, and Gold marts are monthly partitions (supersedes "rebuilt in full").**
  Technical tables share one partition column name, `ds_partition_date` (Date, month start): Silver
  (renamed from `source_month`; both Silver tables rebuilt) and the Gold quality mart. Business facts
  partition by a business date instead: `fct_trips_daily_zone.pickup_month`, since the usual practice is to
  partition facts by event time, and a load-date name in a fact reads as load time. The fact keeps only
  trips picked up in their file's month (all valid trips by definition), so a month's partition is
  complete and one Silver month maps to exactly one Gold month; out-of-period trips are counted in the new
  `fct_trip_quality_monthly` (file month x service, every Silver flag). Storage: dbt-duckdb `external` with
  `PARTITION_BY` + `OVERWRITE_OR_IGNORE` + a fixed file name writes one Parquet file per month and replaces
  only the months being built (verified: a one-month Dagster run changed 2 of 54 files; a 3-month range ran
  as one `dbt build` and changed 6). Dagster: `gold_monthly_dbt_assets` (tag `monthly`, monthly partitions
  from 2009-01, `BackfillPolicy.single_run`) passes `min_date`/`max_date` vars; views and seeds stay in an
  unpartitioned `gold_dbt_assets`. A plain `dbt build` still builds every month.
- **2026-12-03 — Stay on dbt v1 (dbt-core 1.12 + dbt-duckdb); revisit dbt v2 after M1.** dbt 2.0 is GA
  (2.0.11 current), but `dbt parse --use-v2-parser` rejects the marts' `options` (the built-in DuckDB adapter
  has no `materialized: external`, which is how Gold writes monthly Parquet to MinIO), and the bundled driver
  reportedly can't load `httpfs`/`delta`, which reading Silver needs. dagster-dbt's v2 support is preview and
  can't share an environment with dbt-core. When revisited, scope it as "Gold on DuckLake via v2 catalogs",
  not a version bump. Cheap v1-compatible prep when convenient: `'https://' in` instead of `.startswith` in
  `profiles.yml`, and source `meta` under `config:`.
- **2026-12-03 — Host the site on Cloudflare Workers (static assets), not Pages.** Cloudflare recommends
  Workers for new projects ("new features and optimizations are focused on Workers"); static requests are
  free on both. Worker `flag-drop` created; deploy is `wrangler deploy` with `assets.directory` in
  `wrangler.jsonc`. Leaves room for an API or cron later without moving.
- **2026-12-03 — Deploy with Cloudflare Workers Builds (Git integration), with branch Previews.** Replaces the
  GitHub Actions deploy job: one deploy path, Cloudflare's default. Push to `main` runs the build command then
  `npx wrangler deploy`; any other branch runs `npx wrangler preview` (branch Preview URL, PR comment and check),
  which needs `previews: {}` and `preview_urls: true` in `wrangler.jsonc`. The build command
  `node tools/check_site_extracts.mjs` (dashboard setting) fails the build when `site/extracts/` is missing or
  empty, after a deploy shipped a page without its data. The `CLOUDFLARE_*` GitHub secrets are no longer used.
- **2026-12-03 — Site data: small extracts committed under `site/extracts/`, not exported to R2 yet.** Workers
  Builds can't reach the homelab MinIO, so `make site-extracts` writes JSON aggregates from Gold (a few KB of
  public data) and they ship with the commit. Kept apart from `/data/` (local, gitignored). The M1 page is plain
  HTML + Observable Plot from a CDN; the M3 frontend decision (§9) still stands. Revisit when a page needs
  more than a few hundred KB.
- **2026-12-03 — Exploration in a Jupyter notebook, not the DuckDB UI.** `notebooks/explore.ipynb` with
  `flag_drop.utils.explore.connect()` (S3 secret from `.env`, views over every Silver Delta table and Gold
  Parquet mart, the zone seed as `ref.taxi_zones`). The DuckDB UI only accepts a `localhost` origin, which broke
  behind the remote-editor port forward.
- **2026-12-04 — Include `fhv`; count all its trips as ride-hail.** Before 2019-02 the app trips (Uber, Lyft, …)
  are only in `fhv`, so without it the site's ride-hail line starts in 2019 (the M1 page shows it from 2020)
  and story 2 ("The rise of ride-hail", 2011→2019) has no data. `fhv` has no company column, only
  `dispatching_base_num`, and it also holds black-car and car-service bases. Accepted simplification: every
  `fhv` trip counts as ride-hail, with a caveat on the site that pre-2019 figures include traditional car
  services. Refinement if needed later: a `fhv_bases` seed (base number → company) to split out the app bases.
  Check pickup-zone coverage in 2015–2016 before relying on those years.
  *Revised 2026-12-07:* fhv counts as ride-hail only through 2019-01 (see below).
  *Revised 2026-12-17:* before 2019-02 only classified `app` fhv trips count as ride-hail; unidentified bases
  are shown as a band, not counted (see the 2026-12-17 entry). The `fhv_bases` seed is that refinement.
- **2026-12-04 — Gold skips empty windows instead of letting dbt write a placeholder.** dbt-duckdb's `external`
  materialization turns an empty result into one all-NULL row (written to `__HIVE_DEFAULT_PARTITION__` under
  `PARTITION_BY`) and rebuilds the model's view with `where <every column> is not null`, which hides real rows
  that have nulls (e.g. every fhvhv row, whose `passengers` is null). `gold_monthly_dbt_assets` lists Silver
  partitions from the Delta logs (`utils/delta.partition_values`) and skips dbt when none fall in the window
  (dagster-dbt specs are skippable, so the run succeeds with no materializations). A window that is only
  partly empty is fine. Rejected: overriding the vendored materialization (150 lines to own).
- **2026-12-04 — Green Silver: one rename map, the same two field flags as yellow.** Every green file 2014-01..2026-09
  has one layout plus added columns (2025-01 `cbd_congestion_fee`, 2026-06 `request_source`); the rest is dtype
  drift (codes stored as Double 2018-07..2023-01), absorbed by the strict cast. Zone IDs throughout, so no
  coordinate era. Field flags: `is_passenger_count_invalid` (also covers trips without meter details) and
  `is_fare_unrecorded` = vendor 6 with null payment_type, whose `fare_amount` is a placeholder; for those rows
  `is_non_positive_fare` checks `total_amount` instead (refund/void when <= 0). Without that exemption vendor 6's
  $0.00 placeholders would have marked ~1.2–1.6% of 2026 green trips invalid. Green has no `airport_fee`
  (null in `int_trips__unioned`).
- **2026-12-07 — fhv Silver: one layout; pickup-only records are valid trips.** All 140 files (2015-01..2026-08)
  share one 7-column layout with dtype drift only. Until 2017-05 the dropoff is a 1989-01-01 sentinel: it becomes
  null and sets the field flag `is_dropoff_unrecorded`, which exempts the row from `is_non_positive_duration`
  (same pattern as `is_fare_unrecorded` and the fare flag). Without it every 2015–2017-05 trip (~270M) would
  be invalid. Any other missing or bogus dropoff stays invalid (9 rows in total). `SR_Flag` is kept as the
  integer `sr_flag` (1–19, a shared-ride chain position), not a Boolean. In Gold, fhv has null money/distance
  and `is_fare_unrecorded = true`, so it adds to `trips` only (`trips_with_fare = 0`, enforced by a test). No
  new Gold column for the dropoff flag, so existing month files keep their schema and no full rebuild is needed.
- **2026-12-07 — fhv counts as ride-hail only through 2019-01.** The app companies move to `fhvhv` in 2019-02
  (fhv 23.2M trips in 2019-01 → 1.7M in 2019-02); what stays in `fhv` afterwards is black cars and car services.
  The site's ride-hail line is `fhv` up to 2019-01 followed by `fhvhv` from 2019-02, and later `fhv` trips stay
  off it (the site compares taxis with apps). This is a presentation rule: Silver and Gold keep
  `service = 'fhv'` for every month, so nothing upstream changes.
  *Revised 2026-12-17:* the split month is unchanged, but before it the line is `app` trips only, and the rule
  now lives in one place, `ride_hail.SPLIT_MONTH` and `ride_hail.SERIES`, used by the home page and stories.
- **2026-12-07 — Weekly Silver VACUUM; no OPTIMIZE.** Measured on 2026-12-07: Silver partitions hold 1–7 files
  (median ~100 MB for yellow/fhvhv; green's months are small, one ~3 MB file each), because every write
  replaces a whole month in one commit; there is nothing for OPTIMIZE to compact. Replaced versions' files,
  though, stay in MinIO until VACUUM: 22.4 GB of 114 GB (fhvhv 14.0, fhv 5.6, yellow 2.8), growing by a full
  copy of each month on every rerun. Open-source Delta has no automatic data-file cleanup: table properties
  only set thresholds (`delta.deletedFileRetentionDuration`), delta-rs's post-commit hook only checkpoints and
  removes expired `_delta_log` files, and auto-VACUUM is Databricks predictive optimization. So `silver_vacuum`
  runs weekly (cheap when there is nothing to delete) with the 7-day retention, which leaves time to roll back
  a bad rerun.
- **2026-12-07 — Silver checks warn, run inline, thresholds from history.** Per-partition checks are computed
  inside the Silver asset from the frame it already holds (no second read of a 24M-row month), so they run
  only when a month is (re)written; the weekly `latest_month_recent` covers "nothing new arrived". All are
  WARN: the hard guarantees (contract, row equality with Bronze) already fail the asset before writing. The
  plan's "schema fingerprint" became `raw_columns_carried`: the Silver schema is enforced exactly, so the
  real risk is a new raw column the standardizer silently drops (today only yellow's 2010 pandas index).
  Thresholds would have flagged only real breaks in the full history (COVID, fhv 2019-02, fhvhv 2019-08's
  11.7% invalid).
- **2026-12-07 — Frontend: plain HTML + Observable Plot, not Evidence.** See [ADR 0001](adr/0001-frontend.md).
  Simpler for this phase: no new tool, and the M1 page and its Workers Builds deploy already work this way.
  Evidence's open-source package hasn't shipped since 2026-02 and Observable Framework has been quiet since
  2026-05; Observable Plot is active and draws the zone choropleth with its `geo` mark.
- **2026-12-07 — Silver field flag `is_distance_invalid` (yellow, green, fhvhv).** Set when the distance is
  missing, zero or negative, or implies more than 80 mph over the trip (only tested on positive durations: a
  non-positive one is already a trip flag). The trip stays valid and is still counted, in trips and revenue;
  only distance metrics leave it out. Gold: `trips_with_distance` is the denominator for `trip_miles`, and
  `trip_duration_min_with_distance` the numerator for minutes per mile; `trip_duration_min` stays over every
  valid trip. fhv records no distance, so `is_distance_invalid` is true for it in `int_trips__unioned`. In
  Silver rather than Gold so every quality rule lives in one place, like `is_passenger_count_invalid`. Existing
  tables get the column from the asset (`add_missing_columns`) before the first rerun writes; months not yet
  rerun read it as null.
- **2026-12-13 — Yellow's faster 2025 pace in the zone is mostly records and mix, not traffic.** Yellow trips
  within the zone read 8.02 → 7.65 min/mile (−4.6%); ride-hail 7.19 → 7.14 (−0.7%). Split in Silver (valid,
  usable distance, both ends inside, 2024 vs 2025): Flex Fare trips (`payment_type = 0`) record fewer minutes
  per mile than metered ones (vendor 2 daytime 6.9 vs 8.4) and grew from 1.6M to 3.9M (~10% → 21% of yellow
  trips within the zone), worth ~2 points of the drop. Vendor 2's metered trips fell 7.3% overnight (1–5 am),
  converging on vendor 1 (6.29 → 5.83 vs 5.57 → 5.54), while vendor 1 metered changed −0.5% overnight and
  −1.2% by day; a recording change at vendor 2 is the likely cause (inferred, not confirmed). Like-for-like
  series (vendor 1 metered, ride-hail) move ≤ ~1%, less than ride-hail's 2023 → 2024 change (+2.4%). The page
  keeps both lines and says the records show no clear change in travel time inside the zone.
- **2026-12-13 — Story 1 review fixes.** The lede is computed from the extracts and states the trend before
  the toll (yellow inbound +7.2% in 2024, +16.8% in 2025; ride-hail −0.6% then −3.8%) and 2026 so far, so
  2025's change isn't read as the toll's whole effect. The map's decrease color is red, not a service color.
  Extract reconciliation moved from the deploy check to pytest; `make check` runs the page's Node tests.
- **2026-12-17 — Trim story 2; the data explorer becomes M5 (old M5 moves to M6).** Most of M4.1's
  complexity served one analysis: ride-hail share by borough, 2015–2018. There, unknown bases (8.5–43.8%
  of FHV trips a month) and app pickup coverage of 92–95% from 2016-07 to 2018-12 overlap. At 95% the gate
  removed all 30 months of the rise; at 90% the unknown-base bounds stayed wide (Bronx, January 2015:
  16% to 66%). Story 2 keeps citywide ride-hail as a range before 2019-02 and starts borough shares in
  2019-02, where every month passes the gate at 98%. The pickup gate is fixed at 95%, which matters
  only for the 2019-01 baseline. Rejected: a missing-pickup bounds extension (more method for one
  chart) and building the explorer instead of the stories (it moves the same caveats into every slice
  and adds a serving stack). The M4.1a/b classification work carries over: the explorer encodes the
  same rules as per-cell flags. Same day: story 2's yellow analyses run to 2025, the last complete year,
  not 2019. The earlier cutoff came from the original §3 wording, not from the data (yellow pickup
  coverage stays above 97.9% from 2015 to 2026-09). The claims split at 2020 so story 2 doesn't take
  on story 3's recovery metric. Also the same day: the pickup gate follows the grain of the published
  figure. One recording glitch (21–26 May 2013, 94.83% that month) would otherwise remove all of 2013,
  which is 98.1% covered, from the annual yellow borough series. Rejected: keeping a monthly gate for
  annual figures (it drops a well-covered year), and patching the week (it invents data).
- **2026-12-17 — The home page's ride-hail line before 2019-02 counts classified app trips only, with a band.**
  `monthly_trips.json` reads `ride_hail.SERIES`: `ride_hail` is `app` (FHV bases matched to an app license
  before 2019-02, FHVHV after), `unknown_base` is FHV from unidentified bases before 2019-02, and `car_service`
  is FHV from 2019-02. The chart draws a band from `ride_hail` to `ride_hail + unknown_base`, the same range
  as story 2.3, so the home page and the story can't disagree. The extract is reconciled month by month
  against `fct_trips_daily_zone` before writing, so the headline total is unchanged (4,412,927,908) and a
  stale history mart fails the export. Rejected: the app line alone (it understates 2015–2016 and leaves the
  caveat to a note most readers skip), and a dashed unknown-base line (it reads as a fourth service).
- **2026-12-18 — Yellow series break at 2026-06.** From the 2026-06 file, vendor 1 reports far fewer metered
  trips outside Manhattan (outer-borough metered rows 137,736 to 40,557; a step on 1 June, in the raw files,
  alongside the new `request_source` column). Story 3 marks a break: a gap in the yellow lines, the index
  kept after it, a limitations note, and Bronx and Brooklyn yellow claims anchored on the last month before
  the break. Rejected: cutting Bronx and Brooklyn yellow at 2026-05 (loses four months of valid citywide and
  Manhattan data), and publishing unmarked (shows a decline the records can't support).
- **2026-12-18 — Story 3 borough indexes need 1,000 trips in the 2019 baseline month.** Staten Island's yellow
  and green taxis made about 150–400 trips a month in 2019, so a few dozen trips swung their index by tens of
  points (green reached 237 off near-zero counts). Every other service and borough has at least 11,000. The
  floor lives in Python (`MIN_BASELINE_TRIPS`), so the extract and the M5 explorer carry it. Story 2's
  1,000-trip floor was dropped because it changed nothing there; here it removes only these two series.
  Rejected: publishing with a note (noisy lines on the page) and hiding them in the page only (the rule
  would live in JS, not in the extract). Same day: the borough gate checks each service's own coverage,
  not all three services, because each index depends only on its own service.
- **2026-12-21 — v2 adds a read-only query API for the explorer; M5 rescoped around three use cases.** A
  backend is also a learning goal, so each part must pass one test: a visitor would notice if it were static.
  In scope: (1) the explorer query API (a few KB per view instead of a 9–13 MB DuckDB-WASM + Parquet download;
  guardrails enforced on the server, not in editable browser code), (2) drill-down beyond the browser budget
  (hour-of-day by area in M5, trip-level Silver later), (3) freshness tied to the pipeline (a Dagster-written
  snapshot, its id the cache key). Rejected: accounts and saved views with writes (no visitor-facing reason
  in a public, read-only study), short links (URL query state already shares views), and serving the story
  pages dynamically. Gold is Parquet, not Delta, so the data version is a snapshot id behind a pointer
  file, not a Delta table version. Serving design and hosting: [ADR 0002](adr/0002-explorer-serving.md)
  (proposed). Hosting, same day: self-hosted (on k3s, see the next entry) behind a Cloudflare Tunnel on a rented
  domain, not a Cloudflare Container ($5/month, and no Preview URLs for a Worker that runs one). Accepted: the
  explorer's uptime is the workstation's, softened by the edge cache. Supersedes the static DuckDB-WASM
  draft of ADR 0002 written earlier the same day.
- **2026-12-21 — Deployment moves off Compose onto the homelab k3s cluster.** Every Flag Drop service
  (Dagster webserver, daemon, code location; the M5 API and `cloudflared`) moves, as part of a larger homelab
  migration with its own plan; §10 Phase 3 records what Flag Drop needs from it. Revises the §1 non-goal "no
  cluster, no Kubernetes" to "no distributed compute": runs still fit on one machine, and only where services
  run changes. Raised and accepted: the explorer's uptime now depends on the k3s server node as well as the
  node running the pod (the server was down on 2026-12-21), and moving the pipeline brings its 15 GB run
  memory, pinned local data and run-launcher choice into the migration. Order: the API goes first (M5) as
  the cluster's first, stateless workload; Dagster stays on Compose until the migration plan moves it.
- **2026-12-22 — The M5 API is Java 25 + Quarkus 4.0.x with embedded DuckDB, not Python + FastAPI.** Learning
  modern Java and enterprise backend patterns is the reason; FastAPI was fast and small enough (137 MB RSS,
  3.5 ms per query on a synthetic table). No rules are duplicated: constants arrive in `catalog.json`, gates
  are DuckDB SQL, and pytest checks the API against `ride_hail.py` over HTTP. Target is a GraalVM native
  executable, decided by the M5.1 spike; fallbacks are JVM mode, then Postgres. Rejected: Quack (needs DuckDB
  at both ends, beta), Go, Scala, and Quarkus 3.40 LTS (a major migration later for a project with no
  existing code). Cost accepted: a second toolchain in the repo, on top of k3s and the tunnel in one milestone.
- **2026-12-25 — The M5 API is deployed in JVM mode, not as a native executable.** The M5.1 (a) spike showed that
  native works with DuckDB (~110 MB vs ~269 MB of memory, 159 MB vs 475 MB image, under 0.2 s vs ~1 s startup),
  but it needed native-only fixes that the JVM tests can't check. One long-running pod gains little from it.
- **2026-12-27 — M5 API contract questions settled.** (1) The 95% pickup gate covers boroughs, areas and zones, not
  citywide, matching `ride_hail.py` and the stories. (2) Data URLs carry `snapshot=<id>`, because the edge cache keys on
  the URL, not the ETag; long cache lifetimes only when the id is the loaded one. (3) A cell shows one reason, the
  most permanent first (M5.0). (4) `service=all` counts every trip, including `car_service` and, before 2019-02,
  `unknown_base`, as one exact number like the home page total; if any active service has no data the cell is
  `missing_period` (car services end at 2026-08 while the others reach 2026-09, so a partial sum would show a false
  drop). (5) Malformed and unsupported requests both return `400`, told apart by `rule` in the body; replaces the
  earlier `422`.
