# M5 API guide: build the endpoints yourself

A step-by-step path through the Java side of [M5](flag_drop_plan.md#m5-plan-data-explorer--query-api-rescoped-2026-12-21-first-drafted-static-the-same-day-outlined-2026-12-17),
written for someone new to Java and Quarkus. The plan holds the rules (metrics, reason codes, sources) and
[ADR 0002](adr/0002-explorer-serving.md) holds the reasons. This guide holds the order of work.

Each step says what to build, what it teaches, and how to know it is done. Snippets show an unfamiliar API, not
the finished answer. They were run on Java 25, Quarkus 4.0.2.1 and `duckdb_jdbc` 2.0.1.0 on 2026-12-22,
except those marked _untested_.

## The whole thing on one page

```
Dagster (Python, M5.2)                    Quarkus API (Java, this guide)
  Gold → snapshot files  ──►  MinIO  ──►  SnapshotStore ──► query ──► guardrails ──► JSON ──► explorer
         + current.json                   (in-memory DuckDB)
```

| Step | You build                                    | You learn                                     | Needs   |
| ---- | -------------------------------------------- | --------------------------------------------- | ------- |
| 1    | `/status` with fixed data                  | Resources, records, injection, tests          | nothing |
| 2    | DuckDB loaded from a fixture                 | JDBC, `try`-with-resources, config, startup | 1       |
| 3    | `/catalog`                                 | Reading JSON into typed objects               | 2       |
| 4    | `/series` for `trips`, monthly, citywide | Parameters, SQL binding, 400 and 422          | 3       |
| 5    | Guardrails and shares                        | Enums, pure functions, unit tests             | 4       |
| 6    | Quarters, places, more metrics               | Growing a design without copy-paste           | 5       |
| 7    | `/map`                                     | Reuse                                         | 6       |
| 8    | ETag, caching, CORS                          | HTTP                                          | 4       |
| 9    | Snapshots from MinIO, swapped live           | S3, scheduling, concurrency, readiness        | 2, 8    |
| 10   | Metrics, native build, CI, deploy            | Operations                                    | 9       |

Steps 1–8 need only a small test file, so neither MinIO nor the Dagster asset (M5.2) blocks you.
`/hourly` is M5.6 and repeats the same pattern. Do the native check in step 2 early: it is the M5.1 (a) spike.

## Settle these first

The plan leaves these open or contradicts itself. Suggested answers are marked →. Record yours in the plan.

1. **Does the 95% gate apply citywide?** The plan's metric table applies it to shares and `recovery_index`
   without excluding citywide. `ride_hail.py` does not gate citywide rows, because they count every pickup, known
   zone or not. The published stories follow the Python. → Gate boroughs, areas and zones only.
2. **How does the edge cache notice a new snapshot?** ADR 0002 calls responses "keyed by snapshot id", but an ETag
   is not part of the cache key; the URL is. With a long lifetime, visitors would keep getting old data.
   → The page reads `snapshot_id` from `/status` and adds `&snapshot=<id>` to data requests. Give a long lifetime
   only when that id is the loaded one, and a short lifetime otherwise.
3. **Which reason wins when several apply?** A cell has one `reason_code`. → Fix an order, for example
   `coordinate_era_no_zones`, `field_not_recorded`, `pre_handover_borough_share`, `missing_period`,
   `incomplete_period`, `below_95_pickup_gate`, `baseline_below_1000`, `zero_denominator`. `low_volume_zone` comes
   last, and is the only code besides `ok` with `usable = true`.
4. **Does `service=all` include `car_service`?** The plan counts it in the total and also calls it an optional
   toggle. Pick one before writing the query.
5. **What does malformed input return?** The plan covers only 422. → `start=banana` is a **400** (cannot be read).
   `metric=avg_passengers&service=ride_hail` is a **422** (understood, but not supported).

## Response contract (proposed)

```json
{
  "snapshot_id": "fixture-1",
  "metric": "ride_hail_share_pct",
  "service": "ride_hail",
  "geography": "citywide",
  "place": null,
  "grain": "month",
  "cells": [
    {"period": "2018-12", "low": 33.33, "high": 40.0, "is_range": true,
     "usable": true, "reason_code": "ok", "series_break": false}
  ]
}
```

- `low` and `high` are always both present, and equal when the value is a point. The story extracts already do this.
- An unusable cell has `null` for both. Never `0`, and never a missing row.
- `/map` returns the same cell with `place` instead of `period`, and `period` moves to the top level.

| Endpoint                                | Parameters                                                                                           |
| --------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `/api/v1/series`                      | `metric`, `service`, `geography`, `place` (omit for citywide), `grain`, `start`, `end` |
| `/api/v1/map`                         | `metric`, `service`, `geography` (`borough` or `zone`), `grain`, `period`              |
| `/api/v1/catalog`, `/api/v1/status` | none                                                                                                 |

## Working setup

Run everything from `api/`:

```bash
./mvnw quarkus:dev                      # live reload; press r to run tests, q to quit
./mvnw test -Dtest=StatusResourceTest   # one test class
./mvnw verify                           # everything, as CI would
```

Add extensions when a step asks for them, not all at once:
`./mvnw quarkus:add-extension -Dextensions=rest-jackson`.

Java terms, if you come from Python:

| Java                                           | Closest Python idea                                                       |
| ---------------------------------------------- | ------------------------------------------------------------------------- |
| `record Point(String period, long trips) {}` | frozen dataclass                                                          |
| `Optional<T>`                                | `T \| None`, but the caller has to handle the empty case                 |
| `try (var c = ...) { }`                      | `with ... as c:`                                                        |
| `@ApplicationScoped` class                   | one shared instance, which Quarkus creates and passes to whoever needs it |
| checked exception (`throws SQLException`)    | an exception the compiler makes you handle or declare                     |

A package layout that will hold up, under `io.github.tranthanhbinh1.flagdrop`: `web` (resources, error mapping),
`snapshot` (loading, swapping), `query` (SQL), `rules` (reason codes, gates). Keep `rules` free of Quarkus and SQL
so that you can test it in milliseconds.

---

## Step 1: `/api/v1/status` with fixed data

**Build**

1. Add `rest-jackson`. Without it, a returned object is not turned into JSON.
2. Write a record `Status(String snapshotId, Map<String, YearMonth> latestMonths, Instant builtAt)`.
3. Write `StatusResource` with `@Path("/api/v1/status")`, returning a hard-coded `Status`.
4. Move the hard-coded value into an `@ApplicationScoped` class and take it through the resource's constructor.
5. Set `quarkus.jackson.property-naming-strategy=SNAKE_CASE` in `application.properties`.
6. Write a `@QuarkusTest`, using `GreetingResourceTest` as the model. Then delete both `Greeting*` tests and the resource.

**Done when** the test passes and the JSON says `snapshot_id`, not `snapshotId`.

**Think about:** why take the dependency in the constructor instead of calling `new` inside the resource?
What could a test do with the first that it can't with the second?

Read: [Quarkus REST](https://quarkus.io/guides/rest), [CDI introduction](https://quarkus.io/guides/cdi).

## Step 2: DuckDB from a fixture

**The fixture.** Save this as `tools/make_api_fixture.py` and run `uv run python tools/make_api_fixture.py` from the
repo root. The numbers are small enough to check by hand, and each month exists to trigger a rule.

```python
from pathlib import Path

import duckdb

out = Path("api/src/test/resources/snapshots/fixture-1")
out.mkdir(parents=True, exist_ok=True)
duckdb.sql(f"""
copy (
    select * from (values
        (date '2018-12-01',   4, 'yellow',       500),
        (date '2018-12-01',  74, 'green',        100),
        (date '2018-12-01',   4, 'ride_hail',    300),
        (date '2018-12-01',   4, 'unknown_base', 100),
        (date '2019-02-01',   4, 'yellow',       500),
        (date '2019-02-01',  74, 'green',        100),
        (date '2019-02-01',   4, 'ride_hail',    380),
        (date '2019-02-01', 265, 'ride_hail',     20),
        (date '2019-02-01',   4, 'car_service',   50),
        (date '2019-03-01',   4, 'yellow',       500),
        (date '2019-03-01',  74, 'green',        100),
        (date '2019-03-01',   4, 'ride_hail',    370),
        (date '2019-03-01', 265, 'ride_hail',     30),
        (date '2019-04-01',   4, 'yellow',       500),
        (date '2019-04-01',   4, 'ride_hail',    400),
        (date '2019-05-01',   4, 'yellow',       500),
        (date '2019-05-01',  74, 'green',        100),
        (date '2019-05-01',   4, 'ride_hail',    400),
        (date '2019-06-01',   4, 'yellow',       500),
        (date '2019-06-01',  74, 'green',        100),
        (date '2019-06-01',   4, 'ride_hail',    400)
    ) as t(pickup_month, pickup_location_id, series, trips)
) to '{out}/zone_month.parquet' (format parquet, compression zstd)
""")
```

Zones 4 and 74 are in Manhattan. Zone 265 is "outside NYC", so it counts citywide but has no borough.

**Build**

1. Add `org.duckdb:duckdb_jdbc:2.0.1.0` to `pom.xml` by hand. It is a plain library, not a Quarkus extension.
2. Write a `Snapshot` class that holds one in-memory database and its id. Open it like this:

   ```java
   var props = new Properties();
   props.setProperty("threads", "2");
   props.setProperty("memory_limit", "256MB");
   var root = (DuckDBConnection) new DuckDBDriver().connect("jdbc:duckdb:", props);
   ```
3. Load the file with `create table zone_month as select * from read_parquet(?)`.
4. Give each query its own connection to the same database:

   ```java
   try (var connection = root.duplicate();
        var statement = connection.prepareStatement(sql)) { ... }
   ```
5. Put the folder and snapshot id in config, through an interface annotated `@ConfigMapping(prefix = "explorer")`.
6. Write a `SnapshotStore` that loads the snapshot at startup (`void onStart(@Observes StartupEvent event)`), and make
   `/status` report its real id and months.

**Traps**

- Each `connect("jdbc:duckdb:")` opens a **new, empty** database. Use `duplicate()` to share one.
- Most examples use `DriverManager.getConnection`. It failed here with "No suitable driver" when a plain JUnit test ran
  after a `@QuarkusTest`. Creating the driver directly avoids that.
- `sum()` over integers returns a 128-bit number. Cast it: `sum(trips)::bigint`.
- Read dates with `rs.getObject("pickup_month", LocalDate.class)`, not `getDate`.

**Done when** a plain JUnit test (no `@QuarkusTest`) loads the fixture and gets 900 trips for 2018-12 without
`unknown_base`, and `/status` reports `fixture-1`.

**Then do the M5.1 (a) spike.** Build native with
`./mvnw package -Dnative -Dquarkus.native.container-build=true` (_untested_), run it, and record memory, startup, query time
and image size as the plan asks. If DuckDB won't work in native mode, you want to know now. The ADR's fallback is JVM
mode, with no code change.

Read: [Configuration mappings](https://quarkus.io/guides/config-mappings), [DuckDB Java client](https://duckdb.org/docs/stable/clients/java).

## Step 3: `/api/v1/catalog`

The catalog tells the page which controls to offer, and tells your API which requests to accept. Dagster will write
it from `ride_hail.py`. Until then, write a small one by hand next to the fixture:

```json
{
  "constants": {"split_month": "2019-02", "gate_threshold": 0.95, "min_baseline_trips": 1000,
                "yellow_series_break": "2026-06", "baseline_year": 2019},
  "metrics": [
    {"id": "trips", "services": ["all", "yellow", "green", "ride_hail"],
     "geographies": ["citywide", "borough", "crz_area", "zone"], "grains": ["month", "quarter", "year"]},
    {"id": "ride_hail_share_pct", "services": ["ride_hail"],
     "geographies": ["citywide", "borough", "crz_area", "zone"], "grains": ["month", "quarter", "year"]}
  ],
  "zones": [
    {"location_id": 4, "borough": "Manhattan", "zone": "Alphabet City", "crz_area": "inside"},
    {"location_id": 74, "borough": "Manhattan", "zone": "East Harlem North", "crz_area": "outside"}
  ]
}
```

**Build:** records that match this shape, read with Jackson's `ObjectMapper` (inject it, so it uses your snake_case
setting). Load the catalog together with the table, as part of the same `Snapshot`. Return it from the endpoint.

**Done when** the endpoint returns the catalog, and a catalog with a missing `constants` block stops startup with a
clear message instead of failing on the first request.

**Think about:** `0.95` must not appear in your Java code. Why is that worth the extra work? (ADR 0002, Consequences.)

This file is also the **contract with M5.2**. When you're happy with its shape, copy it into the plan so the Dagster
asset writes exactly this.

## Step 4: `/api/v1/series` for monthly citywide `trips`

Keep it narrow: one metric, one grain, one geography, and `yellow` or `green`.

**Build**

1. Accept parameters with `@RestQuery String metric`, and so on.
2. Turn the raw strings into a `SeriesRequest` record in one place. After that point, nothing handles raw input.
3. Check the request against the catalog. If it isn't supported, throw your own `UnsupportedRequestException`.
4. Query, and return the response contract above with `usable: true` and `reason_code: "ok"`.
5. Map your exceptions to responses:

   ```java
   @ServerExceptionMapper
   RestResponse<Problem> unsupported(UnsupportedRequestException e) {
       return RestResponse.ResponseBuilder.<Problem>create(422)
               .entity(new Problem(e.rule(), e.getMessage()))
               .build();
   }
   ```

**Traps**

- `RestResponse.Status` has no 422, so `Status.fromStatusCode(422)` ends up as a **500**. Use `create(422)`.
- `@RestQuery YearMonth start` works, but bad input gives an empty **404**. Take a `String` and parse it yourself to
  return a useful 400.
- `YearMonth.parse("banana")` throws `DateTimeParseException`, which is a **500** unless you catch or map it.
- Bind values with `?`. Column names and `sum(...)` expressions **cannot** be bound, so choose them from code or the
  catalog. Never build SQL from request text.
- A month with no rows disappears from `group by`. Generate the list of months and left join to it, as `COVERAGE` in
  `ride_hail.py` does.

**Done when** these are tests:

| Request                                   | Expect                                                      |
| ----------------------------------------- | ----------------------------------------------------------- |
| `trips`, `yellow`, 2018-12 to 2019-06 | 7 cells; 2019-01 has `null` values and `missing_period` |
| `trips`, `green`, 2019-04             | `missing_period`, not `0`                               |
| `start=banana`                          | 400 with a message                                          |
| `end` before `start`                  | 400                                                         |
| `metric=nope`                           | 422 naming the rule                                         |
| a parameter left out                      | 400, not a 500 from a `null`                              |

## Step 5: Guardrails and `ride_hail_share_pct`

This is the heart of the API, and the best Java practice in it.

**Build**

1. An enum `ReasonCode` with a `@JsonValue` method returning the plan's lowercase id.
2. A `Cell` record. Consider factory methods such as `Cell.suppressed(period, reason)`, so that an unusable cell
   carrying a value can't be created.
3. A function from *facts* (trips, known trips, months present) to a `ReasonCode`. No database and no HTTP.
4. The share query. With A = ride-hail, U = unknown bases and D = yellow + green + A, `low = 100A/D` and
   `high = 100(A+U)/(D+U)`.

**Check by hand first,** then make these tests:

| Month   | Citywide low                   | Citywide high       | Manhattan                                                  |
| ------- | ------------------------------ | ------------------- | ---------------------------------------------------------- |
| 2018-12 | 33.33                          | 40.0 (`is_range`) | suppressed: `pre_handover_borough_share`                 |
| 2019-01 | suppressed: `missing_period` |                     | suppressed: same rule                                      |
| 2019-02 | 40.0                           | 40.0                | 38.78, **usable**: ride-hail coverage is exactly 95% |
| 2019-03 | 40.0                           | 40.0                | suppressed: `below_95_pickup_gate` (92.5%)               |
| 2019-04 | suppressed: green is missing   |                     | suppressed: same rule                                      |
| 2019-05 | 40.0                           | 40.0                | 40.0                                                       |

(2019-01 for Manhattan depends on the order you chose above.)

**Traps**

- Coverage belongs to the **service and period**, not to the borough. One failing service suppresses every borough.
- Compare the unrounded share, with `>=`. That is what 2019-02 tests.
- Known pickups are zones 1–263, but boroughs are zones 2–263. Newark (1) counts for coverage only.
- In Java, `100 * a / d` with two `long`s drops the decimals. Use `100.0 * a / d`.

**Done when** the table passes, and the rule tests run without starting Quarkus.

Reference: `gates()` and `citywide_ride_hail()` in [ride_hail.py](../etl/flag_drop/ride_hail.py). Read them after your first
attempt, not before.

## Step 6: Quarters, places, more metrics

Add one at a time, tests first:

1. **`quarter` and `year`.** 2019 Q2 has 1,500 yellow trips. Green in Q2 is `incomplete_period`. Gates are evaluated on the
   whole period, not averaged over its months.
2. **`borough`, `crz_area`, `zone`**, through the catalog's zones.
3. **`trips_per_day`**, then **`service_share_pct`**.
4. **`recovery_index`**, which needs 2019 baseline months in the fixture.
5. **Ratio metrics** (`avg_fare` and the rest). Extend the fixture with the columns they need. Each is one numerator, one
   denominator and the services that record it, so adding the tenth should be one line of data, not a new method.

**Think about:** when the third metric looks like the second, what is the same and what differs? A
`sealed interface Metric` with a few record types is a modern Java way to say it. Try it here, not in step 4.

**Done when** every `reason_code` in the plan has at least one test.

## Step 7: `/api/v1/map`

One period, every place. It should reuse your validation, rules and `Cell`. If you find yourself copying a rule, move it.

**Done when** 2019-02 by borough gives 38.78 for Manhattan, every borough in the catalog is present, and a zone with no
trips is a cell rather than a gap in the list. Measure the response size at zone grain with the real snapshot, because the
plan's acceptance table needs that number.

## Step 8: ETag, caching and CORS

**Build**

1. Send `ETag` with the snapshot id, and answer 304 when the client already has it:

   ```java
   var tag = new EntityTag(snapshot.id());
   var notModified = request.evaluatePreconditions(tag);   // @Context Request request
   if (notModified != null) {
       return notModified.tag(tag).build();
   }
   ```
2. Send `Cache-Control` following your answer to question 2 above. Keep `/status` short, since it is how a page learns about
   a new snapshot. Never cache errors for long.
3. Allow the site to call you from another origin:

   ```properties
   quarkus.http.cors.enabled=true
   quarkus.http.cors.methods=GET
   quarkus.http.cors.origins=https://site.example,/https://.*-flag-drop\\.example\\.workers\\.dev/
   ```

   A value between slashes is a regular expression, which is how you match preview URLs. Escape the dots.

**Trap:** put the `ETag` and `Cache-Control` on the 304 too, not only on the 200.

**Done when** tests show a 200 with an ETag, a 304 when it is sent back as `If-None-Match`, the CORS header for an allowed
origin, and a 403 for any other.

## Step 9: Snapshots from MinIO

Until M5.2 exists, upload your fixture folder and a hand-written `current.json` to a test prefix.

**Build**

1. Add `amazon-s3`, `scheduler` and `smallrye-health`. Configure S3 for MinIO:

   ```properties
   quarkus.s3.endpoint-override=${MINIO_ENDPOINT}
   quarkus.s3.path-style-access=true
   quarkus.s3.aws.region=us-east-1
   quarkus.s3.aws.credentials.type=static
   quarkus.s3.aws.credentials.static-provider.access-key-id=${MINIO_ACCESS_KEY}
   quarkus.s3.aws.credentials.static-provider.secret-access-key=${MINIO_SECRET_KEY}
   quarkus.s3.devservices.enabled=false
   ```

   (Property names are accepted by Quarkus; a real download from MinIO is _untested_.) Without the last line, tests start an
   S3 emulator in Docker, which made the first run take 28 seconds.
2. Put loading behind an interface, `SnapshotSource`, with one version reading a folder and one reading S3. Tests keep
   using the folder.
3. Use `@Scheduled` to read `current.json` regularly. If the id changed, download, load, **then** swap. Hold the current
   snapshot in an `AtomicReference<Snapshot>`.
4. Add a `@Readiness` check that is down until a snapshot is loaded. Loading must no longer stop the app from starting.
   Answer 503 for data requests until then.

**The hard part: closing the old snapshot.** Measured behaviour:

- Closing the root connection does **not** break a query already running on a `duplicate()`.
- Calling `duplicate()` **after** the root is closed throws `Connection was closed`.

So a request can read the current snapshot, lose the race to a swap, and fail. Work out your own fix, then compare it
with this one: keep the previous snapshot open until the *next* swap. The ADR already budgets memory for two.

Also, one request must use one `Snapshot` object from start to finish. Reading the store twice could mix two months' data
with the wrong ETag.

**Done when**

- a broken or half-uploaded snapshot leaves the old one serving, with an error in the log;
- a test sends concurrent requests during repeated swaps and gets no errors, and every body's `snapshot_id` matches its ETag;
- `/q/health/ready` goes from 503 to 200 as the snapshot loads.

Read: [Scheduler](https://quarkus.io/guides/scheduler), [SmallRye Health](https://quarkus.io/guides/smallrye-health).

## Step 10: Ready to run

- **Match Python.** Run the API on a real snapshot and compare it over HTTP with `site/extracts/`. Good first checks:
  | Request                                           | Expect             |
  | ------------------------------------------------- | ------------------ |
  | `trips`, `yellow`, 2024-01                    | 2,927,530          |
  | `ride_hail_share_pct`, citywide, 2018-12        | 70.9626 to 72.8838 |
  | `ride_hail_share_pct`, Manhattan, 2024-01       | 74.7873            |
  | `recovery_index`, `yellow`, citywide, 2024-01 | 38.1184            |
- **Observe.** Add `micrometer-registry-prometheus` for `/q/metrics` and `logging-json` for structured logs. Set
  `%dev.quarkus.log.console.json.enabled=false` to keep dev logs readable. Keep `/q/*` off the public hostname.
- **Budget memory.** The startup script gives Java up to 80% of the container's memory, and DuckDB's memory comes on top. Lower
  `MaxRAMPercentage` through `JAVA_OPTS_APPEND`, and count DuckDB's `memory_limit` twice, for the swap.
- **CI.** Add a job with JDK 25 that runs `./mvnw -B verify` in `api/`, and a `maven` entry for `/api` in
  `.github/dependabot.yml`.
- **Test what you ship.** If you deploy native, run the `@QuarkusIntegrationTest`s against the native executable.
- **Deploy** following the plan (M5.1 (b), M5.3) and ADR 0002: read-only filesystem, non-root user, readiness probe,
  MinIO key in a Secret.

## Progress

- [ ] Open questions settled and recorded in the plan
- [ ] 1. `/status` with fixed data
- [ ] 2. DuckDB from a fixture
- [ ] 2b. Native spike measured (M5.1 a)
- [ ] 3. `/catalog`, and its shape agreed for M5.2
- [ ] 4. `/series`: monthly citywide `trips`
- [ ] 5. Guardrails and `ride_hail_share_pct`
- [ ] 6. All grains, places and metrics
- [ ] 7. `/map`
- [ ] 8. ETag, caching, CORS
- [ ] 9. Snapshots from MinIO, swapped live
- [ ] 10. Matches Python, observable, in CI, deployed
