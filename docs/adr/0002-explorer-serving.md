# ADR 0002: Explorer serving: read-only query API over a Gold snapshot, plain HTML frontend

- Status: proposed (rewritten 2026-12-21; the first draft the same day chose a static DuckDB-WASM explorer;
  API language changed from Python to Java 2026-12-22; JVM mode chosen over native 2026-12-25)
- Date: 2026-12-21
- Milestone: M5 (data explorer)
- Supersedes: none (extends [ADR 0001](0001-frontend.md) for `/explorer/`)

## Context

[ADR 0001](0001-frontend.md) chose plain HTML + Observable Plot with no build step for the story pages, to be
revisited "if hand-written pages stop scaling". The M5 data explorer is that test: visitors pick a metric,
time grain, geography, service and date range, share views via URL query parameters, and slice monthly
zone-level Gold aggregates with M4's coverage and suppression guardrails enforced.

v1 (M4) shipped with "no backend API for the website" (plan §1). For v2 a backend is also a learning goal,
so it has to pass one test: a visitor would notice the difference if the feature were static. Three use
cases pass:

1. **Explorer query API.** The static alternative downloads 4–8 MB of DuckDB-WASM plus a ~5 MB Parquet
   extract before the first chart (measured below), and evaluates the guardrails in browser JavaScript that
   anyone can edit. A query API answers each view with a few KB and enforces the rules on the server.
2. **Drill-down beyond the browser budget.** `fct_trips_hourly_area` (10.41 MB) is over §4's 10 MB per-mart
   budget and was deferred from the static design; trip-level Silver never fits a browser. A server can
   answer both, with query cost limits.
3. **Freshness tied to the pipeline.** A static extract changes only on redeploy. A serving snapshot written
   by Dagster lets new TLC months reach the explorer without a site deploy, and its version is the cache key.

Rejected as use cases: user accounts and saved views with writes (no visitor-facing reason in a public,
read-only study), and serving the story pages dynamically (they are finished, precomputed documents).

The site is served as static assets by the Cloudflare Worker `flag-drop` (no Worker script yet), deployed by
Workers Builds with branch Preview URLs. Gold is monthly-partitioned Parquet on the homelab MinIO
(`s3://flag-drop/gold/...`), not Delta, so Gold has no table version to reuse as a data version. Workers
Builds cannot reach MinIO. There is no R2 bucket and no custom domain (plan §13).

Measured data sizes from live Gold (2026-12-21, ZSTD Parquet):

| Candidate snapshot table | Rows | Size |
|---|---|---|
| `month × pickup_location_id × service` (`fct_trips_daily_zone`, all 15 additive columns) | 146,463 | 4.96 MB |
| `month × pickup_location_id × class` (`fct_fhv_trips_monthly_classified`) | 49,457 | 0.21 MB |
| `fct_trips_hourly_area` (all columns) | 336,501 | 10.41 MB |

The whole explorer snapshot is ~16 MB: small enough to hold in memory in one process.

## Options considered

### Serving

1. **Static: DuckDB-WASM + Parquet extract** (this ADR's first draft). No server to run or pay for. Fails
   all three use cases: 9–13 MB first load, guardrails in editable client code, hourly data deferred, data
   changes only on deploy.
2. **Precomputed JSON per slice** (static). Every metric × service × geography × grain × date-range
   combination is too many files; arbitrary date ranges are impossible without client-side aggregation.
3. **Query API in a Worker (TypeScript) over D1.** Same origin as the site, no container. Costs: the
   guardrail logic and semantic catalog live in Python (`ride_hail.py`, constants) and would be rewritten in
   TypeScript against SQLite, a second implementation to keep in step; D1 cannot read Gold Parquet or Silver
   Delta, so use case 2's trip-level drill-down is out.
4. **Query API in a container, with DuckDB embedded, over a versioned Gold snapshot.** Same engine and SQL
   dialect as Gold; the catalog and constants arrive as data (`catalog.json`), so the API's language is a
   free choice; can later query Delta/Parquet on object storage for use case 2. Costs: a container to host
   and keep running (see Hosting).

### API language and framework

The API validates requests against `catalog.json`, runs DuckDB SQL and returns JSON. DuckDB does the heavy
work in every language, so this is mostly a choice of what to learn.

| | For | Against |
|---|---|---|
| Python + FastAPI | Familiar; least friction; measured at 137 MB RSS and 3.5 ms per query on a synthetic 170k-row table (2026-12-21) | Little new to learn beyond the backend concepts |
| **Java 25 + Quarkus** | Modern Java and enterprise backend patterns, the owner's learning goal; health checks, metrics and typed config built for Kubernetes; GraalVM native executables | Second toolchain in the repo; heap and DuckDB's native memory must be budgeted together; DuckDB under Quarkus native needs extra configuration (M5.1 spike) |
| Go | Small binary, explicit concurrency and cancellation | cgo build for DuckDB; doesn't serve the Java goal |
| Scala | JVM, near Spark | Functional effect stacks are a large subject of their own; fragmented ecosystem |

**Quarkus version:** 4.0.x (latest) rather than 3.40 LTS. There is no existing code to protect, and starting on
3.x means a major migration later. Move to the first 4.x LTS when it ships.

### Database access

1. **Embedded DuckDB over JDBC.** No network, credentials or second service; each pod holds its own copy of an
   immutable snapshot. DuckDB documents GraalVM native-image support, and drivers newer than 1.5.5 ship the
   metadata it needs. No Quarkus extension or guide was found.
2. **Quack (DuckDB's client-server protocol).** Rejected: both ends are DuckDB instances, so the API would still
   embed DuckDB and also load an extension and depend on a second server. Its FAQ calls it beta, and its default
   authorization lets any client with the token read and write everything.
3. **Postgres loaded by Dagster.** Mature driver, pooling and native support, but a database needed on every
   request and the rules in a second SQL dialect. Kept as the last fallback.

Java, Quarkus and DuckDB facts checked 2026-12-21/22 against quarkus.io, duckdb.org and the duckdb-java repo.

### Data version (use case 3)

- **Gold file timestamps.** Not atomic across tables: a request during a dbt run could mix old and new months.
- **Serving tables as Delta, version as ETag.** Each table gets its own version, so one consistent snapshot
  across the zone, hourly and catalog tables still needs a pointer on top.
- **Immutable snapshot directories plus a pointer file.** A Dagster asset writes every table of a snapshot to
  `serving/explorer/<snapshot_id>/`, then replaces `serving/explorer/current.json`. Readers see either the
  old snapshot or the new one, never a mix; rolling back is rewriting the pointer.

### Hosting

| | H1: homelab container + Cloudflare Tunnel | H2: Cloudflare Container behind the `flag-drop` Worker |
|---|---|---|
| Data source | Gold snapshot on MinIO, same network as Dagster | Snapshot copied to R2 by a Dagster asset |
| Origin | Separate hostname; needs a domain on Cloudflare (none yet) and CORS | Same origin (`/api/*` routed by the Worker); no domain, no CORS |
| Running cost | Free (domain ~$10/year) | Workers Paid $5/month (includes 25 GiB-hours memory, 375 vCPU-minutes); R2 within the free tier |
| Uptime | Tied to the workstation; the edge cache serves hits while it is down | Cloudflare's; scales to zero, so the first request after sleep has a cold start |
| Branch Previews | Unaffected (the static site is unchanged) | Workers that implement Containers (Durable Objects) get no Preview URLs; the API needs its own Worker so the site's Previews keep working, which is to be verified |
| Learning | Tunnels, running a public service yourself | A Worker as gateway (routing, Cache API, rate limiting) in front of a container; publishing to R2 |

Cloudflare facts checked on 2026-12-21 against developers.cloudflare.com (Containers pricing, instance types
and Workers Builds FAQ; Cache default behaviour and Cache Rules). Workers Builds can build the Dockerfile
during `wrangler deploy` on the production branch. The CDN does not cache JSON unless a Cache Rule makes it
eligible.

### Frontend

Plain HTML/ESM + Observable Plot, no build step, as in ADR 0001. With the query API the browser only renders
results and keeps URL state, so a bundler buys little. Revisit with a small Vite build (ADR 0003) if the
explorer grows past one page or needs multi-panel cross-filtering state.

## Decision (proposed)

- **Serving: option 4**, a read-only query API for `/explorer/` only, in **Java 25 + Quarkus 4.0.x** (Maven,
  exact versions pinned) with **DuckDB embedded over JDBC**. Story pages stay static.
- **Develop and deploy in JVM mode** (decided 2026-12-25, after the M5.1 (a) spike). A GraalVM native executable
  works and is smaller, but the API is one long-running pod, so faster startup and about 160 MB less memory
  don't justify the extra build steps and native-only failures. Revisit if memory on the node becomes a
  constraint. If embedded DuckDB fails later, the fallback is Quarkus with Postgres.

  | 170,424-row synthetic table (4 columns), read-only container | Native | JVM (default settings) |
  |---|---|---|
  | Startup | 0.04–0.19 s | 1.0–1.1 s |
  | Memory (RSS) after 200 requests | ~110 MB | ~269 MB |
  | Image size | 159 MB | 475 MB |

  Query time was not measured: `/status` runs no SQL per request. Native needed DuckDB's `DuckDBNative` class
  initialized at run time, its library shipped beside the executable, and Jackson's snake_case strategy registered
  for reflection. One gap remains there: DuckDB errors surface as `NoSuchMethodError` until the
  `SQLException(String)` constructor is registered for JNI.
- **`/tmp` must be writable and executable in JVM mode**, because the DuckDB driver unpacks its library there and
  loads it. A Docker `--tmpfs /tmp` needs the `exec` option; a Kubernetes `emptyDir` is still to be tested.
- **Requests are validated against the semantic catalog** (plan M5.0). An unsupported combination of
  metric, service, geography and grain is a `400` naming the rule, like
  malformed input; a supported request whose cells fail a
  guardrail is a `200` whose cells carry `usable = false` and a `reason_code`. The browser never computes a
  guardrail.
- **Data: immutable snapshot directories plus `current.json`**, written by a Dagster asset from Gold. The
  API downloads a snapshot with an S3 client (no DuckDB extension to load at run time), loads it into an
  in-memory DuckDB at startup and swaps to a new one when the pointer changes.
  The snapshot id is the ETag, and data URLs carry it as `snapshot=<id>` so that it is part of the cache key.
- **Hosting: H1, self-hosted on the homelab behind a Cloudflare Tunnel, on a rented domain** (owner's choice,
  2026-12-21), **deployed on the homelab k3s cluster** (same day; part of the move off Compose, plan §10
  Phase 3). The API is a Deployment with a Service; `cloudflared` is a second Deployment that sends tunnel
  traffic straight to that Service, so no Ingress is needed. The API reads the snapshot straight from MinIO
  over the LAN, so there is no R2 copy and no recurring platform cost. `cloudflared` makes an outbound-only
  connection: no port is opened on the home network.
  - The readiness probe fails until a snapshot is loaded, so a rolling update or a restart never routes
    traffic to a pod with no data. Liveness is separate and passes while loading. Both come from Quarkus's
    health extension and are not published through the tunnel.
  - The memory limit covers the Java heap, runtime overhead and DuckDB's `memory_limit` together, plus two
    snapshots during a swap. DuckDB's `threads` and `memory_limit` are set explicitly, not detected. The
    image comes from a registry k3s can pull from (plan §13).
  - Public hostname `api.<domain>`, a different origin from the site, so the API sends CORS headers for the
    site's origins only (production and the Worker's Preview URLs). Plain `GET` without custom headers stays
    a CORS "simple request", so no preflight.
  - A Cache Rule marks `api.<domain>` eligible for cache (Cloudflare does not cache JSON by default) and
    respects the origin's `Cache-Control`. Data responses are cacheable for long, keyed by `snapshot_id`;
    `stale-if-error` lets the edge answer cached views while the API is down.
  - Least privilege: a MinIO access key that can only read `serving/explorer/`, held in a Kubernetes
    Secret; no Postgres access; the pod runs as a non-root user with a read-only root filesystem, in its
    own namespace. The only writable paths are small `emptyDir` volumes: one for the snapshot download, one for `/tmp`.
- **Frontend: plain HTML/ESM + Observable Plot**, fetching JSON from `api.<domain>`.
- **Development and production run the same image**; only the public origin and the CORS allowlist differ.

## Consequences

- The project gets its first public service. Running cost stays near zero: the domain (roughly $10/year)
  plus the homelab's power.
- The explorer's uptime is the cluster's: one k3s server node (`tb24-mininode1`) plus the node running the
  pod. MinIO on the workstation matters only when a new snapshot loads, because the API serves from memory.
  When the API is down, cached views keep working and uncached ones show the explorer's API-down state.
- The API is the cluster's first workload, so it carries setup the later Dagster move reuses: registry,
  namespaces, Secrets, the tunnel.
- The domain also answers the plan's open question about the site's address; moving the site to it is a
  separate decision.
- One implementation of the rules: the snapshot builder computes coverage with the existing Python
  (`ride_hail.py`) and writes the constants into `catalog.json`; the API evaluates period-grain gates in
  DuckDB SQL from the snapshot and holds no rule constants of its own. pytest calls the running API over
  HTTP to prove it matches `ride_hail.py`.
- The repo gains a second language: a Maven project in `api/`, a JDK 25 in CI and on the workstation (JDK 21
  today), Java linting, and Maven updates in Dependabot. Quarkus 4.0.x needs prompt upgrades because non-LTS
  releases are patched only briefly.
- Tests and production both run on the JVM. Going back to native would mean testing releases against the native
  executable too, because code reached only by reflection or JNI is left out.
- The explorer depends on the API: while it loads or is down, `/explorer/` shows a loading or an error state;
  story pages are unaffected.
- First view costs a few KB of JSON instead of 9–13 MB, and repeated views are edge-cache hits keyed by
  snapshot id.
- New concerns to own: request validation, caching headers, rate limiting, concurrency in one DuckDB process,
  health checks, logs, and the API's own tests and deploy path.
- Use case 2's trip-level drill-down (Silver) is not in M5; the hourly table is. Self-hosting helps here
  later: Silver is already on the same network, so it needs only per-request cost limits, not a copy to R2.
- Revisit H2 (Cloudflare Container + R2) if the workstation's uptime becomes the explorer's main problem.
