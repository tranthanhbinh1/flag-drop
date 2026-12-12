# ADR 0001: Frontend: plain HTML + Observable Plot

- Status: accepted
- Date: 2026-12-07
- Milestone: M3 (first story online)

## Context

The site is static, served by a Cloudflare Worker from `site/`, and reads small aggregate extracts committed
under `site/extracts/` (never trip-level data; see the plan's serving size budget). Since M1 it has been one
hand-written page, `site/index.html`, drawing its chart with Observable Plot and d3 from a CDN.

M3 needs the first story page, congestion pricing: line and bar charts over months, hours and services, plus
a choropleth of the 263 taxi zones. The plan (§9) listed three options and recommended prototyping in
Evidence, with a note to check each option's release activity at decision time.

Release activity on 2026-12-07 (GitHub, npm):

| Option | Activity |
|---|---|
| Evidence | Repo busy, but recent work is its hosted chat/agent product; the open-source `@evidence-dev/evidence` package last shipped 2026-02-06 |
| Observable Framework | Last release 2026-03-02, last commit 2026-05-15, 186 open issues |
| Vite + React + DuckDB-WASM + MapLibre | All active, but the most work and the most code to own |
| Observable Plot | Active (v0.6.19, 2026-11-05) |

## Decision

Keep plain HTML pages with Observable Plot (and d3 where Plot needs help), one page per story, no build step.
The zone map is a Plot `geo` mark over simplified taxi-zone outlines (TopoJSON), not a tile map. Data stays
in small JSON extracts written by `make site-extracts`.

## Consequences

- Nothing new to learn or deploy: the M1 page and the Workers Builds route already work this way.
- Full control over each chart; more hand-written JavaScript than a Markdown-and-SQL tool.
- No shared layout between pages yet: shared CSS/JS goes in plain files under `site/` once a second page exists.
- Revisit if the site outgrows hand-written pages: add a small build step (Vite) before considering a
  framework; add MapLibre only for a story that needs a zoomable map.
