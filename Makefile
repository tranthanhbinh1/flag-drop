# Flag Drop developer commands. `make` alone lists them.

# Phase 1 Dagster instance: SQLite storage, run history and logs live here, outside the repo.
export DAGSTER_HOME ?= $(HOME)/.dagster/flag-drop
COMPOSE := docker compose -f deploy/docker-compose.yaml --env-file .env

.DEFAULT_GOAL := help
.PHONY: help dev defs dagster-home pools dbt site-extracts site-dbt-docs site-zones site ride-hail-check test test-site lint check up down logs

help: ## List targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

dagster-home: ## Create DAGSTER_HOME and sync its dagster.yaml from deploy/dagster.dev.yaml
	@mkdir -p "$(DAGSTER_HOME)"
	@cp deploy/dagster.dev.yaml "$(DAGSTER_HOME)/dagster.yaml"

# dg needs the project root (etl/dg.toml) as cwd; Dagster would then look for .env there,
# so pass the repo-root .env explicitly.

# make dagster, reserve `dev` keyword for future backend server
# Named pool limits can't go in dagster.yaml (1.13 only takes default_limit); they live in the instance's
# storage. Memory budget on the 62 GB box: silver 4 x ~4 GB (yellow) + silver_fhvhv 2 x ~15 GB = ~46 GB.
pools: dagster-home ## Set the Dagster pool limits on the Phase 1 instance
	@uv run --frozen dagster instance concurrency set silver 4
	@uv run --frozen dagster instance concurrency set silver_fhvhv 2
	@uv run --frozen dagster instance concurrency set duckdb 1
	@uv run --frozen dagster instance concurrency set minio_upload 4

dagster: pools ## Run `dg dev` (webserver + daemon) on localhost:3004 (fixed)
	cd etl && uv run --frozen --env-file ../.env dg dev -p 3004

defs: ## Check that the Dagster definitions load (parses dbt first: gold assets are built from its manifest)
	cd etl/dbt && uv run --frozen --env-file ../../.env dbt parse --quiet --profiles-dir .
	cd etl && uv run --frozen --env-file ../.env dg check defs

dbt: ## Run dbt in etl/dbt with the repo .env, e.g. make dbt ARGS="build -s staging"
	cd etl/dbt && uv run --frozen --env-file ../../.env dbt $(ARGS) --profiles-dir .

site-extracts: ## Export site extracts from Gold to site/extracts/ and, with no ARGS, the dbt docs (commit the result); ARGS="name.json ..." for some
	uv run --frozen --env-file .env python -m flag_drop.site_data $(ARGS)
	$(if $(ARGS),,$(MAKE) site-dbt-docs)

site-dbt-docs: ## Export the dbt docs to site/dbt/index.html, refusing if a local path, the MinIO endpoint or a secret is left in them
	uv run --frozen --env-file .env python -m flag_drop.site_dbt_docs

ride-hail-check: ## Compare the M4.1c ride-hail measurements from Gold with the M4.1a notebook tables
	uv run --frozen --env-file .env python -m flag_drop.ride_hail

site-zones: ## Rebuild the taxi zone outlines (site/extracts/taxi_zones.geojson) from TLC's shapefile; rarely needed
	uv run --frozen python -m flag_drop.site_zones

site: ## Preview the static site on http://localhost:8080
	uv run --frozen python -m http.server 8080 --bind 127.0.0.1 --directory site

test: ## Run pytest
	uv run --frozen pytest -q

test-site: ## Run the page calculation tests (Node's built-in runner, no dependencies)
	node --test tests/congestion.test.mjs tests/ride_hail.test.mjs tests/recovery.test.mjs tests/cards.test.mjs tests/how_its_built.test.mjs

lint: ## Run all pre-commit hooks (ruff, pyrefly, ...) on every file
	uv run --frozen pre-commit run --all-files

check: lint test test-site ## Lint + tests

up: ## Build and start the Compose stack (phase 2)
	$(COMPOSE) up -d --build

down: ## Stop the Compose stack
	$(COMPOSE) down

logs: ## Follow code-location logs of the Compose stack
	$(COMPOSE) logs -f code_location
