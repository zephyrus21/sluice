# Local development. `make` lists the targets.
# `make run` runs sluice natively against ClickHouse + fake Meta in Docker; `make up` runs all of it in Docker.

API_KEY ?= dev
RATE    ?= 2000

CH_ENV := SLUICE_CLICKHOUSE_URL=http://localhost:8123 SLUICE_CLICKHOUSE_USER=dev SLUICE_CLICKHOUSE_PASSWORD=dev
META_ENV := SLUICE_DESTINATIONS=dev/destinations.local.toml META_TOKEN_ACME=fake-token

.DEFAULT_GOAL := help
.PHONY: help build test lint fmt deps ui run run-bare send metrics inspect dump load up down logs reset clean

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

build: ## Build (debug)
	cargo build -p sluice

test: ## Run all tests
	cargo test --workspace

lint: ## clippy + format check + cargo deny
	cargo clippy --workspace --all-targets -- -D warnings
	cargo fmt --all --check
	cargo deny check

fmt: ## Format the code
	cargo fmt --all

deps: ## Start ClickHouse and fake Meta in Docker
	docker compose up -d --wait clickhouse fake-meta

ui: ## Start Grafana (:3000) and the playground (:8088) in Docker
	docker compose up -d --wait clickhouse fake-meta prometheus grafana playground
	@echo "Playground: http://localhost:8088   Grafana: http://localhost:3000/d/sluice"

run: deps ## Run sluice natively with ClickHouse + fake Meta (data in ./data)
	$(CH_ENV) $(META_ENV) cargo run -p sluice -- serve --api-key $(API_KEY)

run-bare: ## Run sluice natively with no destinations
	cargo run -p sluice -- serve --api-key $(API_KEY)

send: ## Send a sample batch (two good events, one bad) for tenant acme
	@now=$$(date +%s); ev() { printf '{"event_id":"%s-%s","event_name":"page_view","event_time":%s,"consent":{"marketing":true,"analytics":true},"user":{"email":"jane@example.com"}}' "$$1" "$$now" "$$now"; }; \
	curl -s -H "Authorization: Bearer $(API_KEY)" -d "{\"tenant_id\":\"acme\",\"events\":[$$(ev good),$$(ev bad),$$(ev good3)]}" localhost:8080/v1/events; echo

metrics: ## Show sluice metrics
	@curl -s localhost:9090/metrics | grep -E '^sluice_' | grep -v _bucket

inspect: ## Summary of ./data: WAL, DLQ, consumer offsets and lag
	@cargo run -q -p sluice -- inspect

dump: ## Records as JSON lines: make dump LOG=wal|dlq FROM=0 LIMIT=20 (pipe to jq)
	@cargo run -q -p sluice -- inspect --log $(or $(LOG),wal) --limit $(or $(LIMIT),20) $(if $(FROM),--from $(FROM))

load: ## k6 load test against localhost:8080 (RATE=2000)
	RATE=$(RATE) docker compose --profile load run --rm --no-deps -e URL=http://host.docker.internal:8080/v1/events -e API_KEY=$(API_KEY) k6

up: ## Run everything in Docker
	docker compose up --build -d

down: ## Stop Docker services (keeps data)
	docker compose down

logs: ## Follow Docker logs
	docker compose logs -f

reset: ## Delete local sluice data (./data)
	rm -rf data

clean: ## Stop Docker, delete all data (Docker volumes + ./data)
	docker compose down -v
	rm -rf data
