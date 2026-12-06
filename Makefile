# Local development. `make` lists the targets.
# `make run` runs sluice natively against ClickHouse in Docker; `make up` runs all of it in Docker.
# Meta: pixels in dev/destinations.toml, tokens in .env (see the .example files).

-include .env
export

API_KEY ?= dev
RATE    ?= 2000

CH_ENV := SLUICE_CLICKHOUSE_URL=http://localhost:8123 SLUICE_CLICKHOUSE_USER=dev SLUICE_CLICKHOUSE_PASSWORD=dev
META_ENV := SLUICE_DESTINATIONS=dev/destinations.toml
KAFKA_ENV := SLUICE_KAFKA_BROKERS=localhost:19092

.DEFAULT_GOAL := help
.PHONY: help build test lint fmt deps ui run run-bare send produce metrics inspect dump load up down logs reset clean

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

deps: ## Start ClickHouse and Redpanda in Docker
	docker compose up -d --wait clickhouse redpanda
	docker compose up redpanda-init

ui: ## Start Grafana (:3000) and the playground (:8088) in Docker
	docker compose up -d --wait clickhouse redpanda prometheus grafana playground
	docker compose up redpanda-init
	@echo "Playground: http://localhost:8088   Grafana: http://localhost:3000/d/sluice"

run: deps dev/destinations.toml ## Run sluice natively with ClickHouse + Meta (data in ./data)
	$(CH_ENV) $(META_ENV) $(KAFKA_ENV) cargo run -p sluice -- serve --api-key $(API_KEY)

run-bare: ## Run sluice natively with no destinations
	cargo run -p sluice -- serve --api-key $(API_KEY)

send: ## Send a sample purchase and page view for tenant acme
	@now=$$(date +%s); user='"user":{"email":"jane@example.com","client_ip":"203.0.113.7","user_agent":"Mozilla/5.0 (make send)"}'; \
	ev() { printf '{"event_id":"%s-%s","event_name":"%s","event_time":%s,"source_url":"https://shop.example/p/1","consent":{"marketing":true,"analytics":true},%s%s}' "$$1" "$$now" "$$1" "$$now" "$$user" "$$2"; }; \
	curl -s -H "Authorization: Bearer $(API_KEY)" -d "{\"tenant_id\":\"acme\",\"events\":[$$(ev purchase ',"custom":{"value":49.99,"currency":"usd"}'),$$(ev page_view '')]}" localhost:8080/v1/events; echo

produce: ## Publish a sample batch to Kafka (tenant acme)
	@now=$$(date +%s); id=$$now-$$$$; user='"user":{"email":"jane@example.com","client_ip":"203.0.113.7","user_agent":"Mozilla/5.0 (make produce)"}'; \
	ev() { printf '{"event_id":"%s-%s","event_name":"%s","event_time":%s,"source_url":"https://shop.example/p/1","consent":{"marketing":true,"analytics":true},%s%s}' "$$1" "$$id" "$$1" "$$now" "$$user" "$$2"; }; \
	curl -s -X POST -H 'Content-Type: application/vnd.kafka.json.v2+json' -d "{\"records\":[{\"key\":\"acme\",\"value\":{\"tenant_id\":\"acme\",\"events\":[$$(ev purchase ',"custom":{"value":49.99,"currency":"usd"}'),$$(ev page_view '')]}}]}" localhost:8082/topics/sluice-events; echo

metrics: ## Show sluice metrics
	@curl -s localhost:9090/metrics | grep -E '^sluice_' | grep -v _bucket

inspect: ## Summary of ./data: WAL, DLQ, consumer offsets and lag
	@cargo run -q -p sluice -- inspect

dump: ## Records as JSON lines: make dump LOG=wal|dlq FROM=0 LIMIT=20 (pipe to jq)
	@cargo run -q -p sluice -- inspect --log $(or $(LOG),wal) --limit $(or $(LIMIT),20) $(if $(FROM),--from $(FROM))

load: ## k6 load test against localhost:8080 (RATE=2000)
	RATE=$(RATE) docker compose --profile load run --rm --no-deps -e URL=http://host.docker.internal:8080/v1/events -e API_KEY=$(API_KEY) k6

up: dev/destinations.toml ## Run everything in Docker
	docker compose up --build -d

down: ## Stop Docker services (keeps data)
	docker compose down

logs: ## Follow Docker logs
	docker compose logs -f

dev/destinations.toml:
	cp dev/destinations.example.toml $@
	@echo "Created $@: add your Meta pixels there and their tokens to .env (see .env.example)."

reset: ## Delete local sluice data (./data)
	rm -rf data

clean: ## Stop Docker, delete all data (Docker volumes + ./data)
	docker compose down -v
	rm -rf data
