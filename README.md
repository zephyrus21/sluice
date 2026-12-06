# Sluice

**A durable, high-throughput event ingestion engine in Rust.** Sluice accepts e-commerce events over HTTP (or from an optional Kafka topic), writes them to a crash-safe write-ahead log before acknowledging, and fans them out to ClickHouse and the Meta Conversions API with batching, retries, rate limiting, a circuit breaker and a dead-letter queue.

![Rust](https://img.shields.io/badge/rust-1.100-orange?logo=rust)
![Edition](https://img.shields.io/badge/edition-2024-blue)
![Status](https://img.shields.io/badge/status-experimental-yellow)

> **Status:** experimental. The core pipeline is complete and tested (crash, shutdown and end-to-end consistency tests), but Sluice runs as a single node and has not been validated on production hardware. See [Limitations](#limitations).

---

## Contents

- [Why Sluice](#why-sluice)
- [Features](#features)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [Sending events](#sending-events)
- [Destinations](#destinations)
- [Configuration](#configuration)
- [Operations](#operations)
- [Observability](#observability)
- [Performance](#performance)
- [Development](#development)
- [Project layout](#project-layout)
- [Limitations](#limitations)
- [Documentation](#documentation)
- [License](#license)

## Why Sluice

Server-side tracking pipelines have to survive three kinds of trouble at once: traffic spikes, slow or failing destinations, and process crashes. Sluice handles all three with one rule:

> **A `200 OK` means the event is fsynced to disk.**

Destinations read from that log on their own schedule, like Kafka consumer groups. A slow ClickHouse or a Meta outage makes a consumer fall behind; it never slows down ingest or loses an acknowledged event.

## Features

**Ingest**
- `POST /v1/events` with batches of up to 1,000 events, authenticated with a bearer API key.
- Validation and normalization per event. Bad events are rejected individually; the rest of the batch is accepted.
- PII hashing at the edge: email, phone and external ID are SHA-256 hashed before they touch disk. Already-hashed values pass through.
- Deduplication on `(tenant_id, event_id)` within a configurable window, rebuilt from the log on restart.
- Backpressure: a bounded queue returns `503` with `Retry-After` instead of buffering without limit.

**Storage**
- Segmented append-only WAL (Kafka-style segments with sparse offset indexes) with CRC32C per record.
- Group commit: one `fdatasync` covers every request that arrived during the previous one.
- Crash recovery truncates a torn tail at the first invalid record; nothing that was acknowledged is lost.
- Time- and consumption-based retention.

**Delivery**
- Independent consumers with durable offsets and at-least-once delivery.
- **ClickHouse:** large batched inserts into a `ReplacingMergeTree` table, so redelivery is harmless.
- **Meta Conversions API:** per-tenant pixels, consent filtering, rate limiting, exponential backoff with jitter, a circuit breaker, error classification, and batch bisection so one bad event lands in the DLQ while the rest are delivered.
- Dead-letter queue with a replay command.

**Operations**
- Prometheus metrics, JSON logs, optional OpenTelemetry traces.
- Graceful shutdown on `SIGTERM` with a single deadline, sized for Kubernetes.
- Small non-root distroless container image.
- CLI tools to inspect the log, replay from any offset and re-send dead letters.

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|POST /v1/events| H[HTTP handler<br/>auth · validate · hash · dedup]
    H -->|bounded queue| W[WAL writer thread<br/>group commit + fsync]
    W -->|ack| H
    KT[(Kafka topic<br/>sluice-events)] -->|one message at a time| KC[Kafka consumer<br/>validate · hash · dedup · store offset after ack]
    KC -->|bounded queue| W
    W -->|ack| KC
    W --> L[(Segmented WAL<br/>data/wal)]
    L --> CH[ClickHouse consumer]
    L --> M[Meta consumer]
    CH --> CHDB[(ClickHouse)]
    M --> META[Meta Conversions API]
    M -->|rejected events| DLQ[(DLQ<br/>data/dlq/meta)]
```

1. The handler authenticates, validates, hashes PII and checks dedup, then queues the batch. The optional Kafka consumer does the same work for each message, without the API key check, and stores its offset only after the ack.
2. A dedicated writer thread drains the queue, appends every waiting batch in one write, fsyncs once, and acknowledges them all.
3. Each consumer tracks its own offset, reads new records in batches, delivers them, and only then commits its offset.

A detailed walkthrough of every module, written for readers new to Rust, is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Quick start

**Requirements:** Docker with Compose. To build and run natively, you also need Rust; the toolchain version is pinned in `rust-toolchain.toml` and installed automatically by `rustup`.

### Everything in Docker

```bash
make up          # or: docker compose up --build -d
make ui          # Grafana dashboard and a browser playground
```

| Service | URL |
|---|---|
| Ingest API | http://localhost:8080 (API key `dev`) |
| Playground (send test events from the browser) | http://localhost:8088 |
| Grafana dashboard | http://localhost:3000/d/sluice |
| Prometheus metrics | http://localhost:9090/metrics |
| ClickHouse SQL console | http://localhost:8123/play (user `dev`, password `dev`) |
| Kafka broker (Redpanda, topic `sluice-events`) | `localhost:19092` |
| Redpanda HTTP proxy (used by `make produce` and the playground's Kafka mode) | http://localhost:8082 |

### Connecting Meta (optional)

**Quickest:** open the playground (http://localhost:8088), fill in **Meta pixels** (tenant, pixel ID, access token, test event code) and save. It applies from the next batch, without a restart. Pixels added this way are held in memory only, so the token never touches disk and they are gone after a restart.

**Persistent:** the first `make up` or `make run` creates `dev/destinations.toml` from the example. Without pixels, events go to ClickHouse only.

1. Add one `[[meta.pixels]]` entry per tenant in `dev/destinations.toml`. Set `test_event_code` (Events Manager → Test Events) so test traffic stays out of your live data.
2. Copy `.env.example` to `.env` and set each token, named as in `access_token_env`.
3. Restart Sluice. Events for those tenants appear in Events Manager within seconds; rejected events land in the DLQ (`make dump LOG=dlq`).

Both files are gitignored.

### Sluice natively, dependencies in Docker

The fastest edit-and-run loop:

```bash
make run         # starts ClickHouse and Redpanda in Docker, then `cargo run` for Sluice
make send        # in another terminal: post a sample batch
make inspect     # see what's in the WAL, DLQ and consumer offsets
```

Run `make` to list every target.

## Sending events

```bash
curl -s localhost:8080/v1/events \
  -H 'Authorization: Bearer dev' \
  -H 'Content-Type: application/json' \
  -d '{
    "tenant_id": "acme",
    "events": [{
      "event_id": "order-1001",
      "event_name": "purchase",
      "event_time": '"$(date +%s)"',
      "source_url": "https://shop.example/checkout",
      "consent": { "marketing": true, "analytics": true },
      "user": { "email": "jane@example.com", "phone": "+1 650 555 1212" },
      "custom": { "value": 49.99, "currency": "usd" }
    }]
  }'
```

```json
{"accepted":1,"duplicates":0,"rejected":[]}
```

### Event fields

| Field | Required | Rules |
|---|---|---|
| `tenant_id` (batch) | yes | 1–64 characters of `A-Z a-z 0-9 _ -` |
| `event_id` | yes | 1–128 bytes after trimming; the dedup key together with `tenant_id` |
| `event_name` | yes | 1–64 characters of `a-z 0-9 _` (for example `page_view`, `add_to_cart`, `purchase`) |
| `event_time` | yes | Unix seconds; at most 7 days old and 5 minutes in the future |
| `consent.marketing` / `consent.analytics` | yes | Marketing gates delivery to Meta; analytics gates storing user identifiers in ClickHouse |
| `source_url` | no | |
| `user` | no | `email`, `phone`, `external_id` (hashed), `client_ip`, `user_agent`, `fbp`, `fbc`, `ttclid` |
| `custom` | no | JSON object. `purchase` requires `value` ≥ 0 and a 3-letter `currency` (upper-cased) |

### Responses

| Status | Meaning |
|---|---|
| `200` | Batch processed. Accepted events are durable. Per-event rejections are listed in `rejected` with their index and reason. |
| `400` | The body is malformed, the tenant is invalid, or the batch is empty or larger than 1,000 events. |
| `401` | Missing or wrong API key. |
| `503` | Queue full, or an event from this batch is still being written by another request. Retry after the `Retry-After` header. |
| `500` | The batch was not acknowledged. Safe to retry: dedup drops anything that was written. |

### Kafka

Enabled by `--kafka-brokers`. Sluice consumes `--kafka-topic` (default `sluice-events`) in consumer group `--kafka-group` (default `sluice`). HTTP keeps working alongside it.

- **Message value:** the same JSON body as `POST /v1/events`, for example `{"tenant_id": "acme", "events": [...]}`. Same limits, validation, normalization and dedup. **Message key:** the tenant ID, so one tenant's batches stay in order on one partition.
- **Delivery is at-least-once.** An offset is stored only after the WAL has synced the batch. A redelivery after a crash is absorbed by the `event_id` dedup.
- **Backpressure:** when the queue is full or an event is still pending, Sluice backs off (100 ms, doubling, capped at 2 s) and retries the same message. It does not skip it, and it stops reading from Kafka while it waits.
- **Rejected messages** (invalid JSON, bad tenant, batch size out of range) are logged with their topic, partition and offset, counted in `sluice_kafka_messages_total{outcome="skipped"}`, and skipped. Sluice has no dead-letter topic for them: the message stays in Kafka until retention removes it. Individual events rejected inside a valid batch are logged once per message (count and first error) and counted in `sluice_ingest_events_total{outcome="rejected",source="kafka"}`; nothing is returned to the producer.
- **No authentication on this path.** Anyone who can publish to the topic can write events for any tenant. Restrict publishing with broker ACLs.
- Messages are handled one at a time, so throughput is limited to roughly one message per WAL sync. Send batches of up to 1,000 events rather than single events.

Publish a sample batch to the local Redpanda with `make produce`, or pick **Kafka** in the playground's *Send via* toggle.

## Destinations

### ClickHouse

Enabled by `--clickhouse-url`. Sluice creates the `events` table on startup:

- Engine: `ReplacingMergeTree(wal_offset)`, ordered by `(tenant_id, event_name, toDate(event_time), event_id)`. Duplicate deliveries collapse during merges; query with `FINAL` for exact counts.
- User identifiers are stored only when `consent.analytics` is true. The event itself is always stored.

### Meta Conversions API

Enabled by `--destinations <file>`:

```toml
[meta]
# api_version = "v26.0"   # default
# max_rps = 50            # requests per second across all pixels

[[meta.pixels]]
tenant_id = "acme"
pixel_id = "1234567890"
access_token_env = "META_TOKEN_ACME"   # the token is read from this environment variable
# test_event_code = "TEST123"          # send to Events Manager → Test Events
```

- Only events with `consent.marketing = true` are sent. Tenants without a pixel are skipped.
- Events are sent in chunks of up to 1,000 per request.
- **Retryable** errors (429, 5xx, transient Graph API codes) back off exponentially with jitter, up to 5 attempts.
- **Configuration** errors (bad token, missing permission, unknown pixel, deprecated API version) fail the batch and open the circuit breaker; they are never dead-lettered.
- **Permanent** rejections bisect the chunk until the offending event is isolated, then dead-letter it to `data/dlq/meta`.

## Configuration

Every flag of `sluice serve` can also be set by environment variable.

| Flag | Environment variable | Default | Description |
|---|---|---|---|
| `--listen` | `SLUICE_LISTEN` | `0.0.0.0:8080` | Ingest API address |
| `--api-key` | `SLUICE_API_KEY` | *(required)* | Bearer token clients must send |
| `--data-dir` | `SLUICE_DATA_DIR` | `./data` | WAL, DLQ and consumer offsets |
| `--fsync` | `SLUICE_FSYNC` | `always` | `always` (durable) or `never` (unsafe on power loss) |
| `--segment-mb` | `SLUICE_SEGMENT_MB` | `1024` | WAL segment size, 1–4000 MiB |
| `--retention-hours` | `SLUICE_RETENTION_HOURS` | `24` | Minimum age before fully consumed segments are deleted |
| `--queue-capacity` | `SLUICE_QUEUE_CAPACITY` | `1024` | Bounded queue size, in batches |
| `--dedup-window-secs` | `SLUICE_DEDUP_WINDOW_SECS` | `600` | IDs are remembered for 1–2× this window |
| `--clickhouse-url` | `SLUICE_CLICKHOUSE_URL` | *(off)* | Enables the ClickHouse consumer |
| `--clickhouse-database` | `SLUICE_CLICKHOUSE_DATABASE` | `default` | |
| `--clickhouse-user` | `SLUICE_CLICKHOUSE_USER` | `default` | |
| `--clickhouse-password` | `SLUICE_CLICKHOUSE_PASSWORD` | *(empty)* | |
| `--destinations` | `SLUICE_DESTINATIONS` | *(off)* | TOML file with the `[meta]` section; enables the Meta consumer |
| `--kafka-brokers` | `SLUICE_KAFKA_BROKERS` | *(off)* | Kafka bootstrap servers; enables the Kafka consumer |
| `--kafka-topic` | `SLUICE_KAFKA_TOPIC` | `sluice-events` | Topic the Kafka consumer reads |
| `--kafka-group` | `SLUICE_KAFKA_GROUP` | `sluice` | Kafka consumer group |
| `--metrics-listen` | `SLUICE_METRICS_LISTEN` | `0.0.0.0:9090` | Prometheus endpoint |
| `--trace-sample-ratio` | `SLUICE_TRACE_SAMPLE_RATIO` | `0.01` | Used only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set |
| `--shutdown-timeout-secs` | `SLUICE_SHUTDOWN_TIMEOUT_SECS` | `25` | Deadline for draining on `SIGTERM`; keep below your orchestrator's grace period |

Log verbosity follows `RUST_LOG` (default `info`).

## Operations

```bash
sluice inspect                                    # WAL and DLQ ranges, consumer offsets and lag (read-only)
sluice inspect --log wal --from 1000 --limit 5    # decoded records as JSON lines
sluice inspect --log dlq | jq .event.event_id     # what Meta rejected

sluice reset-offset --consumer clickhouse --to earliest   # replay everything (server stopped)
sluice reset-offset --consumer meta --to 123456           # or any offset on disk
sluice dlq-replay --destinations destinations.toml        # re-send dead letters (server stopped)
```

```bash
make produce     # publish a sample batch for tenant acme to the local Redpanda (Kafka source)
```

**Runtime Meta pixels** (same bearer API key as ingest; requires `--destinations`; in memory only):

```bash
curl -X PUT  localhost:8080/admin/meta/pixels/acme -H 'Authorization: Bearer dev' \
     -d '{"pixel_id":"1234567890","access_token":"…","test_event_code":"TEST12345"}'
curl         localhost:8080/admin/meta/pixels      -H 'Authorization: Bearer dev'   # never returns tokens
curl -X DELETE localhost:8080/admin/meta/pixels/acme -H 'Authorization: Bearer dev'
```

**Failure behavior at a glance**

| Failure | Outcome |
|---|---|
| Process crash or `kill -9` | No acknowledged event lost. The WAL recovers, dedup is rebuilt, consumers resume from their offsets. |
| Power loss (with `--fsync always`) | Same as above. |
| Disk write or fsync error | The process aborts on purpose and recovers from disk on restart. A failed fsync cannot be safely retried. |
| Destination down | Its consumer retries and falls behind; ingest is unaffected. |
| Traffic above disk throughput | Bounded queue fills; clients get `503` with `Retry-After`. |

## Observability

- **Metrics** at `:9090/metrics`: events by source (`http` or `kafka`) and outcome; HTTP request count and latency; Kafka messages by outcome and consumer lag; WAL append and fsync latency and group size; queue depth; per-consumer offset, lag, batch time and errors; Meta requests by class, breaker state; DLQ count. A provisioned Grafana dashboard ships in `dev/grafana/`.
- **Logs**: JSON on stdout.
- **Traces**: set `OTEL_EXPORTER_OTLP_ENDPOINT` to export sampled spans over OTLP/HTTP. Spans cover HTTP requests, group commits, consumer batches and Meta requests. Tokens never appear in spans or logs.

## Performance

Measured in a Linux VM on a laptop (8 shared vCPUs; load generator, ClickHouse and Sluice on the same machine). Full methodology and raw numbers: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

| Scenario | Result |
|---|---|
| Durable ingest (`--fsync always`), 50-event batches | ~100,000 events/s, 0 failures |
| Ingest p99 latency at 100k events/s | 9.2 ms best run, ~12 ms median over 8 runs |
| End-to-end with ClickHouse at ~96k events/s | 2,888,350 accepted = WAL = ClickHouse rows, final lag 0 |

The p99 target (< 10 ms) needs confirming on dedicated Linux hardware with local NVMe and a separate load generator; on a shared VM, run-to-run variance is larger than the effect being measured.

## Development

```bash
make test        # cargo test --workspace
make lint        # clippy (-D warnings), rustfmt check, cargo deny
make fmt
make load        # k6 load test against localhost:8080 (RATE=2000 requests/s × 50 events)
```

The ClickHouse integration test needs Docker and is ignored by default: `cargo test -p sluice --test clickhouse -- --ignored`.

Test coverage includes property-based tests for the WAL, a crash test that `SIGKILL`s the real binary under load and verifies every acknowledged event survived, a graceful-shutdown test, and a mock Meta API covering retries, the circuit breaker, bisection and the DLQ.

## Project layout

```
crates/
  sluice-wal/     segmented write-ahead log: append, fsync, recovery, reader, retention
  sluice-core/    event model, validation, PII hashing, deduplication (no I/O)
  sluice/         HTTP server, Kafka source, WAL writer, consumers, ClickHouse and Meta sinks, CLI
bench/            k6 load test and benchmark compose file
dev/              local stack: Grafana, Prometheus, playground, example Meta config
docs/             architecture walkthrough, research notes, benchmarks, milestone plans
```

## Limitations

- **Single node.** The WAL lives on one disk. Losing that disk loses events that were acknowledged but not yet delivered. Run on replicated block storage, or shard by tenant across instances. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#8-why-one-node).
- **Meta head-of-line blocking.** A misconfigured tenant (for example an expired token) stalls Meta delivery for every tenant until fixed.
- **Static API key.** One shared key, used for both ingest and the admin API; no per-tenant credentials yet.
- **Kafka path has no auth.** Control who can publish to the topic with broker ACLs.
- **Kafka is one message at a time.** Throughput is roughly one message per WAL sync; per-partition tasks or pipelining are the next step if producers send small batches at volume.
- **Single Kafka consumer in the group.** Only one Sluice instance per consumer group has been tested; more than one is untested.
- **Destinations.** ClickHouse and Meta only.

## Documentation

| Document | Contents |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Module-by-module walkthrough, concurrency model, failure handling |
| [docs/RESEARCH.md](docs/RESEARCH.md) | Design research, crate choices and the trade-offs behind them |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Benchmark methodology and results |
| [docs/plans/](docs/plans/) | Milestone specifications |

## License

No license has been chosen yet. Until one is added, all rights are reserved.
