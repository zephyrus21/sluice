# Sluice — Phase 1 Research

> Status: **draft for approval**. Research date: **2026-12-05**. No application code written yet.
> Versions and dates come from the crates.io API, pulled the same day. "Recent DL" means crates.io downloads in the last 90 days.

## 0. Before anything: your toolchain

Your local toolchain is **rustc 1.84.0 (Jan 2025)**. Current stable is around **1.100** (Nov 2026). Several picks below need a newer compiler: tokio 1.54 needs ≥1.85 (edition 2024) and fjall 3 needs ≥1.90. Run `rustup update stable`, and pin the version with a `rust-toolchain.toml` so macOS and the Linux CI/container builds use the same compiler.

---

## 1. Comparison tables

### 1.1 Async runtime

| Option | Version | Last release | Recent DL | Pros | Cons | Verdict |
|---|---|---|---|---|---|---|
| **tokio** | 1.54.1 | 2026-10-21 | 353M | The de-facto standard. Every crate below (axum, tonic, reqwest, clickhouse) assumes it. Work-stealing scheduler, mature tooling (tokio-console). | epoll-based; file I/O goes through a blocking thread pool. | **Use** |
| monoio | 0.2.4 | 2024-08-20 | 0.37M | io_uring, thread-per-core (ByteDance). | No release in over 2 years. Incompatible with the hyper/tower ecosystem. Linux-only for io_uring (falls back to kqueue on macOS). | Reject |
| glommio | 0.9.0 | 2024-03-25 | 0.02M | io_uring, thread-per-core, Seastar-like design. | Effectively dormant. Linux-only. | Reject |
| compio | 0.19.2 | 2026-08-18 | 0.43M | Active. Completion-based on io_uring, IOCP and kqueue. | Small ecosystem. You'd have to write your own HTTP stack glue. | Watch |
| tokio-uring | 0.5.0 | 2024-05-27 | 1.8M | io_uring on top of tokio. | Stalled. Linux-only. | Reject |

**Is io_uring worth it here? No.** Our hot path is network in, then one sequential append plus `fdatasync`. Sequential buffered writes through a page cache are already close to disk bandwidth. The cost that matters is the fsync, and we amortize it with **group commit** (§4), not with a different syscall interface. We run the WAL writer on a **dedicated OS thread** using plain `std::fs`, so tokio's blocking pool isn't even involved. Revisit this only if a flamegraph shows syscall overhead dominating, which is unlikely.

> **Rust note:** "async" in Rust is a state machine that the compiler builds from `async fn`. A runtime (tokio) polls those futures. Never block inside an async task (no `std::fs` writes, `thread::sleep` or long CPU loops). Blocking stalls every other task on that worker thread. This is the #1 async pitfall, and it's why the WAL gets its own thread.

### 1.2 HTTP server and gRPC

| Option | Version | Last release | Recent DL | Pros | Cons | Verdict |
|---|---|---|---|---|---|---|
| **axum** | 0.8.9 | 2026-04-14 | 192M | Maintained by the tokio team. Built on hyper 1.x and tower, so middleware (timeouts, load-shed, concurrency limits, tracing) is shared with tonic and reqwest. Macro-free handlers. | Per-request throughput is a hair below actix in synthetic benchmarks. That gap doesn't matter at our scale. | **Use** |
| actix-web | 4.21.0 | 2026-12-04 | 14.6M | Very fast, mature, active. | Its own actor/runtime model (thread-per-core tokio runtimes). Doesn't share tower middleware with tonic. | Reject (ecosystem fit) |
| hyper (raw) | 1.13.0 | 2026-11-23 | 329M | Maximum control. | You'd write routing, extractors and error handling yourself. | Only if profiling demands it |
| **tonic** (gRPC) | 0.14.9 | 2026-10-29 | 127M | The standard Rust gRPC stack. hyper/tower-based, so it can share a port and middleware with axum. Uses prost codegen. | Codegen needs `protoc` (or `protox`) at build time. | **Use, in M5 or later** (see open questions) |

### 1.3 Serialization

**Ingest (JSON over HTTP):**

| Option | Version | Last release | Recent DL | Pros | Cons | Verdict |
|---|---|---|---|---|---|---|
| **serde_json** | 1.0.154 | 2026-10-11 | 498M | The baseline. Every crate integrates with it. Good enough for ~100k small events/s across 8+ cores. | Not SIMD. | **Use first** |
| sonic-rs | 0.5.12 | 2026-11-19 | 3.7M | SIMD (ByteDance), often 2–3x faster than serde_json. Serde-compatible API, so it's a drop-in swap. | Smaller user base. Uses `unsafe` heavily. | Swap in **only if M5 profiling shows JSON parsing is hot** |
| simd-json | 0.19.0 | 2026-10-27 | 7.8M | Fast SIMD parsing. | Needs a `&mut` input buffer (parses in place), which is awkward with `Bytes`. | Reject |

**On-disk (WAL payload) format:**

| Option | Version | Last release | Pros | Cons | Verdict |
|---|---|---|---|---|---|
| **prost** (protobuf) | 0.14.6 | 2026-11-12 | **Schema evolution** (add fields without rewriting old segments). Same `.proto` serves gRPC. Language-neutral, so a Go tool can read the log. | Needs a decode/allocation step on read. | **Use** |
| postcard | 1.2.0 | 2026-11-21 | Tiny, fast, serde-based, active. | No schema evolution: adding a field breaks old records unless you version manually. | Runner-up |
| rkyv | 0.8.18 | 2026-08-05 | True zero-copy reads. | Schema evolution is painful, and archived types complicate the API. Bad fit for a long-lived log format. | Reject |
| bincode | 3.0.0 | 2025-12-16 | — | **3.0.0 is a tombstone.** The maintainer stopped development; the release is just a `compile_error!`. 1.3.3 is flagged unmaintained (RUSTSEC-2025-0141). | **Reject** |

The record *framing* (length, CRC, offset, timestamp) is a hand-written fixed binary header (§4). Only the payload is protobuf.

### 1.4 WAL / storage

| Option | Version | Last release | Model | Fit for "Kafka-like segmented log" | Verdict |
|---|---|---|---|---|---|
| **Write our own** | — | — | Append-only segments, sparse index | Exact fit: offsets, segment retention, sequential replay, consumer cursors. This is also the core learning goal. ~600–900 lines. | **Use** |
| fjall | 3.1.13 | 2026-10-25 | LSM-tree KV, pure Rust, active | Can emulate a log (key = offset), but you pay for compaction, memtables and write amplification you don't need. | Reject for the log. Possible later for consumer state or a tenant registry. |
| redb | 5.0.1 | 2026-12-02 | Copy-on-write B-tree, pure Rust, ACID | Great embedded KV, but every commit rewrites B-tree pages, so append throughput is far below a raw log. | Reject for the log |
| rocksdb | 0.25.0 | 2026-08-16 | C++ LSM via FFI | Proven, but slow C++ builds, painful cross-compilation, compaction tuning. Overkill. | Reject |
| sled | 0.34.7 | **2021-09-12** | Pure Rust | Stable line untouched since 2021; 1.0 has been in alpha for years. Docs warn about disk usage. | **Reject** |

**Building blocks for our own log:**

| Concern | Choice | Version | Notes |
|---|---|---|---|
| Write path | `std::fs::File` + userspace buffer, one writer thread | std | Buffered sequential writes plus explicit `sync_data()` (fdatasync). Predictable and debuggable. |
| Read path (replay, consumers) | `pread` via `std::os::unix::fs::FileExt::read_at` | std | Consumers read sealed and active segments by position, and the page cache does the caching. mmap for reads is a possible later optimization (memmap2 0.9.12). It's riskier: SIGBUS on truncation, and no error codes on I/O failure. |
| Checksums | **crc32c** | 0.6.9 | CRC-32C (Castagnoli), the same polynomial Kafka uses. Hardware-accelerated (SSE4.2 on x86, CRC instructions on ARM). `crc32fast` (1.5.6) is CRC-32/IEEE, also fast; either works. Kafka parity wins. |
| Offset index | Sparse index file per segment, fixed 8-byte entries `(relative_offset: u32, file_position: u32)`, one entry every ~4 KiB of log. Loaded into a `Vec` in memory and binary-searched. | std | This is Kafka's `.index` design. Segments ≤ 1 GiB keep positions within u32. The index is **rebuildable** from the log, so we never fsync it on the hot path. |
| Consumer offsets | One small file per consumer group, written via temp file + `fsync` + `rename` + fsync of the directory | std | Atomic on POSIX. No KV store needed. |

**fsync facts that matter:**

- On **Linux**, `File::sync_data()` is `fdatasync`. On NVMe it typically takes tens to hundreds of µs. On cloud block storage (GCP PD / AWS EBS gp3) expect **~0.5–2 ms or more**. That's why group commit exists.
- On **macOS**, Rust's `sync_all`/`sync_data` issue `F_FULLFSYNC`, which really flushes the drive cache and is **much slower** (often 5–20 ms). **Benchmark latency on Linux** (Docker on a Linux host, or a cloud VM), not on your Mac. macOS numbers will look terrible, and that's expected.
- For a new segment file, also fsync the **directory** once so the file entry itself survives a crash.
- Pre-allocate segments (`fallocate` on Linux, `set_len` elsewhere) to avoid metadata updates per fdatasync. Optional; measure first.

### 1.5 Channels and backpressure

| Option | Version | Last release | Recent DL | Pros | Cons | Verdict |
|---|---|---|---|---|---|---|
| **tokio::sync::mpsc** (bounded) | in tokio | — | — | Async send/recv **and** `blocking_recv()` / `blocking_send()`, so it bridges async handlers to the WAL OS thread without another crate. | Single consumer only. | **Use** |
| tokio::sync::oneshot | in tokio | — | — | Per-request "your write is durable" ack. | — | **Use** |
| flume | 0.12.0 | 2025-12-08 | 96M | MPMC, sync and async in one type. | Not needed if tokio mpsc covers it. | Not needed |
| crossbeam-channel | 0.5.17 | 2026-09-05 | 181M | Fastest sync MPMC. | No async API. | Not needed |
| kanal | 0.1.1 | 2025-03-23 | 1.5M | Fast benchmarks. | Pre-1.0 and quiet. | Reject |

**Backpressure pattern (the Go equivalent is a buffered chan plus `select` with `default`):**
1. Handler → WAL writer: **bounded** mpsc. The handler calls `try_send`. If the channel is full, it returns **503 + `Retry-After`** instead of queueing unboundedly. Shedding load is better than letting the p99 explode.
2. `tower::limit::ConcurrencyLimit` + `tower::load_shed` + `tower_http::timeout` in front of the handlers.
3. Consumers **pull** from the log at their own pace, so a slow Meta API never backs up ingest. That decoupling is the main reason to have a log at all.

### 1.6 Dedup

| Option | Version | Last release | Pros | Cons | Verdict |
|---|---|---|---|---|---|
| **std `HashSet<u64>` ×2 generations, sharded under `Mutex`** | std | — | Exact, with no false positives. ~16–24 B per entry. Rotating two generations gives a TTL window with zero per-entry timers. Rebuilt on startup by replaying the WAL tail. | Memory grows with the window: 100k/s × 5 min ≈ 30M ids ≈ 0.6–0.8 GB. | **Use** |
| moka | 0.12.16 | 2026-08-09 | Concurrent cache with TTL and size bounds (a Caffeine port). | Per-entry overhead (~100+ B) and eviction bookkeeping. Heavier than needed for an insert-only "seen" set. | Fallback if you want size-bounded LRU semantics |
| quick_cache | 0.7.0 | 2026-06-27 | Lighter than moka. | No TTL. | Reject |
| fastbloom | 0.17.0 | 2026-03-01 | ~1–2 bytes per id, so 24 h windows become affordable. | **False positives drop real events.** Unacceptable for `purchase`. | Only as a front filter before an exact check, if ever |
| scalable_cuckoo_filter | 0.6.0 | 2026-11-29 | Supports deletes. | Tiny user base; still has false positives. | Reject |

Key = `xxh3_64(tenant_id ‖ event_id)` (xxhash-rust 0.8.21), or `ahash`. Meta deduplicates by `event_id` + `event_name` within 48 h, and TikTok deduplicates by `event_id` too. So **our dedup mostly protects ClickHouse and our own quotas from client retries**. A short window is fine (see open questions).

### 1.7 Outbound HTTP client

| Option | Version | Last release | Recent DL | Pros | Cons | Verdict |
|---|---|---|---|---|---|---|
| **reqwest** | 0.13.5 | 2026-09-08 | 305M | hyper-based connection pooling, rustls TLS, gzip, JSON, timeouts. | Small overhead versus raw hyper; irrelevant for batched calls. | **Use** (one `Client` per destination, so each gets its own pool) |
| hyper + hyper-util client | 1.13 | 2026-11-23 | — | Full control. | Lots of boilerplate (TLS, pooling, redirects). | Reject |

TLS: rustls now defaults to **aws-lc-rs** as its crypto provider. `ring` is treated as unmaintained and opt-in. Keep the default.

### 1.8 Resilience

| Concern | Options (version, last release) | Verdict |
|---|---|---|
| Retry + exponential backoff + jitter | **backon 1.7.0 (2026-12-02)** active, ergonomic `.retry(ExponentialBuilder::default().with_jitter())`; backoff 0.4.0 (**2021**, unmaintained); tokio-retry2 0.9.1 | **backon** |
| Rate limiting | **governor 0.10.4 (2025-12-16)** GCRA, lock-free, async `until_ready()`; tower `RateLimit` (fixed window, crude) | **governor**, one limiter per destination (and per tenant/pixel later) |
| Circuit breaker | failsafe 1.3.0 (2024-07, quiet); tower-resilience 0.13.0 (2026-08, very small user base) | **Hand-roll** a ~60-line closed/open/half-open state machine. The state is a few atomics, and you'll understand every line at 3am. |
| Generic middleware | tower 0.5.3 (`timeout`, `limit`, `load_shed`, `buffer`) | Use on the **ingest side**. On the egress side, plain functions with backon + governor are simpler than forcing batches into `tower::Service`. |
| DLQ | — | A **second instance of our own WAL** per destination (`dlq/<dest>/`), plus a CLI subcommand to inspect and replay it. No extra crate. |

### 1.9 ClickHouse

| Option | Version | Last release | Recent DL | Pros | Cons | Verdict |
|---|---|---|---|---|---|---|
| **clickhouse** (official, ClickHouse Inc.) | 0.15.3 | 2026-10-13 | 6.6M | HTTP + **RowBinary** (compact, no JSON on the wire), LZ4, serde `Row` derive, `Inserter` with row/byte/period thresholds, mock server for tests. | HTTP-based (fine). | **Use** |
| klickhouse | 0.17.0 | 2026-12-02 | 0.17M | Native TCP protocol. | Community, small user base. | Reject |

**Batching best practices:**
- Insert **large, infrequent** batches: 10k–100k rows or about once per second per table. Every INSERT creates a "part", and too many small parts leads to `TOO_MANY_PARTS`.
- Delivery is at-least-once (replays happen after a crash). Use **`ReplacingMergeTree(ingested_at)` ordered by `(tenant_id, event_name, toDate(ts), event_id)`**, or set `insert_deduplication_token` to a hash of `(segment, first_offset, last_offset)` so a retried batch is a no-op.
- Commit the consumer offset **only after** ClickHouse acks the insert.
- `async_insert=1` is the alternative when many small producers write; we're a single batching producer, so client-side batching is better.

### 1.10 Observability

| Concern | Option | Version | Last release | Verdict |
|---|---|---|---|---|
| Logs/spans API | **tracing** | 0.1.44 | 2025-12-18 | **Use** (the universal standard; quiet but stable) |
| Log output | **tracing-subscriber** (`json`, `env-filter`) | 0.3.23 | 2026-03-13 | **Use** |
| Metrics API | **metrics** | 0.25.1 | 2026-12-01 | **Use**: global macros (`counter!`, `histogram!`), cheap |
| Prometheus | **metrics-exporter-prometheus** | 0.19.0 | 2026-11-30 | **Use**: serves `/metrics` |
| Alternative metrics | prometheus-client | 0.26.0 | 2026-11-11 | Fine, but more ceremony (explicit registry) |
| Traces | **opentelemetry** / **opentelemetry-otlp** / **tracing-opentelemetry** | 0.33.1 / 0.33.1 / 0.34.0 | 2026-10 / 2026-09 | **Use in M5**. Caveat: the OTel crates still break their APIs every minor version, so keep all three versions in lockstep. |
| Async debugging | tokio-console / console-subscriber | 0.1.14 / 0.5.0 | 2025-10-30 | Dev-only, behind a feature flag |

At 100k events/s, **never create a span per event in production**. Use spans per HTTP request (head-sampled) and per destination batch. Per-event visibility comes from metrics and the log itself.

### 1.11 Config, errors, CLI

| Concern | Options | Verdict |
|---|---|---|
| CLI + env config | **clap 4.6.10** (`derive`, `env`) | **Use**. `#[arg(long, env = "SLUICE_WAL_DIR")]` covers flags and env vars, 12-factor style, with no config crate. |
| Destination/tenant config file | **toml 1.2.3** + serde; figment 0.10.19 (**last release 2024-05**); config 0.15.27 (active) | **toml + serde** for one file. Add a layering crate only if layering becomes a real need. |
| Errors | **thiserror 2.0.21** (typed errors in library crates), **anyhow 1.0.105** (binary/top level) | **Use both**, the standard split |

> **Rust note:** Rust has no exceptions. Fallible functions return `Result<T, E>`, and `?` propagates the error up (like Go's `if err != nil { return err }`, as a single character). `thiserror` derives your error enums. `anyhow::Error` is a "box anything" error type for the application edge, roughly Go's `error` interface plus `%w` context.

### 1.12 PII hashing

| Option | Version | Last release | Pros | Cons | Verdict |
|---|---|---|---|---|---|
| **sha2** (RustCrypto) | 0.11.3 | 2026-11-30 | Pure Rust. Uses SHA-NI on x86 and SHA2 instructions on ARMv8 at runtime. No C toolchain. | Slightly slower than aws-lc on large inputs; irrelevant for ~30-byte emails. | **Use** |
| aws-lc-rs | 1.19.0 | 2026-10-28 | Fastest; FIPS option; already pulled in by rustls. | C/asm build. The API is heavier for a one-liner. | Fine alternative |
| ring | 0.17.14 | 2025-03-11 | — | Single maintainer; rustls moved off it as default. | Reject |

Cost: ~2 hashes per event × 100k/s = 200k SHA-256/s of tiny inputs, which is well under 5% of one core. Normalization follows Meta's rules (trim + lowercase for email; digits-only with country code for phone; and so on). Hex encoding uses `hex` 0.4.3: old, but finished and correct.

### 1.13 Memory allocator

| Option | Version | Last release | Pros | Cons | Verdict |
|---|---|---|---|---|---|
| System (glibc on Linux) | — | — | Zero setup. | glibc malloc fragments under many-threaded churn. **musl's malloc is very slow.** | Baseline |
| **mimalloc** | 0.1.52 | 2026-05-22 | One-line swap (`#[global_allocator]`); fast; works on macOS and Linux; compiles its C code via the `cc` crate. | Occasionally higher RSS. | **First thing to try in M5** |
| tikv-jemallocator | 0.7.0 | 2026-05-25 | Great fragmentation behavior; **heap profiling** via `jemalloc_pprof` 0.9.0. | Slower build. On macOS, jemalloc is prefixed and doesn't replace system malloc for C deps. No MSVC support (irrelevant here). | Use if you need heap profiles |

Caveats: build on a **glibc** base (`debian:trixie-slim` → `gcr.io/distroless/cc-debian13`), not musl/Alpine, or the allocator becomes your bottleneck. Decide with a benchmark, not by default.

### 1.14 Testing and benchmarking

| Concern | Choice | Version | Notes |
|---|---|---|---|
| Test runner | **cargo-nextest** | 0.9.152 | Faster, process-per-test isolation (good for crash tests) |
| Micro-benchmarks | **criterion** | 0.8.2 (2026-02) | Statistical, stable. divan 0.1.21 (last release 2025-04) is nicer to write but quieter. |
| Property tests | **proptest** | 1.12.0 | Record encode/decode round-trip; "truncate the segment at a random byte, then recovery yields a valid prefix" |
| Concurrency model checking | loom | 0.7.3 | **Skip** unless we write lock-free code ourselves (we don't plan to) |
| Integration (ClickHouse) | **testcontainers** + testcontainers-modules | 0.28.0 / 0.15.0 | Real ClickHouse in Docker |
| HTTP mocks (Meta/TikTok) | **wiremock** | 0.6.5 | Script 429s, 5xx and slow responses to test retry and circuit-breaker behavior |
| Crash tests | Our own harness | — | Spawn the binary, fire load, `kill -9`, restart, then assert every acked `event_id` is present (no acked loss) |
| Load generation | **oha** 1.17.0 (quick), **vegeta** or **k6** (`constant-arrival-rate`) | — | Use **open-model, constant-rate** tools for p99. Closed-loop tools hide latency (coordinated omission). |
| Latency histograms in tests | hdrhistogram | 7.6.0 | — |
| Profiling | **cargo-flamegraph** (Linux `perf`; macOS needs dtrace + sudo), **samply** 0.13.1 (better UX on macOS) | — | — |

### 1.15 Dev tooling

| Tool | Version | Verdict |
|---|---|---|
| clippy, rustfmt | toolchain | **Use**: `cargo clippy --all-targets -- -D warnings` in CI |
| **cargo-deny** | 0.22.3 (2026-12-03) | **Use**: advisories (RustSec), licenses, duplicate crates, banned crates (ban `bincode`, `sled`) |
| cargo-audit | 0.23.0 | Redundant with cargo-deny's advisory check |
| cargo-watch | 8.5.3 (**2024-10**, the maintainers point users to bacon) | Reject |
| **bacon** | 3.26.0 | **Use** for watch-and-check |
| **cargo-chef** | 0.1.78 | **Use** in the Dockerfile to cache the dependency layer |

Dockerfile shape: `rust:<pinned>-slim` + cargo-chef planner → builder (`--release`, `lto = "thin"`, `codegen-units = 1`) → `gcr.io/distroless/cc-debian13`. Build on an arm64 Mac with `--platform linux/amd64` only when targeting x86 hosts; otherwise use native arm64 images.

---

## 2. Prior art — ideas to borrow

| Project | Borrow this |
|---|---|
| **Kafka** | Segmented log named by base offset (`00000000000000000000.log` + `.index`); a **sparse** offset index; the log as the source of truth (indexes are rebuildable); recovery that truncates to the last valid CRC; consumers own their offsets; time- and size-based retention by whole-segment deletion. |
| **Redpanda** | Thread-per-core plus io_uring for the very top end. *Lesson for us:* their big win was **batching and amortized fsync**, which we get on tokio. Also: per-record CRC plus batch headers, and DMA-aligned writes (skip for now). |
| **Vector** (Rust) | Closest analogue: sources → transforms → sinks, each sink with **request batching, adaptive concurrency (ARC), retries and rate limits** built on tower. Their **disk buffer v2** is a Rust WAL: study its record framing and its "ack after flush" semantics. Use end-to-end acknowledgements as the model for "ack after durable". |
| **Quickwit** | **mrecordlog**, a small Rust multi-queue WAL, is worth reading for record format and truncation handling. Also its ingest API designed around "commit = durable on the WAL". |
| **Pingora** (Cloudflare) | Connection pooling and graceful-restart patterns. Its blog on why they left NGINX shows tokio at very high RPS, a confidence check on the runtime choice. |
| **Materialize** | Explicit timestamps and frontiers; "persist" as a durable log abstraction. Mostly conceptual: think in terms of offsets and frontiers, not "messages". |
| **TigerBeetle** (Zig) | Rigorous fsync and corruption thinking (protocol-aware recovery, never trusting the page cache after an fsync error). Read their "fsyncgate" notes: **if fsync fails, crash. Do not retry.** |

---

## 3. Recommended stack and draft `Cargo.toml`

Workspace root (`Cargo.toml`). Versions are pinned to latest stable as of 2026-12-05:

```toml
[workspace]
resolver = "3"
members = ["crates/*"]

[workspace.package]
edition = "2024"
rust-version = "1.90"

[workspace.dependencies]
# runtime / net
tokio        = { version = "1.54.1", features = ["rt-multi-thread", "macros", "sync", "signal", "time", "net"] }
tokio-util   = { version = "0.7.20", features = ["rt"] }          # CancellationToken, TaskTracker
axum         = "0.8.9"
tower        = { version = "0.5.3", features = ["limit", "load-shed", "timeout"] }
tower-http   = { version = "0.7.1", features = ["trace", "timeout", "decompression-gzip", "limit"] }
bytes        = "1.12.2"
reqwest      = { version = "0.13.5", default-features = false, features = ["json", "gzip", "rustls"] }
# tonic / prost-build added in M5 if gRPC is approved

# serialization
serde        = { version = "1.0.229", features = ["derive"] }
serde_json   = "1.0.154"
prost        = "0.14.6"

# storage
crc32c       = "0.6.9"

# dedup / hashing
xxhash-rust  = { version = "0.8.21", features = ["xxh3"] }
sha2         = "0.11.3"
hex          = "0.4.3"

# resilience
backon       = "1.7.0"
governor     = "0.10.4"

# destinations
clickhouse   = { version = "0.15.3", features = ["lz4"] }

# observability
tracing                      = "0.1.44"
tracing-subscriber           = { version = "0.3.23", features = ["json", "env-filter"] }
metrics                      = "0.25.1"
metrics-exporter-prometheus  = { version = "0.19.0", default-features = false, features = ["http-listener"] }
# M5: opentelemetry = "0.33.1", opentelemetry-otlp = "0.33.1", tracing-opentelemetry = "0.34.0"

# config / errors / cli
clap         = { version = "4.6.10", features = ["derive", "env"] }
toml         = "1.2.3"
thiserror    = "2.0.21"
anyhow       = "1.0.105"
uuid         = { version = "1.29.3", features = ["v7"] }
time         = { version = "0.3.55", features = ["serde"] }

# dev
criterion      = "0.8.2"
proptest       = "1.12.0"
wiremock       = "0.6.5"
testcontainers = "0.28.0"
testcontainers-modules = { version = "0.15.0", features = ["clickhouse"] }
tempfile       = "3"

[profile.release]
lto = "thin"
codegen-units = 1
debug = "line-tables-only"   # readable flamegraphs
```

Deliberately **not** included until measured or needed: `sonic-rs`, `mimalloc`, `moka`, `tonic`, OTel, `memmap2`. Each has a milestone where it gets evaluated. Exact feature names (for example reqwest's rustls feature in 0.13, and the testcontainers ClickHouse module) get confirmed with `cargo add` in M1.

---

## 4. Architecture

```mermaid
flowchart LR
  subgraph Clients
    B[Browser / Storefront / Backend]
  end

  subgraph Ingest["Ingest layer (tokio, axum)"]
    H["POST /v1/events (batch JSON)\n tower: timeout, concurrency limit, load-shed, body limit"]
    V["Validate + normalize\n(schema, timestamps, PII hash SHA-256)"]
    D["Dedup\n(2-gen sharded HashSet, key = xxh3(tenant, event_id))"]
  end

  subgraph WAL["WAL (dedicated OS thread)"]
    Q[["bounded mpsc\n(full → 503)"]]
    W["Group-commit writer\nappend → fdatasync → ack oneshots"]
    S[("segments/\n*.log + *.index")]
  end

  subgraph Consumers["Consumer workers (one per destination)"]
    CC["ClickHouse consumer\nbatch 50k / 1s"]
    CM["Meta CAPI consumer\nbatch ≤1000 per pixel"]
    CT["TikTok consumer\nbatch ≤50(?)"]
    O[("offsets/<consumer>\natomic rename")]
  end

  subgraph Egress["Destination adapters"]
    R["retry (backon, exp+jitter)\nrate limit (governor)\ncircuit breaker"]
    CH[(ClickHouse)]
    META[Meta Graph API]
    TT[TikTok Business API]
    DLQ[("DLQ WAL per destination\n+ replay CLI")]
  end

  subgraph Obs["Observability"]
    M["/metrics (Prometheus)"]
    L["JSON logs (tracing)"]
    T["OTLP traces (M5)"]
  end

  B --> H --> V --> D --> Q --> W --> S
  W -. "ack after fsync" .-> H
  S --> CC & CM & CT
  CC & CM & CT --> R
  R --> CH & META & TT
  R -- "non-retryable / exhausted" --> DLQ
  CC & CM & CT --> O
  Ingest & WAL & Consumers & Egress -.-> M & L & T
```

**Request lifecycle:** handler parses the batch → validates and hashes → dedup check → sends `(records, oneshot::Sender)` on a bounded channel (`try_send`; full → 503) → the writer thread drains everything queued (up to N bytes), appends, `fdatasync`s **once for the group**, then completes every oneshot → handler returns `202 {accepted, duplicates, rejected}`.

**Graceful shutdown (M5):** SIGTERM → stop accepting (axum `with_graceful_shutdown`) → drain in-flight handlers → close the WAL channel → writer does its final fsync → consumers finish their in-flight batch and commit offsets (with a deadline) → exit. Unacked events were never 202'd, so the client retries them. Acked events are on disk and replayed after a restart. Tools: `tokio_util::sync::CancellationToken` + `TaskTracker`.

**Delivery semantics:** at-least-once end to end. Idempotency comes from event_id (Meta/TikTok dedupe on it) and from ReplacingMergeTree / insert tokens in ClickHouse.

---

## 5. WAL design sketch

### Directory layout
```
data/
  wal/
    00000000000000000000.log      # base offset 0
    00000000000000000000.index
    00000000000004194304.log      # next segment, named by its first offset
    00000000000004194304.index
  offsets/
    clickhouse.offset             # u64 next-offset + crc, replaced atomically
    meta.offset
    tiktok.offset
  dlq/
    meta/   (same WAL format)
    tiktok/
```

### Record format (little-endian)
```
+--------+--------+---------+----------+-----------+--------------+
| len u32| crc u32| offset  | ts_ms    | flags u8  | payload      |
|        |        | u64     | i64      | (version) | (len-21 B)   |
+--------+--------+---------+----------+-----------+--------------+
 len = bytes after the len field; crc = CRC-32C over [offset..payload]
```
- `payload` = a protobuf `Event` (tenant_id, event_id, event_name, event_time, hashed user_data, custom_data JSON bytes, source info).
- A 4-byte `len` caps one record at 4 GiB. We cap it at, say, 1 MiB at the API layer.
- Later option: a **batch frame** (one header + CRC per group of records, as Kafka v2 does) for a smaller per-record overhead. Start with per-record frames, which are simpler; measure the overhead in M2.

### Index format
- One `.index` per segment. Fixed 8-byte entries `[rel_offset u32][position u32]`, appended every ≥4 KiB of log data.
- Lookup of offset X: pick the segment by binary search over base offsets, then binary search its index, then scan forward ≤4 KiB.
- The index is written through the page cache **without fsync**. After a crash it's validated, or rebuilt by scanning its segment (cheap: 1 GiB at disk speed, and only the active segment usually needs it).

### Write path (group commit)
1. The writer thread blocks on `rx.blocking_recv()`, then drains all queued requests without blocking, up to `max_batch_bytes`.
2. Assigns offsets, encodes into one reusable `Vec<u8>`, `write_all` to the active segment.
3. Applies the fsync policy (below), then sends `Ok(offset_range)` on each oneshot.
4. Rolls the segment when it exceeds `segment_bytes` (default 1 GiB) or `segment_ms`: fsync the old one, create the new one, fsync the directory.
5. Publishes the "high-water mark" (last durable offset) via a `tokio::sync::watch` channel. Consumers only read up to it, so **they never see un-fsynced data**.

### fsync policy options
| Policy | Behavior | Ack semantics | Use |
|---|---|---|---|
| `always` (group) | fsync after every drained group | Ack = durable on disk | **Default.** p99 is roughly fsync latency plus queue wait |
| `interval(ms)` | fsync every N ms; ack after the next fsync | Durable, with higher latency and fewer fsyncs | High-latency disks |
| `os` (never) | ack after `write()`; OS flushes | **Can lose the last ~30 s on power loss** (process crash is safe) | Benchmarks and dev only |

If fsync **ever returns an error: abort the process.** After a failed fsync, the page-cache state is undefined (fsyncgate). Recovery on restart re-validates from disk.

### Crash recovery
1. List segments and sort by base offset. Sealed segments are trusted (optionally CRC-verified in the background).
2. For the **last** segment: scan records from the last valid index entry (or from the start). Stop at the first record that has a short read, has `len` beyond EOF, fails its CRC, or has a non-monotonic offset.
3. **Truncate** the file to the end of the last valid record and fsync. Rebuild that segment's index tail.
4. `next_offset` = last valid offset + 1. Rebuild the dedup set by scanning records whose `ts` falls inside the dedup window.
5. Consumers resume from `offsets/<name>`. Anything between their offset and the high-water mark is redelivered (at-least-once).

proptest target: for any sequence of appends and any truncation or corruption point in the active segment, recovery yields exactly the longest valid prefix, and every acked record is in it.

### Retention and compaction
- **Retention:** delete whole sealed segments when `(age > retention_ms OR total_size > retention_bytes)` **and** every registered consumer's committed offset is beyond the segment's last offset. Don't delete data a consumer hasn't read. Expose "lag in bytes" as a metric and alert on it.
- **Compaction (Kafka-style key compaction): not needed.** Events are immutable facts, not keyed state. Long-term history lives in ClickHouse. Skipped. Add it only if the log becomes a state store.

---

## 6. Cargo workspace layout

```
sluice/
  Cargo.toml              # [workspace] + shared deps/profile
  rust-toolchain.toml
  deny.toml
  Dockerfile
  docs/RESEARCH.md
  proto/event.proto
  crates/
    sluice-wal/           # lib: segments, records, index, recovery, reader. No tokio dependency.
    sluice-core/          # lib: Event model, validation, normalization, PII hashing, dedup
    sluice-sinks/         # lib: consumer loop, batching, retry/ratelimit/breaker, DLQ, ClickHouse/Meta/TikTok adapters
    sluice/               # bin: axum server, config (clap), wiring, metrics, shutdown, `sluice dlq replay` subcommand
  bench/                  # load scripts (k6/vegeta), crash-test harness
```

Four crates, not the five suggested. `common` is folded into `sluice-core`, and `api` + `pipeline` live in the binary until they grow. Reason: in Rust each crate is a compilation unit, so splitting **does** help compile times and enforces boundaries. But every crate adds `Cargo.toml` and visibility ceremony. `sluice-wal` is the boundary worth enforcing (pure, synchronous, heavily tested, reusable). Split further when a crate gets painful, not before.

---

## 7. Milestone plan

Each milestone ends with: `cargo nextest run` green, clippy clean, a criterion benchmark and/or a load-test result recorded in `docs/BENCHMARKS.md` (Linux numbers).

| M | Scope | Runnable result | Benchmark / acceptance |
|---|---|---|---|
| **M1** | Workspace + toolchain pin; `Event` model; `POST /v1/events` (batch JSON); validation + normalization + PII hashing; dedup; bounded channel to an **in-memory** sink; `/healthz`; basic tracing logs | `cargo run` + `oha` against it | criterion: validate+hash per event. oha: **≥150k events/s** (batches of 50) with an in-memory sink, as a headroom check before adding disk |
| **M2** | `sluice-wal`: record codec, segments, sparse index, group-commit writer thread, fsync policies, crash recovery, reader API, retention; wire ingest to "ack after fsync" | Server that survives `kill -9` | proptest recovery suite; kill -9 harness with **zero acked loss**. Load test on Linux: **100k events/s, p99 < 10 ms, `always` policy** |
| **M3** | Consumer framework (offset file, read-to-HWM, batching by size/time); ClickHouse sink (RowBinary, ReplacingMergeTree DDL); replay from offset via CLI | Events visible in ClickHouse; `sluice replay --from <offset>` | testcontainers ClickHouse; ClickHouse **sustains ingest rate with lag that stays flat** |
| **M4** | Meta CAPI + TikTok adapters (payload mapping, per-pixel batching), backon retries with jitter, governor limits, circuit breaker, DLQ WAL + `sluice dlq replay` | Wiremock-backed end-to-end; optional real test-event codes | Wiremock scenarios: 429 storm → limiter and backoff hold; 5xx outage → breaker opens and the log buffers, no ingest impact; 400 → DLQ |
| **M5** | Prometheus metrics (ingest rate, fsync latency histogram, queue depth, consumer lag, destination outcomes); OTLP traces; graceful shutdown; Dockerfile (cargo-chef, distroless); allocator and JSON parser experiments; optional tonic gRPC ingest | `docker run` image + Grafana-able metrics | SIGTERM under load → zero acked loss; tuned k6 constant-rate run; mimalloc/sonic-rs **kept only if measurably faster** |

---

## 8. Risks and open questions

### Risks
1. **fsync latency on your deploy disk decides the p99.** On GCP PD-balanced or EBS gp3, a single fdatasync can take 1–3 ms with a tail beyond 10 ms. Mitigation: group commit (already designed), plus local NVMe SSD (GCP Local SSD / AWS i-family), or accept `interval` mode. **Measure in M2 on the real target disk.**
2. **Single node = single point of failure.** No replication means a lost disk is lost data. Acceptable for a learning project. Productizing needs either replication (a big project) or treating Sluice as a stateless edge in front of a managed log. Decide later.
3. **macOS vs Linux performance gap** (F_FULLFSYNC, kqueue vs epoll). All performance claims must come from Linux runs.
4. **Destination API drift.** Meta Graph API is at v26.0 (2026-07) and the CAPI docs still show v25.0 examples. TikTok's batch limit is reported inconsistently (50 vs 1,000 per call) by third parties. **Verify against official docs in M4** and make the API version a config value.
5. **OTel crate churn.** Its APIs break every 0.x release, so pin the three crates together.
6. **Multi-tenant fairness.** One noisy brand can starve the shared queue and rate limits. Out of scope until productization, but the event model carries `tenant_id` from day one so per-tenant limits can be added later.

### Decisions (approved 2026-12-06: take every recommendation)
| # | Question | Decision |
|---|---|---|
| 1 | Dedup window | **10 min, exact** (two rotating `HashSet<u64>` generations, ~1.4 GB at 100k/s). Meta's and TikTok's 48 h dedup by event_id covers longer windows. |
| 2 | gRPC | **Deferred to M5 or later.** HTTP/JSON only until then. |
| 3 | Payload shape | **Our own minimal schema**, mapped to Meta and TikTok by adapters. |
| 4 | Ack default | **`always`**: 202 only after group-commit fsync. |
| 5 | Benchmark hardware | **Linux VM with local NVMe** is the reference for the 100k/s, p99 < 10 ms target. Also record one run on network block storage (PD/EBS) with `always` and `interval`, so the trade-off is measured, not guessed. |
| 6 | Tenancy | **Pass-through `tenant_id` + one static API key** until M5. |
| 7 | Consent / GDPR | **`consent` field in the schema from M1.** Enforced per destination in M4. |

### Open questions (original wording, kept for reference)
1. **Dedup window:** 5 min (~0.7 GB RAM at 100k/s), 1 h (~8 GB), or 24 h (needs a Bloom filter, which risks dropping real events)? Recommendation: **10 min exact**, and lean on Meta/TikTok's 48 h server-side dedup.
2. **gRPC ingest:** needed for a known client, or nice-to-have? Recommendation: **defer to M5 or later**. HTTP/JSON is what browsers and Shopify webhooks speak.
3. **Ingest payload shape:** our own schema mapped to Meta/TikTok, or accept Meta CAPI-shaped JSON as the native format? Recommendation: **our own minimal schema** with adapters, since that's what the product is.
4. **Ack semantics default:** `always` (durable before 202) as the default? Recommendation: **yes**, it's the whole point of the project.
5. **Target deploy hardware** for the 100k/s / p99 < 10 ms goal: a cloud VM with local NVMe, or network block storage? This affects whether the p99 target is realistic with `always`.
6. **Multi-tenancy in v1:** single tenant with tenant_id passed through, or real per-tenant auth and config now? Recommendation: **pass-through `tenant_id` + one static API key** until M5.
7. **Consent / data residency (GDPR):** EU brands may require consent flags per event and EU-only storage. Recommendation: **carry a `consent` field in the schema from M1** (cheap now, a painful migration later), and enforce it per destination in M4.

---

## Sources
- crates.io API (versions, release dates, download counts), queried 2026-12-05
- bincode 3.0.0 tombstone README: https://docs.rs/crate/bincode/3.0.0/source/README.md
- RustSec RUSTSEC-2025-0141 (bincode unmaintained): https://github.com/rust-lang/docs.rs/issues/3122
- Rust releases: https://blog.rust-lang.org/releases · https://phoronix.com/news/Rust-1.100-Released
- Meta Conversions API (1,000 events/request, whole batch rejected if one is invalid): https://developers.facebook.com/docs/marketing-api/conversions-api/using-the-api · Graph API v26.0: https://developers.facebook.com/docs/graph-api/changelog/version26.0
- TikTok Events API v1.3 (third-party summaries; verify): https://docs.tealium.com/server-side-connectors/tiktok-events-connector · https://composable-docs.zeotap.com/destinations/advertising/tiktok-events-api
- rustls default provider (aws-lc-rs) and ring status: https://github.com/rustls/rustls · https://users.rust-lang.org/t/why-did-rustls-choose-aws-lc-rs-to-replace-ring-as-its-default-cryptography-library/134559
- sled status: https://docs.rs/crate/sled/latest

---

## Scope change (2026-12-06)
**TikTok Events API is dropped.** M4 covers the Meta Conversions API only. The destination/consumer design stays generic (`Sink` trait), so another destination can be added later as a new sink without touching the core.
