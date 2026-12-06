# Sluice architecture and code walkthrough

A guide to the codebase for someone new to Rust, with Go and Kafka comparisons. For why each choice was made, see [RESEARCH.md](RESEARCH.md). The per-milestone specs are in [plans/](plans/), and the measurements are in [BENCHMARKS.md](BENCHMARKS.md).

## 1. What Sluice does

Sluice is a small, single-node Kafka with its consumers built in, behind an HTTP API and an optional Kafka topic. Both entry points feed the same WAL.

```
POST /v1/events ──► check ──► dedup ──┐
                                      ├──► write to disk (WAL) ──► 200 OK
Kafka topic ──► check ──► dedup ──────┘
                                                 │
                                                 ├──► ClickHouse consumer ──► ClickHouse
                                                 └──► Meta consumer ──► Meta Conversions API
                                                                          └──► DLQ (events Meta rejects)
```

The design rests on one rule: **a 200 response means the event has been fsynced to disk.** Everything after that (ClickHouse, Meta) reads from the disk log on its own schedule. A slow or broken destination can't slow down or lose ingest. It just falls behind and catches up later, like a lagging Kafka consumer group.

## 2. The life of one request

```
 client
   │  POST /v1/events  (JSON, up to 1000 events)
   ▼
┌─────────────── tokio async runtime (many tasks, a few OS threads) ───────────────┐
│ ingest handler (lib.rs)                                                          │
│   1. check the API key (before parsing the JSON)                                 │
│   2. parse JSON, validate, normalize, SHA-256 the PII (sluice-core/event.rs)     │
│   3. dedup.insert(key) per event → New / Duplicate / Pending (dedup.rs)          │
│   4. try_send(Batch{events, ack}) into a bounded mpsc queue ── full? → 503       │
│   5. wait on the `ack` oneshot ...                                               │
└──────────────────────────────────┼───────────────────────────────────────────────┘
                                   ▼
┌──── dedicated OS thread "wal-writer" (writer.rs) ────┐
│ take 1 batch, then grab any others already waiting   │  ← "group commit"
│ wal.append(all of them)  → one write()               │
│ wal.sync()               → one fdatasync()           │
│ send every waiting `ack`, publish the new end offset │
└──────────────────────────────────┼───────────────────┘
          ack ◄────────────────────┤             hwm ("high-water mark") via a watch channel
   handler: commit dedup keys,     │                   │
   return 200                      ▼                   ▼
                      ┌──── consumers (consumer.rs), one async task each ────┐
                      │ wait until hwm > my offset, linger up to 1 s         │
                      │ read records from the WAL, decode                    │
                      │ sink.write(batch)  (retried until it succeeds)       │
                      │ store my offset to disk (atomic file)                │
                      └──────────────────────────────────────────────────────┘
```

The Kafka source (`kafka.rs`, section 6) runs steps 2 to 5 for each message it receives, but it reads from a topic instead of a request, and it stores its offset only after the ack.

Group commit is the main throughput trick. fsync costs about 1 ms whether you write 1 event or 50,000. So while one fsync is running, new requests pile up in the queue, and the next round writes and fsyncs all of them together. One fsync gets shared by hundreds of requests.

## 3. Workspace layout: why three crates

A **crate** is Rust's unit of compilation. It's about the same as a Go module or package. A **workspace** is a group of crates built together.

```
Cargo.toml            workspace: shared dependency versions, release profile
rust-toolchain.toml   pins the compiler version (like a `go` directive you can't ignore)
crates/
  sluice-wal/         the disk log. Depends ONLY on crc32c. No async, no HTTP.
  sluice-core/        event model, validation, hashing, dedup. No I/O at all.
  sluice/             the server: HTTP, writer thread, consumers, sinks, CLI.
```

The split enforces dependencies at compile time. `sluice-wal` cannot accidentally use tokio or know what an "event" is, because it doesn't declare those dependencies. The same rule applies to `sluice-core`. That keeps the two hardest parts (the disk format, the business rules) small and testable on their own.

In the root `Cargo.toml`, `[workspace.dependencies]` pins each version once. Each crate then says `tokio.workspace = true`, so no two crates can drift to different versions.

## 4. `sluice-wal`: the disk log (`crates/sluice-wal/src/lib.rs`)

This is a minimal Kafka partition: an append-only file where each record gets a sequential **offset**.

### On-disk format

```
data/wal/
  00000000000000000000.log     ← segment starting at offset 0
  00000000000000000000.index
  00000000000001234567.log     ← next segment, starts at offset 1234567
  00000000000001234567.index
```

Each record in a `.log` file:

```
| len u32 | crc u32 | offset u64 | ts_ms i64 | flags u8 | payload (protobuf Event) |
```

- **crc32c** covers everything after the crc field. On startup, a record cut off mid-write by a crash fails the CRC, and the log is truncated there.
- **offset** is stored inside every record, so the reader can confirm the sequence has no gaps.
- **`.index`** is sparse: one `(relative offset, byte position)` pair about every 4 KiB. To read offset N, binary-search the index, seek near N, then scan forward. This is the same idea as Kafka's `.index` files.

### `Wal` (the writer side)

- `Wal::open` handles recovery. Older (sealed) segments are trusted. The last one is scanned from byte 0 and cut at the first bad record. Its index is rebuilt from that scan, which is why the index never needs its own fsync.
- `append(payloads, ts_ms)` encodes every record into one `Vec<u8>` and makes **one** `write_all` call. If the segment is now ≥ 1 GiB, it rolls over.
- `roll()` fsyncs the old log and index, creates the new files, then fsyncs the **directory**. Without the directory fsync, a power cut can make a new file's name disappear even though its data was written.
- `sync()` calls `File::sync_data()`, which is `fdatasync`.

### `Reader` and helpers

- `Reader::read(from, until, max)` returns records with offsets in `[from, until)`. `until` is the hwm the writer has published, so the reader never sees half-written data.
- If `from` is below the oldest segment (retention deleted it), it returns `ErrorKind::NotFound`. Consumers use that as the signal to reset to the earliest offset.
- `retain(dir, consumed, max_age)` deletes old segments, but only when every consumer has read past them and they're older than the retention period.

### Rust ideas in this file

| Rust | What it means | Go equivalent |
|---|---|---|
| `io::Result<T>` | `Result<T, io::Error>`: a value that's either `Ok(T)` or `Err(e)` | `(T, error)`, but you *can't* ignore the error and use T |
| `?` | "if Err, return it from this function now" | `if err != nil { return err }` |
| `&mut self` | this method has exclusive access to the `Wal` | a pointer receiver, plus a compiler guarantee that nobody else is using it |
| `impl IntoIterator<Item = &'a [u8]>` | "anything I can loop over that yields byte slices" | accepting an iterator interface |
| `'a` (lifetime) | "these borrowed slices must stay alive for the call" | no equivalent: the compiler proves no use-after-free |
| `Range<u64>` | `start..end` | returning two ints |
| `u32::try_from(x)` | checked conversion that errors on overflow | `uint32(x)` silently wraps around; Rust makes you choose |

Notice there's **no Mutex inside `Wal`**. Its methods take `&mut self`, and Rust allows only one `&mut` borrow at a time. So "only one writer" is a compile-time fact, not a convention.

## 5. `sluice-core`: rules with no I/O

### `event.rs`

- `IngestBatch` and `RawEvent` describe what clients send. `#[derive(Deserialize)]` generates the JSON parser at compile time, like Go struct tags but checked by the compiler.
- `Event` and `HashedUser` describe what gets stored. `#[derive(prost::Message)]` makes them protobuf messages without a `.proto` file or `protoc`. Protobuf (rather than JSON) in the WAL keeps records small and fields can be added later.
- `Option<String>` is how Rust says "may be missing". There's no nil. To use the value you have to handle `None`.
- `normalize(tenant, raw, now)` does the following:
  - Validates the event ID, name and time (not more than 7 days old, not more than 5 minutes in the future).
  - For `purchase`, requires `custom.value >= 0` and a 3-letter `custom.currency`.
  - Hashes the email, phone and external ID with SHA-256. Values that already look like a SHA-256 hex digest pass through unchanged.
  - Returns `Result<Event, ValidationError>`.
- `ValidationError` is an `enum`, and `thiserror`'s `#[error("...")]` generates its error messages. Rust enums are **tagged unions**: each variant can carry its own data. That's much stronger than Go's `iota` constants.

### `dedup.rs`

Dedup means "have we seen `(tenant, event_id)` in the last ~10 minutes?"

- `key(tenant, event_id)` is a 64-bit xxh3 hash with a `0xFF` separator byte in the middle. `0xFF` can never appear in UTF-8 text, so `("ab","c")` and `("a","bc")` can't collide.
- **64 shards**, each a `Mutex<Shard>`. That's lock striping, which cuts contention compared to one global lock.
- Each shard keeps two generations: `current` and `previous`. When a window has passed, `previous = current` and `current` starts empty. Memory stays bounded and lookups are O(1).
- Each key maps to a `bool committed`. `insert` returns one of three outcomes:
  - **New**: never seen before. The key is recorded as not committed yet.
  - **Duplicate**: seen before, and its batch is safely on disk. Drop it.
  - **Pending**: seen before, but its batch isn't on disk yet. We can't promise it's safe, so the handler returns 503 and the client retries.

On the Rust side:
- `Mutex<Shard>` means the mutex **owns** the data. The only way to reach `Shard` is to call `.lock()`, so you can't forget to lock. Go's `sync.Mutex` sits next to the data and relies on discipline.
- `MutexGuard` unlocks automatically when it goes out of scope. This is called RAII, and it's like a `defer mu.Unlock()` you can't forget.
- `.unwrap_or_else(PoisonError::into_inner)`: if a thread panicked while holding the lock, Rust marks it "poisoned". Here we take the data anyway, because a hash set can't be left half-updated in a way that matters.

## 6. `sluice`: the server

### `lib.rs`: the HTTP handler

- `AppState { api_key_hash, dedup, tx }` is shared by all requests as an `Arc<AppState>`. `Arc` is an atomically reference-counted pointer: cloning it is cheap, and the data is freed when the last clone goes away. It's Rust's way of saying "shared by many tasks".
- `router()` uses axum, Rust's equivalent of chi or gin, built on tokio.
- `ingest_batch` is the core of the service:
  1. `authorized()` hashes the bearer token and compares it to the stored hash. This runs **before** JSON parsing, so unauthenticated clients can't make the server parse 2 MB bodies.
  2. `serde_json::from_slice`, tenant check, batch size check (1–1000 events).
  3. For each event: normalize, reject it if it's too big for the WAL, then `dedup.insert`.
  4. If any event came back Pending, call `forget()` to undo this request's inserts and return 503 with `Retry-After: 1`.
  5. `tx.try_send(Batch{events, ack})`. If the queue is full, return 503 right away. This is the backpressure path: a full queue means the disk can't keep up, so the server sheds load instead of buffering without limit.
  6. Wait for the `ack`, then commit the dedup keys, then return 200.

**A subtle Rust point (async cancellation).** In axum, if the client disconnects, the handler's future is **dropped** at its current `.await`, and nothing after that line runs. Go has no equivalent: a goroutine keeps running unless it checks `ctx`. So if the commit step lived in the handler, a disconnect would leave keys stuck as "Pending" for 10 minutes. That's why the commit runs in a `tokio::spawn`ed task. A spawned task keeps running even if the handler is dropped. Rule of thumb: **anything that must happen after an `.await` either goes in a spawned task or must be safe to skip.**

Channel types (all from tokio):

| Channel | Shape | Used for | Go analogy |
|---|---|---|---|
| `mpsc` (bounded) | many senders → one receiver | handlers → writer | `make(chan Batch, 1024)` |
| `oneshot` | one value, once | writer → "your batch is durable" | a `chan struct{}` you close once |
| `watch` | holds only the latest value; receivers wake when it changes | writer → consumers: "the WAL now ends at offset N" | an atomic plus a broadcast condition variable |

### `kafka.rs`: the Kafka source (a second entry point)

Enabled by `--kafka-brokers`. It is an ingest source like HTTP: it holds a clone of the shared `AppState` (so a sender to the WAL queue), and it calls the same `ingest()` function. The difference is what it does with the answer.

- `handle(state, payload)` makes one decision per message, and returns an `Action`:

  | Outcome of the message | `Action` | What happens |
  |---|---|---|
  | Value is not valid JSON, or `ingest()` says `BadRequest` | `Store` | Warn log (with topic, partition and offset from the span), count `skipped`, store the offset. |
  | `ingest()` succeeds (some events may be rejected) | `Store` | Log one warn with the rejected count and first error, count `ingested`, store the offset. |
  | `Pending` or `QueueFull` | `Retry` | Count `retried`, sleep with backoff (100 ms, doubling, capped at 2 s), try the same message again. Offset not stored. |
  | `NotAcked` (the WAL writer is gone) | `Stop` | The loop ends with an error and stores nothing for that message. |

- **Offset after ack.** `enable.auto.offset.store` is `false`. The loop calls `store_offset_from_message` only after `handle` returns `Store`, which happens only after the WAL has synced the batch. A crash before that point redelivers the message, and dedup absorbs the repeat. `auto.offset.reset` is `earliest`, so a new group starts from the oldest retained message.
- **One message at a time.** The loop receives a message, handles it to the end, and only then receives the next one. It is simple and safe across rebalances, but the ceiling is about one message per WAL sync. The design estimate is a few hundred messages a second (not measured). Many small messages will hit that ceiling first, and the fix is a task per partition or pipelining. This is marked with a `ponytail:` comment in the code.
- **Rejected messages have no dead-letter file.** The message stays in Kafka until retention removes it, and the log line gives its partition and offset so it can be found. A dead-letter topic is the upgrade path if retention is not enough. This is also marked with a `ponytail:` comment.
- **Broker errors don't stop the source.** rdkafka retries connections on its own. A `recv()` error is logged, the loop pauses 1 s, then continues, so a broker that is down at startup does not stop HTTP.
- **Lag.** rdkafka sends statistics every 2 s. The callback adds up the consumer lag over the topic's partitions and sets the `sluice_kafka_lag` gauge.
- **Rust point:** `tokio::select!` waits on several futures and runs the branch of whichever finishes first. The loop uses it so that a stop signal interrupts a `recv()`, a backoff sleep or an error pause, without waiting for the sleep to end.

### `writer.rs`: the group-commit thread

- `spawn_wal_writer` starts a **real OS thread** (`std::thread`), not an async task. File writes and fsync **block**, and blocking inside the async runtime stalls every task scheduled on that worker thread. The rule in Rust async: never block the runtime; use a dedicated thread or `spawn_blocking`.
- `move || run(wal, rx, ...)`: `move` hands **ownership** of the `Wal` to the thread. After this line, `main` can't touch the `Wal` at all, and the compiler enforces that. This is why there's no lock around the WAL: exactly one thread owns it.
- The loop: `blocking_recv()` waits for the first batch, then `try_recv()` grabs whatever else is already queued (up to 8 MiB). Then it appends, fsyncs, sends every ack, and publishes the new hwm.
- `fatal() -> !`: the `!` return type ("never") means the function can't return. On **any** write or fsync error, the process aborts on purpose. This is the "fsyncgate" lesson from Postgres: after a failed fsync, Linux may drop the dirty pages and report success on the next try. So the only safe move is to crash and recover from what's actually on disk. Acked data is safe; unacked clients will retry.
- `rebuild_dedup` runs at startup. It re-reads the last ~10 minutes of the WAL and marks those keys committed, so a client retry right after a restart is still caught as a duplicate.
- `let Some(x) = ... else { return ... };` is **let-else**: "destructure this or bail out". It's a common Rust pattern.

### `consumer.rs`: Kafka-style consumers

- `Delivery { offset, event }` is one decoded record.
- `trait Sink { fn write(&mut self, batch) -> impl Future<...> }`. A **trait** is like a Go interface, but it's implemented explicitly (`impl Sink for ClickHouseSink`). `run_consumer<S: Sink>` is **generic**: the compiler generates a specialized copy for each sink type, so calls cost nothing at runtime (no virtual dispatch).
- Offsets live in `data/offsets/<name>.offset` (8-byte offset + CRC). `store_offset` writes a temp file, fsyncs it, renames it over the old file, and fsyncs the directory. That's the standard atomic-replace recipe, so a crash leaves either the old offset or the new one, never a corrupt mix.
- The `run_consumer` loop:
  1. Wait on `hwm.changed()` until there's new data, or until the writer is gone (shutdown).
  2. **Linger**: wait up to 1 s for a fuller batch (like Kafka's `linger.ms`), because ClickHouse prefers a few large inserts.
  3. Read the records in `spawn_blocking` (file I/O again), then decode them.
  4. Call `sink.write(&batch)` in a loop until it succeeds, sleeping 1 s between tries. The **same** in-memory batch is retried.
  5. Store the offset and **only then** advance. That gives **at-least-once** delivery: a crash between steps 4 and 5 resends the batch. ClickHouse absorbs the repeat with `ReplacingMergeTree`, and Meta absorbs it by deduplicating on `event_id`.
  6. Any other error is logged and counted, and the loop retries from the last committed offset. A consumer never silently dies.
  7. `NotFound` (the offset was deleted by retention) resets to the earliest offset, like Kafka's `auto.offset.reset=earliest`.
- About the `std::mem::replace(&mut reader, ...)` trick: `spawn_blocking` needs to **own** the reader, because the closure may outlive the current scope. So the code moves the reader out, puts a placeholder in its place, and gets the real reader back afterwards. Ownership forces you to say this explicitly; Go would just share a pointer.

### `clickhouse.rs`

- At startup it runs `CREATE TABLE IF NOT EXISTS` with `ReplacingMergeTree(wal_offset)` and `ORDER BY (tenant_id, event_name, toDate(event_time), event_id)`. A duplicate row (same sort key) collapses during background merges, so redelivery is harmless.
- `EventRow` is a flat struct with `#[derive(Row, Serialize)]`. The clickhouse crate streams rows in its binary format, compressed with LZ4.
- Consent: if `consent_analytics` is false, the user identifiers are blanked, but the event itself is still stored for counting.
- `identifier = |field: fn(&HashedUser) -> Option<&String>| ...` is a **closure** (an anonymous function) that takes a **function pointer**. It avoids repeating the same match 8 times.

### `meta.rs`: the hardest sink

Configuration (a TOML file):
- `[meta]` has `api_version`, `base_url`, `max_rps`, and `[[meta.pixels]]` entries mapping a tenant to a pixel and the **name of an env var** holding the token. Tokens never sit in the file.
- `#[serde(deny_unknown_fields)]` turns a typo in the config into a startup error instead of a silently ignored setting.
- `PixelConfig` deliberately does **not** derive `Debug`. Without it, `{:?}` won't compile on that struct, so the token can't end up in a log line.

`write(batch)`:
1. Skips events without `consent_marketing`, and events for tenants with no pixel configured (with a warning, once per tenant).
2. Groups the rest by tenant, in chunks of ≤ 1000 (Meta's per-request limit).
3. Skips chunks already marked `resolved`. When the consumer retries a batch because one tenant failed, tenants that already succeeded aren't re-sent.

`post()` handles one HTTP request and adds the reliability layers in order:
- **Circuit breaker** (`Breaker`, hand-written as a 3-state enum: Closed → Open → HalfOpen). 5 failures open it for 30 s. While it's open, the code doesn't call Meta at all.
- **Rate limiting** with `governor` (a token bucket, default 50 requests/s).
- **Retries** with `backon`: exponential backoff with jitter, 5 attempts, and **only** for errors classified as `Retryable`.
- **`classify(status, body)`** sorts the response into:
  - `Ok`
  - `Retryable`: 429, 5xx, or a Graph error that's transient or has a retryable code.
  - `Config`: bad token, missing permission, deprecated API version, or nonexistent pixel. Every event would fail, so the code doesn't retry or bisect. It fails the batch, and the breaker opens.
  - `Permanent`: Meta rejected the content.

`send()` handles a `Permanent` rejection by **bisecting**: split the chunk in half and resend each half, over and over, until the single bad event is found. That event goes to the **DLQ** and the rest get delivered. The DLQ is another `Wal` at `data/dlq/meta`, and `dlq-replay` re-sends it later.

**Runtime pixels** (`admin.rs`): the sink's pixels live in a `Pixels = Arc<RwLock<HashMap<..>>>` shared with the HTTP router. `PUT/GET/DELETE /admin/meta/pixels` change it behind the API key, and `write()` takes a snapshot at the start of each batch, so the lock is never held across an `.await` and a change applies from the next batch. It is in memory only, so tokens never reach disk. `RwLock` (many readers, one writer) fits because reads happen every batch and writes almost never.

`Arc<Mutex<Wal>>` for the DLQ: the DLQ `Wal` is written from `spawn_blocking`, so it has to be shared and locked (unlike the main WAL, which one thread owns). If a DLQ write fails, the process aborts, by the same fsyncgate rule.

Pattern matching:
```rust
(State::Closed { failures }, false) if failures + 1 >= FAILURES_TO_OPEN => State::Open { since: now },
```
`match` on a tuple of (state, outcome) with a guard (`if ...`). The compiler checks that **every** combination is handled. Add a fourth state, and every `match` that misses it fails to compile.

### `main.rs`: wiring, CLI, shutdown

- `clap` derive: the `Cli`, `Serve`, `ResetOffset` and `DlqReplay` structs **are** the CLI. `#[arg(long, env = "SLUICE_LISTEN", default_value = ...)]` gives each flag an env-var fallback and a default.
- `Serve(Box<Serve>)`: `Serve` is big, and the `Box` keeps the `Command` enum small. Clippy suggested it.
- `#[tokio::main]` builds the async runtime and runs `main` inside it.
- **Four subcommands:**
  - `serve`: the server.
  - `reset-offset --consumer X --to earliest|latest|N`: replay or skip ahead. The equivalent of `kafka-consumer-groups --reset-offsets`.
  - `dlq-replay`: drains the DLQ through `run_consumer` with the hwm sender dropped, so it stops at the end instead of waiting for new records.
  - `inspect`: read-only view of the data directory (`inspect.rs`). With no flags it summarizes the WAL and DLQ (offset ranges, segments) and each consumer's offset and lag. `--log wal|dlq` dumps decoded records as JSON lines. It uses `Reader` only, never `Wal::open`, because opening a `Wal` runs recovery and could truncate a live log.
- `serve()` startup order:
  1. Metrics exporter on `:9090`.
  2. Open the WAL (runs recovery).
  3. Rebuild dedup.
  4. Create the `mpsc` channel and the `watch` channel.
  5. Spawn the writer thread.
  6. Spawn the ClickHouse and Meta consumers, if configured.
  7. Spawn the retention task.
  8. Spawn the Kafka source, if `--kafka-brokers` is set. It gets a clone of `state`.
  9. Bind HTTP.
- **Graceful shutdown** (SIGTERM from `docker stop` or Kubernetes, or Ctrl-C):
  1. Start **one deadline** of 25 s, under Kubernetes' default 30 s grace period.
  2. Stop accepting connections and let in-flight requests finish.
  3. Stop the Kafka source. The loop finishes or abandons its in-flight message, and it never stores an offset for a message that was not acked. Its `state` clone is dropped before the next step. If it is still running at the deadline, it is aborted, and that message is redelivered on the next start.
  4. `drop(state)` drops the last `mpsc` sender. The writer's `blocking_recv` returns `None`, the writer does a final fsync and exits, and joining the thread confirms it.
  5. The writer exiting drops the `watch` sender, so each consumer drains to the final hwm and returns.
  6. A consumer still running at the deadline is aborted. Its uncommitted batch is redelivered on the next start.

  The Kafka source has to stop before `drop(state)`, because it holds a sender too. If it did not, the writer would never see the channel close.

  Shutdown is driven by **dropping things**. A channel closes when every sender is gone. It's like closing a Go channel, but the compiler tracks who holds the senders.
- `init_tracing` sets up JSON logs, and adds an OTLP trace exporter only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (1% sampling by default).

## 7. How the failure cases are handled

| Failure | What happens |
|---|---|
| Process crash or `kill -9` | Acked events were already fsynced. On restart the WAL truncates any partial tail, dedup rebuilds, and consumers resume from their stored offsets. Tested in `tests/crash.rs`. |
| Disk write or fsync error | Abort (fsyncgate), then recover on restart. |
| Queue full (disk slower than traffic) | 503 + `Retry-After`. Memory stays bounded. |
| Kafka broker down or unreachable | rdkafka retries, `recv()` errors are logged, HTTP still serves. Lag goes stale and `sluice_kafka_messages_total` stops moving. |
| Bad Kafka message (not JSON, bad tenant, bad batch size) | Logged with partition and offset, counted as `skipped`, offset stored. The message stays in the topic until retention. |
| Kafka message while the queue is full | Retried with backoff, same message, offset not stored. Kafka consumption pauses. |
| ClickHouse down | Its consumer retries every 1 s and lag grows. Ingest is unaffected. |
| Meta down / 5xx | Retried with backoff, the breaker opens, lag grows, and delivery catches up later. |
| One bad event | Bisected out to the DLQ. The other events are delivered. |
| Bad Meta token | Classified as `Config`: the batch keeps failing and the breaker opens. ⚠️ This blocks every tenant on the Meta consumer. Open design decision: send a misconfigured tenant's events to the DLQ, or run one consumer per tenant. |
| Duplicate event | Dropped at ingest within the window. Redelivery is absorbed by ClickHouse merges and Meta's `event_id` dedup. |

## 8. Why one node

Replication (consensus, leader election, fencing, catching up replicas) is a much bigger project than the ingestion engine itself, and one node already meets the 100k events/s target. A single writer thread also keeps "acked means fsynced" easy to reason about and test.

What it costs:

| Failure | One-node outcome |
|---|---|
| Process crash or restart | ✅ No loss. The WAL recovers. |
| Machine reboot or power cut | ✅ No loss, because of fsync. |
| Disk dies, or the VM is deleted with its disk | ❌ Events that were acked but not yet delivered are lost. Everything already delivered is safe downstream. |
| Node down for a while | ❌ Ingest is unavailable until it comes back. |

Ways forward, cheapest first:
1. **Replicated block storage** (EBS, GCP persistent disk): reattach the disk to a new node and the WAL recovers. No code changes.
2. **Shard by tenant**: N independent nodes behind a load balancer with consistent hashing on `tenant_id`. Retries land on the same node, so dedup still works.
3. **Stateless edge**: replace the WAL with a managed log (Kafka/MSK, Redpanda, Pub/Sub, Kinesis). Acks then wait on the broker.
4. **Built-in replication** (for example Raft via `openraft`): the most work, only worth it if replication becomes the product.

## 9. Tests (`cargo test --workspace`)

- `sluice-wal/tests/wal.rs`: round trips, rolling over, recovery from torn writes, and **proptest** (property-based tests that generate random inputs, like Go's `testing/quick` but more capable).
- Unit tests sit inside each file under `#[cfg(test)] mod tests`, so they're compiled only for tests and can reach private functions.
- `sluice/tests/*.rs` are integration tests that use only the public API:
  - `http.rs`: auth, validation, dedup, Pending, client disconnect.
  - `crash.rs`: SIGKILL the real binary under load and check every acked event survived.
  - `shutdown.rs`: SIGTERM under load, expect exit 0 and nothing lost.
  - `meta.rs`: a `wiremock` fake Meta covering retries, the breaker, bisecting and the DLQ.
  - `clickhouse.rs`: a real ClickHouse via `testcontainers`. Marked `#[ignore]` because it needs Docker.
  - `metrics.rs`: checks that the metrics show up in the Prometheus output.
  - `kafka_handle.rs`: the per-message decision (`handle`) without a broker: skip, store, retry, stop.
  - `kafka.rs`: real Apache Kafka via `testcontainers`, also marked `#[ignore]` because it needs Docker. It covers consuming and committing, redelivery after an unacked message, and a stop during backoff that commits nothing.
- Benchmarks: `sluice-core/benches/normalize.rs` (criterion), and k6 load tests in `bench/`. Results are in [BENCHMARKS.md](BENCHMARKS.md).

## 10. Suggested reading order

1. `crates/sluice-core/src/event.rs`: plain data and validation, a gentle start.
2. `crates/sluice-core/src/dedup.rs`: `Mutex`, `HashMap`, enums.
3. `crates/sluice-wal/src/lib.rs`: byte layout, `Result` and `?` everywhere, `&mut self`.
4. `crates/sluice/src/lib.rs`: async, axum, channels, and the cancellation point.
5. `crates/sluice/src/writer.rs`: threads, ownership `move`, `!`.
6. `crates/sluice/src/consumer.rs`: traits, generics, `spawn_blocking`.
7. `crates/sluice/src/meta.rs`: everything together.
8. `crates/sluice/src/main.rs`: how it's all wired up and shut down.
