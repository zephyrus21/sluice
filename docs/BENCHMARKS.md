# Benchmarks

| Date | Machine | Scenario | Events/s | p50 (ms) | p99 (ms) | Notes |
|---|---|---|---|---|---|---|
| 2026-12-06 | M1 Pro, 8 cores, macOS | M1 in-memory sink, k6 3,000 req/s × 50 events | 149,992 | 0.17 | 0.71 | 0 failures, 30 s |
| 2026-12-06 | M1 Pro, 8 cores, macOS | M1 in-memory sink, k6 4,000 req/s × 50 events | 199,876 | 0.18 | 0.80 | 0 failures; 71 dropped iterations (k6 shares the 8 cores, so the generator is near its limit) |

Micro-benchmark: `normalize` (purchase with email + phone, 2 SHA-256s) ≈ 634 ns/event (criterion, release).

No disk is involved in M1, so macOS numbers are fine here. From M2 on, only Linux numbers count (see RESEARCH.md §1.4 on F_FULLFSYNC).

## M2 — WAL, ack after fsync (Linux: OrbStack VM, 8 vCPU / 8 GB on the M1 Pro)

| Date | Setup | Fsync | Target events/s | Achieved | p50 (ms) | p99 (ms) | Notes |
|---|---|---|---|---|---|---|---|
| 2026-12-06 | server + k6 both in the VM (compose network) | always | 100k | 99,751 | 3.73 | **10.65** | 0 failures; 143 dropped iterations |
| 2026-12-06 | same | always | 150k | 135,219 | 5.23 | 2,000 | saturated |
| 2026-12-06 | same | never | 100k | 99,017 | 4.17 | 47.68 | no better than `always`, so fsync is not the bottleneck |
| 2026-12-06 | k6 native on macOS → port-forward into the VM | always | 100k | 99,045 | 3.22 | 56.62 | port forwarding adds noise |

Raw `fdatasync` on the VM's volume (fio, 64 KiB writes): p50 0.70 ms, p95 1.40 ms, max 4.3 ms.

**Reading:** throughput meets 100k/s with durable acks. The p99 is limited by CPU contention: k6 is a heavy JS generator sharing the same 8 vCPUs (and the VM shares the Mac with everything else), as the `never` run shows. **This setup cannot validate the p99 < 10 ms target.** That needs a Linux host with local NVMe and the load generator on a separate machine.

## M3 — ClickHouse consumer (same OrbStack VM; server + ClickHouse 26.11 + k6 all on 8 vCPU)

| Date | Target | Accepted | Rows in ClickHouse | Batches | Avg batch | Max lag | Final lag | Ingest p99 |
|---|---|---|---|---|---|---|---|---|
| 2026-12-06 | 100k events/s × 30 s | 2,978,800 | 2,978,800 (uniqExact event_id identical) | 60 | 49,646 rows | 20,150 events (~0.2 s) | 0 | 55.8 ms |

ClickHouse keeps up, with lag bounded below one batch. The ingest p99 regression versus M2 is CPU contention (three heavy processes on one VM), not a measured server change. Re-measure on separate machines.

## M5 — experiments and final run (same OrbStack VM)

### JSON parser: serde_json vs sonic-rs (50-event batch, 20.9 KB body, release, macOS M1 Pro)
| Parser | Per batch | Per event |
|---|---|---|
| serde_json 1.0.154 | 45.1 µs | 902 ns |
| sonic-rs 0.5.12 | 36.2 µs | 723 ns |

**Decision: keep serde_json.** sonic-rs saves ~180 ns/event, about 18 ms of CPU per second at 100k events/s (<2% of one core). That's below load-test noise, and not worth an extra `unsafe`-heavy dependency.

### Allocator: system (glibc) vs mimalloc 0.1.52 (100k events/s, ingest only, runs alternated A/B/A/B)
| Image | Events/s | p50 | p99 | RSS after run |
|---|---|---|---|---|
| system | 98,948 | 3.86 ms | 41.69 ms | 88 MiB |
| mimalloc | 98,674 | 3.87 ms | 23.37 ms | 133 MiB |
| system | 98,919 | 3.62 ms | 12.14 ms | 80 MiB |
| mimalloc | 98,415 | 3.55 ms | 13.30 ms | 138 MiB |

**Decision: keep the system allocator.** Throughput and p50 are identical. p99 varies more between runs of the same image than between images. mimalloc costs ~50 MiB more RSS.

### Final full stack (production image: distroless, non-root, 90 MB; ClickHouse consumer; metrics on :9090)
| Metric | Value |
|---|---|
| Events accepted (k6 / `sluice_ingest_events_total`) | 2,959,800 / 2,959,800 |
| WAL next offset / ClickHouse committed offset / rows in ClickHouse | 2,959,800 / 2,959,800 / 2,959,800 |
| Ingest throughput | 98,639 events/s, 0 failures |
| Ingest p50 / p99 (k6) | 3.99 ms / 46.96 ms |
| `sluice_wal_fsync_seconds` p50 / p99 (bucket bounds) | ≤ 2.5 ms / ≤ 10 ms |
| `sluice_wal_append_seconds` p50 / p99 | ≤ 0.1 ms / ≤ 0.5 ms |
| Events per group commit (avg) | 229 |
| Consumer lag after run | 0 |
| `docker stop` | exit 0, "shutdown complete", immediate |

**Where latency goes:** under load, fsync on the VM disk takes 2.5 ms at p50 (0.7 ms idle). A request waits for the in-flight fsync to finish, then for its own. The remaining tail is CPU contention (k6 + ClickHouse + sluice on 8 vCPUs). Next latency lever, if a real Linux/NVMe run needs it: **pipeline group commits** (encode/write group N+1 while group N is fsyncing).

### After the final QA fixes: regression check (100k events/s, ingest only, 8 alternating runs)
| Image | Events/s per run | p99 per run | Median p99 |
|---|---|---|---|
| pre-fix (`sluice:m5`) | 99.2k, 98.1k, 91.8k, 96.1k | 22.5, 61.7, 237.7, 111.4 ms | ~86 ms |
| post-fix | 95.8k, 100.0k, 100.0k, 99.9k | 181.1, 9.2, 11.5, 12.7 ms | ~12 ms |

No regression from the per-request commit task. The best run (99,981 events/s, p99 9.24 ms) meets the latency target even on this shared VM, but run-to-run variance is too large to call the target validated. That still needs a dedicated Linux/NVMe host.

Full stack after the fixes: 2,888,350 accepted = WAL next offset = ClickHouse committed offset = ClickHouse rows; lag 0; `docker stop` exit 0.
