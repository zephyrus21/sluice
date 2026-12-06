use std::fs;
use std::io;
use std::path::Path;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message;
use sluice_core::dedup::{self, Dedup, Seen};
use sluice_core::event::Event;
use sluice_wal::{Reader, Wal, list_segments};
use tokio::sync::{mpsc, watch};

use crate::Batch;

const MAX_GROUP_BYTES: usize = 8 << 20;
const REBUILD_CHUNK: usize = 4096;

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum FsyncPolicy {
    Always,
    Never,
}

/// Dedicated OS thread (std::thread::Builder, named "wal-writer"). Group commit:
/// blocking_recv one Batch, then try_recv more until `max_group_bytes` (default 8 MiB of payload) or the queue is empty;
/// encode every event (prost) → wal.append(all payloads, now_ms) → if Always, wal.sync() → ack every batch → hwm.send(next_offset).
/// On ANY io error from append/sync: tracing::error!, then std::process::abort(). After a failed fsync the page cache
/// state is unknown (fsyncgate). Acked data is safe on disk; unacked clients retry.
/// When the channel closes: final sync, return.
pub fn spawn_wal_writer(
    wal: Wal,
    rx: mpsc::Receiver<Batch>,
    policy: FsyncPolicy,
    hwm: watch::Sender<u64>,
) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("wal-writer".into())
        .spawn(move || run(wal, rx, policy, hwm))
        .expect("spawn wal-writer thread")
}

fn run(mut wal: Wal, mut rx: mpsc::Receiver<Batch>, policy: FsyncPolicy, hwm: watch::Sender<u64>) {
    while let Some(first) = rx.blocking_recv() {
        let mut batches = Vec::new();
        let mut payloads: Vec<Vec<u8>> = Vec::new();
        let mut bytes = 0;
        let mut next = Some(first);
        while let Some(batch) = next.take() {
            for ev in &batch.events {
                let payload = ev.encode_to_vec();
                bytes += payload.len();
                payloads.push(payload);
            }
            batches.push(batch);
            if bytes >= MAX_GROUP_BYTES {
                break;
            }
            next = rx.try_recv().ok();
        }

        let span = tracing::info_span!("wal_group_commit", events = payloads.len(), bytes);
        let _guard = span.enter();
        metrics::histogram!("sluice_wal_group_events").record(payloads.len() as f64);

        let append = Instant::now();
        if let Err(e) = wal.append(payloads.iter().map(Vec::as_slice), now_ms()) {
            fatal("append", e);
        }
        metrics::histogram!("sluice_wal_append_seconds").record(append.elapsed().as_secs_f64());
        if matches!(policy, FsyncPolicy::Always) {
            let fsync = Instant::now();
            if let Err(e) = wal.sync() {
                fatal("sync", e);
            }
            metrics::histogram!("sluice_wal_fsync_seconds").record(fsync.elapsed().as_secs_f64());
        }
        for batch in batches {
            let _ = batch.ack.send(());
        }
        let next = wal.next_offset();
        metrics::gauge!("sluice_wal_next_offset").set(next as f64);
        let _ = hwm.send(next);
    }
    if let Err(e) = wal.sync() {
        fatal("final sync", e);
    }
}

fn fatal(step: &str, err: io::Error) -> ! {
    tracing::error!(error = %err, step, "wal write failed, aborting");
    std::process::abort()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Startup: rebuild dedup from records whose ts_ms ≥ now - window. Only scan segments whose file mtime ≥ now - window
/// (cheap pruning). Decode each payload as Event and insert key(tenant_id, event_id).
pub fn rebuild_dedup(dir: &Path, dedup: &Dedup, window: Duration) -> io::Result<u64> {
    let since = SystemTime::now().checked_sub(window).unwrap_or(UNIX_EPOCH);
    let mut segments = Vec::new();
    for base in list_segments(dir)? {
        let mtime = fs::metadata(dir.join(format!("{base:020}.log")))?.modified()?;
        segments.push((base, mtime));
    }
    let Some(&(start, _)) = segments.iter().find(|(_, mtime)| *mtime >= since) else {
        return Ok(0);
    };

    let cutoff_ms = now_ms() - window.as_millis() as i64;
    let now = Instant::now();
    let mut reader = Reader::open(dir);
    let mut from = start;
    let mut inserted = 0;
    loop {
        let records = reader.read(from, u64::MAX, REBUILD_CHUNK)?;
        let Some(last) = records.last() else { break };
        from = last.offset + 1;
        for r in records {
            if r.ts_ms < cutoff_ms {
                continue;
            }
            let ev = Event::decode(r.payload.as_slice()).map_err(io::Error::other)?;
            let key = dedup::key(&ev.tenant_id, &ev.event_id);
            if dedup.insert(key, now) == Seen::New {
                // Already on disk, so it is committed from the start.
                dedup.commit(key);
                inserted += 1;
            }
        }
    }
    Ok(inserted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use sluice_core::dedup::key;
    use sluice_core::event::Event;
    use sluice_wal::{Config, Reader};
    use std::time::Instant;
    use tokio::sync::oneshot;

    const W: Duration = Duration::from_secs(600);

    fn ev(id: &str) -> Event {
        Event {
            tenant_id: "acme".into(),
            event_id: id.into(),
            event_name: "page_view".into(),
            event_time: 0,
            received_at: 0,
            source_url: None,
            consent_marketing: true,
            consent_analytics: true,
            user: None,
            custom_json: None,
        }
    }

    #[test]
    fn writer_acks_after_append() {
        let dir = tempfile::tempdir().unwrap();
        let wal = Wal::open(Config::new(dir.path())).unwrap();
        let (tx, rx) = mpsc::channel(8);
        let (hwm, _hwm_rx) = watch::channel(0);
        let handle = spawn_wal_writer(wal, rx, FsyncPolicy::Always, hwm);

        let (ack, ack_rx) = oneshot::channel();
        tx.blocking_send(Batch {
            events: vec![ev("a"), ev("b")],
            ack,
        })
        .unwrap();
        ack_rx.blocking_recv().unwrap();

        // Acked means it is already readable from the log, while the writer is still running.
        let recs = Reader::open(dir.path()).read(0, u64::MAX, 10).unwrap();
        assert_eq!(recs.len(), 2);
        let second = Event::decode(recs[1].payload.as_slice()).unwrap();
        assert_eq!(second.event_id, "b");

        drop(tx);
        handle.join().unwrap();
    }

    #[test]
    fn rebuild_dedup_keeps_only_records_inside_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(Config::new(dir.path())).unwrap();
        let now = now_ms();
        let old = ev("old").encode_to_vec();
        let fresh = [ev("new1").encode_to_vec(), ev("new2").encode_to_vec()];
        wal.append([old.as_slice()], now - 2 * W.as_millis() as i64)
            .unwrap();
        wal.append(fresh.iter().map(Vec::as_slice), now).unwrap();
        wal.sync().unwrap();
        drop(wal);

        let dedup = Dedup::new(W);
        assert_eq!(rebuild_dedup(dir.path(), &dedup, W).unwrap(), 2);
        let t = Instant::now();
        assert_eq!(dedup.insert(key("acme", "new1"), t), Seen::Duplicate);
        assert_eq!(dedup.insert(key("acme", "new2"), t), Seen::Duplicate);
        assert_eq!(dedup.insert(key("acme", "old"), t), Seen::New);
    }
}
