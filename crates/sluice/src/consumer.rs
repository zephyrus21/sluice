use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use crc32c::crc32c;
use prost::Message;
use sluice_core::event::Event;
use sluice_wal::{Reader, Record, earliest_offset};
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::Instrument;

/// One decoded WAL record, handed to a sink.
#[derive(Clone, Debug)]
pub struct Delivery {
    pub offset: u64,
    pub event: Event,
}

/// A destination. Used via generics, not dyn.
pub trait Sink: Send + 'static {
    fn write(&mut self, batch: &[Delivery]) -> impl Future<Output = anyhow::Result<()>> + Send;
}

pub struct ConsumerConfig {
    pub name: String,
    pub wal_dir: PathBuf,
    pub offsets_dir: PathBuf,
    pub max_batch: usize,
    pub linger: Duration,
}

const OFFSET_LEN: usize = 12;

fn offset_path(offsets_dir: &Path, name: &str) -> PathBuf {
    offsets_dir.join(format!("{name}.offset"))
}

fn encode_offset(offset: u64) -> [u8; OFFSET_LEN] {
    let value = offset.to_le_bytes();
    let mut buf = [0u8; OFFSET_LEN];
    buf[..8].copy_from_slice(&value);
    buf[8..].copy_from_slice(&crc32c(&value).to_le_bytes());
    buf
}

/// Committed offset = next offset to read. File `<offsets_dir>/<name>.offset`: u64 LE + crc32c(u64), 12 bytes.
pub fn load_offset(offsets_dir: &Path, name: &str) -> io::Result<Option<u64>> {
    let bytes = match fs::read(offset_path(offsets_dir, name)) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let buf: [u8; OFFSET_LEN] = bytes.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "offset file has the wrong length",
        )
    })?;
    let offset = u64::from_le_bytes(buf[..8].try_into().unwrap());
    if encode_offset(offset) != buf {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "offset file checksum mismatch",
        ));
    }
    Ok(Some(offset))
}

/// Atomic: write a tmp file, fsync it, rename over the old one, fsync the directory.
pub fn store_offset(offsets_dir: &Path, name: &str, offset: u64) -> io::Result<()> {
    fs::create_dir_all(offsets_dir)?;
    let tmp = offsets_dir.join(format!("{name}.offset.tmp"));
    let mut file = File::create(&tmp)?;
    file.write_all(&encode_offset(offset))?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, offset_path(offsets_dir, name))?;
    File::open(offsets_dir)?.sync_all()
}

// ponytail: sequential consumer loop, no pipelining of read/sink/commit; add when lag stays high under load.
pub async fn run_consumer<S: Sink>(
    cfg: ConsumerConfig,
    mut sink: S,
    mut hwm: watch::Receiver<u64>,
    committed: watch::Sender<u64>,
) -> anyhow::Result<()> {
    let (offsets_dir, wal_dir, name) = (
        cfg.offsets_dir.clone(),
        cfg.wal_dir.clone(),
        cfg.name.clone(),
    );
    let mut next = tokio::task::spawn_blocking(move || -> io::Result<u64> {
        if let Some(offset) = load_offset(&offsets_dir, &name)? {
            return Ok(offset);
        }
        Ok(earliest_offset(&wal_dir)?.unwrap_or(0))
    })
    .await??;
    // After power loss with --fsync never, the offset file can outlive the WAL it points into.
    let head = *hwm.borrow();
    if next > head {
        tracing::warn!(consumer = %cfg.name, offset = next, hwm = head, "committed offset is past the wal end, clamping to it");
        next = head;
    }
    committed.send_replace(next);

    let mut reader = Reader::open(cfg.wal_dir.clone());
    let max = cfg.max_batch as u64;
    let mut writer_gone = false;
    loop {
        // Wait for records past `next`, or for the writer to go away.
        let mut end = *hwm.borrow_and_update();
        while end <= next && !writer_gone {
            if hwm.changed().await.is_err() {
                writer_gone = true;
            }
            end = *hwm.borrow_and_update();
        }
        if end <= next {
            return Ok(());
        }

        // Linger briefly for a fuller batch while the writer is still running.
        if !writer_gone && end - next < max {
            let deadline = Instant::now() + cfg.linger;
            while end - next < max {
                match tokio::time::timeout_at(deadline, hwm.changed()).await {
                    Ok(Ok(())) => end = *hwm.borrow_and_update(),
                    Ok(Err(_)) => {
                        writer_gone = true;
                        break;
                    }
                    Err(_elapsed) => break,
                }
            }
        }

        let from = next;
        let take = (end - next).min(max) as usize;
        // Any failure below leaves `next` at the last committed offset, so the loop retries from there.
        let step = async {
            let mut read = std::mem::replace(&mut reader, Reader::open(cfg.wal_dir.clone()));
            let (r, records) = tokio::task::spawn_blocking(move || {
                let records = read.read(from, end, take);
                (read, records)
            })
            .await?;
            reader = r;
            let records = records?;

            let batch = records
                .into_iter()
                .map(decode)
                .collect::<anyhow::Result<Vec<_>>>()?;
            let through = batch
                .last()
                .map(|d| d.offset + 1)
                .context("wal returned no records below the high-water mark")?;

            let span =
                tracing::info_span!("consumer_batch", consumer = %cfg.name, events = batch.len());
            let started = Instant::now();
            let write = async {
                while let Err(e) = sink.write(&batch).await {
                    metrics::counter!("sluice_consumer_errors_total", "consumer" => cfg.name.clone())
                        .increment(1);
                    tracing::warn!(consumer = %cfg.name, error = %e, "sink write failed, retrying batch");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            };
            write.instrument(span).await;
            metrics::histogram!("sluice_consumer_batch_seconds", "consumer" => cfg.name.clone())
                .record(started.elapsed().as_secs_f64());

            let (offsets_dir, name) = (cfg.offsets_dir.clone(), cfg.name.clone());
            tokio::task::spawn_blocking(move || store_offset(&offsets_dir, &name, through))
                .await??;
            committed.send_replace(through);
            let lag = (*hwm.borrow()).saturating_sub(through);
            metrics::gauge!("sluice_consumer_committed_offset", "consumer" => cfg.name.clone())
                .set(through as f64);
            metrics::gauge!("sluice_consumer_lag", "consumer" => cfg.name.clone()).set(lag as f64);
            tracing::info!(consumer = %cfg.name, batch = batch.len(), lag, "batch committed");
            anyhow::Ok(through)
        }
        .await;

        match step {
            Ok(through) => next = through,
            Err(e) if is_out_of_range(&e) => match reset_to_earliest(&cfg, next).await {
                Ok(earliest) => {
                    tracing::error!(consumer = %cfg.name, old = next, new = earliest, error = %e, "committed offset is below the earliest wal segment, resetting to earliest");
                    metrics::counter!("sluice_consumer_offset_resets_total", "consumer" => cfg.name.clone())
                        .increment(1);
                    next = earliest;
                    committed.send_replace(next);
                }
                Err(e) => retry_later(&cfg, e).await,
            },
            Err(e) => retry_later(&cfg, e).await,
        }
    }
}

/// True when the WAL read failed because the offset is below the earliest segment.
fn is_out_of_range(e: &anyhow::Error) -> bool {
    e.downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == io::ErrorKind::NotFound)
}

/// Moves the consumer to the earliest offset on disk and persists it (Kafka `auto.offset.reset=earliest`).
/// Errors (so the caller retries normally) unless `next` really is below the earliest segment: a NotFound
/// from anything else must not rewind the consumer and redeliver the whole log.
async fn reset_to_earliest(cfg: &ConsumerConfig, next: u64) -> anyhow::Result<u64> {
    let (wal_dir, offsets_dir, name) = (
        cfg.wal_dir.clone(),
        cfg.offsets_dir.clone(),
        cfg.name.clone(),
    );
    Ok(tokio::task::spawn_blocking(move || -> io::Result<u64> {
        let earliest = earliest_offset(&wal_dir)?.unwrap_or(0);
        if next >= earliest {
            return Err(io::Error::other(
                "NotFound, but the offset is not below the earliest segment",
            ));
        }
        store_offset(&offsets_dir, &name, earliest)?;
        Ok(earliest)
    })
    .await??)
}

/// Logs a failed iteration and waits before the loop retries from the last committed offset.
async fn retry_later(cfg: &ConsumerConfig, e: anyhow::Error) {
    metrics::counter!("sluice_consumer_errors_total", "consumer" => cfg.name.clone()).increment(1);
    tracing::error!(consumer = %cfg.name, error = %e, "consumer step failed, retrying from committed offset");
    tokio::time::sleep(Duration::from_secs(1)).await;
}

fn decode(record: Record) -> anyhow::Result<Delivery> {
    let event = Event::decode(record.payload.as_slice())
        .with_context(|| format!("corrupt record at offset {}", record.offset))?;
    Ok(Delivery {
        offset: record.offset,
        event,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sluice_core::event::Event;
    use sluice_wal::{Config, Wal, earliest_offset, retain};
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::watch;

    /// Records every successful write. `fail_next` makes the next N writes fail.
    #[derive(Clone, Default)]
    struct VecSink {
        written: Arc<Mutex<Vec<Delivery>>>,
        fail_next: Arc<Mutex<u32>>,
    }

    impl Sink for VecSink {
        async fn write(&mut self, batch: &[Delivery]) -> anyhow::Result<()> {
            {
                let mut fail = self.fail_next.lock().unwrap();
                if *fail > 0 {
                    *fail -= 1;
                    anyhow::bail!("injected failure");
                }
            }
            self.written.lock().unwrap().extend_from_slice(batch);
            Ok(())
        }
    }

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

    /// Appends events to the WAL and returns its next offset (the HWM a writer would publish).
    fn write_events(wal_dir: &Path, ids: &[&str]) -> u64 {
        let mut wal = Wal::open(Config::new(wal_dir)).unwrap();
        let payloads: Vec<Vec<u8>> = ids.iter().map(|id| ev(id).encode_to_vec()).collect();
        wal.append(payloads.iter().map(Vec::as_slice), 0).unwrap();
        wal.sync().unwrap();
        wal.next_offset()
    }

    fn config(wal_dir: &Path, offsets_dir: &Path, name: &str) -> ConsumerConfig {
        ConsumerConfig {
            name: name.into(),
            wal_dir: wal_dir.into(),
            offsets_dir: offsets_dir.into(),
            max_batch: 50_000,
            linger: Duration::from_millis(10),
        }
    }

    /// Runs a consumer to the end of a WAL whose writer has already stopped at `hwm`.
    async fn drain(cfg: ConsumerConfig, sink: VecSink, hwm: u64) -> anyhow::Result<()> {
        let (tx, rx) = watch::channel(hwm);
        drop(tx);
        let (committed, _) = watch::channel(0);
        run_consumer(cfg, sink, rx, committed).await
    }

    fn offsets_of(sink: &VecSink) -> Vec<u64> {
        sink.written
            .lock()
            .unwrap()
            .iter()
            .map(|d| d.offset)
            .collect()
    }

    #[tokio::test]
    async fn delivers_everything_written_and_commits_the_offset() {
        let wal = tempfile::tempdir().unwrap();
        let offs = tempfile::tempdir().unwrap();
        let hwm = write_events(wal.path(), &["a", "b", "c"]);

        let sink = VecSink::default();
        drain(config(wal.path(), offs.path(), "c1"), sink.clone(), hwm)
            .await
            .unwrap();
        assert_eq!(offsets_of(&sink), vec![0, 1, 2]);
        assert_eq!(sink.written.lock().unwrap()[1].event.event_id, "b");
        assert_eq!(load_offset(offs.path(), "c1").unwrap(), Some(3));

        // Same name, nothing new: a second run delivers nothing.
        let again = VecSink::default();
        drain(config(wal.path(), offs.path(), "c1"), again.clone(), hwm)
            .await
            .unwrap();
        assert!(offsets_of(&again).is_empty());
    }

    #[tokio::test]
    async fn resumes_from_the_committed_offset_after_restart() {
        let wal = tempfile::tempdir().unwrap();
        let offs = tempfile::tempdir().unwrap();
        let hwm = write_events(
            wal.path(),
            &["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"],
        );
        drain(
            config(wal.path(), offs.path(), "c1"),
            VecSink::default(),
            hwm,
        )
        .await
        .unwrap();

        let hwm = write_events(wal.path(), &["k", "l", "m", "n", "o"]);
        let sink = VecSink::default();
        drain(config(wal.path(), offs.path(), "c1"), sink.clone(), hwm)
            .await
            .unwrap();
        assert_eq!(offsets_of(&sink), vec![10, 11, 12, 13, 14]);
    }

    #[tokio::test]
    async fn failing_sink_retries_the_same_batch_and_delivers_once() {
        tokio::time::pause();
        let wal = tempfile::tempdir().unwrap();
        let offs = tempfile::tempdir().unwrap();
        let hwm = write_events(wal.path(), &["a", "b", "c", "d"]);

        let sink = VecSink::default();
        *sink.fail_next.lock().unwrap() = 2;
        drain(config(wal.path(), offs.path(), "c1"), sink.clone(), hwm)
            .await
            .unwrap();
        assert_eq!(offsets_of(&sink), vec![0, 1, 2, 3]);
        assert_eq!(*sink.fail_next.lock().unwrap(), 0);
        assert_eq!(load_offset(offs.path(), "c1").unwrap(), Some(4));
    }

    #[tokio::test]
    async fn returns_once_the_writer_is_gone_and_caught_up() {
        let wal = tempfile::tempdir().unwrap();
        let offs = tempfile::tempdir().unwrap();
        let hwm = write_events(wal.path(), &["a", "b"]);

        let (tx, rx) = watch::channel(hwm);
        let (committed, _) = watch::channel(0);
        let sink = VecSink::default();
        let handle = tokio::spawn(run_consumer(
            config(wal.path(), offs.path(), "c1"),
            sink.clone(),
            rx,
            committed,
        ));
        // Caught up, but the writer is still alive, so the consumer keeps waiting.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!handle.is_finished());

        drop(tx);
        handle.await.unwrap().unwrap();
        assert_eq!(offsets_of(&sink), vec![0, 1]);
    }

    /// Like `write_events`, but every append rolls to a new segment, so old segments can be retired.
    fn write_segmented(wal_dir: &Path, ids: &[&str]) -> u64 {
        let mut cfg = Config::new(wal_dir);
        cfg.segment_bytes = 1;
        let mut wal = Wal::open(cfg).unwrap();
        for id in ids {
            let payload = ev(id).encode_to_vec();
            wal.append([payload.as_slice()], 0).unwrap();
        }
        wal.sync().unwrap();
        wal.next_offset()
    }

    #[tokio::test]
    async fn offset_below_the_earliest_segment_resets_to_earliest() {
        let wal = tempfile::tempdir().unwrap();
        let offs = tempfile::tempdir().unwrap();
        let hwm = write_segmented(wal.path(), &["a", "b", "c", "d"]);
        // Retire the segments holding offsets 0 and 1.
        retain(wal.path(), 2, Duration::ZERO).unwrap();
        assert_eq!(earliest_offset(wal.path()).unwrap(), Some(2));
        store_offset(offs.path(), "c1", 0).unwrap();

        let sink = VecSink::default();
        drain(config(wal.path(), offs.path(), "c1"), sink.clone(), hwm)
            .await
            .unwrap();
        assert_eq!(offsets_of(&sink), vec![2, 3]);
        assert_eq!(load_offset(offs.path(), "c1").unwrap(), Some(hwm));
    }

    #[tokio::test]
    async fn committed_offset_past_the_wal_end_is_clamped_to_it() {
        let wal = tempfile::tempdir().unwrap();
        let offs = tempfile::tempdir().unwrap();
        let hwm = write_events(wal.path(), &["a", "b", "c"]);
        store_offset(offs.path(), "c1", hwm + 100).unwrap();

        let (tx, rx) = watch::channel(hwm);
        drop(tx);
        let (committed, committed_rx) = watch::channel(0);
        let sink = VecSink::default();
        run_consumer(
            config(wal.path(), offs.path(), "c1"),
            sink.clone(),
            rx,
            committed,
        )
        .await
        .unwrap();
        assert!(offsets_of(&sink).is_empty());
        assert_eq!(*committed_rx.borrow(), hwm);
    }

    #[test]
    fn offset_round_trips_and_missing_is_none() {
        let offs = tempfile::tempdir().unwrap();
        assert_eq!(load_offset(offs.path(), "c1").unwrap(), None);
        store_offset(offs.path(), "c1", 42).unwrap();
        assert_eq!(load_offset(offs.path(), "c1").unwrap(), Some(42));
        assert!(!offs.path().join("c1.offset.tmp").exists());
    }

    #[test]
    fn corrupted_offset_file_is_an_error() {
        let offs = tempfile::tempdir().unwrap();
        store_offset(offs.path(), "c1", 42).unwrap();
        let path = offs.path().join("c1.offset");
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let err = load_offset(offs.path(), "c1").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
