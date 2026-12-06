//! Read-only views of the data directory for `sluice inspect`. Never opens a `Wal`, which would truncate a live log.

use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write};
use std::path::Path;

use anyhow::Context;
use prost::Message;
use serde_json::json;
use sluice_core::event::Event;
use sluice_wal::{Reader, earliest_offset, list_segments};

use crate::consumer::load_offset;

const CHUNK: usize = 4096;

/// Offset range `[earliest, next)` of a log directory, or None if it has no segments.
// ponytail: counts by scanning the last segment (up to 1 GiB); fine for a dev tool.
fn range(dir: &Path) -> io::Result<Option<(u64, u64)>> {
    let segments = match list_segments(dir) {
        Ok(s) => s,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let (Some(&first), Some(&last)) = (segments.first(), segments.last()) else {
        return Ok(None);
    };
    let mut reader = Reader::open(dir);
    let mut next = last;
    loop {
        let records = reader.read(next, u64::MAX, CHUNK)?;
        let Some(r) = records.last() else { break };
        next = r.offset + 1;
    }
    Ok(Some((first, next)))
}

/// Human-readable overview: each log's offset range and segments, and each consumer's offset and lag.
pub fn summary(data_dir: &Path) -> io::Result<String> {
    let mut out = String::new();
    let mut ends = Vec::new();
    for name in ["wal", "dlq/meta"] {
        let dir = data_dir.join(name);
        match range(&dir)? {
            None => writeln!(out, "{name}: not created yet").unwrap(),
            Some((first, next)) => {
                writeln!(
                    out,
                    "{name}: {} records, offsets {first}..{next}",
                    next - first
                )
                .unwrap();
                for base in list_segments(&dir)? {
                    let file = format!("{base:020}.log");
                    let bytes = fs::metadata(dir.join(&file))?.len();
                    writeln!(out, "  {file}  {bytes} bytes").unwrap();
                }
                ends.push((name, next));
            }
        }
    }
    let end = |log: &str| ends.iter().find(|(n, _)| *n == log).map(|(_, e)| *e);

    writeln!(out, "consumers:").unwrap();
    let offsets_dir = data_dir.join("offsets");
    let mut names: Vec<String> = match fs::read_dir(&offsets_dir) {
        Ok(entries) => entries
            .filter_map(|e| {
                e.ok()?
                    .file_name()
                    .to_str()?
                    .strip_suffix(".offset")
                    .map(str::to_owned)
            })
            .collect(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e),
    };
    names.sort();
    if names.is_empty() {
        writeln!(out, "  none yet").unwrap();
    }
    for name in names {
        let Some(offset) = load_offset(&offsets_dir, &name)? else {
            continue;
        };
        // dlq-replay reads the DLQ; every other consumer reads the WAL.
        let log = if name.ends_with("-dlq-replay") {
            "dlq/meta"
        } else {
            "wal"
        };
        match end(log) {
            Some(next) => writeln!(
                out,
                "  {name}  offset {offset}  lag {}",
                next.saturating_sub(offset)
            ),
            None => writeln!(out, "  {name}  offset {offset}"),
        }
        .unwrap();
    }
    Ok(out)
}

/// Writes up to `limit` records from `from` (default: the earliest on disk) as JSON lines: offset, ts_ms, decoded event.
pub fn dump(
    dir: &Path,
    from: Option<u64>,
    limit: usize,
    out: &mut impl Write,
) -> anyhow::Result<()> {
    let from = match from {
        Some(f) => f,
        None => earliest_offset(dir)
            .with_context(|| format!("reading {}", dir.display()))?
            .unwrap_or(0),
    };
    let records = Reader::open(dir).read(from, u64::MAX, limit)?;
    for r in records {
        let event = Event::decode(r.payload.as_slice())
            .with_context(|| format!("corrupt record at offset {}", r.offset))?;
        writeln!(
            out,
            "{}",
            json!({ "offset": r.offset, "ts_ms": r.ts_ms, "event": event })
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::store_offset;
    use prost::Message;
    use sluice_core::event::Event;
    use sluice_wal::{Config, Wal};

    fn ev(id: &str) -> Event {
        Event {
            tenant_id: "acme".into(),
            event_id: id.into(),
            event_name: "page_view".into(),
            event_time: 1,
            received_at: 2,
            source_url: None,
            consent_marketing: true,
            consent_analytics: true,
            user: None,
            custom_json: None,
        }
    }

    fn write(dir: &Path, ids: &[&str]) {
        let mut wal = Wal::open(Config::new(dir)).unwrap();
        let payloads: Vec<Vec<u8>> = ids.iter().map(|id| ev(id).encode_to_vec()).collect();
        wal.append(payloads.iter().map(Vec::as_slice), 1_000)
            .unwrap();
        wal.sync().unwrap();
    }

    #[test]
    fn summary_shows_logs_and_consumer_lag() {
        let data = tempfile::tempdir().unwrap();
        write(&data.path().join("wal"), &["a", "b", "c"]);
        write(&data.path().join("dlq/meta"), &["b"]);
        store_offset(&data.path().join("offsets"), "clickhouse", 3).unwrap();
        store_offset(&data.path().join("offsets"), "meta", 1).unwrap();

        let s = summary(data.path()).unwrap();
        assert!(s.contains("wal: 3 records, offsets 0..3"), "{s}");
        assert!(s.contains("dlq/meta: 1 records, offsets 0..1"), "{s}");
        assert!(s.contains("clickhouse  offset 3  lag 0"), "{s}");
        assert!(s.contains("meta  offset 1  lag 2"), "{s}");
    }

    #[test]
    fn summary_handles_an_empty_data_dir() {
        let data = tempfile::tempdir().unwrap();
        let s = summary(data.path()).unwrap();
        assert!(s.contains("wal: not created yet"), "{s}");
    }

    #[test]
    fn dump_prints_decoded_records_as_json_lines() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &["a", "b", "c"]);
        let mut out = Vec::new();
        dump(dir.path(), Some(1), 1, &mut out).unwrap();
        let lines: Vec<serde_json::Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["offset"], 1);
        assert_eq!(lines[0]["ts_ms"], 1_000);
        assert_eq!(lines[0]["event"]["event_id"], "b");
    }
}
