use proptest::prelude::*;
use sluice_wal::{Config, MAX_PAYLOAD, Reader, Wal};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

const HEADER: u64 = 25; // len + crc + offset + ts + flags

fn cfg(dir: &Path) -> Config {
    Config::new(dir)
}

fn segment_files(dir: &Path, ext: &str) -> Vec<String> {
    let mut v: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(ext))
        .collect();
    v.sort();
    v
}

#[test]
fn round_trip_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    assert_eq!(wal.append([b"a".as_slice(), b"bb"], 100).unwrap(), 0..2);
    assert_eq!(wal.append([b"ccc".as_slice()], 200).unwrap(), 2..3);
    assert_eq!(wal.append([b"".as_slice(), b"dddd"], 300).unwrap(), 3..5);
    wal.sync().unwrap();
    drop(wal);

    let wal = Wal::open(cfg(dir.path())).unwrap();
    assert_eq!(wal.next_offset(), 5);
    let got = Reader::open(dir.path()).read(0, 5, usize::MAX).unwrap();
    let want: Vec<(u64, i64, &[u8])> = vec![
        (0, 100, b"a"),
        (1, 100, b"bb"),
        (2, 200, b"ccc"),
        (3, 300, b""),
        (4, 300, b"dddd"),
    ];
    assert_eq!(got.len(), want.len());
    for (r, (o, ts, p)) in got.iter().zip(want) {
        assert_eq!((r.offset, r.ts_ms, r.payload.as_slice()), (o, ts, p));
    }
}

#[test]
fn roll_names_segments_by_base_and_reads_across_them() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(Config {
        segment_bytes: 1024,
        ..cfg(dir.path())
    })
    .unwrap();
    let payload = [7u8; 100];
    for i in 0..60 {
        let r = wal.append([payload.as_slice()], i).unwrap();
        assert_eq!(r, i as u64..i as u64 + 1);
    }
    wal.sync().unwrap();
    drop(wal);

    let logs = segment_files(dir.path(), ".log");
    assert!(logs.len() >= 3, "expected 3+ segments, got {logs:?}");
    assert_eq!(logs[0], format!("{:020}.log", 0));
    assert_eq!(segment_files(dir.path(), ".index").len(), logs.len());

    let all = Reader::open(dir.path()).read(0, 60, usize::MAX).unwrap();
    assert_eq!(all.len(), 60);
    assert!(
        all.iter()
            .enumerate()
            .all(|(i, r)| r.offset == i as u64 && r.ts_ms == i as i64)
    );

    let mid = Reader::open(dir.path()).read(33, 60, usize::MAX).unwrap();
    assert_eq!(mid.first().unwrap().offset, 33);
    assert_eq!(mid.len(), 27);
}

#[test]
fn reopen_continues_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    wal.append([b"x".as_slice(); 3], 1).unwrap();
    drop(wal);
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    assert_eq!(wal.append([b"y".as_slice()], 2).unwrap(), 3..4);
}

#[test]
fn oversized_payload_is_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    let big = vec![0u8; MAX_PAYLOAD + 1];
    let err = wal.append([big.as_slice()], 0).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(wal.next_offset(), 0);
    let ok = vec![0u8; MAX_PAYLOAD];
    assert_eq!(wal.append([ok.as_slice()], 0).unwrap(), 0..1);
}

#[test]
fn crash_right_after_roll_reopens_with_empty_active_segment() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(Config {
        segment_bytes: 64,
        ..cfg(dir.path())
    })
    .unwrap();
    wal.append([[1u8; 80].as_slice()], 5).unwrap(); // exceeds 64 bytes, so it rolls
    drop(wal);
    assert_eq!(segment_files(dir.path(), ".log").len(), 2);

    let mut wal = Wal::open(Config {
        segment_bytes: 64,
        ..cfg(dir.path())
    })
    .unwrap();
    assert_eq!(wal.next_offset(), 1);
    assert_eq!(wal.append([b"z".as_slice()], 6).unwrap(), 1..2);
    drop(wal);
    let got = Reader::open(dir.path()).read(0, 2, usize::MAX).unwrap();
    assert_eq!(got.iter().map(|r| r.offset).collect::<Vec<_>>(), vec![0, 1]);
}

#[test]
fn bad_len_fields_truncate_the_tail() {
    // len < 21 (smaller than the fixed header), and len pointing past EOF.
    for bad_len in [0u32, 20, 1_000_000] {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(cfg(dir.path())).unwrap();
        wal.append([b"keep".as_slice(), b"keep2"], 1).unwrap();
        drop(wal);
        let log = dir.path().join(format!("{:020}.log", 0));
        let good_len = fs::metadata(&log).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&bad_len.to_le_bytes()).unwrap();
        f.write_all(&[0u8; 30]).unwrap();
        drop(f);

        let wal = Wal::open(cfg(dir.path())).unwrap();
        assert_eq!(wal.next_offset(), 2, "bad_len {bad_len}");
        assert_eq!(
            fs::metadata(&log).unwrap().len(),
            good_len,
            "bad_len {bad_len}"
        );
    }
}

#[test]
fn partial_len_field_is_truncated() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    wal.append([b"a".as_slice()], 1).unwrap();
    drop(wal);
    let log = dir.path().join(format!("{:020}.log", 0));
    let good_len = fs::metadata(&log).unwrap().len();
    let mut f = OpenOptions::new().append(true).open(&log).unwrap();
    f.write_all(&[9, 9]).unwrap(); // only 2 of the 4 len bytes made it to disk
    drop(f);
    let wal = Wal::open(cfg(dir.path())).unwrap();
    assert_eq!(wal.next_offset(), 1);
    assert_eq!(fs::metadata(&log).unwrap().len(), good_len);
}

/// Groups of payloads: (ts_ms, payloads) per append call.
fn groups() -> impl Strategy<Value = Vec<(i64, Vec<Vec<u8>>)>> {
    prop::collection::vec(
        (
            any::<i64>(),
            prop::collection::vec(prop::collection::vec(any::<u8>(), 0..200), 1..10),
        ),
        1..12,
    )
    .prop_map(|gs| {
        // Keep the total record count between 1 and 100.
        let mut left = 100usize;
        gs.into_iter()
            .filter_map(|(ts, mut ps)| {
                if left == 0 {
                    return None;
                }
                ps.truncate(left);
                left -= ps.len();
                Some((ts, ps))
            })
            .collect()
    })
}

fn write_groups(dir: &Path, gs: &[(i64, Vec<Vec<u8>>)]) -> Vec<(u64, i64, Vec<u8>)> {
    let mut wal = Wal::open(cfg(dir)).unwrap();
    let mut expected = Vec::new();
    for (ts, ps) in gs {
        let range = wal.append(ps.iter().map(|p| p.as_slice()), *ts).unwrap();
        for (i, p) in range.zip(ps) {
            expected.push((i, *ts, p.clone()));
        }
    }
    wal.sync().unwrap();
    expected
}

fn record_size(payload: &[u8]) -> u64 {
    HEADER + payload.len() as u64
}

proptest! {
    #[test]
    fn truncation_recovers_longest_valid_prefix(gs in groups(), cut in any::<prop::sample::Index>()) {
        let dir = tempfile::tempdir().unwrap();
        let all = write_groups(dir.path(), &gs);
        let log = dir.path().join(format!("{:020}.log", 0));
        let total = fs::metadata(&log).unwrap().len();
        let keep_bytes = cut.index(total as usize + 1) as u64;
        OpenOptions::new().write(true).open(&log).unwrap().set_len(keep_bytes).unwrap();

        let mut fit = 0usize;
        let mut used = 0u64;
        for (_, _, p) in &all {
            if used + record_size(p) > keep_bytes {
                break;
            }
            used += record_size(p);
            fit += 1;
        }

        let mut wal = Wal::open(cfg(dir.path())).unwrap();
        prop_assert_eq!(wal.next_offset(), fit as u64);
        let got = Reader::open(dir.path()).read(0, u64::MAX, usize::MAX).unwrap();
        prop_assert_eq!(got.len(), fit);
        for (r, (o, ts, p)) in got.iter().zip(&all) {
            prop_assert_eq!((r.offset, r.ts_ms, &r.payload), (*o, *ts, p));
        }
        prop_assert_eq!(wal.append([b"next".as_slice()], 0).unwrap(), fit as u64..fit as u64 + 1);
    }

    #[test]
    fn corruption_recovers_prefix_before_bad_record(gs in groups(), at in any::<prop::sample::Index>(), flip in 1u8..=255) {
        let dir = tempfile::tempdir().unwrap();
        let all = write_groups(dir.path(), &gs);
        let log = dir.path().join(format!("{:020}.log", 0));
        let total = fs::metadata(&log).unwrap().len();
        let pos = at.index(total as usize) as u64;

        // Which record contains byte `pos`, and where does it start?
        let mut start = 0u64;
        let mut bad = 0usize;
        for (i, (_, _, p)) in all.iter().enumerate() {
            if pos < start + record_size(p) {
                bad = i;
                break;
            }
            start += record_size(p);
        }

        let mut f = OpenOptions::new().read(true).write(true).open(&log).unwrap();
        let mut byte = [0u8];
        std::io::Seek::seek(&mut f, SeekFrom::Start(pos)).unwrap();
        std::io::Read::read_exact(&mut f, &mut byte).unwrap();
        byte[0] ^= flip;
        f.seek(SeekFrom::Start(pos)).unwrap();
        f.write_all(&byte).unwrap();
        drop(f);

        let wal = Wal::open(cfg(dir.path())).unwrap();
        prop_assert_eq!(wal.next_offset(), bad as u64);
        prop_assert_eq!(fs::metadata(&log).unwrap().len(), start);
        let got = Reader::open(dir.path()).read(0, u64::MAX, usize::MAX).unwrap();
        prop_assert_eq!(got.len(), bad);
        for (r, (o, ts, p)) in got.iter().zip(&all) {
            prop_assert_eq!((r.offset, r.ts_ms, &r.payload), (*o, *ts, p));
        }
    }
}

#[test]
fn valid_crc_but_non_sequential_offset_is_truncated() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    wal.append([b"a".as_slice(), b"b"], 1).unwrap();
    drop(wal);
    let log = dir.path().join(format!("{:020}.log", 0));
    let good_len = fs::metadata(&log).unwrap().len();

    // A well-formed record (correct len and CRC) whose offset skips ahead.
    let payload = b"c";
    let mut body = Vec::new();
    body.extend_from_slice(&5u64.to_le_bytes()); // offset, should be 2
    body.extend_from_slice(&1i64.to_le_bytes());
    body.push(0);
    body.extend_from_slice(payload);
    let mut rec = Vec::new();
    rec.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
    rec.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
    rec.extend_from_slice(&body);
    OpenOptions::new()
        .append(true)
        .open(&log)
        .unwrap()
        .write_all(&rec)
        .unwrap();

    let wal = Wal::open(cfg(dir.path())).unwrap();
    assert_eq!(wal.next_offset(), 2);
    assert_eq!(fs::metadata(&log).unwrap().len(), good_len);
}

#[test]
fn crash_between_log_and_index_creation_still_opens() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    wal.append([b"a".as_slice()], 1).unwrap();
    wal.sync().unwrap();
    drop(wal);
    // Simulate a crash mid-roll: the new segment's .log exists, its .index was never created.
    fs::File::create(dir.path().join(format!("{:020}.log", 1))).unwrap();

    let mut wal = Wal::open(cfg(dir.path())).unwrap();
    assert_eq!(wal.next_offset(), 1);
    assert_eq!(wal.append([b"b".as_slice()], 2).unwrap(), 1..2);
}

fn segment_bases(dir: &Path) -> Vec<u64> {
    segment_files(dir, ".log")
        .iter()
        .map(|n| n.trim_end_matches(".log").parse().unwrap())
        .collect()
}

/// Five-ish segments of 60 records each batch of 100-byte payloads (about 1 KiB per segment).
fn rolled_wal(dir: &Path) -> Vec<u64> {
    let mut wal = Wal::open(Config {
        segment_bytes: 1024,
        ..cfg(dir)
    })
    .unwrap();
    for i in 0..60 {
        wal.append([[7u8; 100].as_slice()], i).unwrap();
    }
    wal.sync().unwrap();
    segment_bases(dir)
}

#[test]
fn retain_deletes_only_fully_consumed_segments_and_never_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let bases = rolled_wal(dir.path());
    assert!(
        bases.len() >= 4,
        "test needs several segments, got {bases:?}"
    );

    // Segments 0 and 1 end before bases[2], so only they may go. Segment 2 is not fully consumed.
    let deleted = sluice_wal::retain(dir.path(), bases[2], Duration::ZERO).unwrap();
    assert_eq!(deleted, vec![bases[0], bases[1]]);
    assert_eq!(segment_bases(dir.path()), bases[2..]);
    assert_eq!(segment_files(dir.path(), ".index").len(), bases.len() - 2);

    // Everything consumed, but the last segment is still active and must stay.
    let deleted = sluice_wal::retain(dir.path(), u64::MAX, Duration::ZERO).unwrap();
    assert_eq!(deleted, bases[2..bases.len() - 1]);
    assert_eq!(segment_bases(dir.path()), vec![*bases.last().unwrap()]);
}

#[test]
fn retain_keeps_segments_younger_than_max_age() {
    let dir = tempfile::tempdir().unwrap();
    let bases = rolled_wal(dir.path());
    let deleted = sluice_wal::retain(dir.path(), u64::MAX, Duration::from_secs(3600)).unwrap();
    assert!(deleted.is_empty());
    assert_eq!(segment_bases(dir.path()), bases);
}

#[test]
fn earliest_offset_follows_retention() {
    let dir = tempfile::tempdir().unwrap();
    let bases = rolled_wal(dir.path());
    assert_eq!(sluice_wal::earliest_offset(dir.path()).unwrap(), Some(0));

    sluice_wal::retain(dir.path(), bases[2], Duration::ZERO).unwrap();
    assert_eq!(
        sluice_wal::earliest_offset(dir.path()).unwrap(),
        Some(bases[2])
    );
}

#[test]
fn read_below_earliest_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let bases = rolled_wal(dir.path());
    sluice_wal::retain(dir.path(), bases[2], Duration::ZERO).unwrap();

    let err = Reader::open(dir.path()).read(0, 60, 100).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);

    // Reading from the new base still works.
    let got = Reader::open(dir.path()).read(bases[2], 60, 100).unwrap();
    assert_eq!(got.first().map(|r| r.offset), Some(bases[2]));
}

#[test]
fn retain_tolerates_a_missing_index_file() {
    let dir = tempfile::tempdir().unwrap();
    let bases = rolled_wal(dir.path());
    fs::remove_file(dir.path().join(format!("{:020}.index", bases[0]))).unwrap();
    let deleted = sluice_wal::retain(dir.path(), bases[1], Duration::ZERO).unwrap();
    assert_eq!(deleted, vec![bases[0]]);
}
