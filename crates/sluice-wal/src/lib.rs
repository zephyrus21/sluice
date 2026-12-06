//! Segmented, append-only, crash-safe record log. Sync, std::fs only.
//!
//! On-disk format and recovery rules: see docs/plans/M2.md.

use crc32c::{crc32c, crc32c_append};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Largest accepted payload, in bytes.
pub const MAX_PAYLOAD: usize = 1 << 20;

/// Bytes from the start of a record through `flags`: len, crc, offset, ts_ms, flags.
const HEADER: usize = 25;
/// The part of `len` that covers crc, offset, ts_ms and flags. `len` = this + payload.len().
const LEN_FIXED: u32 = 21;

/// One index entry per this many bytes of log.
const INDEX_INTERVAL_BYTES: u32 = 4096;

pub struct Config {
    pub dir: PathBuf,
    /// Roll to a new segment once the active one holds at least this many bytes. Must be <= u32::MAX.
    pub segment_bytes: u64,
}

impl Config {
    /// Defaults: 1 GiB segments.
    pub fn new(dir: impl Into<PathBuf>) -> Config {
        Config {
            dir: dir.into(),
            segment_bytes: 1 << 30,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub ts_ms: i64,
    pub payload: Vec<u8>,
}

pub struct Wal {
    dir: PathBuf,
    segment_bytes: u64,
    index_interval: u64,
    /// Base offset of the active segment.
    base: u64,
    log: File,
    index: File,
    /// Bytes in the active segment.
    size: u64,
    /// Log position at or after which the next record gets an index entry.
    next_index_at: u64,
    next_offset: u64,
}

impl Wal {
    /// Creates dir if missing. Recovery: sealed segments are trusted. The LAST segment is scanned from
    /// position 0 and truncated at the first short/oversized/bad-CRC/non-sequential record, then fsynced.
    /// Its index is rebuilt from that scan. `next_offset` = last valid offset + 1 (or base).
    pub fn open(cfg: Config) -> io::Result<Wal> {
        fs::create_dir_all(&cfg.dir)?;
        let mut bases = list_segments(&cfg.dir)?;
        if bases.is_empty() {
            create_segment(&cfg.dir, 0)?;
            bases.push(0);
        }
        let base = bases[bases.len() - 1];
        let index_interval = u64::from(INDEX_INTERVAL_BYTES);
        let scanned = scan(&log_path(&cfg.dir, base), base, index_interval)?;

        let log = OpenOptions::new()
            .append(true)
            .open(log_path(&cfg.dir, base))?;
        log.set_len(scanned.end)?;
        log.sync_data()?;
        // create(true): a crash between creating a segment's .log and .index leaves no index.
        let mut index = OpenOptions::new()
            .create(true)
            .append(true)
            .open(index_path(&cfg.dir, base))?;
        index.set_len(0)?;
        index.write_all(&scanned.index)?;

        Ok(Wal {
            dir: cfg.dir,
            segment_bytes: cfg.segment_bytes,
            index_interval,
            base,
            log,
            index,
            size: scanned.end,
            next_index_at: scanned.next_index_at,
            next_offset: base + scanned.count,
        })
    }

    /// Encodes all payloads into one buffer, one write_all to the log, one write_all for new index entries.
    /// Returns the assigned offset range. Rolls to a new segment afterwards if size ≥ segment_bytes
    /// (fsync old log, create new files, fsync dir).
    /// After any `Err` the in-memory state may not match the file (e.g. a partial write on ENOSPC):
    /// drop the `Wal` and reopen it, which re-runs recovery. The server aborts instead.
    pub fn append<'a>(
        &mut self,
        payloads: impl IntoIterator<Item = &'a [u8]>,
        ts_ms: i64,
    ) -> io::Result<Range<u64>> {
        let start = self.next_offset;
        let mut offset = start;
        let mut buf = Vec::new();
        let mut index = Vec::new();
        let mut next_index_at = self.next_index_at;
        for payload in payloads {
            if payload.len() > MAX_PAYLOAD {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "payload exceeds MAX_PAYLOAD",
                ));
            }
            let rec_start = self.size + buf.len() as u64;
            if rec_start >= next_index_at {
                let pos = u32::try_from(rec_start).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "segment too large")
                })?;
                index.extend_from_slice(&((offset - self.base) as u32).to_le_bytes());
                index.extend_from_slice(&pos.to_le_bytes());
                next_index_at = rec_start + self.index_interval;
            }
            let at = buf.len();
            buf.extend_from_slice(&(LEN_FIXED + payload.len() as u32).to_le_bytes());
            buf.extend_from_slice(&[0; 4]); // crc, filled in below
            buf.extend_from_slice(&offset.to_le_bytes());
            buf.extend_from_slice(&ts_ms.to_le_bytes());
            buf.push(0); // flags
            buf.extend_from_slice(payload);
            let crc = crc32c(&buf[at + 8..]);
            buf[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
            offset += 1;
        }
        if buf.is_empty() {
            return Ok(start..start);
        }

        self.log.write_all(&buf)?;
        if !index.is_empty() {
            self.index.write_all(&index)?;
        }
        self.size += buf.len() as u64;
        self.next_index_at = next_index_at;
        self.next_offset = offset;
        if self.size >= self.segment_bytes {
            self.roll()?;
        }
        Ok(start..offset)
    }

    /// fdatasync the active log file (`File::sync_data`).
    pub fn sync(&mut self) -> io::Result<()> {
        self.log.sync_data()
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    fn roll(&mut self) -> io::Result<()> {
        self.log.sync_data()?;
        // Sealed indexes are trusted by Reader, so they must be durable too.
        self.index.sync_data()?;
        let base = self.next_offset;
        let (log, index) = create_segment(&self.dir, base)?;
        self.log = log;
        self.index = index;
        self.base = base;
        self.size = 0;
        self.next_index_at = 0;
        Ok(())
    }
}

/// Result of scanning a segment: the valid prefix and its rebuilt index.
struct Scan {
    /// Byte length of the valid prefix.
    end: u64,
    count: u64,
    index: Vec<u8>,
    next_index_at: u64,
}

// ponytail: recovery scans the whole active segment (≤ 1 GiB, ~0.5 s); start from the last index entry if startup time matters.
fn scan(path: &Path, base: u64, index_interval: u64) -> io::Result<Scan> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut r = BufReader::new(&mut file);
    let mut s = Scan {
        end: 0,
        count: 0,
        index: Vec::new(),
        next_index_at: 0,
    };
    let mut hdr = [0u8; HEADER];
    let mut payload = Vec::new();
    while file_len - s.end >= HEADER as u64 {
        r.read_exact(&mut hdr)?;
        let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
        if len < LEN_FIXED
            || len - LEN_FIXED > MAX_PAYLOAD as u32
            || 4 + u64::from(len) > file_len - s.end
        {
            break;
        }
        let crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        let offset = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        payload.resize((len - LEN_FIXED) as usize, 0);
        r.read_exact(&mut payload)?;
        if crc32c_append(crc32c(&hdr[8..]), &payload) != crc || offset != base + s.count {
            break;
        }
        if s.end >= s.next_index_at {
            s.index.extend_from_slice(&(s.count as u32).to_le_bytes());
            s.index.extend_from_slice(&(s.end as u32).to_le_bytes());
            s.next_index_at = s.end + index_interval;
        }
        s.end += 4 + u64::from(len);
        s.count += 1;
    }
    Ok(s)
}

/// Creates an empty segment (log and index) and fsyncs the directory.
fn create_segment(dir: &Path, base: u64) -> io::Result<(File, File)> {
    let log = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(log_path(dir, base))?;
    let index = OpenOptions::new()
        .create(true)
        .append(true)
        .open(index_path(dir, base))?;
    File::open(dir)?.sync_all()?;
    Ok((log, index))
}

/// Base offsets of all `.log` segments in `dir`, ascending.
pub fn list_segments(dir: &Path) -> io::Result<Vec<u64>> {
    let mut bases: Vec<u64> = fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().to_str()?.strip_suffix(".log")?.parse().ok())
        .collect();
    bases.sort_unstable();
    Ok(bases)
}

/// Offset of the first record still on disk (base of the oldest segment), or None if there are no segments.
pub fn earliest_offset(dir: &Path) -> io::Result<Option<u64>> {
    Ok(list_segments(dir)?.first().copied())
}

/// Deletes sealed segments whose records are all below `consumed` (the next segment's base ≤ consumed) and whose
/// .log was modified at least `max_age` ago. The last segment is never deleted. Returns the deleted bases.
pub fn retain(dir: &Path, consumed: u64, max_age: Duration) -> io::Result<Vec<u64>> {
    let bases = list_segments(dir)?;
    let now = SystemTime::now();
    let mut deleted = Vec::new();
    for pair in bases.windows(2) {
        let (base, next) = (pair[0], pair[1]);
        if next > consumed {
            continue;
        }
        let mtime = fs::metadata(log_path(dir, base))?.modified()?;
        if now.duration_since(mtime).is_ok_and(|age| age >= max_age) {
            fs::remove_file(log_path(dir, base))?;
            // The index may already be gone (crash between the two removals); it's rebuildable anyway.
            match fs::remove_file(index_path(dir, base)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            deleted.push(base);
        }
    }
    Ok(deleted)
}

fn log_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

fn index_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.index"))
}

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

pub struct Reader {
    dir: PathBuf,
    /// Base offsets of known segments, ascending.
    bases: Vec<u64>,
}

impl Reader {
    pub fn open(dir: impl Into<PathBuf>) -> Reader {
        Reader {
            dir: dir.into(),
            bases: Vec::new(),
        }
    }

    /// Records with offset ≥ `from` and < `until` (the caller-supplied high-water mark), at most `max` of them.
    /// Finds the segment by base offset (re-listing the dir when `from` is beyond the known ones), binary-searches
    /// its .index (whole 8-byte entries only), seeks, scans forward. Uses `FileExt::read_at` or a seeked BufReader.
    pub fn read(&mut self, from: u64, until: u64, max: usize) -> io::Result<Vec<Record>> {
        let mut out = Vec::new();
        if from >= until || max == 0 {
            return Ok(out);
        }
        if self.bases.first().is_none_or(|&first| from < first)
            || self.bases.last().is_none_or(|&last| from >= last)
        {
            self.bases = list_segments(&self.dir)?;
        }
        if self.bases.first().is_some_and(|&first| from < first) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "offset out of range",
            ));
        }
        let mut i = self.bases.partition_point(|&b| b <= from).saturating_sub(1);
        while out.len() < max {
            if i >= self.bases.len() {
                // The writer may have rolled since we last listed.
                self.bases = list_segments(&self.dir)?;
                if i >= self.bases.len() {
                    break;
                }
            }
            let base = self.bases[i];
            if base >= until {
                break;
            }
            read_segment(&self.dir, base, from, until, max, &mut out)?;
            i += 1;
        }
        Ok(out)
    }
}

/// Appends records of one segment with offset in [from, until) to `out`, up to `max` total in `out`.
fn read_segment(
    dir: &Path,
    base: u64,
    from: u64,
    until: u64,
    max: usize,
    out: &mut Vec<Record>,
) -> io::Result<()> {
    let (pos, rel) = index_lookup(dir, base, from)?;
    let mut log = File::open(log_path(dir, base))?;
    log.seek(SeekFrom::Start(pos))?;
    let mut r = BufReader::new(log);
    let mut expected = base + rel;
    let mut hdr = [0u8; HEADER];
    while out.len() < max {
        match r.read_exact(&mut hdr) {
            Ok(()) => {}
            // End of segment, or a record the writer has not finished. Either way, nothing more here.
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }
        let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
        if len < LEN_FIXED || len - LEN_FIXED > MAX_PAYLOAD as u32 {
            return Err(invalid("record length out of range"));
        }
        let offset = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        if offset != expected {
            return Err(invalid("non-sequential offset"));
        }
        if offset >= until {
            return Ok(());
        }
        let plen = len - LEN_FIXED;
        expected += 1;
        if offset < from {
            r.seek_relative(i64::from(plen))?;
            continue;
        }
        let mut payload = vec![0; plen as usize];
        r.read_exact(&mut payload)?;
        let crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        if crc32c_append(crc32c(&hdr[8..]), &payload) != crc {
            return Err(invalid("crc mismatch"));
        }
        out.push(Record {
            offset,
            ts_ms: i64::from_le_bytes(hdr[16..24].try_into().unwrap()),
            payload,
        });
    }
    Ok(())
}

/// Log position and relative offset of the last index entry at or before `from`. (0, 0) if there is none.
fn index_lookup(dir: &Path, base: u64, from: u64) -> io::Result<(u64, u64)> {
    let mut index = match File::open(index_path(dir, base)) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(e) => return Err(e),
    };
    let target = from.saturating_sub(base);
    let (mut lo, mut hi) = (0, index.metadata()?.len() / 8);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (rel, _) = read_index_entry(&mut index, mid)?;
        if u64::from(rel) <= target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo == 0 {
        return Ok((0, 0));
    }
    let (rel, pos) = read_index_entry(&mut index, lo - 1)?;
    Ok((u64::from(pos), u64::from(rel)))
}

fn read_index_entry(index: &mut File, i: u64) -> io::Result<(u32, u32)> {
    index.seek(SeekFrom::Start(i * 8))?;
    let mut e = [0u8; 8];
    index.read_exact(&mut e)?;
    Ok((
        u32::from_le_bytes(e[0..4].try_into().unwrap()),
        u32::from_le_bytes(e[4..8].try_into().unwrap()),
    ))
}
