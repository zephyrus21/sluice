use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use xxhash_rust::xxh3::Xxh3;

const SHARDS: usize = 64;

/// What `Dedup::insert` found. `Pending` means the key is recorded but its batch is not acked yet.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Seen {
    New,
    Duplicate,
    Pending,
}

// ponytail: two generations cap memory at 1-2 windows of ids. Upgrade to a
// timestamped ring if the 2x overhang matters.
pub struct Dedup {
    shards: Box<[Mutex<Shard>]>,
    window: Duration,
}

/// Each key maps to whether it is committed (acked).
struct Shard {
    current: HashMap<u64, bool>,
    previous: HashMap<u64, bool>,
    rotated_at: Instant,
}

/// xxh3_64 over `tenant_id`, a 0xFF separator (never valid UTF-8, so the split is unambiguous), then `event_id`.
pub fn key(tenant_id: &str, event_id: &str) -> u64 {
    let mut h = Xxh3::new();
    h.update(tenant_id.as_bytes());
    h.update(&[0xFF]);
    h.update(event_id.as_bytes());
    h.digest()
}

impl Dedup {
    pub fn new(window: Duration) -> Self {
        let now = Instant::now();
        let shards = (0..SHARDS)
            .map(|_| {
                Mutex::new(Shard {
                    current: HashMap::new(),
                    previous: HashMap::new(),
                    rotated_at: now,
                })
            })
            .collect();
        Self { shards, window }
    }

    fn shard(&self, key: u64) -> MutexGuard<'_, Shard> {
        self.shards[key as usize % self.shards.len()]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Records a first sighting as uncommitted (`New`). Reports `Duplicate` or `Pending` for a known key.
    pub fn insert(&self, key: u64, now: Instant) -> Seen {
        let mut guard = self.shard(key);
        let shard = &mut *guard;
        let elapsed = now.saturating_duration_since(shard.rotated_at);
        if elapsed >= 2 * self.window {
            // Idle for 2+ windows: both generations are stale.
            shard.current.clear();
            shard.previous.clear();
            shard.rotated_at = now;
        } else if elapsed >= self.window {
            shard.previous = std::mem::take(&mut shard.current);
            shard.rotated_at = now;
        }
        if let Some(&committed) = shard.previous.get(&key).or_else(|| shard.current.get(&key)) {
            return if committed {
                Seen::Duplicate
            } else {
                Seen::Pending
            };
        }
        shard.current.insert(key, false);
        Seen::New
    }

    /// Marks a key as committed once its batch is acked.
    pub fn commit(&self, key: u64) {
        let mut guard = self.shard(key);
        let shard = &mut *guard;
        if let Some(committed) = shard
            .current
            .get_mut(&key)
            .or_else(|| shard.previous.get_mut(&key))
        {
            *committed = true;
        }
    }

    /// Undo an insert, so a client retry after a failed enqueue is not dropped.
    pub fn remove(&self, key: u64) {
        let mut guard = self.shard(key);
        guard.current.remove(&key);
        guard.previous.remove(&key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: Duration = Duration::from_secs(600);

    #[test]
    fn first_sighting_is_new() {
        let d = Dedup::new(W);
        assert_eq!(d.insert(key("acme", "a1"), Instant::now()), Seen::New);
    }

    #[test]
    fn sighting_before_commit_is_pending() {
        let d = Dedup::new(W);
        let now = Instant::now();
        let k = key("acme", "a1");
        assert_eq!(d.insert(k, now), Seen::New);
        assert_eq!(d.insert(k, now), Seen::Pending);
    }

    #[test]
    fn sighting_after_commit_is_duplicate() {
        let d = Dedup::new(W);
        let now = Instant::now();
        let k = key("acme", "a1");
        assert_eq!(d.insert(k, now), Seen::New);
        d.commit(k);
        assert_eq!(d.insert(k, now), Seen::Duplicate);
    }

    #[test]
    fn tenant_is_part_of_the_key() {
        assert_ne!(key("acme", "a1"), key("other", "a1"));
        let d = Dedup::new(W);
        let now = Instant::now();
        assert_eq!(d.insert(key("acme", "a1"), now), Seen::New);
        assert_eq!(d.insert(key("other", "a1"), now), Seen::New);
    }

    #[test]
    fn remove_makes_key_insertable_again() {
        let d = Dedup::new(W);
        let now = Instant::now();
        let k = key("acme", "a1");
        assert_eq!(d.insert(k, now), Seen::New);
        d.remove(k);
        assert_eq!(d.insert(k, now), Seen::New);
    }

    #[test]
    fn commit_survives_rotation_into_previous() {
        let d = Dedup::new(W);
        let t0 = Instant::now();
        let k = key("acme", "a1");
        assert_eq!(d.insert(k, t0), Seen::New);
        // Rotate while still uncommitted, then commit: it must count as committed.
        assert_eq!(d.insert(key("acme", "other"), t0 + W), Seen::New);
        d.commit(k);
        assert_eq!(d.insert(k, t0 + W), Seen::Duplicate);
    }

    #[test]
    fn remembers_between_one_and_two_windows() {
        let d = Dedup::new(W);
        let t0 = Instant::now();
        let k = key("acme", "a1");
        assert_eq!(d.insert(k, t0), Seen::New);
        d.commit(k);
        assert_eq!(
            d.insert(k, t0 + W + Duration::from_secs(1)),
            Seen::Duplicate
        );
        assert_eq!(d.insert(k, t0 + 2 * W + Duration::from_secs(1)), Seen::New);
    }

    #[test]
    fn long_idle_shard_forgets_everything() {
        let d = Dedup::new(W);
        let t0 = Instant::now();
        let k = key("acme", "a1");
        assert_eq!(d.insert(k, t0), Seen::New);
        d.commit(k);
        // First call after 5 idle windows: k is far older than 2 windows.
        assert_eq!(d.insert(k, t0 + 5 * W), Seen::New);
    }
}
