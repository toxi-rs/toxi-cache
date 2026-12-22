//! Bounded store behind [`MemoryCache`](crate::MemoryCache).

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// How a full cache picks the entry to drop.
///
/// ```rust
/// use toxi_cache::{Cache, EvictionPolicy, MemoryCache};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let cache = MemoryCache::builder().capacity(3).build();
/// for k in ["a", "b", "c"] {
///     cache.set(k, &"v", None).await?;
/// }
///
/// let _hot: Option<String> = cache.get("a").await?;
/// cache.set("d", &"v", None).await?;
///
/// assert!(cache.exists("a").await?, "the read gave it a second chance");
/// assert!(!cache.exists("b").await?, "the cold one went instead");
/// # Ok(())
/// # }
/// ```
///
/// `#[non_exhaustive]`, so match with a `_` arm.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum EvictionPolicy {
    /// CLOCK second chance. Each entry carries a reference bit that a read
    /// sets; the eviction scan clears bits and drops the first entry it finds
    /// with the bit already clear. Approximates least recently used, and
    /// because the bit is atomic a read never needs the write lock.
    #[default]
    Lru,
    /// Insertion order, oldest first. Reads do not protect an entry.
    Fifo,
}

/// A value and when it dies.
pub(crate) struct Entry {
    pub(crate) data: Vec<u8>,
    pub(crate) expires_at: Option<Instant>,
    /// Which `set` wrote this, so a stale deadline cannot kill a newer value.
    generation: u64,
    referenced: AtomicBool,
}

impl Entry {
    pub(crate) fn is_expired(&self) -> bool {
        self.expires_at.is_some_and(|t| Instant::now() > t)
    }

    /// Set the CLOCK reference bit. Takes `&self`: this is the read path.
    pub(crate) fn touch(&self) {
        self.referenced.store(true, Ordering::Relaxed);
    }
}

struct Deadline {
    at: Instant,
    generation: u64,
    key: Arc<str>,
}

impl Ord for Deadline {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.at
            .cmp(&other.at)
            .then_with(|| self.generation.cmp(&other.generation))
    }
}
impl PartialOrd for Deadline {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Deadline {
    fn eq(&self, other: &Self) -> bool {
        self.at == other.at && self.generation == other.generation
    }
}
impl Eq for Deadline {}

/// Deadlines popped by one sweep. A write adds at most one, so this keeps up
/// with any insert rate while costing a bounded amount of work per call.
const SWEEP_BUDGET: usize = 64;

pub(crate) struct Store {
    map: HashMap<Arc<str>, Entry>,
    /// CLOCK hand order. Holds keys that may already be gone; those are
    /// skipped on eviction and dropped when the ring is compacted.
    ring: VecDeque<Arc<str>>,
    deadlines: BinaryHeap<std::cmp::Reverse<Deadline>>,
    capacity: usize,
    policy: EvictionPolicy,
    next_generation: u64,
}

impl Store {
    pub(crate) fn new(capacity: usize, policy: EvictionPolicy) -> Self {
        Self {
            map: HashMap::new(),
            ring: VecDeque::new(),
            deadlines: BinaryHeap::new(),
            capacity: capacity.max(1),
            policy,
            next_generation: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    pub(crate) fn lookup(&self, key: &str) -> Option<&Entry> {
        self.map.get(key)
    }

    /// Insert or replace, evicting if the cache is full. Returns how many
    /// entries were evicted to make room.
    pub(crate) fn insert(
        &mut self,
        key: &str,
        data: Vec<u8>,
        expires_at: Option<Instant>,
    ) -> u64 {
        self.sweep_expired(SWEEP_BUDGET);

        let generation = self.next_generation;
        self.next_generation += 1;

        let mut evicted = 0;
        let existing = self.map.get_key_value(key).map(|(k, _)| k.clone());
        let shared = match existing {
            // Replacing: the ring already names this key, and reusing the
            // stored Arc keeps one allocation for all three structures.
            Some(k) => k,
            None => {
                while self.map.len() >= self.capacity && self.evict_one() {
                    evicted += 1;
                }
                let k: Arc<str> = Arc::from(key);
                self.ring.push_back(Arc::clone(&k));
                k
            }
        };

        if let Some(at) = expires_at {
            self.deadlines.push(std::cmp::Reverse(Deadline {
                at,
                generation,
                key: Arc::clone(&shared),
            }));
        }
        self.map.insert(
            shared,
            Entry {
                data,
                expires_at,
                generation,
                referenced: AtomicBool::new(false),
            },
        );
        self.compact();
        evicted
    }

    pub(crate) fn remove(&mut self, key: &str) {
        self.map.remove(key);
        self.compact();
    }

    /// Drop every key under `prefix`, leaving the rest.
    pub(crate) fn remove_prefix(&mut self, prefix: &str) {
        self.map.retain(|k, _| !k.starts_with(prefix));
        self.compact();
    }

    pub(crate) fn clear(&mut self) {
        self.map.clear();
        self.ring.clear();
        self.deadlines.clear();
    }

    /// Drop entries whose deadline has passed, at most `budget` of them.
    ///
    /// Only entries that are actually due are looked at, so the cost is the
    /// number of expiries rather than the size of the store.
    pub(crate) fn sweep_expired(&mut self, budget: usize) {
        let now = Instant::now();
        for _ in 0..budget {
            let due = matches!(self.deadlines.peek(), Some(std::cmp::Reverse(d)) if d.at <= now);
            if !due {
                break;
            }
            let std::cmp::Reverse(d) = self.deadlines.pop().expect("peeked");
            // A key re-set with a new TTL has a newer generation, so its
            // stale deadline is dropped instead of killing the live value.
            if self.map.get(&d.key).is_some_and(|e| e.generation == d.generation) {
                self.map.remove(&d.key);
            }
        }
    }

    fn evict_one(&mut self) -> bool {
        let mut chances = self.ring.len() + 1;
        while let Some(key) = self.ring.pop_front() {
            let Some(entry) = self.map.get(&key) else {
                continue; // ring slot for a key that is already gone
            };
            if self.policy == EvictionPolicy::Lru
                && chances > 0
                && entry.referenced.swap(false, Ordering::Relaxed)
            {
                chances -= 1;
                self.ring.push_back(key);
                continue;
            }
            self.map.remove(&key);
            return true;
        }
        false
    }

    /// Drop ring slots and deadlines that no longer name a live entry.
    ///
    /// Both grow by at most one per write and shrink only here, so the
    /// threshold is set above the live size: each compaction is linear in
    /// what it clears but cannot run again until as many writes have passed.
    fn compact(&mut self) {
        let slack = 2 * self.map.len() + 64;
        if self.ring.len() > slack {
            let map = &self.map;
            self.ring.retain(|k| map.contains_key(k));
        }
        if self.deadlines.len() > slack {
            let map = &self.map;
            let mut kept = std::mem::take(&mut self.deadlines).into_vec();
            kept.retain(|std::cmp::Reverse(d)| {
                map.get(&d.key).is_some_and(|e| e.generation == d.generation)
            });
            self.deadlines = BinaryHeap::from(kept);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn put(store: &mut Store, key: &str, ttl: Option<Duration>) -> u64 {
        store.insert(key, key.as_bytes().to_vec(), ttl.map(|d| Instant::now() + d))
    }

    #[test]
    fn capacity_is_a_ceiling() {
        let mut store = Store::new(8, EvictionPolicy::Lru);
        for i in 0..1_000 {
            put(&mut store, &format!("k{i}"), None);
        }
        assert_eq!(store.len(), 8);
    }

    #[test]
    fn clock_keeps_the_entry_that_was_read() {
        let mut store = Store::new(3, EvictionPolicy::Lru);
        for k in ["a", "b", "c"] {
            put(&mut store, k, None);
        }
        store.lookup("a").expect("a is live").touch();
        put(&mut store, "d", None);

        assert!(store.lookup("a").is_some(), "referenced entry survives");
        assert!(store.lookup("b").is_none(), "unreferenced entry goes first");
    }

    #[test]
    fn fifo_ignores_reads() {
        let mut store = Store::new(3, EvictionPolicy::Fifo);
        for k in ["a", "b", "c"] {
            put(&mut store, k, None);
        }
        store.lookup("a").expect("a is live").touch();
        put(&mut store, "d", None);
        assert!(store.lookup("a").is_none());
    }

    #[test]
    fn a_stale_deadline_does_not_kill_a_reset_key() {
        let mut store = Store::new(64, EvictionPolicy::Lru);
        put(&mut store, "k", Some(Duration::from_millis(1)));
        put(&mut store, "k", Some(Duration::from_secs(300)));
        std::thread::sleep(Duration::from_millis(20));

        store.sweep_expired(64);
        assert!(store.lookup("k").is_some(), "the new TTL wins");
    }

    #[test]
    fn sweep_drops_only_what_is_due() {
        let mut store = Store::new(1_000, EvictionPolicy::Lru);
        for i in 0..100 {
            put(&mut store, &format!("short{i}"), Some(Duration::from_millis(1)));
        }
        put(&mut store, "long", Some(Duration::from_secs(300)));
        std::thread::sleep(Duration::from_millis(20));

        store.sweep_expired(64);
        assert_eq!(store.len(), 37, "budget bounds one sweep: 100 + 1 - 64");
        store.sweep_expired(64);
        assert_eq!(store.len(), 1);
        assert!(store.lookup("long").is_some());
    }

    #[test]
    fn bookkeeping_does_not_outgrow_the_store() {
        let mut store = Store::new(16, EvictionPolicy::Lru);
        for i in 0..10_000 {
            put(&mut store, &format!("k{i}"), Some(Duration::from_secs(300)));
            store.remove(&format!("k{i}"));
        }
        assert!(store.ring.len() <= 2 * store.len() + 64, "ring: {}", store.ring.len());
        assert!(store.deadlines.len() <= 2 * store.len() + 64);
    }
}
