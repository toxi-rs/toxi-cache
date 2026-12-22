//! The in-process backend: [`MemoryCache`], bounded and TTL aware.
//!
//! Holds [`DEFAULT_CAPACITY`] entries unless told otherwise and evicts to
//! stay there, by [`EvictionPolicy`]. Expiry is lazy on read plus a
//! bounded sweep per write, so no single operation pays for the size of
//! the store.
//!
//! Eviction and expiry are different things and are counted separately:
//! [`CacheStats::evictions`](crate::CacheStats::evictions) counts only
//! entries the capacity pushed out.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

use crate::store::Store;
use crate::{validate_cache_key, validate_ttl, Cache, CacheStats, Result};

pub use crate::store::EvictionPolicy;

/// Entries a [`MemoryCache`] holds unless told otherwise.
///
/// Sized for the computed values this cache is meant for. Raise it with
/// [`MemoryCache::builder`] when the working set is genuinely larger.
pub const DEFAULT_CAPACITY: usize = 10_000;

/// A bounded in-process cache.
///
/// In this process only: not shared between workers behind a load
/// balancer, and gone on restart. Use it for computed values you can
/// afford to recompute, not for sessions behind more than one instance.
///
/// ```rust
/// use std::time::Duration;
/// use toxi_cache::{Cache, EvictionPolicy, MemoryCache};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let cache = MemoryCache::builder()
///     .capacity(100_000)
///     .eviction(EvictionPolicy::Lru)
///     .default_ttl(Duration::from_secs(300))
///     .build();
///
/// cache.set("user:1", &"Alice", None).await?;
/// assert_eq!(cache.len().await, 1);
///
/// let user: Option<String> = cache.get("user:1").await?;
/// assert_eq!(user.as_deref(), Some("Alice"));
/// assert_eq!(cache.stats().hits, 1);
/// # Ok(())
/// # }
/// ```
///
/// # The bound is a count of entries, not of bytes
///
/// [`DEFAULT_CAPACITY`] is 10,000. That is a few megabytes of small values
/// and a great deal more of large ones, so set the capacity to match the
/// shape of what you are storing. Without any ceiling, a key space a
/// caller can reach is a memory leak with a denial of service on the end
/// of it.
///
/// # remember
///
/// [`MemoryCache::remember`] is the read-through path, and the only thing
/// here that keeps a herd of concurrent misses from recomputing the same
/// cold key at once.
pub struct MemoryCache {
    store: Arc<RwLock<Store>>,
    default_ttl: Option<Duration>,
    capacity: usize,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
    sets: Arc<AtomicU64>,
    deletes: Arc<AtomicU64>,
    evictions: Arc<AtomicU64>,
    /// One gate per key being computed, so a miss is computed once.
    inflight: Arc<RwLock<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
}

/// Builder for a [`MemoryCache`] with a chosen capacity, eviction policy and
/// default TTL.
#[derive(Debug, Clone)]
pub struct MemoryCacheBuilder {
    capacity: usize,
    policy: EvictionPolicy,
    default_ttl: Option<Duration>,
}

impl MemoryCacheBuilder {
    /// Entries to hold before eviction starts. Zero is read as one.
    pub fn capacity(mut self, entries: usize) -> Self {
        self.capacity = entries.max(1);
        self
    }

    /// Which entry a full cache drops.
    pub fn eviction(mut self, policy: EvictionPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// TTL applied when a `set` passes `None`.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.default_ttl = Some(ttl);
        self
    }

    /// Keep entries written with `None` until they are evicted.
    pub fn without_default_ttl(mut self) -> Self {
        self.default_ttl = None;
        self
    }

    /// Build the cache.
    pub fn build(self) -> MemoryCache {
        MemoryCache {
            store: Arc::new(RwLock::new(Store::new(self.capacity, self.policy))),
            default_ttl: self.default_ttl,
            capacity: self.capacity,
            hits: Arc::new(AtomicU64::new(0)),
            misses: Arc::new(AtomicU64::new(0)),
            sets: Arc::new(AtomicU64::new(0)),
            deletes: Arc::new(AtomicU64::new(0)),
            evictions: Arc::new(AtomicU64::new(0)),
            inflight: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for MemoryCacheBuilder {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_CAPACITY,
            policy: EvictionPolicy::default(),
            default_ttl: Some(Duration::from_secs(3600)),
        }
    }
}

impl MemoryCache {
    /// Create a new in-memory cache holding [`DEFAULT_CAPACITY`] entries,
    /// evicting by [`EvictionPolicy::Lru`], with a default TTL of one hour
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// The same, with another TTL for writes that pass `None`.
    pub fn with_default_ttl(ttl: Duration) -> Self {
        Self::builder().default_ttl(ttl).build()
    }

    /// Configure capacity, eviction policy and default TTL.
    ///
    /// ```rust
    /// use toxi_cache::{EvictionPolicy, MemoryCache};
    ///
    /// # fn main() {
    /// let cache = MemoryCache::builder()
    ///     .capacity(100_000)
    ///     .eviction(EvictionPolicy::Lru)
    ///     .build();
    /// assert_eq!(cache.capacity(), 100_000);
    ///
    /// // None on a set then means no expiry, rather than one hour.
    /// let forever = MemoryCache::builder().without_default_ttl().build();
    /// # let _ = forever;
    /// # }
    /// ```
    pub fn builder() -> MemoryCacheBuilder {
        MemoryCacheBuilder::default()
    }

    /// Entries this cache holds before it evicts.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Entries held right now.
    pub async fn len(&self) -> usize {
        self.store.read().await.len()
    }

    /// Whether the cache is holding nothing.
    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    /// Read through: the cached value, or compute it, store it and return it.
    ///
    /// One computation per key, however many callers arrive at a cold key
    /// at once. That is the reason to use this over `get` then `set`:
    /// without it, the moment a hot key expires every request in flight
    /// recomputes it together and whatever the cache was put in front of
    /// takes the full unthrottled load.
    ///
    /// ```rust
    /// use std::sync::atomic::{AtomicU64, Ordering};
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use toxi_cache::{CacheError, MemoryCache};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let cache = Arc::new(MemoryCache::new());
    /// let calls = Arc::new(AtomicU64::new(0));
    ///
    /// let mut waiting = Vec::new();
    /// for _ in 0..64 {
    ///     let cache = cache.clone();
    ///     let calls = calls.clone();
    ///     waiting.push(tokio::spawn(async move {
    ///         cache.remember("report", Duration::from_secs(60), || async move {
    ///             calls.fetch_add(1, Ordering::Relaxed);
    ///             tokio::time::sleep(Duration::from_millis(50)).await;
    ///             Ok::<_, CacheError>("expensive".to_string())
    ///         }).await
    ///     }));
    /// }
    /// for task in waiting {
    ///     task.await??;
    /// }
    ///
    /// assert_eq!(calls.load(Ordering::Relaxed), 1);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Callers that arrive while a key is being computed wait for that one
    /// computation and read its result. If it fails they take their turn
    /// rather than all retrying together.
    ///
    /// The TTL is required and must be non-zero, since this has to write
    /// something.
    pub async fn remember<T, F, Fut>(&self, key: &str, ttl: Duration, f: F) -> Result<T>
    where
        T: Serialize + for<'de> Deserialize<'de> + Send + Sync,
        F: FnOnce() -> Fut + Send,
        Fut: std::future::Future<Output = Result<T>> + Send,
    {
        validate_cache_key(key)?;
        validate_ttl(Some(ttl))?;

        if let Some(value) = self.get::<T>(key).await? {
            return Ok(value);
        }

        // One computation per key. Without this, every request that arrives
        // while a cold key is being filled runs the closure too, so the
        // moment a hot key expires the thing behind the cache takes the
        // full unthrottled load it was put there to absorb.
        let gate = {
            let mut inflight = self.inflight.write().await;
            inflight
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let _held = gate.lock().await;

        // The task that held the gate may have filled it.
        if let Some(value) = self.get::<T>(key).await? {
            self.inflight.write().await.remove(key);
            return Ok(value);
        }

        let computed = f().await;
        // Drop the gate's entry either way: a waiter still holding the same
        // Arc rechecks the cache, and one arriving later finds the value.
        self.inflight.write().await.remove(key);
        let value = computed?;
        self.set(key, &value, Some(ttl)).await?;
        Ok(value)
    }

    /// A snapshot of the counters. See [`CacheStats`].
    ///
    /// `stats().evictions` is the one to watch: it counts entries the
    /// capacity pushed out, never entries that expired, so a number
    /// climbing with traffic means the working set is larger than the
    /// capacity.
    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            sets: self.sets.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    /// Reset cache operation counters.
    pub fn reset_stats(&self) {
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.sets.store(0, Ordering::Relaxed);
        self.deletes.store(0, Ordering::Relaxed);
        self.evictions.store(0, Ordering::Relaxed);
    }
}

impl Default for MemoryCache {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Cache for MemoryCache {
    async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de> + Send,
    {
        validate_cache_key(key)?;
        let store = self.store.read().await;

        let Some(entry) = store.lookup(key) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        if !entry.is_expired() {
            entry.touch();
            let value: T = serde_json::from_slice(&entry.data)?;
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(value));
        }
        drop(store);

        // Lazy eviction of the single expired entry. The write lock is
        // rechecked because a concurrent task may have replaced the entry
        // after the read lock was released.
        let mut store = self.store.write().await;
        if store.lookup(key).map(|e| e.is_expired()).unwrap_or(false) {
            store.remove(key);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }

    async fn set<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> Result<()>
    where
        T: Serialize + Send + Sync,
    {
        validate_cache_key(key)?;
        validate_ttl(ttl)?;
        let data = serde_json::to_vec(value)?;
        let expires_at = ttl.or(self.default_ttl).map(|d| Instant::now() + d);

        let mut store = self.store.write().await;
        let evicted = store.insert(key, data, expires_at);
        drop(store);

        self.sets.fetch_add(1, Ordering::Relaxed);
        if evicted > 0 {
            self.evictions.fetch_add(evicted, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        validate_cache_key(key)?;
        let mut store = self.store.write().await;
        store.remove(key);
        self.deletes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        validate_cache_key(key)?;
        let store = self.store.read().await;
        Ok(store.lookup(key).map(|e| !e.is_expired()).unwrap_or(false))
    }

    async fn flush(&self) -> Result<()> {
        let mut store = self.store.write().await;
        store.clear();
        Ok(())
    }

    async fn flush_prefix(&self, prefix: &str) -> Result<()> {
        let mut store = self.store.write().await;
        store.remove_prefix(prefix);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
