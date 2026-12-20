//! In-process cache backend.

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

/// In-memory cache implementation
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

    /// Create a new in-memory cache with a custom default TTL
    pub fn with_default_ttl(ttl: Duration) -> Self {
        Self::builder().default_ttl(ttl).build()
    }

    /// Configure capacity, eviction policy and default TTL.
    ///
    /// ```rust,ignore
    /// let cache = MemoryCache::builder()
    ///     .capacity(100_000)
    ///     .eviction(EvictionPolicy::Lru)
    ///     .build();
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

    /// Remember a value, executing the closure if not cached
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

    /// Snapshot in-memory cache operation counters.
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CacheError;

    #[tokio::test]
    async fn test_set_and_get() {
        let cache = MemoryCache::new();

        cache.set("key1", &"value1", None).await.unwrap();
        let value: Option<String> = cache.get("key1").await.unwrap();

        assert_eq!(value, Some("value1".to_string()));
    }

    #[tokio::test]
    async fn test_expiration() {
        let cache = MemoryCache::new();

        cache.set("key1", &"value1", Some(Duration::from_millis(100))).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        let value: Option<String> = cache.get("key1").await.unwrap();
        assert_eq!(value, None);
    }

    #[tokio::test]
    async fn test_expired_entry_evicts_lazily() {
        let cache = MemoryCache::new();

        cache.set("short", &"v", Some(Duration::from_millis(20))).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Expired reads miss and remove the entry without scanning the store.
        let value: Option<String> = cache.get("short").await.unwrap();
        assert_eq!(value, None);
        assert_eq!(cache.len().await, 0);

        // Live entries are unaffected by neighboring expiries.
        cache.set("live", &"v", None).await.unwrap();
        assert!(cache.exists("live").await.unwrap());
    }

    #[tokio::test]
    async fn test_remember() {
        let cache = MemoryCache::new();
        let mut call_count = 0;

        let value = cache.remember("key1", Duration::from_secs(60), || async {
            call_count += 1;
            Ok::<_, CacheError>("computed".to_string())
        }).await.unwrap();

        assert_eq!(value, "computed");
        assert_eq!(call_count, 1);

        // Second call should use cache
        let value2 = cache.remember("key1", Duration::from_secs(60), || async {
            call_count += 1;
            Ok::<_, CacheError>("computed".to_string())
        }).await.unwrap();

        assert_eq!(value2, "computed");
        assert_eq!(call_count, 1); // Should not increment
    }

    #[tokio::test]
    async fn test_reject_empty_key() {
        let cache = MemoryCache::new();
        let result = cache.set("", &"value", None).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_reject_zero_ttl() {
        let cache = MemoryCache::new();
        let result = cache
            .set("k", &"value", Some(Duration::from_secs(0)))
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_memory_cache_stats() {
        let cache = MemoryCache::new();
        cache.set("k", &"v", None).await.expect("set");
        let _v: Option<String> = cache.get("k").await.expect("get");
        let _missing: Option<String> = cache.get("missing").await.expect("get");
        cache.delete("k").await.expect("delete");

        let stats = cache.stats();
        assert_eq!(stats.sets, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.deletes, 1);
        assert_eq!(stats.evictions, 0);
    }

    #[tokio::test]
    async fn default_capacity_is_a_ceiling() {
        let cache = MemoryCache::new();
        for i in 0..(DEFAULT_CAPACITY + 5_000) {
            cache.set(&format!("key:{i}"), &"v", None).await.expect("set");
        }

        assert_eq!(cache.len().await, DEFAULT_CAPACITY);
        assert!(!cache.exists("key:0").await.unwrap(), "the cold key went");
        assert!(cache.exists("key:14999").await.unwrap(), "the newest stayed");
        assert_eq!(cache.stats().evictions, 5_000);
    }

    #[tokio::test]
    async fn capacity_and_policy_are_configurable() {
        let cache = MemoryCache::builder()
            .capacity(4)
            .eviction(EvictionPolicy::Fifo)
            .default_ttl(Duration::from_secs(30))
            .build();
        assert_eq!(cache.capacity(), 4);

        for i in 0..100 {
            cache.set(&format!("k{i}"), &i, None).await.expect("set");
        }
        assert_eq!(cache.len().await, 4);
        let newest: Option<u32> = cache.get("k99").await.expect("get");
        assert_eq!(newest, Some(99));
    }

    #[tokio::test]
    async fn a_read_entry_outlives_a_cold_one() {
        let cache = MemoryCache::builder().capacity(3).build();
        for k in ["a", "b", "c"] {
            cache.set(k, &"v", None).await.expect("set");
        }
        let _hot: Option<String> = cache.get("a").await.expect("get");
        cache.set("d", &"v", None).await.expect("set");

        assert!(cache.exists("a").await.unwrap(), "read gave it a second chance");
        assert!(!cache.exists("b").await.unwrap());
    }

    #[tokio::test]
    async fn a_reset_ttl_survives_the_sweep() {
        let cache = MemoryCache::builder().capacity(1_000).build();
        cache.set("k", &"v", Some(Duration::from_millis(30))).await.expect("set");
        cache.set("k", &"v", Some(Duration::from_secs(300))).await.expect("set");
        tokio::time::sleep(Duration::from_millis(60)).await;

        for i in 0..200 {
            cache.set(&format!("filler{i}"), &"v", None).await.expect("set");
        }
        let value: Option<String> = cache.get("k").await.expect("get");
        assert_eq!(value.as_deref(), Some("v"), "the stale deadline was ignored");
    }
}
