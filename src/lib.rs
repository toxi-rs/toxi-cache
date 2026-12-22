//! # Toxi Cache
//!
//! An async [`Cache`] trait with two backends: [`MemoryCache`], in process
//! and bounded, and [`RedisCache`], shared and persistent. Values go
//! through serde, so you get back the type you put in.
//!
//! The [README] is the tutorial. This page is the map.
//!
//! [README]: https://github.com/toxi-rs/toxi-cache/blob/main/README.md
//!
//! ```rust
//! use std::time::Duration;
//! use toxi_cache::{Cache, MemoryCache};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let cache = MemoryCache::new();
//! cache.set("user:1", &"Alice", Some(Duration::from_secs(60))).await?;
//!
//! let user: Option<String> = cache.get("user:1").await?;
//! assert_eq!(user.as_deref(), Some("Alice"));
//! # Ok(())
//! # }
//! ```
//!
//! ## Backends
//!
//! | Backend | Shared between processes | Survives a restart | Bounded |
//! |---------|--------------------------|--------------------|---------|
//! | [`MemoryCache`] | No | No | [`DEFAULT_CAPACITY`] entries, then it evicts |
//! | [`RedisCache`] | Yes | Redis durability | By Redis `maxmemory` |
//!
//! [`MemoryCache`] holds [`DEFAULT_CAPACITY`] entries and evicts to stay
//! there, because cache keys usually come from somewhere a user can reach.
//! Pick your own ceiling and policy with the builder:
//!
//! ```rust
//! use toxi_cache::{EvictionPolicy, MemoryCache};
//!
//! # fn main() {
//! let cache = MemoryCache::builder()
//!     .capacity(50_000)
//!     .eviction(EvictionPolicy::Lru)
//!     .build();
//! # let _ = cache;
//! # }
//! ```
//!
//! ## Things that are easy to miss
//!
//! - `None` for a TTL means the backend's default, one hour on both, not
//!   "no expiry". [`MemoryCacheBuilder::without_default_ttl`] changes that.
//! - A TTL of `Some(Duration::ZERO)` is [`CacheError::InvalidTtl`].
//! - [`Cache`] is not object safe: `get` and `set` are generic over the
//!   value, so there is no `dyn Cache`. Take `&C where C: Cache`.
//! - [`MemoryCache::remember`] is on the type, not the trait, and is the
//!   only thing here that stops a herd of concurrent misses recomputing
//!   the same cold key at once.
//! - [`RedisCache::flush`] is `FLUSHDB`, which empties the whole database.
//! - [`CacheStats`] comes from [`MemoryCache`] only.
//!
//! Caching whole HTTP responses is `toxi-middleware`'s `CacheLayer`, not
//! this crate.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

mod memory;
mod store;

/// Redis cache backend.
pub mod redis;

/// Re-export of [`RedisCache`].
pub use crate::redis::RedisCache;

pub use crate::memory::{EvictionPolicy, MemoryCache, MemoryCacheBuilder, DEFAULT_CAPACITY};

/// Cache errors.
#[derive(Debug, Error)]
pub enum CacheError {
    /// Invalid cache key.
    #[error("invalid cache key: {0}")]
    InvalidKey(String),
    /// Invalid TTL (must be greater than zero)
    #[error("invalid TTL: duration must be greater than zero")]
    InvalidTtl,
    /// Serialization/deserialization error
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    /// Redis error
    #[error("redis error: {0}")]
    Redis(#[from] ::redis::RedisError),
    /// The backend cannot do what was asked of it.
    #[error("unsupported: {0}")]
    Unsupported(String),
}

/// Cache result type alias
pub type Result<T> = std::result::Result<T, CacheError>;

/// What every cache backend can do.
///
/// Implemented here by [`MemoryCache`] and [`RedisCache`], and meant to be
/// implemented outside this crate too.
///
/// # Not object safe
///
/// `get` and `set` are generic over the value type, so there is no
/// `dyn Cache`. Take a cache by generic parameter:
///
/// ```rust
/// use toxi_cache::{Cache, MemoryCache, Result};
///
/// async fn warm<C: Cache>(cache: &C) -> Result<()> {
///     cache.set("warm", &true, None).await
/// }
/// # #[tokio::main]
/// # async fn main() -> Result<()> { warm(&MemoryCache::new()).await }
/// ```
///
/// For dynamic dispatch, put the choice in an enum and implement this once
/// for the enum, or define an object-safe trait of your own over bytes and
/// do the serde at the edge.
///
/// # What an implementation owes a caller
///
/// So that swapping backends changes nothing but the constructor:
///
/// - Refuse the same keys and TTLs: see [`CacheError::InvalidKey`] and
///   [`CacheError::InvalidTtl`].
/// - A value that will not deserialise into `T` is [`CacheError::Serde`],
///   not `Ok(None)`. The bytes were there.
/// - Say what `None` for a TTL means. Both backends here read it as a
///   default TTL of one hour.
/// - Never hand back a value whose TTL has passed, sweep or no sweep.
#[async_trait]
pub trait Cache: Send + Sync {
    /// Read a key.
    ///
    /// `Ok(None)` is a miss, which includes an entry whose TTL has
    /// passed. A value that will not deserialise into `T` is an error.
    async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de> + Send;

    /// Write a key, replacing whatever was there.
    ///
    /// `ttl` of `None` takes the backend's default, which is one hour on
    /// both backends here, not "no expiry". `Some(Duration::ZERO)` is
    /// [`CacheError::InvalidTtl`].
    async fn set<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> Result<()>
    where
        T: Serialize + Send + Sync;

    /// Drop a key. Not an error if it was not there.
    async fn delete(&self, key: &str) -> Result<()>;

    /// Whether a live entry is under this key. An expired one is `false`.
    async fn exists(&self, key: &str) -> Result<bool>;

    /// Drop everything.
    ///
    /// On [`RedisCache`] this is `FLUSHDB`, which empties the whole Redis
    /// database rather than only the keys this cache wrote.
    async fn flush(&self) -> Result<()>;

    /// Drop every key under `prefix`, leaving the rest.
    ///
    /// This is what [`NamespacedCache::flush`] calls, so a backend that
    /// does not implement it refuses rather than clearing everything. A
    /// namespace is a promise that the rest of the store is someone
    /// else's.
    async fn flush_prefix(&self, prefix: &str) -> Result<()> {
        let _ = prefix;
        Err(CacheError::Unsupported(
            "this backend cannot clear one namespace".to_string(),
        ))
    }
}

/// Counters from a [`MemoryCache`]. See [`MemoryCache::stats`].
///
/// ```rust
/// use toxi_cache::{Cache, CacheStats, MemoryCache};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let cache = MemoryCache::new();
/// cache.set("k", &"v", None).await?;
/// let _hit: Option<String> = cache.get("k").await?;
/// let _miss: Option<String> = cache.get("absent").await?;
/// cache.delete("k").await?;
///
/// assert_eq!(
///     cache.stats(),
///     CacheStats { hits: 1, misses: 1, sets: 1, deletes: 1, evictions: 0 },
/// );
/// # Ok(())
/// # }
/// ```
///
/// [`RedisCache`] has none of this. Redis keeps its own, and `INFO stats`
/// is the honest source for a store several processes are writing to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// `get` calls that found a live entry.
    pub hits: u64,
    /// `get` calls that found nothing, or found an expired entry.
    pub misses: u64,
    /// `set` calls that stored a value.
    pub sets: u64,
    /// `delete` calls, whether or not the key was there.
    pub deletes: u64,
    /// Entries dropped to stay inside the capacity.
    ///
    /// Only the capacity: an entry that expired is not an eviction. Zero
    /// means the working set fits. A number climbing steadily with traffic
    /// means it does not, and the hit rate will not improve however much
    /// traffic you send.
    pub evictions: u64,
}

/// Prefixes every key with `<namespace>:`, so two subsystems can share one
/// Redis without colliding.
///
/// ```rust
/// use toxi_cache::{Cache, MemoryCache, NamespacedCache};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let users = NamespacedCache::new("users", MemoryCache::new());
/// users.set("1", &"Alice", None).await?;
///
/// let got: Option<String> = users.get("1").await?;
/// assert_eq!(got.as_deref(), Some("Alice"));
/// # Ok(())
/// # }
/// ```
///
/// `get`, `set`, `delete` and `exists` are prefixed, and so is `flush`,
/// which clears this namespace and leaves the rest of the store alone.
pub struct NamespacedCache<C> {
    namespace: String,
    inner: C,
}

impl<C> NamespacedCache<C> {
    /// Create a new namespaced cache wrapping an inner cache backend
    pub fn new(namespace: impl Into<String>, inner: C) -> Self {
        Self {
            namespace: namespace.into(),
            inner,
        }
    }

    fn key(&self, key: &str) -> String {
        format!("{}:{}", self.namespace, key)
    }
}

#[async_trait]
impl<C: Cache> Cache for NamespacedCache<C> {
    async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de> + Send,
    {
        self.inner.get(&self.key(key)).await
    }

    async fn set<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> Result<()>
    where
        T: Serialize + Send + Sync,
    {
        self.inner.set(&self.key(key), value, ttl).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(&self.key(key)).await
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(&self.key(key)).await
    }

    /// Clears this namespace only. The rest of the store belongs to
    /// whoever else is using it.
    async fn flush(&self) -> Result<()> {
        self.inner.flush_prefix(&format!("{}:", self.namespace)).await
    }

    async fn flush_prefix(&self, prefix: &str) -> Result<()> {
        self.inner.flush_prefix(&self.key(prefix)).await
    }
}

pub(crate) fn validate_cache_key(key: &str) -> Result<()> {
    if key.trim().is_empty() {
        return Err(CacheError::InvalidKey(
            "key cannot be empty".to_string(),
        ));
    }
    if key.chars().any(char::is_control) {
        return Err(CacheError::InvalidKey(
            "key cannot contain control characters".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_ttl(ttl: Option<Duration>) -> Result<()> {
    if matches!(ttl, Some(d) if d.is_zero()) {
        return Err(CacheError::InvalidTtl);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_namespaced_cache_prefixes_keys() {
        let base = MemoryCache::new();
        let scoped = NamespacedCache::new("users", base);

        scoped.set("1", &"Alice", None).await.expect("set");
        let value: Option<String> = scoped.get("1").await.expect("get");
        assert_eq!(value.as_deref(), Some("Alice"));
    }

    #[test]
    fn test_validate_rejects_control_characters() {
        assert!(validate_cache_key("a\nb").is_err());
        assert!(validate_cache_key("  ").is_err());
        assert!(validate_cache_key("users:1").is_ok());
    }
}

/// The README is compiled by `cargo test --doc`, so an example that stops
/// compiling fails the build rather than the reader.
#[cfg(doctest)]
mod prose {
    #[doc = include_str!("../README.md")]
    pub struct Readme;

    #[doc = include_str!("../docs/writing-a-backend.md")]
    pub struct WritingABackend;
}
