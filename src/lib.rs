//! # Toxi Cache
//!
//! Multi-backend caching for Toxi applications.
//!
//! Provides an async `Cache` trait with in-memory and Redis implementations.
//! Supports TTL-based expiration, namespace isolation, and cache statistics.
//!
//! ## Backends
//!
//! | Backend     | Module    | Use Case                              |
//! |-------------|-----------|----------------------------------------|
//! | Memory      | Default   | Development, single-instance apps      |
//! | Redis       | [`redis`] | Distributed caching, multi-instance    |
//!
//! ## Quick Start
//!
//! ```rust,ignore
//! use toxi_cache::{Cache, MemoryCache};
//!
//! let cache = MemoryCache::new();
//! cache.set("key", "value", Duration::from_secs(60)).await?;
//! let value: Option<String> = cache.get("key").await?;
//! ```
//!
//! [`MemoryCache`] holds [`DEFAULT_CAPACITY`] entries and evicts to stay
//! there. Pick your own ceiling and policy with the builder:
//!
//! ```rust,ignore
//! use toxi_cache::{EvictionPolicy, MemoryCache};
//!
//! let cache = MemoryCache::builder()
//!     .capacity(50_000)
//!     .eviction(EvictionPolicy::Lru)
//!     .build();
//! ```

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
}

/// Cache result type alias
pub type Result<T> = std::result::Result<T, CacheError>;

/// Cache trait
#[async_trait]
pub trait Cache: Send + Sync {
    /// Retrieve a value from the cache by key
    async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de> + Send;

    /// Store a value in the cache with an optional TTL
    async fn set<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> Result<()>
    where
        T: Serialize + Send + Sync;

    /// Delete a key from the cache
    async fn delete(&self, key: &str) -> Result<()>;

    /// Check if a key exists in the cache
    async fn exists(&self, key: &str) -> Result<bool>;

    /// Clear all entries from the cache
    async fn flush(&self) -> Result<()>;
}

/// Cache operation statistics
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Number of cache hits
    pub hits: u64,
    /// Number of cache misses
    pub misses: u64,
    /// Number of cache set operations
    pub sets: u64,
    /// Number of cache delete operations
    pub deletes: u64,
    /// Number of entries dropped to stay inside the capacity
    pub evictions: u64,
}

/// Namespaced cache wrapper to prevent key collisions across domains.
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

    async fn flush(&self) -> Result<()> {
        self.inner.flush().await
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
