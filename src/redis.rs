//! The Redis backend. Shared between processes, and it outlives them.
//!
//! Values are stored as serde JSON strings, so what is in Redis is
//! readable from anything that can parse JSON. One multiplexed connection
//! is established lazily and shared from then on, so every operation goes
//! over one socket rather than paying a handshake per cache hit.

use async_trait::async_trait;
use redis::{Client, AsyncCommands};
use std::time::Duration;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use crate::{validate_cache_key, validate_ttl, Cache, Result};

/// A cache backed by Redis.
///
/// ```rust,no_run
/// use std::time::Duration;
/// use toxi_cache::{Cache, RedisCache};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let cache = RedisCache::new("redis://127.0.0.1/")?;
/// cache.set("user:1", &"Alice", Some(Duration::from_secs(60))).await?;
///
/// let user: Option<String> = cache.get("user:1").await?;
/// # let _ = user;
/// # Ok(())
/// # }
/// ```
///
/// The default TTL for a write that passes `None` is one hour.
///
/// # Two things to know
///
/// **The TTL resolution is one second.** `set` uses `SETEX` and rounds
/// down to whole seconds with a floor of one, so a TTL of 400 milliseconds
/// becomes one second rather than disappearing.
///
/// **[`flush`](Cache::flush) is `FLUSHDB`.** It empties the whole Redis
/// database, not just the keys this cache wrote, so it will take a queue,
/// a rate limiter or somebody's sessions with it. Give the cache a
/// database of its own, or delete your keys by pattern and leave `flush`
/// alone.
///
/// There are no [`CacheStats`](crate::CacheStats) here. Redis keeps its
/// own, and `INFO stats` is the honest source for a store several
/// processes are writing to.
pub struct RedisCache {
    client: Client,
    default_ttl: Option<Duration>,
    conn: OnceCell<redis::aio::MultiplexedConnection>,
}

impl RedisCache {
    /// Open a cache against a Redis URL, with a default TTL of one hour.
    ///
    /// Nothing is contacted until the first operation.
    pub fn new(url: &str) -> Result<Self> {
        let client = Client::open(url)?;

        Ok(Self {
            client,
            default_ttl: Some(Duration::from_secs(3600)),
            conn: OnceCell::new(),
        })
    }

    /// The same, with another TTL for writes that pass `None`.
    ///
    /// A zero TTL is [`CacheError::InvalidTtl`](crate::CacheError::InvalidTtl).
    pub fn with_default_ttl(url: &str, ttl: Duration) -> Result<Self> {
        validate_ttl(Some(ttl))?;
        let client = Client::open(url)?;

        Ok(Self {
            client,
            default_ttl: Some(ttl),
            conn: OnceCell::new(),
        })
    }

    /// Return the shared connection, establishing it on first use.
    /// `MultiplexedConnection` is cheap to clone and safe to share
    /// across tasks, so all operations multiplex over one socket.
    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        self.conn
            .get_or_try_init(|| async {
                self.client.get_multiplexed_async_connection().await
            })
            .await
            .cloned()
            .map_err(crate::CacheError::from)
    }
}

#[async_trait]
impl Cache for RedisCache {
    async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de> + Send,
    {
        validate_cache_key(key)?;
        let mut conn = self.connection().await?;
            
        let result: Option<String> = conn.get(key).await?;
            
        if let Some(data) = result {
            let value: T = serde_json::from_str(&data)?;
            Ok(Some(value))
        } else {
            Ok(None)
        }
    }

    async fn set<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> Result<()>
    where
        T: Serialize + Send + Sync,
    {
        validate_cache_key(key)?;
        validate_ttl(ttl)?;
        let mut conn = self.connection().await?;
            
        let data = serde_json::to_string(value)?;
            
        let ttl = ttl.or(self.default_ttl);
        
        if let Some(duration) = ttl {
            let seconds = duration.as_secs().max(1);
            let _: () = conn.set_ex(key, data, seconds).await?;
        } else {
            let _: () = conn.set(key, data).await?;
        }
        
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        validate_cache_key(key)?;
        let mut conn = self.connection().await?;
            
        let _: () = conn.del(key).await?;
            
        Ok(())
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        validate_cache_key(key)?;
        let mut conn = self.connection().await?;
            
        let exists: bool = conn.exists(key).await?;
            
        Ok(exists)
    }

    async fn flush(&self) -> Result<()> {
        let mut conn = self.connection().await?;

        let _: () = redis::cmd("FLUSHDB")
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    /// SCAN and delete, rather than FLUSHDB. Scanning is cooperative, so a
    /// large keyspace does not block the server the way `KEYS` would.
    async fn flush_prefix(&self, prefix: &str) -> Result<()> {
        let mut conn = self.connection().await?;
        let pattern = format!("{}*", escape_glob(prefix));
        let mut cursor: u64 = 0;

        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(500)
                .query_async(&mut conn)
                .await?;

            if !keys.is_empty() {
                let _: () = redis::cmd("DEL").arg(&keys).query_async(&mut conn).await?;
            }

            cursor = next;
            if cursor == 0 {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RedisCache;
    use std::time::Duration;

    #[test]
    fn rejects_zero_default_ttl() {
        let result = RedisCache::with_default_ttl("redis://127.0.0.1/", Duration::from_secs(0));
        assert!(result.is_err());
    }
}

/// A namespace is a literal, and SCAN takes a glob, so the characters that
/// mean something to the matcher have to be escaped.
fn escape_glob(literal: &str) -> String {
    let mut out = String::with_capacity(literal.len());
    for c in literal.chars() {
        if matches!(c, '*' | '?' | '[' | ']' | '\\' | '^' | '-') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}
