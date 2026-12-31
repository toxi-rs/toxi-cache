//! Redis commands beyond the [`Cache`](crate::Cache) trait: raw strings,
//! counters, sorted sets, lists, pipelines and the connection itself.

use std::time::Duration;

use redis::{AsyncCommands, FromRedisValue};

use super::RedisCache;
use crate::{validate_cache_key, validate_ttl, Result};

fn ttl_secs(ttl: Duration) -> u64 {
    ttl.as_secs().max(1)
}

impl RedisCache {
    /// The `redis` client the cache was opened with.
    pub fn client(&self) -> &redis::Client {
        &self.client
    }

    /// The shared connection, for any command this type has no method
    /// for. Cheap to clone; every clone multiplexes over one socket.
    ///
    /// ```rust,no_run
    /// # use toxi_cache::RedisCache;
    /// # async fn run(cache: RedisCache) -> Result<(), Box<dyn std::error::Error>> {
    /// let mut conn = cache.connection().await?;
    /// let n: u64 = redis::cmd("DBSIZE").query_async(&mut conn).await?;
    /// # let _ = n;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        self.conn
            .get_or_try_init(|| async { self.client.get_multiplexed_async_connection().await })
            .await
            .cloned()
            .map_err(crate::CacheError::from)
    }

    /// Read a value as the plain string Redis holds, without JSON decoding.
    pub async fn get_raw(&self, key: &str) -> Result<Option<String>> {
        validate_cache_key(key)?;
        Ok(self.connection().await?.get(key).await?)
    }

    /// Store a plain string, not JSON, so another service reading the key
    /// sees `abc` rather than `"abc"`. `None` uses the default TTL.
    pub async fn set_raw(&self, key: &str, value: &str, ttl: Option<Duration>) -> Result<()> {
        validate_cache_key(key)?;
        validate_ttl(ttl)?;
        let mut conn = self.connection().await?;
        match ttl.or(self.default_ttl) {
            Some(ttl) => conn.set_ex::<_, _, ()>(key, value, ttl_secs(ttl)).await?,
            None => conn.set::<_, _, ()>(key, value).await?,
        }
        Ok(())
    }

    /// Store a plain string only if the key is not there (`SET NX`).
    /// `true` if it was written. The building block for a simple lock.
    pub async fn set_raw_nx(&self, key: &str, value: &str, ttl: Option<Duration>) -> Result<bool> {
        validate_cache_key(key)?;
        validate_ttl(ttl)?;
        let mut cmd = redis::cmd("SET");
        cmd.arg(key).arg(value).arg("NX");
        if let Some(ttl) = ttl.or(self.default_ttl) {
            cmd.arg("EX").arg(ttl_secs(ttl));
        }
        let reply: Option<String> = cmd.query_async(&mut self.connection().await?).await?;
        Ok(reply.is_some())
    }

    /// Like [`set`](crate::Cache::set), JSON encoded, but only if the key
    /// is not there. `true` if it was written.
    pub async fn set_nx<T: serde::Serialize>(
        &self,
        key: &str,
        value: &T,
        ttl: Option<Duration>,
    ) -> Result<bool> {
        let data = serde_json::to_string(value)?;
        self.set_raw_nx(key, &data, ttl).await
    }

    /// Add `by` to an integer key (`INCRBY`), starting from 0, and return
    /// the new value. The key keeps whatever TTL it had; a new key has none,
    /// so follow with [`expire`](Self::expire) for a windowed counter.
    pub async fn incr(&self, key: &str, by: i64) -> Result<i64> {
        validate_cache_key(key)?;
        Ok(self.connection().await?.incr(key, by).await?)
    }

    /// Set a key's TTL (`EXPIRE`). `false` if the key is not there.
    pub async fn expire(&self, key: &str, ttl: Duration) -> Result<bool> {
        validate_cache_key(key)?;
        validate_ttl(Some(ttl))?;
        Ok(self.connection().await?.expire(key, ttl_secs(ttl) as i64).await?)
    }

    /// Seconds left on a key (`TTL`): `None` if the key is not there or
    /// has no expiry.
    pub async fn ttl(&self, key: &str) -> Result<Option<Duration>> {
        validate_cache_key(key)?;
        let secs: i64 = self.connection().await?.ttl(key).await?;
        Ok((secs >= 0).then(|| Duration::from_secs(secs as u64)))
    }

    /// Add a member to a sorted set, or move it to a new score (`ZADD`).
    /// `true` if the member is new.
    pub async fn zadd(&self, key: &str, member: &str, score: f64) -> Result<bool> {
        validate_cache_key(key)?;
        let added: i64 = self.connection().await?.zadd(key, member, score).await?;
        Ok(added > 0)
    }

    /// Members by rank, lowest score first (`ZRANGE`). Negative indexes
    /// count from the end, so `0, -1` is the whole set.
    pub async fn zrange(&self, key: &str, start: isize, stop: isize) -> Result<Vec<String>> {
        validate_cache_key(key)?;
        Ok(self.connection().await?.zrange(key, start, stop).await?)
    }

    /// [`zrange`](Self::zrange) with each member's score.
    pub async fn zrange_withscores(
        &self,
        key: &str,
        start: isize,
        stop: isize,
    ) -> Result<Vec<(String, f64)>> {
        validate_cache_key(key)?;
        Ok(self.connection().await?.zrange_withscores(key, start, stop).await?)
    }

    /// Remove a member from a sorted set (`ZREM`). `true` if it was there.
    pub async fn zrem(&self, key: &str, member: &str) -> Result<bool> {
        validate_cache_key(key)?;
        let removed: i64 = self.connection().await?.zrem(key, member).await?;
        Ok(removed > 0)
    }

    /// Append plain strings to a list (`RPUSH`) and return its new length.
    pub async fn rpush(&self, key: &str, values: &[&str]) -> Result<usize> {
        validate_cache_key(key)?;
        Ok(self.connection().await?.rpush(key, values).await?)
    }

    /// Wait for the first of `keys` to have an item, and pop it from the
    /// front (`BLPOP`). Returns `(key, value)`, or `None` once `timeout`
    /// passes. A zero timeout waits for ever.
    ///
    /// Runs on a connection of its own, so a long wait does not hold up
    /// the cache's other commands.
    pub async fn blpop(&self, keys: &[&str], timeout: Duration) -> Result<Option<(String, String)>> {
        for key in keys {
            validate_cache_key(key)?;
        }
        let mut conn = if timeout.is_zero() {
            self.client.get_multiplexed_async_connection().await?
        } else {
            let config = redis::AsyncConnectionConfig::new()
                .set_response_timeout(timeout + Duration::from_secs(10))
                .set_connection_timeout(Duration::from_secs(10));
            self.client.get_multiplexed_async_connection_with_config(&config).await?
        };
        Ok(conn.blpop(keys, timeout.as_secs_f64()).await?)
    }

    /// Send a pipeline in one round trip and decode the replies.
    ///
    /// ```rust,no_run
    /// # use toxi_cache::RedisCache;
    /// # async fn run(cache: RedisCache) -> Result<(), Box<dyn std::error::Error>> {
    /// let mut pipe = redis::pipe();
    /// pipe.atomic()
    ///     .incr("hits", 1)
    ///     .expire("hits", 60).ignore()
    ///     .get("hits");
    /// let (after_incr, now): (i64, i64) = cache.pipeline(&pipe).await?;
    /// # let _ = (after_incr, now);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn pipeline<T: FromRedisValue>(&self, pipe: &redis::Pipeline) -> Result<T> {
        Ok(pipe.query_async(&mut self.connection().await?).await?)
    }
}
