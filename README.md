# toxi-cache

An async cache for Toxi apps, with an in-memory backend and, behind the
`redis` feature, a Redis backend, both behind one `Cache` trait. Values go through serde, so you get back
the type you stored.

## Install

```toml
[dependencies]
toxi-cache = "4"
```

Or through the facade:

```toml
toxi = { version = "4", features = ["cache"] }
```

## Features

| Feature | Default | What it adds |
|---|---|---|
| `redis` | off | `RedisCache`, and the `redis` crate with it |

`MemoryCache` is always there. For Redis:

```toml
toxi-cache = { version = "4", features = ["redis"] }
# or through the facade
toxi = { version = "4", features = ["cache-redis"] }
```

## Quick start

```rust
use std::time::Duration;
use toxi_cache::{Cache, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::new();

cache.set("user:1", &"Alice", Some(Duration::from_secs(60))).await?;

let user: Option<String> = cache.get("user:1").await?;
assert_eq!(user.as_deref(), Some("Alice"));

assert!(cache.exists("user:1").await?);
cache.delete("user:1").await?;
assert_eq!(cache.get::<String>("user:1").await?, None);
# Ok(())
# }
```

The `Cache` trait has `get`, `set`, `delete`, `exists` and `flush`. Both
backends implement all of them.

## Choose a backend

| Backend | Shared between processes | Survives a restart | Size limit |
|---|---|---|---|
| `MemoryCache` | No | No | 10,000 entries by default |
| `RedisCache` (`redis` feature) | Yes | Yes | Redis `maxmemory` |

Use `MemoryCache` for values you can recompute. Use `RedisCache` when
several instances must see the same cache.

## Expiry

`set` takes an optional TTL. `None` means the backend's default, which is
one hour, not "never expire". `Some(Duration::ZERO)` is an error.

```rust
use std::time::Duration;
use toxi_cache::MemoryCache;

// None means five minutes.
let short = MemoryCache::with_default_ttl(Duration::from_secs(300));

// None means no expiry (entries leave only when the cache is full).
let forever = MemoryCache::builder().without_default_ttl().build();
# let _ = (short, forever);
```

## Size and eviction

`MemoryCache` holds up to `DEFAULT_CAPACITY` (10,000) entries and evicts
to stay under it. The limit is a count of entries, not bytes, so lower it
if your values are large.

```rust
use std::time::Duration;
use toxi_cache::{Cache, EvictionPolicy, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::builder()
    .capacity(500)
    .eviction(EvictionPolicy::Lru)
    .default_ttl(Duration::from_secs(300))
    .build();

cache.set("k", &42u32, None).await?;
assert_eq!(cache.len().await, 1);
assert_eq!(cache.capacity(), 500);
# Ok(())
# }
```

| Policy | Drops |
|---|---|
| `EvictionPolicy::Lru` (default) | roughly the least recently used entry |
| `EvictionPolicy::Fifo` | the oldest entry, whether read or not |

## Compute once on a miss

`MemoryCache::remember` returns the cached value, or runs your closure,
stores the result and returns it. If many tasks miss the same key at once,
the closure runs once and the rest wait for its result.

```rust
use std::time::Duration;
use toxi_cache::{CacheError, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::new();

let report: String = cache
    .remember("report", Duration::from_secs(60), || async {
        Ok::<_, CacheError>("expensive".to_string())
    })
    .await?;
assert_eq!(report, "expensive");
# Ok(())
# }
```

## Statistics

```rust
use toxi_cache::{Cache, CacheStats, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::new();
cache.set("k", &"v", None).await?;
let _hit: Option<String> = cache.get("k").await?;
let _miss: Option<String> = cache.get("absent").await?;

assert_eq!(
    cache.stats(),
    CacheStats { hits: 1, misses: 1, sets: 1, deletes: 0, evictions: 0 },
);
cache.reset_stats();
# Ok(())
# }
```

If `evictions` keeps climbing, the cache is too small for your working
set. Raise `capacity`. Only `MemoryCache` has stats; use Redis `INFO stats`
for Redis.

## Redis

With the `redis` feature on:

```rust,no_run
use std::time::Duration;
use toxi_cache::{Cache, RedisCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = RedisCache::new("redis://127.0.0.1/")?;
// Or with a different default TTL:
let short = RedisCache::with_default_ttl("redis://127.0.0.1/", Duration::from_secs(300))?;

cache.set("user:1", &"Alice", Some(Duration::from_secs(60))).await?;
let user: Option<String> = cache.get("user:1").await?;
# let _ = (user, short);
# Ok(())
# }
```

Values are stored as JSON. TTLs are rounded down to whole seconds, with a
minimum of one second.

### Plain values and other Redis commands

`RedisCache` also has methods that store plain Redis values, for keys
another service reads or for Redis data types the `Cache` trait does not
cover:

```rust,no_run
use std::time::Duration;
use toxi_cache::RedisCache;

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = RedisCache::new("redis://127.0.0.1/")?;

// stored as abc, not "abc"
cache.set_raw("feature:flag", "abc", None).await?;
let flag: Option<String> = cache.get_raw("feature:flag").await?;

// SET NX: true only for the first caller, so it works as a lock
let got_it = cache.set_raw_nx("lock:report", "worker-1", Some(Duration::from_secs(30))).await?;

// counters
let hits = cache.incr("hits:today", 1).await?;
cache.expire("hits:today", Duration::from_secs(86_400)).await?;

// sorted sets
cache.zadd("leaderboard", "alice", 42.0).await?;
let top: Vec<(String, f64)> = cache.zrange_withscores("leaderboard", 0, 9).await?;

// lists: BLPOP waits on a connection of its own
cache.rpush("tasks", &["a", "b"]).await?;
let next = cache.blpop(&["tasks"], Duration::from_secs(5)).await?;

// several commands in one round trip
let mut pipe = redis::pipe();
pipe.atomic().incr("visits", 1).expire("visits", 60).ignore();
let (visits,): (i64,) = cache.pipeline(&pipe).await?;

// anything else, on the shared connection
let mut conn = cache.connection().await?;
let size: u64 = redis::cmd("DBSIZE").query_async(&mut conn).await?;
# let _ = (flag, got_it, hits, top, next, visits, size);
# Ok(())
# }
```

| Method | Redis |
|---|---|
| `get_raw`, `set_raw` | `GET`, `SET` / `SETEX`, no JSON |
| `set_raw_nx`, `set_nx` | `SET NX`, plain or JSON |
| `incr`, `expire`, `ttl` | `INCRBY`, `EXPIRE`, `TTL` |
| `zadd`, `zrange`, `zrange_withscores`, `zrem` | sorted sets |
| `rpush`, `blpop` | lists |
| `pipeline` | `MULTI`/pipelines from `redis::pipe()` |
| `connection`, `client` | the underlying `redis` connection and client |

`redis::pipe()` and `redis::cmd` come from the `redis` crate, which is also
reachable as `toxi_cache::redis::driver` if you do not depend on it
yourself.

`set_raw` and `set_raw_nx` use the default TTL when you pass `None`, like
`set`. A counter from `incr` reads back with `get::<i64>` too, since a
number is the same in JSON.

`RedisCache::flush` empties the whole Redis database. To clear only your
own keys, use a `NamespacedCache` (below) and flush that.

## Namespaces

`NamespacedCache` prefixes every key with `<namespace>:`, so several parts
of an app can share one store. Its `flush` clears only that namespace.

```rust
use toxi_cache::{Cache, MemoryCache, NamespacedCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let users = NamespacedCache::new("users", MemoryCache::new());
users.set("1", &"Alice", None).await?;

let got: Option<String> = users.get("1").await?;
assert_eq!(got.as_deref(), Some("Alice"));

users.flush().await?;
assert_eq!(users.get::<String>("1").await?, None);
# Ok(())
# }
```

## Keys and errors

A key must not be empty, only whitespace, or contain control characters.
Otherwise you get `CacheError::InvalidKey`. Reading a value as the wrong
type is `CacheError::Serde`, not a miss.

## Passing a cache around

`Cache` has generic methods, so there is no `dyn Cache`. Take it as a
generic parameter:

```rust
use toxi_cache::{Cache, MemoryCache, Result};

async fn warm<C: Cache>(cache: &C) -> Result<()> {
    cache.set("warm", &true, None).await
}

# #[tokio::main]
# async fn main() -> Result<()> {
warm(&MemoryCache::new()).await
# }
```

## More

- [docs/writing-a-backend.md](https://github.com/toxi-rs/toxi-cache/blob/main/docs/writing-a-backend.md): implement
  `Cache` for your own store.
- To cache whole HTTP responses, use `CacheLayer` from `toxi-middleware`.

[Docs](https://rust-toxi.dev/docs/toxi-cache) ·
[Repo](https://github.com/toxi-rs/toxi-cache) ·
[Changelog](https://github.com/toxi-rs/toxi-cache/blob/main/CHANGELOG.md)
