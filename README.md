# toxi-cache

A `Cache` trait with two backends: an in-process store with TTLs and a
bounded size, and Redis. Values go through serde, so you get back the type
you put in.

```toml
[dependencies]
toxi-cache = "4"
```

Through the facade it is the `cache` feature, which left `default` in 4.0.0:

```toml
toxi = { version = "4", features = ["cache"] }
```

## Contents

- [The trait](#the-trait)
- [Keys and TTLs](#keys-and-ttls)
- [MemoryCache](#memorycache)
- [What the memory cache bounds itself to](#what-the-memory-cache-bounds-itself-to)
- [Eviction](#eviction)
- [Expiry](#expiry)
- [remember](#remember)
- [Statistics](#statistics)
- [RedisCache](#rediscache)
- [Namespacing](#namespacing)
- [Writing a backend of your own](#writing-a-backend-of-your-own)

## The trait

Five methods, and both backends implement all five:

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

cache.flush().await?;
# Ok(())
# }
```

| Method   | Signature                                                  |
|----------|------------------------------------------------------------|
| `get`    | `get<T: Deserialize>(&self, key) -> Result<Option<T>>`      |
| `set`    | `set<T: Serialize>(&self, key, value, ttl: Option<Duration>) -> Result<()>` |
| `delete` | `delete(&self, key) -> Result<()>`                          |
| `exists` | `exists(&self, key) -> Result<bool>`                        |
| `flush`  | `flush(&self) -> Result<()>`                                |

`get` with the wrong type is an error, not a miss: the bytes are there and
serde cannot make a `T` out of them, so you get `CacheError::Serde`.

`delete` on a key that is not there is not an error. It counts as a delete
in the statistics either way.

## Keys and TTLs

Both are checked before anything is stored, on both backends.

A key must not be empty or only whitespace, and must contain no control
characters. Anything else is `CacheError::InvalidKey`:

```rust
# use toxi_cache::{Cache, MemoryCache};
# #[tokio::main]
# async fn main() {
let cache = MemoryCache::new();
assert!(cache.set("", &"v", None).await.is_err());
assert!(cache.set("  ", &"v", None).await.is_err());
assert!(cache.set("a\nb", &"v", None).await.is_err());
assert!(cache.set("users:1", &"v", None).await.is_ok());
# }
```

A TTL of `Some(Duration::ZERO)` is `CacheError::InvalidTtl`, because a
value that expires the instant it is written is almost always a bug in the
caller rather than an intention. Pass `None` if you want the default.

`None` does not mean "no expiry". It means "the backend's default TTL",
which is one hour on both `MemoryCache` and `RedisCache`:

```rust
# use std::time::Duration;
# use toxi_cache::MemoryCache;
# fn main() {
// None means forever, until the capacity evicts it.
let no_default = MemoryCache::builder().without_default_ttl().build();

// None means five minutes.
let five_minutes = MemoryCache::with_default_ttl(Duration::from_secs(300));
# let _ = (no_default, five_minutes);
# }
```

## MemoryCache

In process, in this process only. It is not shared between workers behind a
load balancer and it does not survive a restart, so use it for computed
values you can afford to recompute, not for sessions behind more than one
instance.

```rust
use std::time::Duration;
use toxi_cache::{Cache, EvictionPolicy, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::builder()
    .capacity(100_000)
    .eviction(EvictionPolicy::Lru)
    .default_ttl(Duration::from_secs(300))
    .build();

assert_eq!(cache.capacity(), 100_000);
assert!(cache.is_empty().await);

cache.set("k", &42u32, None).await?;
assert_eq!(cache.len().await, 1);
# Ok(())
# }
```

A capacity of zero is read as one, since a cache that can hold nothing has
nowhere to put the value it was just given.

## What the memory cache bounds itself to

**`DEFAULT_CAPACITY` entries, which is 10,000, and it evicts to stay
there.** That is the whole bound: a count of entries, not a count of bytes.

```rust
use toxi_cache::{Cache, MemoryCache, DEFAULT_CAPACITY};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
assert_eq!(DEFAULT_CAPACITY, 10_000);

let cache = MemoryCache::new();
for i in 0..(DEFAULT_CAPACITY + 5_000) {
    cache.set(&format!("key:{i}"), &"v", None).await?;
}

assert_eq!(cache.len().await, DEFAULT_CAPACITY, "the ceiling holds");
assert_eq!(cache.stats().evictions, 5_000, "and it cost 5,000 evictions");
assert!(!cache.exists("key:0").await?, "the coldest went");
# Ok(())
# }
```

The ceiling matters because cache keys usually come from somewhere a user
can reach: a user id, a slug, a query string. Without a ceiling, a key
space a caller controls is a memory leak with a denial of service on the
end of it. Per the changelog, 200,000 inserts into an unbounded store left
200,000 entries resident at 54 MB; the same 200,000 inserts now finish at
9 MB.

**Since the bound is a count and not a size, you choose the capacity
knowing the shape of your values.** 10,000 entries of a few hundred bytes
is a few megabytes. 10,000 entries of a megabyte each is not. If your
values are large, set the capacity down to match:

```rust
# use toxi_cache::MemoryCache;
# fn main() {
// Rendered pages, a few hundred KB each.
let pages = MemoryCache::builder().capacity(200).build();
# let _ = pages;
# }
```

The bookkeeping beside the entries is bounded too, and is compacted when it
grows past twice the live size plus a small margin, so a workload that
writes and deletes the same keys forever does not accumulate dead slots.

## Eviction

Two policies, and the default is `Lru`:

| Policy                 | What it drops                                          |
|------------------------|--------------------------------------------------------|
| `EvictionPolicy::Lru`  | CLOCK second chance: approximately the least recently used |
| `EvictionPolicy::Fifo` | The oldest insertion, whether or not it has been read   |

`Lru` here is CLOCK second chance rather than a true LRU list. Each entry
carries a reference bit that a read sets; the eviction scan clears bits and
drops the first entry it finds with the bit already clear. The bit is
atomic, which is the point: a read sets it without taking the write lock,
so reads still run concurrently on the read lock instead of serialising
against each other the way a true LRU list would make them.

What that buys you, in practice, is that a key being read stays:

```rust
use toxi_cache::{Cache, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::builder().capacity(3).build();
for k in ["a", "b", "c"] {
    cache.set(k, &"v", None).await?;
}

let _hot: Option<String> = cache.get("a").await?;
cache.set("d", &"v", None).await?;

assert!(cache.exists("a").await?, "the read gave it a second chance");
assert!(!cache.exists("b").await?, "the cold one went instead");
# Ok(())
# }
```

`Fifo` ignores reads entirely, which is what you want when every entry is
equally likely to be wanted again and you would rather not pay the atomic.

`EvictionPolicy` is `#[non_exhaustive]`, so match on it with a `_` arm.

## Expiry

Expiry and eviction are separate things. Eviction is the capacity pushing
an entry out; expiry is its TTL running out. They are counted separately:
`evictions` counts only the first.

An expired entry goes in one of two ways.

**On read.** A `get` that finds an expired entry removes it and reports a
miss. It takes the write lock only for that one entry, and only when there
really is an expired one to remove.

**On write.** Each `set` pops deadlines that have actually passed, at most
64 per call. One write adds at most one deadline, so a budget of 64 keeps
up with any insert rate while costing a bounded amount of work per call.
Nothing scans the whole store, so no single operation pays for the size of
the cache. Per the changelog, with 300,000 entries a sweeping `get` took
8.3 ms against a median of 340 ns; the same run now has a p99.9 of 1.0 us
and a worst get of 13 us.

Deadlines are tagged with the generation of the write that set them, so a
key written again with a longer TTL is not killed by the deadline of the
value it replaced:

```rust
use std::time::Duration;
use toxi_cache::{Cache, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::new();
cache.set("k", &"v", Some(Duration::from_millis(30))).await?;
cache.set("k", &"v", Some(Duration::from_secs(300))).await?;
tokio::time::sleep(Duration::from_millis(60)).await;

let value: Option<String> = cache.get("k").await?;
assert_eq!(value.as_deref(), Some("v"), "the newer TTL wins");
# Ok(())
# }
```

`exists` reports `false` for an expired entry but does not remove it, and
does not touch the hit and miss counters.

## remember

Read through: return the cached value, or compute it, store it and return
it. It is on `MemoryCache`, not on the `Cache` trait.

```rust
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use toxi_cache::{CacheError, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = Arc::new(MemoryCache::new());
let calls = Arc::new(AtomicU64::new(0));

let mut waiting = Vec::new();
for _ in 0..64 {
    let cache = cache.clone();
    let calls = calls.clone();
    waiting.push(tokio::spawn(async move {
        cache.remember("report", Duration::from_secs(60), || async move {
            calls.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok::<_, CacheError>("expensive".to_string())
        }).await
    }));
}
for task in waiting {
    task.await??;
}

assert_eq!(calls.load(Ordering::Relaxed), 1, "64 concurrent misses, one computation");
# Ok(())
# }
```

**That is the whole reason to use it over `get` then `set`.** One
computation per key, however many callers arrive at a cold key at once.
Without it, the moment a hot key expires every request in flight recomputes
it together, and the thing the cache was put in front of takes the full
unthrottled load it exists to absorb. Measured at 64 runs for 64 concurrent
misses before, 1 after.

Callers that arrive while a key is being computed wait for that one
computation and then read its result. If it fails they take their turn
rather than all retrying at once, so a failing computation does not become
a thundering herd of its own.

The TTL argument is required and must be non-zero, since `remember` has to
write something.

## Statistics

`MemoryCache::stats()` returns a `CacheStats` snapshot. `reset_stats()`
zeroes the counters without touching the entries.

| Field       | Counts                                                       |
|-------------|--------------------------------------------------------------|
| `hits`      | `get` calls that found a live entry                           |
| `misses`    | `get` calls that found nothing, or found an expired entry     |
| `sets`      | `set` calls that stored a value                               |
| `deletes`   | `delete` calls, whether or not the key was there              |
| `evictions` | Entries dropped to stay inside the capacity                   |

```rust
use toxi_cache::{Cache, CacheStats, MemoryCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = MemoryCache::new();
cache.set("k", &"v", None).await?;
let _hit: Option<String> = cache.get("k").await?;
let _miss: Option<String> = cache.get("absent").await?;
cache.delete("k").await?;

assert_eq!(
    cache.stats(),
    CacheStats { hits: 1, misses: 1, sets: 1, deletes: 1, evictions: 0 },
);
# Ok(())
# }
```

**`evictions` is the one to watch.** It counts only entries pushed out by
the capacity, never entries that expired. Zero means the working set fits.
A number that climbs steadily with traffic means it does not: the cache is
throwing away entries that are about to be asked for again, and you will
see it as a hit rate that will not improve however much traffic you send.
The fix is a larger `capacity`, or smaller values, or fewer keys.

`exists` moves no counters. `flush` moves no counters and does not count
the entries it drops as evictions.

`RedisCache` has no statistics. Redis counts its own, and `INFO stats` is
the honest source for a store several processes are writing to.

## RedisCache

```rust,no_run
use std::time::Duration;
use toxi_cache::{Cache, RedisCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let cache = RedisCache::new("redis://127.0.0.1/")?;
let other = RedisCache::with_default_ttl("redis://127.0.0.1/", Duration::from_secs(300))?;

cache.set("user:1", &"Alice", Some(Duration::from_secs(60))).await?;
let user: Option<String> = cache.get("user:1").await?;
# let _ = (user, other);
# Ok(())
# }
```

Values are stored as serde JSON strings, so what is in Redis is readable
from any other language that can parse JSON.

One connection, established lazily on first use and shared from then on. It
is a `MultiplexedConnection`, so every operation goes over the one socket
rather than paying a handshake per cache hit.

Two things to know.

**The TTL resolution is one second.** `set` uses `SETEX`, and the duration
is rounded down to whole seconds with a floor of one, so a TTL of 400
milliseconds becomes one second rather than disappearing.

**`flush` is `FLUSHDB`.** It empties the whole Redis database, not just the
keys this cache wrote. If the database holds anything else, a queue, a rate
limiter, somebody's sessions, `flush` takes that too. It is the one method
here that can lose data belonging to someone else, so either give the cache
a database of its own, or delete your keys by pattern yourself and leave
`flush` alone.

That applies through `NamespacedCache` as well: the namespace prefixes keys
for `get`, `set`, `delete` and `exists`, and `flush` goes straight through
to the inner cache, so flushing a namespaced Redis cache still flushes the
whole database.

## Namespacing

`NamespacedCache` wraps either backend and prefixes every key with
`<namespace>:`, which is how two subsystems share one Redis without
colliding:

```rust
use toxi_cache::{Cache, MemoryCache, NamespacedCache};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let users = NamespacedCache::new("users", MemoryCache::new());
users.set("1", &"Alice", None).await?;

let got: Option<String> = users.get("1").await?;
assert_eq!(got.as_deref(), Some("Alice"));
# Ok(())
# }
```

It wraps by value and takes the inner cache with it, so build two of them
over one Redis by constructing two `RedisCache`s at the same URL, or share
one behind an `Arc` and namespace the keys yourself.

## Writing a backend of your own

`Cache` is public. Implement it for memcached, for sled, for a tiered
front end over two other caches, or for a recording fake in your tests.

**`Cache` is not object safe.** `get` and `set` are generic over the value
type, which means there is no `dyn Cache` and no `Arc<dyn Cache>`:

```rust,compile_fail
use toxi_cache::{Cache, MemoryCache};

# fn main() {
// Does not compile: the trait has generic methods.
let _boxed: Box<dyn Cache> = Box::new(MemoryCache::new());
# }
```

Take a cache by generic parameter instead, which is how the rest of this
crate does it:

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

If you genuinely need dynamic dispatch, put the choice in an enum and
implement `Cache` once for the enum, or define an object-safe trait of your
own over `Vec<u8>` and do the serde at the edge.

A complete backend, with TTL support, eviction left out for brevity:

```rust
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use toxi_cache::{Cache, CacheError, Result};

#[derive(Default)]
pub struct MapCache {
    entries: Mutex<HashMap<String, (Vec<u8>, Option<Instant>)>>,
}

impl MapCache {
    /// Every backend should refuse the keys and TTLs the others refuse,
    /// so a caller can swap backends without changing what it passes.
    fn check(key: &str, ttl: Option<Duration>) -> Result<()> {
        if key.trim().is_empty() || key.chars().any(char::is_control) {
            return Err(CacheError::InvalidKey(key.to_string()));
        }
        if matches!(ttl, Some(d) if d.is_zero()) {
            return Err(CacheError::InvalidTtl);
        }
        Ok(())
    }

    fn live(&self, key: &str) -> Option<Vec<u8>> {
        let mut entries = self.entries.lock().expect("not poisoned");
        match entries.get(key) {
            Some((_, Some(at))) if Instant::now() > *at => {
                entries.remove(key);
                None
            }
            Some((data, _)) => Some(data.clone()),
            None => None,
        }
    }
}

#[async_trait]
impl Cache for MapCache {
    async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de> + Send,
    {
        Self::check(key, None)?;
        match self.live(key) {
            // Wrong type is an error, not a miss: the bytes were there.
            Some(data) => Ok(Some(serde_json::from_slice(&data)?)),
            None => Ok(None),
        }
    }

    async fn set<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> Result<()>
    where
        T: Serialize + Send + Sync,
    {
        Self::check(key, ttl)?;
        let data = serde_json::to_vec(value)?;
        let expires_at = ttl.map(|d| Instant::now() + d);
        self.entries
            .lock()
            .expect("not poisoned")
            .insert(key.to_string(), (data, expires_at));
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        Self::check(key, None)?;
        self.entries.lock().expect("not poisoned").remove(key);
        Ok(())
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        Self::check(key, None)?;
        Ok(self.live(key).is_some())
    }

    async fn flush(&self) -> Result<()> {
        self.entries.lock().expect("not poisoned").clear();
        Ok(())
    }
}

# #[tokio::main]
# async fn main() -> Result<()> {
let cache = MapCache::default();
cache.set("k", &"v", Some(Duration::from_secs(60))).await?;
assert_eq!(cache.get::<String>("k").await?.as_deref(), Some("v"));
assert!(cache.set("", &"v", None).await.is_err());
assert!(cache.set("k", &"v", Some(Duration::ZERO)).await.is_err());

// And it composes with the wrappers in this crate.
let scoped = toxi_cache::NamespacedCache::new("users", MapCache::default());
scoped.set("1", &"Alice", None).await?;
assert_eq!(scoped.get::<String>("1").await?.as_deref(), Some("Alice"));
# Ok(())
# }
```

Four things to match, so a caller can swap your backend in without
changing anything:

- **Refuse the same keys and TTLs.** Empty or whitespace-only keys, keys
  with control characters, and a TTL of zero. A backend that accepts what
  the others refuse makes the refusal a backend detail rather than a rule.
- **A wrong type is an error, not a miss.** The bytes were there; serde
  could not make a `T` of them. Returning `Ok(None)` hides a real bug.
- **Decide what `None` for a TTL means and say so.** Both backends here
  read it as a default TTL of one hour. The example above reads it as no
  expiry. Either is defensible; silence is not.
- **Honour expiry on read even if you have no sweep.** A caller must never
  be handed a value whose TTL has passed.

Caching whole HTTP responses is `toxi-middleware`'s `CacheLayer`, not this.

[Docs](https://rust-toxi.dev/docs/toxi-cache) ·
[Repo](https://github.com/toxi-rs/toxi-cache) ·
[Changelog](https://github.com/toxi-rs/toxi-cache/blob/main/CHANGELOG.md)
