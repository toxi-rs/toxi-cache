# Writing a cache backend of your own

`Cache` is public. Implement it for memcached, for sled, for a tiered front
end over two other caches, or for a recording fake in your tests.

See the [README](../README.md) for the trait's behaviour from the caller's
side.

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
