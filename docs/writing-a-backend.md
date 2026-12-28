# Writing a cache backend

Implement `Cache` to plug in your own store: memcached, sled, a two tier
cache, or a fake for tests. Anything that takes a `C: Cache` then works
with it.

`Cache` has generic methods, so there is no `dyn Cache`:

```rust,compile_fail
use toxi_cache::{Cache, MemoryCache};

# fn main() {
// Does not compile: the trait has generic methods.
let _boxed: Box<dyn Cache> = Box::new(MemoryCache::new());
# }
```

Take a cache as a generic parameter instead:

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

To choose a backend at runtime, wrap the options in an enum and implement
`Cache` for the enum.

## A complete backend

A map with TTLs. Eviction is left out to keep it short.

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
    /// Refuse the same keys and TTLs as the built-in backends.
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
            // Wrong type is an error, not a miss.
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

    // Needed for NamespacedCache::flush. Without it, that call returns
    // CacheError::Unsupported.
    async fn flush_prefix(&self, prefix: &str) -> Result<()> {
        self.entries
            .lock()
            .expect("not poisoned")
            .retain(|key, _| !key.starts_with(prefix));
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

// It works with NamespacedCache too.
let scoped = toxi_cache::NamespacedCache::new("users", MapCache::default());
scoped.set("1", &"Alice", None).await?;
assert_eq!(scoped.get::<String>("1").await?.as_deref(), Some("Alice"));
scoped.flush().await?;
assert_eq!(scoped.get::<String>("1").await?, None);
# Ok(())
# }
```

## Behave like the built-in backends

So callers can swap your backend in without other changes:

- Refuse empty or whitespace-only keys, keys with control characters, and
  a TTL of zero.
- Return `CacheError::Serde` when a stored value does not deserialize into
  the requested type. Do not return `Ok(None)`.
- Document what a `None` TTL means. The built-in backends use one hour; the
  example above uses no expiry.
- Never return a value whose TTL has passed.
- Implement `flush_prefix` if you want `NamespacedCache::flush` to work.
