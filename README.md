# toxi-cache

A `Cache` trait with two backends: an in-process map with TTLs, and Redis.
Values are serialised with serde, so you get back the type you put in.

```toml
[dependencies]
toxi-cache = "4"
```

Through the facade it is the `cache` feature, which left `default` in 4.0.0:

```toml
toxi = { version = "4", features = ["cache"] }
```

```rust
use std::time::Duration;
use toxi_cache::{Cache, MemoryCache};

let cache = MemoryCache::new();
cache.set("user:1", &"Alice", Some(Duration::from_secs(60))).await?;
let user: Option<String> = cache.get("user:1").await?;
```

`NamespacedCache` wraps either backend and prefixes every key, which is how
you keep two subsystems out of each other's keyspace on one Redis.

`MemoryCache` is per process. It is not shared between workers and it does
not survive a restart, so use it for computed values you can afford to lose,
not for sessions behind more than one instance. Its default TTL is an hour
when you pass `None`. Expired entries go on read, and the whole map is swept
once every 1024 operations.

Caching whole HTTP responses is `toxi-middleware`'s `CacheLayer`, not this.

[Docs](https://rust-toxi.dev/docs/toxi-cache) ·
[Repo](https://github.com/toxi-rs/toxi-cache) ·
[Changelog](https://github.com/toxi-rs/toxi-cache/blob/main/CHANGELOG.md)
