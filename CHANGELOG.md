# Changelog: `toxi-cache`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-cache](https://github.com/toxi-rs/toxi-cache/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## Unreleased

### Added

- `RedisCache::get_raw` and `set_raw` store plain strings, so a key another service reads holds `abc` rather than `"abc"`.
- `RedisCache::set_nx` and `set_raw_nx` (`SET NX`), `incr`, `expire`, `ttl`, `zadd`, `zrange`, `zrange_withscores`, `zrem`, `rpush`, `blpop` (on its own connection) and `pipeline`.
- `RedisCache::connection` and `client` give you the underlying `redis` connection and client for any other command.

## 4.0.0 - 2026-12-20

The default build is the memory cache only, with Redis behind a feature, and a namespaced cache flushes only its own keys.

### Security

- `NamespacedCache::flush` clears only that namespace, through the new `Cache::flush_prefix`. A backend without `flush_prefix` returns `CacheError::Unsupported` instead of clearing everything. On Redis it uses `SCAN` and `DEL`.

### Fixed

- `MemoryCache::remember` runs the closure once when many tasks miss the same key at the same time; the others wait for its result.
- `MemoryCache` holds at most 10,000 entries by default and evicts to stay under it. Set another limit with `MemoryCache::builder().capacity(n)` and another policy with `.eviction(EvictionPolicy::Fifo)`. The default policy approximates least recently used.
- Expired entries are removed in small steps on each write, so no single call pays for the size of the cache. A key set again with a longer TTL keeps the new TTL.

### Added

- `MemoryCache::capacity`, `len` and `is_empty`, and the `DEFAULT_CAPACITY` constant.
- `MemoryCacheBuilder::without_default_ttl`, so a `None` TTL means no expiry.

### Changed

- **Breaking:** `RedisCache`, the `redis` module and `CacheError::Redis` are behind the new `redis` feature, off by default. A default build is `MemoryCache` only and does not compile the `redis` crate. Add `features = ["redis"]`, or `cache-redis` on the facade.
- tokio is taken with only the `sync` and `time` features.
- **Breaking:** `CacheStats` has an `evictions` field, so struct literals need it.
- **Breaking:** moved to 4.x with the rest of the framework.
- The minimum supported Rust version is now 1.89.

## 3.1.3 - 2026-12-17

- Homepage and documentation links point at the site. No code change.

## 3.1.2 - 2026-09-28

- **toxi-cache** (`3.1.2`): Redis backend shares one lazily established
  multiplexed connection instead of handshaking per operation.

## 3.1.1 - 2026-09-25

- **toxi-cache** (`3.1.1`): `MemoryCache` replaces the per-operation
  full-scan expiry sweep under a write lock with lazy single-entry
  eviction and an amortized sweep every 1024 operations.
