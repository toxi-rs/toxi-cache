# Changelog: `toxi-cache`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-cache](https://github.com/toxi-rs/toxi-cache/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-20

### Security

- Clearing one namespace emptied the whole store. `NamespacedCache::flush` delegated straight to the backend's `flush`, which on `RedisCache` is `FLUSHDB`, so an application calling `flush` on a cache it had namespaced to keep out of everyone else's way deleted every key in that Redis database, including other applications' sessions and queues. `flush` on a namespaced cache now clears that namespace and nothing else, through a new `Cache::flush_prefix`. The trailing colon is part of the prefix, so `users` does not take `users_archive` with it. On Redis it is a cursor-based `SCAN` and `DEL` rather than `KEYS`, so a large keyspace does not block the server. A backend that does not implement `flush_prefix` refuses instead of falling back to clearing everything, because a namespace is a promise that the rest of the store belongs to someone else.

### Fixed

- `MemoryCache::remember` ran its closure on every concurrent miss of the same key, so the moment a hot key expired every request in flight recomputed it at once and the thing the cache was put in front of took the full load unthrottled. Measured at 64 runs for 64 concurrent misses, now 1. Callers waiting on the same key wait for the one computation and read its result; if it fails they take their turn rather than all retrying together.

- `MemoryCache` had no ceiling. 200,000 entries went in and 200,000 stayed, for 54 MB resident, and since the keys are whatever the caller passed in that is a memory leak with a denial of service on the end of it. It holds 10,000 entries now and evicts to stay there: the same 200,000 inserts finish at 9 MB resident. `MemoryCache::builder().capacity(n)` picks another ceiling, `.eviction(EvictionPolicy::Fifo)` another policy. The default policy is CLOCK second chance, an approximation of least recently used that costs a read nothing but an atomic bit, so reads still run on the read lock and do not serialise against each other.

- The expiry sweep was a `retain` over the whole store under the write lock, so one get in every 1024 paid for a scan of everything. At 300,000 entries that get took 8.3 ms while the median took 340 ns, and the cost grows with the store, so the cliff gets worse as the cache fills. Expiries now sit in a heap keyed on deadline and tagged with the generation of the write that set them, so a sweep pops only entries that are actually due, at most 64 per write, and a key re-set with a longer TTL is not killed by the deadline of the value it replaced. Gets do not sweep at all any more. The same 300,000 entry run has a p99.9 of 1.0 us and a worst get of 13 us.

### Added

- `MemoryCache::capacity`, `len` and `is_empty`, and `DEFAULT_CAPACITY` as a public constant. Whether the cache is at its ceiling is the question the eviction count raises, and nothing could answer it without a count of what is actually held.
- `MemoryCacheBuilder::without_default_ttl`, so a write that passes `None` means no expiry rather than the one hour default.

### Changed

- **Breaking:** `CacheStats` carries an `evictions` count, so a value built
  by struct literal needs the extra field. It is how you tell a cache that is
  working from one whose capacity is too small for its working set.

- **Breaking:** moved to the 4 series with the rest of the framework. The
  whole set shares one major version so a 4.x facade never pulls a 3.x part.

## 3.1.3 - 2026-12-17

- Homepage and documentation links point at the site. No code change.

## 3.1.2 - 2026-09-28

- **toxi-cache** (`3.1.2`): Redis backend shares one lazily established
  multiplexed connection instead of handshaking per operation.

## 3.1.1 - 2026-09-25

- **toxi-cache** (`3.1.1`): `MemoryCache` replaces the per-operation
  full-scan expiry sweep under a write lock with lazy single-entry
  eviction and an amortized sweep every 1024 operations.
