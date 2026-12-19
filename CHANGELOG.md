# Changelog: `toxi-cache`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-cache](https://github.com/toxi-rs/toxi-cache/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-20

### Changed

- **Breaking:** moved to the 4 series with the rest of the framework. No API
  change in this crate. The whole set shares one major version so a 4.x
  facade never pulls a 3.x part.

## 3.1.3 - 2026-12-17

- Homepage and documentation links point at the site. No code change.

## 3.1.2 - 2026-09-28

- **toxi-cache** (`3.1.2`): Redis backend shares one lazily established
  multiplexed connection instead of handshaking per operation.

## 3.1.1 - 2026-09-25

- **toxi-cache** (`3.1.1`): `MemoryCache` replaces the per-operation
  full-scan expiry sweep under a write lock with lazy single-entry
  eviction and an amortized sweep every 1024 operations.
