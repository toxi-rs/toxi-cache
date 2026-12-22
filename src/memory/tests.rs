//! Tests for the in-process cache.
use super::*;
use crate::CacheError;

#[tokio::test]
async fn test_set_and_get() {
    let cache = MemoryCache::new();

    cache.set("key1", &"value1", None).await.unwrap();
    let value: Option<String> = cache.get("key1").await.unwrap();

    assert_eq!(value, Some("value1".to_string()));
}

#[tokio::test]
async fn test_expiration() {
    let cache = MemoryCache::new();

    cache.set("key1", &"value1", Some(Duration::from_millis(100))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let value: Option<String> = cache.get("key1").await.unwrap();
    assert_eq!(value, None);
}

#[tokio::test]
async fn test_expired_entry_evicts_lazily() {
    let cache = MemoryCache::new();

    cache.set("short", &"v", Some(Duration::from_millis(20))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Expired reads miss and remove the entry without scanning the store.
    let value: Option<String> = cache.get("short").await.unwrap();
    assert_eq!(value, None);
    assert_eq!(cache.len().await, 0);

    // Live entries are unaffected by neighboring expiries.
    cache.set("live", &"v", None).await.unwrap();
    assert!(cache.exists("live").await.unwrap());
}

#[tokio::test]
async fn test_remember() {
    let cache = MemoryCache::new();
    let mut call_count = 0;

    let value = cache.remember("key1", Duration::from_secs(60), || async {
        call_count += 1;
        Ok::<_, CacheError>("computed".to_string())
    }).await.unwrap();

    assert_eq!(value, "computed");
    assert_eq!(call_count, 1);

    // Second call should use cache
    let value2 = cache.remember("key1", Duration::from_secs(60), || async {
        call_count += 1;
        Ok::<_, CacheError>("computed".to_string())
    }).await.unwrap();

    assert_eq!(value2, "computed");
    assert_eq!(call_count, 1); // Should not increment
}

#[tokio::test]
async fn test_reject_empty_key() {
    let cache = MemoryCache::new();
    let result = cache.set("", &"value", None).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_reject_zero_ttl() {
    let cache = MemoryCache::new();
    let result = cache
        .set("k", &"value", Some(Duration::from_secs(0)))
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_memory_cache_stats() {
    let cache = MemoryCache::new();
    cache.set("k", &"v", None).await.expect("set");
    let _v: Option<String> = cache.get("k").await.expect("get");
    let _missing: Option<String> = cache.get("missing").await.expect("get");
    cache.delete("k").await.expect("delete");

    let stats = cache.stats();
    assert_eq!(stats.sets, 1);
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.deletes, 1);
    assert_eq!(stats.evictions, 0);
}

#[tokio::test]
async fn default_capacity_is_a_ceiling() {
    let cache = MemoryCache::new();
    for i in 0..(DEFAULT_CAPACITY + 5_000) {
        cache.set(&format!("key:{i}"), &"v", None).await.expect("set");
    }

    assert_eq!(cache.len().await, DEFAULT_CAPACITY);
    assert!(!cache.exists("key:0").await.unwrap(), "the cold key went");
    assert!(cache.exists("key:14999").await.unwrap(), "the newest stayed");
    assert_eq!(cache.stats().evictions, 5_000);
}

#[tokio::test]
async fn capacity_and_policy_are_configurable() {
    let cache = MemoryCache::builder()
        .capacity(4)
        .eviction(EvictionPolicy::Fifo)
        .default_ttl(Duration::from_secs(30))
        .build();
    assert_eq!(cache.capacity(), 4);

    for i in 0..100 {
        cache.set(&format!("k{i}"), &i, None).await.expect("set");
    }
    assert_eq!(cache.len().await, 4);
    let newest: Option<u32> = cache.get("k99").await.expect("get");
    assert_eq!(newest, Some(99));
}

#[tokio::test]
async fn a_read_entry_outlives_a_cold_one() {
    let cache = MemoryCache::builder().capacity(3).build();
    for k in ["a", "b", "c"] {
        cache.set(k, &"v", None).await.expect("set");
    }
    let _hot: Option<String> = cache.get("a").await.expect("get");
    cache.set("d", &"v", None).await.expect("set");

    assert!(cache.exists("a").await.unwrap(), "read gave it a second chance");
    assert!(!cache.exists("b").await.unwrap());
}

#[tokio::test]
async fn a_reset_ttl_survives_the_sweep() {
    let cache = MemoryCache::builder().capacity(1_000).build();
    cache.set("k", &"v", Some(Duration::from_millis(30))).await.expect("set");
    cache.set("k", &"v", Some(Duration::from_secs(300))).await.expect("set");
    tokio::time::sleep(Duration::from_millis(60)).await;

    for i in 0..200 {
        cache.set(&format!("filler{i}"), &"v", None).await.expect("set");
    }
    let value: Option<String> = cache.get("k").await.expect("get");
    assert_eq!(value.as_deref(), Some("v"), "the stale deadline was ignored");
}

/// A namespace is a promise that the rest of the store is someone else's,
/// so clearing one must leave the others alone.
#[tokio::test]
async fn flushing_a_namespace_leaves_the_others() {
    let cache = MemoryCache::new();

    cache.set("users:1", &"alice", None).await.unwrap();
    cache.set("posts:1", &"hello", None).await.unwrap();
    cache.set("unrelated", &"keep me", None).await.unwrap();

    cache.flush_prefix("users:").await.unwrap();

    assert_eq!(cache.get::<String>("users:1").await.unwrap(), None);
    assert_eq!(
        cache.get::<String>("posts:1").await.unwrap(),
        Some("hello".to_string())
    );
    assert_eq!(
        cache.get::<String>("unrelated").await.unwrap(),
        Some("keep me".to_string())
    );
}

/// A namespace whose name starts the same is a different namespace, which
/// is why the trailing colon is part of the prefix.
#[tokio::test]
async fn a_similarly_named_namespace_survives() {
    let cache = MemoryCache::new();
    cache.set("users:1", &"a", None).await.unwrap();
    cache.set("users_archive:1", &"b", None).await.unwrap();

    cache.flush_prefix("users:").await.unwrap();

    assert_eq!(
        cache.get::<String>("users_archive:1").await.unwrap(),
        Some("b".to_string())
    );
}

/// The namespaced wrapper clears only its own keys.
#[tokio::test]
async fn the_wrapper_clears_only_its_namespace() {
    use crate::NamespacedCache;

    let users = NamespacedCache::new("users", MemoryCache::new());
    users.set("1", &"alice", None).await.unwrap();
    users.flush().await.unwrap();
    assert_eq!(users.get::<String>("1").await.unwrap(), None);
}

/// A backend that cannot clear one namespace refuses, rather than
/// clearing everything.
#[tokio::test]
async fn a_backend_without_prefix_support_refuses() {
    struct Bare;

    #[async_trait::async_trait]
    impl crate::Cache for Bare {
        async fn get<T>(&self, _: &str) -> crate::Result<Option<T>>
        where
            T: serde::de::DeserializeOwned,
        {
            Ok(None)
        }
        async fn set<T>(&self, _: &str, _: &T, _: Option<std::time::Duration>) -> crate::Result<()>
        where
            T: serde::Serialize + Sync,
        {
            Ok(())
        }
        async fn delete(&self, _: &str) -> crate::Result<()> {
            Ok(())
        }
        async fn exists(&self, _: &str) -> crate::Result<bool> {
            Ok(false)
        }
        async fn flush(&self) -> crate::Result<()> {
            panic!("a namespace flush must not reach the whole store");
        }
    }

    let scoped = crate::NamespacedCache::new("users", Bare);
    assert!(scoped.flush().await.is_err());
}
