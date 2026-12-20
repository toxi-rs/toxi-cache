use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use toxi_cache::{Cache, MemoryCache};

#[tokio::test]
async fn remember_runs_the_closure_once_under_concurrency() {
    let cache = Arc::new(MemoryCache::new());
    let calls = Arc::new(AtomicU64::new(0));
    let mut set = Vec::new();
    for _ in 0..64 {
        let cache = cache.clone();
        let calls = calls.clone();
        set.push(tokio::spawn(async move {
            cache
                .remember("hot", Duration::from_secs(60), || async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok::<_, toxi_cache::CacheError>("value".to_string())
                })
                .await
                .unwrap()
        }));
    }
    for h in set {
        h.await.unwrap();
    }
    println!("closure ran {} times for 64 concurrent misses", calls.load(Ordering::Relaxed));
    assert_eq!(calls.load(Ordering::Relaxed), 1, "one miss, one computation");
}


#[tokio::test]
async fn the_store_does_not_grow_without_end() {
    let cache = MemoryCache::new();
    for i in 0..200_000u32 {
        cache.set(&format!("key:{i}"), &i, None).await.unwrap();
    }
    // The capacity is the ceiling, and the keys that went in first are the
    // ones that went.
    assert!(!cache.exists("key:0").await.unwrap(), "200k in, 200k still there");
    assert!(cache.exists("key:199999").await.unwrap());
    assert_eq!(cache.len().await, toxi_cache::DEFAULT_CAPACITY);
}

#[tokio::test]
async fn no_get_pays_for_a_full_store_sweep() {
    let cache = MemoryCache::builder().capacity(150_000).build();
    for i in 0..150_000u32 {
        cache.set(&format!("key:{i}"), &i, None).await.unwrap();
    }

    let mut slow = 0;
    let mut worst = Duration::ZERO;
    for i in 0..10_000usize {
        let key = format!("key:{}", i % 150_000);
        let started = Instant::now();
        let _v: Option<u32> = cache.get(&key).await.unwrap();
        let took = started.elapsed();
        worst = worst.max(took);
        if took > Duration::from_millis(1) {
            slow += 1;
        }
    }
    println!("worst get at 150k entries: {worst:?}, over 1ms: {slow}");
    assert!(slow <= 2, "{slow} gets over 1ms, worst {worst:?}");
}
