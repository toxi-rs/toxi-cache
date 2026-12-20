use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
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

