//! RedisCache beyond the Cache trait, on a real Redis.
//!
//! Set `TOXI_CACHE_TEST_REDIS_URL` to run these; without it they skip.

#![cfg(feature = "redis")]

use std::time::Duration;
use toxi_cache::{Cache, RedisCache};

fn cache() -> Option<RedisCache> {
    let url = std::env::var("TOXI_CACHE_TEST_REDIS_URL").ok().filter(|u| !u.is_empty())?;
    Some(RedisCache::new(&url).expect("valid url"))
}

fn key(name: &str) -> String {
    format!("toxi-cache-test:{}:{name}", std::process::id())
}

#[tokio::test]
async fn raw_strings_are_not_json_quoted() {
    let Some(cache) = cache() else { return };
    let k = key("raw");
    cache.set_raw(&k, "plain", Some(Duration::from_secs(30))).await.unwrap();
    let mut conn = cache.connection().await.unwrap();
    let stored: String = redis::cmd("GET").arg(&k).query_async(&mut conn).await.unwrap();
    assert_eq!(stored, "plain");
    assert_eq!(cache.get_raw(&k).await.unwrap().as_deref(), Some("plain"));

    // the trait still writes JSON
    cache.set(&k, &"plain", None).await.unwrap();
    assert_eq!(cache.get_raw(&k).await.unwrap().as_deref(), Some("\"plain\""));
    cache.delete(&k).await.unwrap();
}

#[tokio::test]
async fn nx_incr_expire_ttl() {
    let Some(cache) = cache() else { return };
    let k = key("lock");
    cache.delete(&k).await.unwrap();
    assert!(cache.set_raw_nx(&k, "me", Some(Duration::from_secs(30))).await.unwrap());
    assert!(!cache.set_raw_nx(&k, "you", None).await.unwrap());
    assert!(!cache.set_nx(&k, &1, None).await.unwrap());
    assert_eq!(cache.get_raw(&k).await.unwrap().as_deref(), Some("me"));
    cache.delete(&k).await.unwrap();

    let c = key("counter");
    cache.delete(&c).await.unwrap();
    assert_eq!(cache.incr(&c, 1).await.unwrap(), 1);
    assert_eq!(cache.incr(&c, 5).await.unwrap(), 6);
    assert_eq!(cache.get::<i64>(&c).await.unwrap(), Some(6));
    assert_eq!(cache.ttl(&c).await.unwrap(), None);
    assert!(cache.expire(&c, Duration::from_secs(60)).await.unwrap());
    assert!(cache.ttl(&c).await.unwrap().unwrap() > Duration::from_secs(50));
    cache.delete(&c).await.unwrap();
    assert!(!cache.expire(&c, Duration::from_secs(60)).await.unwrap());
}

#[tokio::test]
async fn sorted_sets_lists_and_pipelines() {
    let Some(cache) = cache() else { return };
    let z = key("board");
    cache.delete(&z).await.unwrap();
    assert!(cache.zadd(&z, "b", 2.0).await.unwrap());
    assert!(cache.zadd(&z, "a", 1.0).await.unwrap());
    assert!(!cache.zadd(&z, "a", 3.0).await.unwrap());
    assert_eq!(cache.zrange(&z, 0, -1).await.unwrap(), vec!["b", "a"]);
    assert_eq!(
        cache.zrange_withscores(&z, 0, 0).await.unwrap(),
        vec![("b".to_string(), 2.0)]
    );
    assert!(cache.zrem(&z, "b").await.unwrap());
    cache.delete(&z).await.unwrap();

    let l = key("list");
    cache.delete(&l).await.unwrap();
    assert_eq!(cache.rpush(&l, &["x", "y"]).await.unwrap(), 2);
    assert_eq!(
        cache.blpop(&[&l], Duration::from_secs(1)).await.unwrap(),
        Some((l.clone(), "x".to_string()))
    );
    cache.blpop(&[&l], Duration::from_secs(1)).await.unwrap();
    assert_eq!(cache.blpop(&[&l], Duration::from_secs(1)).await.unwrap(), None);

    let p = key("piped");
    let mut pipe = redis::pipe();
    pipe.atomic().incr(&p, 2).expire(&p, 60).ignore().get(&p).del(&p).ignore();
    let (after, now): (i64, i64) = cache.pipeline(&pipe).await.unwrap();
    assert_eq!((after, now), (2, 2));
}

#[test]
fn bad_keys_are_refused_before_any_connection() {
    let cache = RedisCache::new("redis://127.0.0.1:1/").unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        assert!(matches!(
            cache.set_raw("", "x", None).await,
            Err(toxi_cache::CacheError::InvalidKey(_))
        ));
        assert!(matches!(
            cache.expire("k", Duration::ZERO).await,
            Err(toxi_cache::CacheError::InvalidTtl)
        ));
    });
}
