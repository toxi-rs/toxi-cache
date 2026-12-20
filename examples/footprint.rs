//! Resident memory and get latency for `MemoryCache`.
//!
//! ```text
//! cargo run --release --example footprint -- mem 200000 [capacity]
//! cargo run --release --example footprint -- lat 300000 [capacity]
//! ```

use std::time::{Duration, Instant};
use toxi_cache::{Cache, MemoryCache};

fn rss_kb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest.trim().trim_end_matches(" kB").trim().parse().unwrap_or(0);
        }
    }
    0
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).cloned().unwrap_or_else(|| "mem".into());
    let n: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(200_000);
    let cap: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);

    let base = rss_kb();
    let cache = if cap == 0 {
        MemoryCache::new()
    } else {
        MemoryCache::builder().capacity(cap).build()
    };
    let value = "x".repeat(64);
    for i in 0..n {
        cache
            .set(&format!("key:{i}"), &value, Some(Duration::from_secs(3600)))
            .await
            .unwrap();
    }

    if mode == "mem" {
        println!("entries requested {n}, held {}", cache.len().await);
        println!("VmRSS baseline {base} kB");
        println!("VmRSS after inserts {} kB", rss_kb());
        return;
    }

    let mut samples = Vec::with_capacity(20_000);
    for i in 0..20_000usize {
        let k = format!("key:{}", i % n);
        let t = Instant::now();
        let _v: Option<String> = cache.get(&k).await.unwrap();
        samples.push(t.elapsed().as_nanos() as u64);
    }
    samples.sort_unstable();
    let mean: u64 = samples.iter().sum::<u64>() / samples.len() as u64;
    println!("entries {n}, held {}, gets {}", cache.len().await, samples.len());
    println!("get mean   {mean:>10} ns");
    println!("get p50    {:>10} ns", samples[samples.len() / 2]);
    println!("get p99    {:>10} ns", samples[samples.len() * 99 / 100]);
    println!("get p99.9  {:>10} ns", samples[samples.len() * 999 / 1000]);
    println!("get max    {:>10} ns", samples[samples.len() - 1]);
}
