//! Measure claim and completion latency at different queue depths without setup time.
use schedlock_core::*;
use std::time::{Duration, Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    for count in [128, 1024, 8192] {
        let store = MemoryStore::default();
        let due = Utc::now() - chrono::Duration::hours(1);
        for _ in 0..count {
            store.insert(Trigger::once("bench", due)).await.unwrap();
        }
        let start = Instant::now();
        let mut samples = Vec::new();
        let mut completed = 0;
        while completed < count {
            let before = Instant::now();
            let claims = store
                .claim_due_triggers(32, Duration::from_secs(30))
                .await
                .unwrap();
            assert_eq!(claims.len(), 32);
            for claim in claims {
                store.complete_trigger(claim.lease).await.unwrap();
                completed += 1;
            }
            samples.push(before.elapsed().as_micros());
        }
        let elapsed = start.elapsed().as_secs_f64();
        samples.sort_unstable();
        println!(
            "depth={count} jobs/s={:.0} batch=32 p50_us={} p99_us={}",
            count as f64 / elapsed,
            samples[samples.len() / 2],
            samples[(samples.len() - 1) * 99 / 100]
        );
    }
}
