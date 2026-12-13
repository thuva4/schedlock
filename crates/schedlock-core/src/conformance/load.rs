use super::*;

/// Continuously feed four schedulers in bounded waves. Check every execution
/// and final state and report end-to-end latency to handler entry.
///
/// # Panics
/// Panics on duplicate, missing or uncommitted work, or on a stalled queue.
pub async fn sustained_load(store: Arc<dyn JobStore>, duration: Duration) {
    use std::time::Instant;
    let stop = CancellationToken::new();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let mut runners = JoinSet::new();
    for _ in 0..4 {
        let mut runner = Scheduler::new(
            store.clone(),
            Config {
                poll_interval: Duration::from_millis(10),
                ..Config::default()
            },
        )
        .unwrap();
        let send = send.clone();
        runner.register("load", move |job| {
            send.send((job.id, Instant::now())).unwrap();
            async { Ok(()) }
        });
        runners.spawn(runner.run(stop.clone()));
    }
    drop(send);
    let mut samples = Vec::new();
    let start = Instant::now();
    loop {
        timeout(Duration::from_secs(60), async {
            let mut pending = std::collections::HashMap::new();
            for _ in 0..64 {
                let trigger = Trigger::once("load", Utc::now() - chrono::Duration::seconds(1));
                pending.insert(trigger.id, Instant::now());
                store.insert(trigger).await.unwrap();
            }
            let mut completed = Vec::new();
            while !pending.is_empty() {
                let (id, at) = receive.recv().await.unwrap();
                let sent = pending.remove(&id).expect("duplicate or unrelated job");
                samples.push((at - sent).as_micros());
                completed.push(id);
            }
            for id in completed {
                while store.get(id).await.unwrap().unwrap().state != State::Completed {
                    sleep(Duration::from_millis(5)).await;
                }
            }
        })
        .await
        .expect("load wave stalled");
        if start.elapsed() >= duration {
            break;
        }
    }
    stop.cancel();
    while let Some(run) = runners.join_next().await {
        run.unwrap().unwrap();
    }
    assert!(receive.recv().await.is_none(), "unexpected extra execution");
    let elapsed = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let percentile = |p: usize| samples[(samples.len() - 1) * p / 100];
    println!(
        "schedlock load: {} jobs in {:.2}s, {:.1} jobs/s, submit-to-start us p50={} p95={} p99={}",
        samples.len(),
        elapsed,
        samples.len() as f64 / elapsed,
        percentile(50),
        percentile(95),
        percentile(99)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "sustained benchmark"]
async fn memory_load() {
    sustained_load(Arc::new(MemoryStore::default()), Duration::from_secs(30)).await;
}
