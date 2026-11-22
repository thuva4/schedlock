//! Shared black-box tests for an isolated, empty store.
use crate::*;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::Barrier,
    task::JoinSet,
    time::{sleep, timeout},
};

/// Race ten independent schedulers and check every handler invocation and persisted result.
///
/// # Panics
/// Panics on a duplicate, a lost execution, a store error or a timeout.
pub async fn clustered_claims(store: Arc<dyn JobStore>) {
    timeout(Duration::from_secs(60), async {
        let mut expected = HashSet::new();
        for i in 0..100 {
            let trigger = Trigger::once("record", Utc::now() - chrono::Duration::hours(1))
                .payload(serde_json::json!({"index": i}));
            expected.insert(trigger.id);
            store.insert(trigger).await.unwrap();
        }
        let calls = Arc::new(Mutex::new(Vec::new()));
        let start = Arc::new(Barrier::new(10));
        let stop = CancellationToken::new();
        let mut workers = JoinSet::new();
        for _ in 0..10 {
            let (start, stop, calls) = (start.clone(), stop.clone(), calls.clone());
            let mut scheduler = Scheduler::new(
                store.clone(),
                Config {
                    concurrency: 2,
                    poll_interval: Duration::from_millis(10),
                    ..Config::default()
                },
            )
            .unwrap();
            scheduler.register("record", move |job| {
                let calls = calls.clone();
                async move {
                    calls.lock().unwrap().push(job.id);
                    assert!(job.payload["index"].as_u64().unwrap() < 100);
                    sleep(Duration::from_millis(5)).await;
                    Ok(())
                }
            });
            workers.spawn(async move {
                start.wait().await;
                scheduler.run(stop).await
            });
        }
        while calls.lock().unwrap().len() < 100 {
            sleep(Duration::from_millis(10)).await;
        }
        stop.cancel();
        while let Some(result) = workers.join_next().await {
            result.unwrap().unwrap();
        }
        let actual = calls.lock().unwrap().clone();
        assert_eq!(actual.len(), 100, "total executions");
        assert_eq!(actual.into_iter().collect::<HashSet<_>>(), expected);
        for id in expected {
            assert_eq!(
                store.get(id).await.unwrap().unwrap().state,
                State::Completed
            );
        }
    })
    .await
    .expect("cluster did not drain in 60 seconds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_cluster() {
    clustered_claims(Arc::new(MemoryStore::default())).await;
}
