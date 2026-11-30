//! Driven by scripts/failover.sh against two disposable, replicated databases.
#![cfg(all(feature = "postgres", feature = "mariadb"))]

use schedlock::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[tokio::test]
#[ignore = "requires the failover harness"]
async fn promote_replica() {
    let url = std::env::var("SCHEDLOCK_TEST_WRITER").unwrap();
    let store: Arc<dyn AdminStore> = if url.starts_with("postgres:") {
        let db = PostgresStore::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        Arc::new(db)
    } else {
        let db = MariaDbStore::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        Arc::new(db)
    };
    let trigger = Trigger::once("probe", Utc::now() - Duration::from_secs(10));
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    // Replicate queued work before the probe is claimed. One worker slot keeps
    // these rows Pending until the original probe loses its lease.
    let mut backlog = Vec::new();
    let due = Utc::now() - Duration::from_secs(1);
    for _ in 0..256 {
        let job = Trigger::once("backlog", due);
        backlog.push(job.id);
        store.insert(job).await.unwrap();
    }
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            poll_interval: Duration::from_millis(10),
            lease_duration: Duration::from_secs(4),
            heartbeat_interval: Duration::from_millis(500),
            concurrency: 1,
        },
    )
    .unwrap()
    .with_resilience(Resilience {
        store_timeout: Duration::from_secs(1),
        max_poll_backoff: Duration::from_secs(2),
        ..Resilience::default()
    })
    .unwrap();
    let metrics = scheduler.metrics();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let stop = CancellationToken::new();
    let completed = Arc::new(AtomicUsize::new(0));
    let done = stop.clone();
    let total = backlog.len() + 1;
    let completed_count = completed.clone();
    let drain = stop.clone();
    scheduler.register("backlog", move |_| {
        if completed_count.fetch_add(1, Ordering::SeqCst) + 1 == total {
            drain.cancel();
        }
        async { Ok(()) }
    });
    scheduler.register("probe", move |job| {
        let done = done.clone();
        let attempt = count.fetch_add(1, Ordering::SeqCst);
        let completed = completed.clone();
        async move {
            assert_eq!(job.id, id);
            if attempt == 0 {
                // The harness kills the old primary after this claim replicates.
                std::future::pending::<()>().await;
            }
            if completed.fetch_add(1, Ordering::SeqCst) + 1 == total {
                done.cancel();
            }
            Ok(())
        }
    });
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(100), scheduler.run(stop))
        .await
        .unwrap();
    assert!(matches!(result, Err(SchedError::LeaseLost)), "{result:?}");
    println!(
        "failover: interrupted probe and {} queued jobs drained in {:.2}s from scheduler start",
        backlog.len(),
        started.elapsed().as_secs_f64()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    for key in backlog {
        assert_eq!(
            store.get(key).await.unwrap().unwrap().state,
            State::Completed
        );
        let events = store.history(key, 0, 3).await.unwrap();
        assert_eq!(
            events.iter().map(|e| e.event.kind).collect::<Vec<_>>(),
            [EventKind::Claimed, EventKind::Succeeded]
        );
    }
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    let events = store.history(id, 0, 100).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.event.kind).collect::<Vec<_>>(),
        [
            EventKind::Claimed,
            EventKind::Reclaimed,
            EventKind::Succeeded
        ]
    );
    assert!(
        events
            .iter()
            .all(|e| e.event.scheduled_at == events[0].event.scheduled_at)
    );
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_lease_losses_total 1\n")
    );
    assert!(
        !metrics
            .prometheus()
            .contains("schedlock_store_errors_total 0\n")
    );
}
