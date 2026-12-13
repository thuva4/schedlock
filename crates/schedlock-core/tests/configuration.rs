use schedlock_core::*;
use std::{sync::Arc, time::Duration};

#[test]
fn invalid_timers_limits_and_routes_are_rejected() {
    let store = Arc::new(MemoryStore::default());
    let new = || Scheduler::new(store.clone(), Config::default()).unwrap();
    let zero = Duration::ZERO;
    let second = Duration::from_secs(1);
    for cfg in [
        Config {
            concurrency: 0,
            ..Config::default()
        },
        Config {
            heartbeat_interval: zero,
            ..Config::default()
        },
        Config {
            poll_interval: zero,
            ..Config::default()
        },
        Config {
            poll_interval: Duration::MAX,
            ..Config::default()
        },
        Config {
            lease_duration: Duration::from_nanos(101),
            heartbeat_interval: Duration::from_nanos(10),
            ..Config::default()
        },
    ] {
        assert!(Scheduler::new(store.clone(), cfg).is_err());
    }
    for limits in [
        Resilience {
            store_timeout: zero,
            ..Resilience::default()
        },
        Resilience {
            execution_timeout: Duration::from_nanos(1),
            ..Resilience::default()
        },
        Resilience {
            max_poll_backoff: Duration::MAX,
            ..Resilience::default()
        },
    ] {
        assert!(new().with_resilience(limits).is_err());
    }
    assert!(new().with_persistence_limits(zero, second).is_err());
    assert!(new().with_persistence_limits(second, zero).is_err());
    assert!(new().with_cancellation_grace(Duration::MAX).is_err());
    for (count, cap) in [(0, 1), (1, 0)] {
        assert!(
            new()
                .with_dynamic_partitions(store.clone(), count, cap)
                .is_err()
        );
    }
    for (slots, breaker) in [(0, None), (1, Some((0, second))), (1, Some((1, zero)))] {
        assert!(new().limit_handler("work", slots, zero, breaker).is_err());
    }
    for name in ["", "a/b", "contains space", &"x".repeat(97)] {
        assert!(Route::new(name, 0, 1).is_err());
        assert!(Worker::new(name, Route::default()).is_err());
        assert!(ScheduleKey::new("group", name, "trigger").is_err());
    }
    assert!(Route::new("q", 0, 0).is_err());
}

#[tokio::test]
async fn invalid_retention_settings_do_not_run() {
    let store = MemoryStore::default();
    for config in [
        RetentionConfig::default().with_interval(Duration::ZERO),
        RetentionConfig::default().with_store_timeout(Duration::ZERO),
        RetentionConfig::default().with_max_batches_per_sweep(0),
        RetentionConfig::default().with_completed_ttl(Some(Duration::MAX)),
        RetentionConfig::default().with_history_ttl(Some(Duration::MAX)),
    ] {
        assert!(matches!(
            run_retention_sweep(&store, &config).await,
            Err(SchedError::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn dispatcher_rejects_a_loop_before_claiming() {
    let store = Arc::new(MemoryStore::default());
    let job = Trigger::once("work", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let runner = Scheduler::dispatcher(store.clone(), Config::default(), Route::default()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), runner.run(CancellationToken::new()))
        .await
        .unwrap();
    assert!(matches!(result, Err(SchedError::Invalid(_))));
    assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Pending);
}
