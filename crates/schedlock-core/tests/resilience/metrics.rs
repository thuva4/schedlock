use super::*;

#[tokio::test]
async fn metrics_registry_renders_labeled_series_and_lag_and_error_breakdown() {
    let store = Arc::new(MemoryStore::default().with_retry_jitter(Jitter::None));
    let route_a = Route::new("alpha", 1, 1).unwrap();
    let route_b = Route::new("beta", 2, 1).unwrap();
    store.declare_queue(&route_a, 0).await.unwrap();
    store.declare_queue(&route_b, 0).await.unwrap();

    let past = Utc::now() - chrono::Duration::milliseconds(25);
    let retry_policy = RetryPolicy::exponential(Duration::from_millis(5), Duration::from_millis(5))
        .with_max_retries(1);

    let ok_job = Trigger::once("ok", past);
    let transient_job = Trigger::once("flaky", past).with_retry(retry_policy);
    let perm_job = Trigger::once("bad", past);
    let panic_job = Trigger::once("boom", past);
    let missing_job = Trigger::once("unregistered", past);
    let (ok_id, flaky_id, bad_id, boom_id, missing_id) = (
        ok_job.id,
        transient_job.id,
        perm_job.id,
        panic_job.id,
        missing_job.id,
    );
    store
        .insert_batch(&route_a, vec![ok_job, transient_job, perm_job])
        .await
        .unwrap();
    store
        .insert_batch(&route_b, vec![panic_job, missing_job])
        .await
        .unwrap();

    let cfg = Config {
        concurrency: 4,
        poll_interval: Duration::from_millis(10),
        ..Config::default()
    };
    let mut sched_a = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("worker-a", route_a).unwrap());
    let mut sched_b = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("worker-b", route_b).unwrap());

    let registry = MetricsRegistry::new();
    registry.register(sched_a.metrics());
    registry.register(sched_b.metrics());

    sched_a.register("ok", |_| async { Ok(()) });
    sched_a.register_with_context("flaky", |ctx| async move {
        if ctx.job.retries == 0 {
            Err(JobError::Transient("retry me".into()))
        } else {
            Ok(())
        }
    });
    sched_a.register_with_context("bad", |_| async {
        Err(JobError::Permanent("invalid".into()))
    });
    sched_b.register("boom", |_| async { panic!("kapow") });

    let stop = CancellationToken::new();
    let run_a = tokio::spawn(sched_a.run(stop.clone()));
    let run_b = tokio::spawn(sched_b.run(stop.clone()));

    timeout(SECOND * 3, async {
        while store.get(ok_id).await.unwrap().unwrap().state != State::Completed
            || store.get(flaky_id).await.unwrap().unwrap().state != State::Completed
            || store.get(bad_id).await.unwrap().unwrap().state != State::DeadLetter
            || store.get(boom_id).await.unwrap().unwrap().state != State::DeadLetter
            || store.get(missing_id).await.unwrap().unwrap().state != State::DeadLetter
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    run_a.await.unwrap().unwrap();
    run_b.await.unwrap().unwrap();

    let doc = registry.prometheus();
    assert_eq!(
        doc.matches("# TYPE schedlock_claims_total counter").count(),
        1,
        "{doc}"
    );
    assert_eq!(
        doc.matches("# TYPE schedlock_start_lag_seconds histogram")
            .count(),
        1,
        "{doc}"
    );
    assert_eq!(
        doc.matches("# TYPE schedlock_execution_seconds histogram")
            .count(),
        1,
        "{doc}"
    );
    for expected in [
        "schedlock_claims_total{queue=\"alpha\",partition=\"1\"} 4",
        "schedlock_successes_total{queue=\"alpha\",partition=\"1\"} 2",
        "schedlock_transient_failures_total{queue=\"alpha\",partition=\"1\"} 1",
        "schedlock_permanent_failures_total{queue=\"alpha\",partition=\"1\"} 1",
        "schedlock_retries_total{queue=\"alpha\",partition=\"1\"} 1",
        "schedlock_start_lag_seconds_count{queue=\"alpha\",partition=\"1\"} 4",
        "schedlock_claims_total{queue=\"beta\",partition=\"2\"} 2",
        "schedlock_panics_total{queue=\"beta\",partition=\"2\"} 1",
        "schedlock_missing_handlers_total{queue=\"beta\",partition=\"2\"} 1",
        "schedlock_start_lag_seconds_count{queue=\"beta\",partition=\"2\"} 2",
        "schedlock_poll_seconds_total{queue=\"alpha\",partition=\"1\"}",
        "schedlock_poll_seconds_total{queue=\"beta\",partition=\"2\"}",
    ] {
        assert!(doc.contains(expected), "missing `{expected}` in:\n{doc}");
    }
}

#[tokio::test]
async fn registry_coalesces_routes_and_ignores_duplicate_handles() {
    let registry = MetricsRegistry::new();
    for _ in 0..2 {
        let store = Arc::new(MemoryStore::default());
        store
            .insert(Trigger::once("work", Utc::now()))
            .await
            .unwrap();
        let mut scheduler = Scheduler::new(store.clone(), Config::default())
            .unwrap()
            .with_dynamic_partitions(store, 2, 2)
            .unwrap();
        registry.register(scheduler.metrics());
        registry.register(scheduler.metrics());
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        scheduler.register("work", move |_| {
            cancel.cancel();
            async { Ok(()) }
        });
        timeout(SECOND, scheduler.run(stop)).await.unwrap().unwrap();
    }
    let text = registry.prometheus();
    let mut series = std::collections::HashSet::new();
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        assert!(
            series.insert(line.split_whitespace().next().unwrap()),
            "{line}"
        );
    }
    for name in [
        "claims_total",
        "execution_seconds_count",
        "start_lag_seconds_count",
    ] {
        assert!(
            text.contains(&format!(
                "schedlock_{name}{{queue=\"default\",partition=\"dynamic\"}} 2"
            )),
            "{text}"
        );
    }
}
