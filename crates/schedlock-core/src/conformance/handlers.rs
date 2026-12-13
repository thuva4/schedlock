use super::*;

/// Check typed errors through a real scheduler and the backend's durable history.
/// # Panics
/// Panics on a permanent retry, missing transient retry or timeout.
pub async fn handler_errors(store: Arc<dyn ClusterStore>) {
    let route = Route::new("typed", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let policy = RetryPolicy::exponential(Duration::from_millis(10), Duration::from_secs(1))
        .with_max_retries(3);
    let bad = Trigger::once("invalid", Utc::now()).with_retry(policy.clone());
    let retry = Trigger::once("retry", Utc::now()).with_retry(policy);
    let (bad_id, good_id) = (bad.id, retry.id);
    store.insert_batch(&route, vec![bad, retry]).await.unwrap();
    let mut scheduler = Scheduler::builder(store.clone())
        .concurrency(2)
        .build()
        .unwrap()
        .with_worker(Worker::new("typed-worker", route).unwrap());
    scheduler.register_with_context("invalid", |_| async {
        Err(JobError::Permanent("invalid input".into()))
    });
    scheduler.register_with_context("retry", |ctx| async move {
        if ctx.job.retries == 0 {
            Err(std::io::Error::other("unavailable"))?;
        }
        Ok(())
    });
    let stop = CancellationToken::new();
    let runner = tokio::spawn(scheduler.run(stop.clone()));
    timeout(Duration::from_secs(15), async {
        while store.get(bad_id).await.unwrap().unwrap().state != State::DeadLetter
            || store.get(good_id).await.unwrap().unwrap().state != State::Completed
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    runner.await.unwrap().unwrap();
    let row = store.get(bad_id).await.unwrap().unwrap();
    assert_eq!(row.retries, 0);
    assert_eq!(row.last_error.as_deref(), Some("invalid input"));
    for (id, expected) in [
        (bad_id, vec![EventKind::Claimed, EventKind::DeadLetter]),
        (
            good_id,
            vec![
                EventKind::Claimed,
                EventKind::Retry,
                EventKind::Claimed,
                EventKind::Succeeded,
            ],
        ),
    ] {
        assert_eq!(
            store
                .history(id, 0, 10)
                .await
                .unwrap()
                .iter()
                .map(|h| h.event.kind)
                .collect::<Vec<_>>(),
            expected
        );
    }
    store.administer(bad_id, Command::Discard).await.unwrap();
}

/// A busy handler must not lease its backlog or block unrelated jobs.
/// # Panics
/// Panics if the healthy job cannot start while the limited handler is busy.
pub async fn handler_admission(store: Arc<dyn ClusterStore>) {
    let route = Route::new("handler-admission", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let due = Utc::now() - Duration::from_secs(60);
    if store.supports_handler_batches() {
        // One transaction can fill unrestricted slots without reserving a
        // lease or recording history for the excess limited occurrence.
        let mut worker = Worker::new("batch", route.clone()).unwrap();
        worker.slots.insert("limited".into(), 1);
        let jobs = ["limited", "limited", "healthy", "healthy"]
            .into_iter()
            .enumerate()
            .map(|(index, name)| Trigger::once(name, due + Duration::from_secs(index as u64)))
            .collect::<Vec<_>>();
        let ids: Vec<_> = jobs.iter().map(|job| job.id).collect();
        store.insert_batch(&route, jobs).await.unwrap();
        let claims = store
            .claim_for(&worker, 4, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(
            claims.iter().map(|c| c.job.id).collect::<Vec<_>>(),
            [ids[0], ids[2], ids[3]]
        );
        assert!(store.history(ids[1], 0, 10).await.unwrap().is_empty());
        for claim in claims {
            store.complete_trigger(claim.lease).await.unwrap();
        }
        let next = store
            .claim_for(&worker, 4, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].job.id, ids[1]);
        store.complete_trigger(next[0].lease).await.unwrap();
    }
    let first = Trigger::once("limited", due).with_priority(Priority::Critical);
    let second =
        Trigger::once("limited", due + Duration::from_secs(1)).with_priority(Priority::Critical);
    let healthy = Trigger::once("healthy", due);
    let ids = (first.id, second.id, healthy.id);
    store
        .insert_batch(&route, vec![first, second, healthy])
        .await
        .unwrap();
    let mut scheduler = Scheduler::builder(store.clone())
        .concurrency(2)
        .build()
        .unwrap()
        .with_worker(Worker::new("mixed", route.clone()).unwrap());
    scheduler
        .limit_handler("limited", 1, Duration::ZERO, None)
        .unwrap();
    let stop = CancellationToken::new();
    let finish = stop.clone();
    scheduler.register_with_context("limited", move |ctx| async move {
        ctx.shutdown.cancelled().await;
        Ok(())
    });
    scheduler.register("healthy", move |_| {
        finish.cancel();
        async { Ok(()) }
    });
    timeout(Duration::from_secs(5), scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    for id in [ids.0, ids.2] {
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    }
    let pending = store.get(ids.1).await.unwrap().unwrap();
    assert_eq!(pending.state, State::Pending);
    assert_eq!(pending.retries, 0);
    assert!(store.history(ids.1, 0, 10).await.unwrap().is_empty());
    let stats = store.queue_stats(&route).await.unwrap();
    assert_eq!(stats.due, 1);
    store.administer(ids.1, Command::Cancel).await.unwrap();
}

#[tokio::test]
async fn memory_handler_errors() {
    handler_errors(Arc::new(MemoryStore::default())).await;
}

#[tokio::test]
async fn memory_handler_admission() {
    handler_admission(Arc::new(MemoryStore::default())).await;
}
