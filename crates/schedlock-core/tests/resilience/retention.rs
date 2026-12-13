use super::*;

#[tokio::test]
async fn memory_store_with_history_disabled_still_purges_completed() {
    let store = Arc::new(MemoryStore::default().with_history(false));
    let job = Trigger::once("work", Utc::now() - chrono::Duration::seconds(1));
    let id = job.id;
    store.insert(job).await.unwrap();
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            poll_interval: Duration::from_millis(10),
            ..Config::default()
        },
    )
    .unwrap();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("work", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    timeout(SECOND * 2, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    assert!(store.history(id, 0, 10).await.unwrap().is_empty());
    let purged = store
        .purge_completed_before(Utc::now() + chrono::Duration::hours(1))
        .await
        .unwrap();
    assert_eq!(purged, 1);
    assert!(store.get(id).await.unwrap().is_none());
}

#[tokio::test]
async fn retention_uses_the_store_clock_and_payload_limits_include_escapes() {
    let now = Utc::now() - Duration::from_secs(8 * 86400);
    let store = MemoryStore::with_clock(move || now);
    assert!(
        store
            .insert(Trigger::once("large", now).payload("\\".repeat(800_000)))
            .await
            .is_err()
    );
    let job = Trigger::once("work", now - SECOND);
    store.insert(job).await.unwrap();
    let claim = store
        .claim_due_triggers(1, SECOND)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete_trigger(claim.lease).await.unwrap();
    assert_eq!(
        run_retention_sweep(&store, &RetentionConfig::default())
            .await
            .unwrap()
            .triggers_purged,
        0
    );
}
