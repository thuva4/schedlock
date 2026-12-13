use super::*;

/// Verify transactional handoff and publication after a failed enqueue.
/// # Panics
/// Panics on a lost event, partial handoff or duplicate delivery.
pub async fn outbox(store: Arc<dyn OutboxStore>) {
    let source = Route::new("source", 0, 1).unwrap();
    let target = Route::new("outbox", 0, 1).unwrap();
    store.declare_queue(&source, 0).await.unwrap();
    let producer = Worker::new("dispatcher", source.clone()).unwrap();
    let publisher = Worker::new("publisher", target.clone()).unwrap();
    let payload = Trigger::once("publish", Utc::now() - Duration::from_secs(1)).payload("hello");
    let id = payload.id;
    store.insert_batch(&source, vec![payload]).await.unwrap();
    let dispatcher = Scheduler::dispatcher(store.clone(), Config::default(), target.clone())
        .unwrap()
        .with_worker(producer.clone());
    let rejected = timeout(
        Duration::from_secs(5),
        dispatcher.run(CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(!rejected.is_retryable());
    assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Pending);
    let lease = store
        .claim_for(&producer, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease;
    assert!(
        !store
            .dispatch(lease, &target)
            .await
            .unwrap_err()
            .is_retryable()
    );
    assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Running);
    store.declare_queue(&target, 0).await.unwrap();
    let message = store.dispatch(lease, &target).await.unwrap();
    assert!(matches!(
        store.dispatch(lease, &target).await,
        Err(SchedError::LeaseLost)
    ));
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    let second = Trigger::once("publish", Utc::now() - Duration::from_secs(1)).payload("world");
    let second_id = second.id;
    store.insert_batch(&source, vec![second]).await.unwrap();
    let scheduler = Scheduler::dispatcher(store.clone(), Config::default(), target)
        .unwrap()
        .with_worker(producer);
    let stop = CancellationToken::new();
    let runner = tokio::spawn(scheduler.run(stop.clone()));
    timeout(Duration::from_secs(10), async {
        while store.get(second_id).await.unwrap().unwrap().state != State::Completed {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    runner.await.unwrap().unwrap();
    let deliveries = store
        .claim_for(&publisher, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 2);
    let mut seen = HashSet::new();
    for claim in deliveries {
        let original = if claim.job.id == message {
            id
        } else {
            second_id
        };
        assert_eq!(claim.job.payload["trigger_id"], original.to_string());
        assert_eq!(
            claim.job.payload["payload"],
            if original == id { "hello" } else { "world" }
        );
        assert!(seen.insert(original));
        store.complete_trigger(claim.lease).await.unwrap();
    }
}

#[tokio::test]
async fn memory_outbox() {
    outbox(Arc::new(MemoryStore::default())).await;
}

/// Check the encoded payload budget through dispatch, claim and replay.
/// # Panics
/// Panics if the envelope reduces the producer's budget or bypasses insert validation.
pub async fn outbox_payload_limit(store: Arc<dyn OutboxStore>) {
    let destination = Route::new("boundary", 0, 1).unwrap();
    store.declare_queue(&destination, 0).await.unwrap();
    let worker = Worker::new("consumer", destination.clone()).unwrap();
    let ttl = Duration::from_secs(30);
    let due = Utc::now() - Duration::from_secs(1);
    let max = DEFAULT_MAX_PAYLOAD_BYTES;
    // Two quotes and an escaped newline occupy four encoded bytes.
    let trigger =
        |bytes| Trigger::once("boundary", due).payload(format!("{}\n", "x".repeat(bytes - 4)));
    assert!(matches!(
        store.insert(trigger(max + 1)).await,
        Err(SchedError::Invalid(_))
    ));
    for size in [max - 64, max - 63, max] {
        let source = trigger(size);
        let id = source.id;
        let payload = source.payload.clone();
        store.insert(source).await.unwrap();
        let claim = store
            .claim_due_triggers(1, ttl)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.job.id, id);
        let delivery = store.dispatch(claim.lease, &destination).await.unwrap();
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
        let message = store
            .claim_for(&worker, 1, ttl)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(message.job.id, delivery);
        assert_eq!(message.job.payload["trigger_id"], id.to_string());
        assert_eq!(message.job.payload["payload"], payload);
        if size == max {
            let forged = Trigger::once("external", due).payload(message.job.payload);
            assert!(matches!(
                store.insert(forged).await,
                Err(SchedError::Invalid(_))
            ));
            store
                .fail_trigger(message.lease, "retry".into())
                .await
                .unwrap();
            store.administer(delivery, Command::Replay).await.unwrap();
            let retry = store
                .claim_for(&worker, 1, ttl)
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(retry.job.id, delivery);
            assert_eq!(retry.job.payload["payload"], payload);
            store.complete_trigger(retry.lease).await.unwrap();
        } else {
            store.complete_trigger(message.lease).await.unwrap();
        }
    }
    assert!(store.claim_for(&worker, 1, ttl).await.unwrap().is_empty());
}

#[tokio::test]
async fn memory_outbox_payload_limit() {
    outbox_payload_limit(Arc::new(MemoryStore::default())).await;
}
