use super::*;

/// Check atomic administration, replay, fencing, history and retention on an idle store.
///
/// # Panics
/// Panics on unexpected state or execution order.
pub async fn administration(store: Arc<dyn AdminStore>) {
    let due = Utc::now() - chrono::Duration::minutes(1);
    let ttl = Duration::from_secs(20);
    let trigger = Trigger::once("admin", due).payload("preserved".repeat(1024));
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    store.administer(id, Command::Pause).await.unwrap();
    assert!(store.administer(id, Command::Pause).await.is_err());
    store
        .administer(
            id,
            Command::Reschedule(Schedule::Interval {
                first: due,
                every: Duration::from_secs(3600),
            }),
        )
        .await
        .unwrap();
    assert!(store.claim_due_triggers(1, ttl).await.unwrap().is_empty());
    let all = store.list(None, None, 1000).await.unwrap();
    assert_eq!(
        all.iter().find(|r| r.id == id).unwrap().control,
        Control::Paused
    );
    assert!(
        store
            .list(None, Some(id), 10)
            .await
            .unwrap()
            .iter()
            .all(|r| r.id > id)
    );
    store.administer(id, Command::Resume).await.unwrap();
    let claim = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.job.payload, "preserved".repeat(1024));
    assert!(store.administer(id, Command::Pause).await.is_err());
    store
        .fail_trigger(claim.lease, "failure".into())
        .await
        .unwrap();
    assert!(
        store
            .dead_letters(None, 100)
            .await
            .unwrap()
            .iter()
            .any(|r| r.id == id)
    );
    store.administer(id, Command::Replay).await.unwrap();
    let replay = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.job.scheduled_at, replay.job.scheduled_at);
    assert_ne!(claim.lease.token, replay.lease.token);
    store.complete_trigger(replay.lease).await.unwrap();
    let next = store.get(id).await.unwrap().unwrap();
    assert_eq!(
        next.scheduled_at,
        claim.job.scheduled_at + chrono::Duration::hours(1)
    );
    store.administer(id, Command::Cancel).await.unwrap();
    let history = store.history(id, 0, 100).await.unwrap();
    use EventKind::*;
    assert_eq!(
        history
            .iter()
            .map(|entry| entry.event.kind)
            .collect::<Vec<_>>(),
        [
            Paused,
            Rescheduled,
            Resumed,
            Claimed,
            DeadLetter,
            Replayed,
            Claimed,
            Succeeded,
            Cancelled
        ]
    );
    assert_eq!(
        store.history(id, history[0].sequence, 1).await.unwrap()[0]
            .event
            .kind,
        Rescheduled
    );
    for cancel in [false, true] {
        let t = Trigger::once("cancel", due);
        let id = t.id;
        store.insert(t).await.unwrap();
        let claim = store
            .claim_due_triggers(1, ttl)
            .await
            .unwrap()
            .pop()
            .unwrap();
        if cancel {
            store.administer(id, Command::Cancel).await.unwrap();
            assert!(matches!(
                store.complete_trigger(claim.lease).await,
                Err(SchedError::LeaseLost)
            ));
        } else {
            store
                .fail_trigger(claim.lease, "discard".into())
                .await
                .unwrap();
            store.administer(id, Command::Discard).await.unwrap();
            assert!(store.administer(id, Command::Replay).await.is_err());
        }
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    }
    let cutoff = Utc::now() + chrono::Duration::hours(1);
    let mut removed = 0;
    loop {
        let batch = store.prune_history(cutoff).await.unwrap();
        assert!(batch <= 1000);
        if batch == 0 {
            break;
        }
        removed += batch;
    }
    assert!(removed >= 9);
    assert!(store.history(id, 0, 100).await.unwrap().is_empty());
}

#[tokio::test]
async fn memory_admin() {
    administration(Arc::new(MemoryStore::default())).await;
}

/// Verify retention on an isolated database, including a batch over the purge limit.
/// # Panics
/// Panics on premature deletion, lost history or an unbounded purge.
pub async fn retention(store: Arc<dyn ClusterStore>) {
    let cutoff = Utc::now() + chrono::Duration::hours(1);
    while store.purge_completed_before(cutoff).await.unwrap() > 0 {}
    let route = Route::new("retention", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let worker = Worker::new("retention-worker", route.clone()).unwrap();
    let ttl = Duration::from_secs(60);
    let old = Utc::now() - chrono::Duration::days(30);
    let trigger = || Trigger::once("expire", old);
    let key = ScheduleKey::new("ci", "retain", "singleton").unwrap();
    let fixed = store.register_once(&key, &route, trigger()).await.unwrap();
    assert_eq!(store.get_by_key(&key).await.unwrap(), Some(fixed));
    let registered = store
        .claim_for(&worker, 1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete_trigger(registered.lease).await.unwrap();
    let items: Vec<_> = (0..1003).map(|_| trigger()).collect();
    store.insert_batch(&route, items).await.unwrap();
    let mut claims = store.claim_for(&worker, 512, ttl).await.unwrap();
    let leased = claims.pop().unwrap().lease;
    let dead = claims.pop().unwrap().lease;
    store.fail_trigger(dead, "bad".into()).await.unwrap();
    let sample = claims[0].job.id;
    for _ in 0..2 {
        let leases: Vec<_> = claims.iter().map(|c| c.lease).collect();
        assert!(
            store
                .complete_batch(&leases)
                .await
                .unwrap()
                .iter()
                .all(Result::is_ok)
        );
        claims = store.claim_for(&worker, 512, ttl).await.unwrap();
    }
    assert!(claims.is_empty());
    assert_eq!(
        store
            .purge_completed_before(old + chrono::Duration::days(1))
            .await
            .unwrap(),
        0
    );
    assert_eq!(store.purge_completed_before(cutoff).await.unwrap(), 1000);
    assert_eq!(store.purge_completed_before(cutoff).await.unwrap(), 1);
    assert!(store.get(sample).await.unwrap().is_none());
    assert_eq!(store.history(sample, 0, 10).await.unwrap().len(), 2);
    assert_eq!(
        store.get(leased.id).await.unwrap().unwrap().state,
        State::Running
    );
    assert_eq!(
        store.get(dead.id).await.unwrap().unwrap().state,
        State::DeadLetter
    );
    assert_eq!(
        store.register_once(&key, &route, trigger()).await.unwrap(),
        fixed
    );
    assert_eq!(
        store.get(fixed).await.unwrap().unwrap().state,
        State::Completed
    );
    store.administer(dead.id, Command::Discard).await.unwrap();
    store.administer(leased.id, Command::Cancel).await.unwrap();
    assert_eq!(store.purge_completed_before(cutoff).await.unwrap(), 2);
}

#[tokio::test]
async fn memory_retention() {
    retention(Arc::new(MemoryStore::default())).await;
}
