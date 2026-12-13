use super::*;

/// Exercise durable successors, including advancement without a handler call.
///
/// # Panics
/// Panics if the backend loses alignment or claims a skipped occurrence.
pub async fn recurrence(store: Arc<dyn JobStore>) {
    let at = Timestamp::from_timestamp(Utc::now().timestamp() - 3600, 123_456_000).unwrap();
    let period = Duration::from_secs(86400);
    let ttl = Duration::from_secs(15);
    for policy in [
        MisfirePolicy::SkipMissed,
        MisfirePolicy::CatchUpAll,
        MisfirePolicy::FireOnceNow,
    ] {
        let mut t = Trigger::interval("tick", at, period);
        t.misfire = policy;
        let id = t.id;
        store.insert(t).await.unwrap();
        let mut claims = store.claim_due_triggers(1, ttl).await.unwrap();
        if policy == MisfirePolicy::SkipMissed {
            assert!(claims.is_empty());
        } else {
            let claim = claims.pop().unwrap();
            assert_eq!(claim.job.scheduled_at, at);
            store.complete_trigger(claim.lease).await.unwrap();
        }
        let row = store.get(id).await.unwrap().unwrap();
        assert_eq!(row.state, State::Pending);
        assert_eq!(row.scheduled_at, at + period);
    }
    let mut cron = Trigger::cron(
        "audit",
        "0 0 0 1 1 ? 2020",
        "2019-01-01T00:00:00Z".parse().unwrap(),
    );
    cron.misfire = MisfirePolicy::CatchUpAll;
    let id = cron.id;
    store.insert(cron).await.unwrap();
    let claim = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.job.id, id);
    store.complete_trigger(claim.lease).await.unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn memory_recurrence() {
    recurrence(Arc::new(MemoryStore::default())).await;
}
