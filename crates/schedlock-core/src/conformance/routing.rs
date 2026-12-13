use super::*;

/// Exercise the cluster contract with competing claimants and mixed revisions.
/// # Panics
/// Panics on a registration, routing, ownership or concurrency violation.
pub async fn routing(store: Arc<dyn ClusterStore>) {
    let route = Route::new("reports", 0, 1).unwrap();
    let next = Route::new("reports", 0, 2).unwrap();
    let other = Route::new("reports", 1, 1).unwrap();
    let key = ScheduleKey::new("tenant", "report", "daily").unwrap();
    let due = Utc::now() - chrono::Duration::seconds(5);
    let mut registrations = JoinSet::new();
    for _ in 0..8 {
        let (store, route, key) = (store.clone(), next.clone(), key.clone());
        registrations.spawn(async move {
            store.declare_queue(&route, 2).await.unwrap();
            store
                .register_once(&key, &route, Trigger::once("report", due))
                .await
                .unwrap()
        });
    }
    let id = registrations.join_next().await.unwrap().unwrap();
    while let Some(result) = registrations.join_next().await {
        assert_eq!(result.unwrap(), id);
    }
    assert!(store.declare_queue(&route, 3).await.is_err());
    let ttl = Duration::from_secs(30);
    for target in [&route, &other, &Route::default()] {
        let worker = Worker::new("old", target.clone()).unwrap();
        assert!(store.claim_for(&worker, 8, ttl).await.unwrap().is_empty());
    }
    let new = Worker::new("new", next.clone()).unwrap();
    let lease = store
        .claim_for(&new, 8, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease;
    assert_eq!(lease.id, id);
    store.extend_lease(lease, ttl).await.unwrap();
    assert_eq!(store.owner(id).await.unwrap().as_deref(), Some("new"));
    let trigger = Trigger::once("second", due);
    let duplicate = trigger.id;
    assert!(matches!(
        store
            .insert_batch(&route, vec![trigger.clone(), trigger])
            .await,
        Err(SchedError::Duplicate)
    ));
    assert!(store.get(duplicate).await.unwrap().is_none());
    for partition in [&route, &other] {
        store
            .insert_batch(
                partition,
                (0..4).map(|_| Trigger::once("report", due)).collect(),
            )
            .await
            .unwrap();
    }
    let mut race = JoinSet::new();
    for i in 0..8 {
        let store = store.clone();
        let w = Worker::new(
            &format!("pod-{i}"),
            if i % 2 == 0 {
                route.clone()
            } else {
                other.clone()
            },
        )
        .unwrap();
        race.spawn(async move { store.claim_for(&w, 10, ttl).await.unwrap() });
    }
    let mut won = Vec::new();
    while let Some(result) = race.join_next().await {
        won.extend(result.unwrap());
    }
    assert_eq!(won.len(), 1);
    let second = won.pop().unwrap().lease;
    let stale = Lease {
        token: Uuid::new_v4(),
        ..lease
    };
    let results = store
        .complete_batch(&[stale, lease, second, second])
        .await
        .unwrap();
    assert!(matches!(
        results.as_slice(),
        [
            Err(SchedError::LeaseLost),
            Ok(()),
            Ok(()),
            Err(SchedError::LeaseLost)
        ]
    ));
    assert!(store.owner(id).await.unwrap().is_none());
    assert_eq!(
        store
            .register_once(&key, &next, Trigger::once("report", due))
            .await
            .unwrap(),
        id
    );
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    let mut remaining = 0;
    for target in [route, other] {
        let w = Worker::new("drain", target).unwrap();
        loop {
            let batch = store.claim_for(&w, 10, ttl).await.unwrap();
            if batch.is_empty() {
                break;
            }
            assert!(batch.len() <= 2);
            remaining += batch.len();
            for claim in batch {
                store
                    .administer(claim.lease.id, Command::Cancel)
                    .await
                    .unwrap();
                assert!(store.owner(claim.lease.id).await.unwrap().is_none());
            }
        }
    }
    assert_eq!(remaining, 7);
}

/// Verify priority claim ordering and dynamic partition acquisition, rebalancing, and release.
///
/// # Panics
/// Panics on out-of-order priority claims or overlapping/missing partition leases.
pub async fn partitions_and_priority(store: Arc<dyn PartitionStore>) {
    let route = Route::new("prio", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let due = Utc::now() - chrono::Duration::seconds(10);
    let low = Trigger::once("prio", due).with_priority(Priority::Low);
    let normal = Trigger::once("prio", due).with_priority(Priority::Normal);
    let high = Trigger::once("prio", due).with_priority(Priority::High);
    let critical = Trigger::once("prio", due).with_priority(Priority::Critical);
    let expected = [critical.id, high.id, normal.id, low.id];
    store
        .insert_batch(&route, vec![low, normal, high, critical])
        .await
        .unwrap();
    let stats = store.queue_stats(&route).await.unwrap();
    assert_eq!(stats.due, 4);
    assert_eq!(stats.dead_letters, 0);
    assert!(stats.oldest_due_age >= Duration::from_secs(5));
    assert!(stats.prometheus().contains("schedlock_expired_leases"));
    let page = store
        .list_queue(&route, Some("prio"), None, 2)
        .await
        .unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(
        store
            .list_queue(&route, None, Some(page[1].id), 100)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(
        store
            .list_queue(&route, Some("wrong"), None, 2)
            .await
            .unwrap()
            .is_empty()
    );
    let worker = Worker::new("prio-worker", route.clone()).unwrap();
    let ttl = Duration::from_secs(30);
    for expected_id in expected {
        let claim = store
            .claim_for(&worker, 1, ttl)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.job.id, expected_id);
        store.complete_trigger(claim.lease).await.unwrap();
    }

    let a1 = store
        .acquire_partitions("prio", "pod-a", 4, 4, ttl)
        .await
        .unwrap();
    assert_eq!(
        a1.iter().map(|l| l.partition).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    assert_eq!(
        store.active_partition_owners("prio").await.unwrap(),
        vec!["pod-a".to_string()]
    );
    let b1 = store
        .acquire_partitions("prio", "pod-b", 4, 4, ttl)
        .await
        .unwrap();
    let a2 = store
        .acquire_partitions("prio", "pod-a", 4, 4, ttl)
        .await
        .unwrap();
    assert_eq!(a2.len(), 2);
    assert_eq!(b1.len(), 2);
    let mut union: Vec<u16> = a2.iter().chain(b1.iter()).map(|l| l.partition).collect();
    union.sort_unstable();
    assert_eq!(union, vec![0, 1, 2, 3]);

    let held = &b1[0];
    let assigned = Worker::new("pod-b", Route::new("prio", held.partition, 1).unwrap())
        .unwrap()
        .with_partition_token(held.token);
    store
        .insert_batch(&assigned.route, vec![Trigger::once("guarded", due)])
        .await
        .unwrap();
    let job = store
        .claim_for(&assigned, 1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.extend_lease(job.lease, ttl).await.unwrap();
    store.complete_trigger(job.lease).await.unwrap();
    store.release_partitions("prio", "pod-b").await.unwrap();
    assert!(matches!(
        store.claim_for(&assigned, 1, ttl).await,
        Err(SchedError::LeaseLost)
    ));
    let a3 = store
        .acquire_partitions("prio", "pod-a", 4, 4, ttl)
        .await
        .unwrap();
    assert_eq!(
        a3.iter().map(|l| l.partition).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    store.release_partitions("prio", "pod-a").await.unwrap();
    assert!(
        store
            .active_partition_owners("prio")
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn memory_routing() {
    routing(Arc::new(MemoryStore::default())).await;
}

#[tokio::test]
async fn memory_partitions_and_priority() {
    partitions_and_priority(Arc::new(MemoryStore::default())).await;
}
