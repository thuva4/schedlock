use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn expiry_while_waiting_for_a_lock() {
    let db = Database::ready().await;
    let store = db.store;
    let pool = db.pool;
    let due = Utc::now() - chrono::Duration::minutes(1);
    // A statement sent before expiry can wait past it on another transaction.
    // All writes must check database time after acquiring the lock.
    for renew in [false, true] {
        let job = Trigger::once("lock-wait", due);
        let id = job.id;
        store.insert(job).await.unwrap();
        let claim = store
            .claim_due_triggers(1, Duration::from_millis(400))
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.job.id, id);
        let mut lock = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM schedlock_triggers WHERE id=? FOR UPDATE")
            .bind(id.to_string())
            .fetch_one(&mut *lock)
            .await
            .unwrap();
        let pending = store.clone();
        let write = tokio::spawn(async move {
            if renew {
                pending
                    .extend_lease(claim.lease, Duration::from_secs(30))
                    .await
            } else {
                pending.complete_trigger(claim.lease).await
            }
        });
        tokio::time::sleep(Duration::from_millis(550)).await;
        lock.commit().await.unwrap();
        assert!(matches!(write.await.unwrap(), Err(SchedError::LeaseLost)));
        store.administer(id, Command::Cancel).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn queue_locks_and_renewal() {
    let db = Database::ready().await;
    let store = db.store;
    let pool = db.pool;
    let url = db.url;
    let due = Utc::now() - chrono::Duration::minutes(1);
    {
        // Exercise the optional admission mutex. The held queue lock must
        // allow the insert's FK check and still serialize capped admissions.
        let route = Route::new("guarded", 0, 1).unwrap();
        store.declare_queue(&route, 1).await.unwrap();
        sqlx::query("INSERT INTO schedlock_queue_guards(name) VALUES ('guarded')")
            .execute(&pool)
            .await
            .unwrap();
        let mut guard = pool.begin().await.unwrap();
        sqlx::query("SELECT name FROM schedlock_queue_guards WHERE name='guarded' FOR UPDATE")
            .fetch_one(&mut *guard)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(3),
            store.insert_batch(&route, vec![Trigger::once("probe", due)]),
        )
        .await
        .unwrap()
        .unwrap();
        let worker = Worker::new("guard-test", route).unwrap();
        let claim = store.claim_for(&worker, 1, Duration::from_secs(30));
        tokio::pin!(claim);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut claim)
                .await
                .is_err()
        );
        guard.commit().await.unwrap();
        let lease = claim.await.unwrap().pop().unwrap().lease;
        store
            .extend_lease(lease, Duration::from_secs(30))
            .await
            .unwrap();
        store.complete_trigger(lease).await.unwrap();
    }
    {
        // A shared lock allows InnoDB's FK check on renewal but blocks an
        // unnecessary exclusive queue lock. A cache miss must also work with
        // only the connection already held by the renewal transaction.
        let route = Route::new("uncached", 0, 1).unwrap();
        store.declare_queue(&route, 0).await.unwrap();
        store
            .insert_batch(&route, vec![Trigger::once("probe", due)])
            .await
            .unwrap();
        let worker = Worker::new("uncached-test", route).unwrap();
        let lease = store
            .claim_for(&worker, 1, Duration::from_secs(30))
            .await
            .unwrap()[0]
            .lease;
        let single = MariaDbStore::pool_options()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let fresh = MariaDbStore::new(single.clone());
        let mut lock = pool.begin().await.unwrap();
        sqlx::query("SELECT name FROM schedlock_queues WHERE name='uncached' LOCK IN SHARE MODE")
            .fetch_one(&mut *lock)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            fresh.extend_lease(lease, Duration::from_secs(60)),
        )
        .await
        .unwrap()
        .unwrap();
        lock.rollback().await.unwrap();
        store.complete_trigger(lease).await.unwrap();
        single.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn priority_skips_locked_rows() {
    let db = Database::ready().await;
    let store = db.store;
    let pool = db.pool;
    let due = Utc::now() - chrono::Duration::minutes(1);
    // A locked critical job and future high jobs must not hide eligible work.
    let route = Route::new("rank-probe", 1, 2).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let critical = Trigger::once("probe", due).with_priority(Priority::Critical);
    let high = Trigger::once("probe", Utc::now() + Duration::from_secs(3600))
        .with_priority(Priority::High);
    let normal = Trigger::once("probe", due);
    let low = Trigger::once("probe", due).with_priority(Priority::Low);
    let ids = [critical.id, high.id, normal.id, low.id];
    store
        .insert_batch(&route, vec![low, normal, critical, high])
        .await
        .unwrap();
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM schedlock_triggers WHERE id=? FOR UPDATE")
        .bind(ids[0].to_string())
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    let worker = Worker::new("probe", route.clone()).unwrap();
    let claimed = store
        .claim_for(&worker, 2, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        claimed.iter().map(|c| c.job.id).collect::<Vec<_>>(),
        ids[2..]
    );
    lock.rollback().await.unwrap();
    store
        .update(claimed[0].lease, Update::Permanent("test".into()))
        .await
        .unwrap();
    store.complete_trigger(claimed[1].lease).await.unwrap();
    let snapshot = store.queue_stats(&route).await.unwrap();
    assert_eq!(
        (snapshot.due, snapshot.dead_letters, snapshot.expired_leases),
        (1, 1, 0)
    );
    for id in &ids[..2] {
        store.administer(*id, Command::Cancel).await.unwrap();
    }
    store.administer(ids[2], Command::Discard).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn independent_partition_rebalance() {
    let db = Database::ready().await;
    let store = db.store;
    let pool = db.pool;
    let route = Route::new("rank-probe", 1, 2).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    // A claim on partition 0 must not stall a rebalance that only takes
    // partition 1. Keep the assignment locked as a live claimant would.
    let ttl = Duration::from_secs(30);
    let held = store
        .acquire_partitions("rank-probe", "pod-a", 2, 1, ttl)
        .await
        .unwrap();
    assert_eq!(held[0].partition, 0);
    let mut lock = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT partition_id FROM schedlock_partitions
                 WHERE queue_name='rank-probe' AND partition_id=0 LOCK IN SHARE MODE",
    )
    .fetch_one(&mut *lock)
    .await
    .unwrap();
    let next = tokio::time::timeout(
        Duration::from_secs(2),
        store.acquire_partitions("rank-probe", "pod-b", 2, 1, ttl),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(next[0].partition, 1);
    lock.rollback().await.unwrap();
    store
        .release_partitions("rank-probe", "pod-a")
        .await
        .unwrap();
    store
        .release_partitions("rank-probe", "pod-b")
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn batch_claims_keep_tokens_bound_to_their_own_jobs() {
    let db = Database::ready().await;
    let store = db.store;
    let due = Utc::now() - Duration::from_secs(5);
    let ttl = Duration::from_secs(60);
    // Exercise a full 128-row write and a shorter second write. Reverse
    // due order relative to insertion so token assignment cannot rely on ID order.
    for revision in [1, 2] {
        let route = Route::new("default", 0, revision).unwrap();
        let worker = Worker::new("batch", route.clone()).unwrap();
        let jobs: Vec<_> = (0..131)
            .map(|i| Trigger::once("batch", due - Duration::from_millis(i)))
            .collect();
        let expected: Vec<_> = jobs.iter().rev().map(|job| job.id).collect();
        for chunk in jobs.chunks(100) {
            store.insert_batch(&route, chunk.to_vec()).await.unwrap();
        }
        if revision == 2 {
            assert!(store.claim_due_triggers(131, ttl).await.unwrap().is_empty());
        }
        let claims = store.claim_for(&worker, 131, ttl).await.unwrap();
        let leases: Vec<_> = claims.iter().map(|c| c.lease).collect();
        assert_eq!(leases.iter().map(|l| l.id).collect::<Vec<_>>(), expected);
        let tokens: std::collections::HashSet<_> = leases.iter().map(|l| l.token).collect();
        assert_eq!(tokens.len(), leases.len());
        let swapped = Lease {
            id: leases[0].id,
            token: leases[1].token,
        };
        assert!(matches!(
            store.complete_trigger(swapped).await,
            Err(SchedError::LeaseLost)
        ));
        for chunk in leases.chunks(128) {
            let results = store.complete_batch(chunk).await.unwrap();
            assert_eq!(results.len(), chunk.len());
            for result in results {
                result.unwrap();
            }
        }
    }
}
