use schedlock_core::*;
use schedlock_mariadb::MariaDbStore;
use std::{sync::Arc, time::Duration};
use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn cluster() {
    let tag = std::env::var("DB_TAG").unwrap_or_else(|_| "11.4".into());
    let db = GenericImage::new("mariadb", tag.as_str())
        .with_exposed_port(3306.tcp())
        .with_env_var("MARIADB_ROOT_PASSWORD", "test")
        .with_env_var("MARIADB_DATABASE", "schedlock")
        .with_env_var("MARIADB_USER", "schedlock")
        .with_env_var("MARIADB_PASSWORD", "test")
        .start()
        .await
        .unwrap();
    let host = db.get_host().await.unwrap();
    let port = db.get_host_port_ipv4(3306.tcp()).await.unwrap();
    let url = format!("mysql://schedlock:test@{host}:{port}/schedlock");
    let store = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            match MariaDbStore::connect(&url).await {
                Ok(store) => break Arc::new(store),
                Err(e) => {
                    eprintln!("waiting for mariadb: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    })
    .await
    .unwrap();
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    // The test container has no trusted server certificate. Even a URL
    // explicitly disabling TLS must not downgrade the verified constructor.
    assert!(
        MariaDbStore::connect_verified(
            &format!("{url}?ssl-mode=DISABLED"),
            std::num::NonZeroU32::new(2).unwrap()
        )
        .await
        .is_err()
    );
    let mut original = sqlx::migrate!();
    original.migrations.to_mut().truncate(1);
    original.run(&pool).await.unwrap();
    let due = Utc::now() - chrono::Duration::minutes(1);
    let check = MariaDbStore::pool_options()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    for idle in [true, false] {
        let mut session = check.acquire().await.unwrap();
        let old_id: i64 = sqlx::query_scalar("SELECT CAST(CONNECTION_ID() AS SIGNED)")
            .fetch_one(&mut *session)
            .await
            .unwrap();
        sqlx::query("SET SESSION tx_read_only = 1")
            .execute(&mut *session)
            .await
            .unwrap();
        session.return_to_pool().await;
        if idle {
            // The checkout probe evicts an idle read-only session.
            tokio::time::sleep(Duration::from_millis(1100)).await;
        } else {
            // An immediate checkout skips the probe. The failed write must
            // retire the demoted session before the next checkout.
            let err = MariaDbStore::new(check.clone())
                .insert(Trigger::once("demoted", due))
                .await
                .unwrap_err();
            assert_eq!(err.diagnostic_code(), "1792");
            assert!(err.is_retryable());
        }
        let replacement: i64 = sqlx::query_scalar("SELECT CAST(CONNECTION_ID() AS SIGNED)")
            .fetch_one(&check)
            .await
            .unwrap();
        assert_ne!(old_id, replacement);
    }
    check.close().await;

    let old = Trigger::once("legacy", due).payload("legacy");
    let legacy_id = old.id;
    store.insert(old).await.unwrap();
    let recurring = Trigger::interval("legacy-replay", due, Duration::from_secs(3600));
    let replay_id = recurring.id;
    store.insert(recurring).await.unwrap();
    sqlx::query(
        "UPDATE schedlock_triggers SET state = 'DeadLetter', resume_at = NULL WHERE id = ?",
    )
    .bind(replay_id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let upgraded = store.get(legacy_id).await.unwrap().unwrap();
    assert_eq!(upgraded.trigger.payload, "legacy");
    assert_eq!(upgraded.state, State::Pending);
    let corrupt = Trigger::once("invalid", due - chrono::Duration::minutes(2));
    let bad = corrupt.id;
    store.insert(corrupt).await.unwrap();
    sqlx::query("UPDATE schedlock_triggers SET definition = '{}' WHERE id = ?")
        .bind(bad.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let claims = store
        .claim_due_triggers(2, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.id, legacy_id);
    store.complete_trigger(claims[0].lease).await.unwrap();
    assert_eq!(
        store.history(bad, 0, 1).await.unwrap()[0].event.kind,
        EventKind::Quarantined
    );
    store.administer(bad, Command::Discard).await.unwrap();
    store.administer(replay_id, Command::Replay).await.unwrap();
    let replay = store
        .claim_due_triggers(1, Duration::from_secs(10))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(replay.job.id, replay_id);
    store.complete_trigger(replay.lease).await.unwrap();
    let resumed = store.get(replay_id).await.unwrap().unwrap();
    assert_eq!(resumed.state, State::Pending);
    assert_eq!(
        resumed.scheduled_at,
        replay.job.scheduled_at + Duration::from_secs(3600)
    );
    store.administer(replay_id, Command::Cancel).await.unwrap();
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
    conformance::handler_admission(store.clone()).await;
    conformance::handler_errors(store.clone()).await;
    conformance::outbox(store.clone()).await;
    conformance::routing(store.clone()).await;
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
    conformance::partitions_and_priority(store.clone()).await;
    conformance::retention(store.clone()).await;
    conformance::administration(store.clone()).await;
    conformance::clustered_claims(store.clone()).await;
    conformance::recovery(store.clone()).await;
    conformance::recurrence(store.clone()).await;
    if let Ok(seconds) = std::env::var("LOAD_SECONDS") {
        conformance::sustained_load(store.clone(), Duration::from_secs(seconds.parse().unwrap()))
            .await;
    }
    conformance::drain(store).await;
}
