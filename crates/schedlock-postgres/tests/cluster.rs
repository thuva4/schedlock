use schedlock_core::*;
use schedlock_postgres::PostgresStore;
use std::{sync::Arc, time::Duration};
use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn cluster() {
    let tag = std::env::var("DB_TAG").unwrap_or_else(|_| "16".into());
    let db = GenericImage::new("postgres", tag.as_str())
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_PASSWORD", "test")
        .start()
        .await
        .unwrap();
    let host = db.get_host().await.unwrap();
    let port = db.get_host_port_ipv4(5432.tcp()).await.unwrap();
    let url = format!("postgres://postgres:test@{host}:{port}/postgres");
    let store = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            match PostgresStore::connect(&url).await {
                Ok(store) => break Arc::new(store),
                Err(e) => {
                    eprintln!("waiting for postgres: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    })
    .await
    .unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // The test container has no trusted server certificate. Even a URL
    // explicitly disabling TLS must not downgrade the verified constructor.
    assert!(
        PostgresStore::connect_verified(
            &format!("{url}?sslmode=disable"),
            std::num::NonZeroU32::new(2).unwrap()
        )
        .await
        .is_err()
    );
    // Keep the TCP connection alive but demote the pooled session. The next
    // checkout must discard it, even though a simple ping would still work.
    let check = PostgresStore::pool_options()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let mut session = check.acquire().await.unwrap();
    let old_id: i64 = sqlx::query_scalar("SELECT pg_backend_pid()::bigint")
        .fetch_one(&mut *session)
        .await
        .unwrap();
    sqlx::query("SET default_transaction_read_only = on")
        .execute(&mut *session)
        .await
        .unwrap();
    drop(session);
    let replacement: i64 = sqlx::query_scalar("SELECT pg_backend_pid()::bigint")
        .fetch_one(&check)
        .await
        .unwrap();
    assert_ne!(old_id, replacement);
    check.close().await;
    let mut original = sqlx::migrate!();
    original.migrations.to_mut().truncate(1);
    original.run(&pool).await.unwrap();
    let due = Utc::now() - chrono::Duration::minutes(1);
    let old = Trigger::once("legacy", due).payload("legacy");
    let legacy_id = old.id;
    store.insert(old).await.unwrap();
    let recurring = Trigger::interval("legacy-replay", due, Duration::from_secs(3600));
    let replay_id = recurring.id;
    store.insert(recurring).await.unwrap();
    sqlx::query(
        "UPDATE schedlock_triggers SET state = 'DeadLetter', resume_at = NULL WHERE id = $1",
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
    sqlx::query("UPDATE schedlock_triggers SET definition = '{}' WHERE id = $1")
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
        sqlx::query("SELECT id FROM schedlock_triggers WHERE id=$1 FOR UPDATE")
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
    sqlx::query("SELECT id FROM schedlock_triggers WHERE id=$1 FOR UPDATE")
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
