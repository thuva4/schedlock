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
    let extra = Trigger::once("probe", due + Duration::from_secs(1)).with_priority(Priority::Low);
    let extra_id = extra.id;
    let ids = [critical.id, high.id, normal.id, low.id];
    store
        .insert_batch(&route, vec![extra, low, normal, critical, high])
        .await
        .unwrap();
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM schedlock_triggers WHERE id=$1 FOR UPDATE")
        .bind(ids[0].to_string())
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    let worker = Worker::new("probe", route.clone()).unwrap();
    // Pause the claim at its history insert, after all priority probes.
    // The second low-priority row must still be available to another worker.
    sqlx::query("LOCK TABLE schedlock_history IN SHARE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let pending = store.clone();
    let claim =
        tokio::spawn(async move { pending.claim_for(&worker, 2, Duration::from_secs(30)).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM pg_locks
             WHERE relation='schedlock_history'::regclass AND NOT granted)",
        )
        .fetch_one(&mut *lock)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    sqlx::query("SELECT id FROM schedlock_triggers WHERE id=$1 FOR UPDATE NOWAIT")
        .bind(extra_id.to_string())
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    lock.rollback().await.unwrap();
    let claimed = claim.await.unwrap().unwrap();
    assert_eq!(
        claimed.iter().map(|c| c.job.id).collect::<Vec<_>>(),
        ids[2..]
    );
    store.administer(extra_id, Command::Cancel).await.unwrap();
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
async fn partition_notifications() {
    let db = Database::ready().await;
    let store = db.store;
    let url = db.url;
    let due = Utc::now() - chrono::Duration::minutes(1);
    let route = Route::new("rank-probe", 1, 2).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    // One session pool can serve partition listeners independently of the
    // producer pool. A wakeup must not trigger a poll in a sibling partition.
    let publisher = store.as_ref().clone().with_partition_notifications();
    let listeners = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .unwrap();
    let held = (
        listeners.acquire().await.unwrap(),
        listeners.acquire().await.unwrap(),
    );
    let sessions = PostgresStore::new(listeners.clone());
    let other = Route::new(route.queue(), 2, 2).unwrap();
    let target = sessions.partition_wakeup(&route);
    let sibling = sessions.partition_wakeup(&other);
    tokio::time::timeout(Duration::from_secs(5), async {
        // Register both waiters before allowing either listener to connect.
        tokio::join!(biased; target.notified(), sibling.notified(), async { drop(held) });
        let job = Trigger::once("wake", due);
        let id = job.id;
        let notify = async {
            publisher.insert_batch(&route, vec![job]).await.unwrap();
        };
        let receive = async {
            tokio::join!(biased; target.notified(), notify);
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        tokio::select! {
            biased;
            _ = sibling.notified() => panic!("woke the wrong partition"),
            _ = receive => {}
        }
        store.administer(id, Command::Cancel).await.unwrap();
    })
    .await
    .unwrap();
    drop((target, sibling));
    listeners.close().await;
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
                 WHERE queue_name='rank-probe' AND partition_id=0 FOR SHARE",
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn queue_wakeup_replaces_a_later_deadline() {
    let db = Database::ready().await;
    let publisher = db.store.as_ref().clone().with_wakeup_notifications(true);
    let listener = db.store.wakeup("default").unwrap();
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, listener.notified())
        .await
        .unwrap();
    let later = Trigger::once("run", Utc::now() + Duration::from_secs(90));
    let id = later.id;
    publisher.insert(later).await.unwrap();
    // No waiter during the insert. A future job must still leave a wakeup.
    tokio::time::timeout(limit, listener.notified())
        .await
        .unwrap();

    let mut scheduler = Scheduler::new(
        db.store.clone(),
        Config {
            poll_interval: Duration::from_secs(30),
            ..Config::default()
        },
    )
    .unwrap()
    .with_wakeup(listener);
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("run", move |job| {
        assert_eq!(job.id, id);
        assert!(Utc::now() >= job.scheduled_at);
        done.cancel();
        async { Ok(()) }
    });
    let health = scheduler.health();
    let run = tokio::spawn(scheduler.run(stop));
    tokio::time::timeout(limit, async {
        while !health.is_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let earlier = Utc::now() + Duration::from_millis(300);
        publisher
            .administer(id, Command::Reschedule(Schedule::Once(earlier)))
            .await
            .unwrap();
        run.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        db.store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn deadlines_follow_route_priority_control_and_lease_expiry() {
    let db = Database::ready().await;
    let store = db.store;
    let fallback = Duration::from_secs(120);
    let route = |part, rev| Route::new("deadline", part, rev).unwrap();
    let worker = |part, rev| Worker::new("pod", route(part, rev)).unwrap();
    let workers = [worker(0, 1), worker(1, 1)];
    store.declare_queue(&route(0, 1), 0).await.unwrap();
    let now = store.retention_time().await.unwrap();
    for (part, rev) in [(2, 1), (1, 2)] {
        store
            .insert_batch(&route(part, rev), vec![Trigger::once("other", now)])
            .await
            .unwrap();
    }
    assert_eq!(
        store.idle_delay(&workers, fallback).await.unwrap(),
        fallback
    );
    assert!(
        store
            .idle_delay(&[worker(1, 2)], fallback)
            .await
            .unwrap()
            .is_zero()
    );
    let early = Trigger::once("early", now + Duration::from_secs(30)).with_priority(Priority::Low);
    let id = early.id;
    store.insert_batch(&route(0, 1), vec![early]).await.unwrap();
    store
        .insert_batch(
            &route(1, 1),
            vec![
                Trigger::once("late", now + Duration::from_secs(90))
                    .with_priority(Priority::Critical),
            ],
        )
        .await
        .unwrap();
    let delay = store.idle_delay(&workers, fallback).await.unwrap();
    assert!((20..=30).contains(&delay.as_secs()), "{delay:?}");
    store.administer(id, Command::Pause).await.unwrap();
    let delay = store.idle_delay(&workers, fallback).await.unwrap();
    assert!((80..=90).contains(&delay.as_secs()), "{delay:?}");
    store
        .insert_batch(&route(0, 1), vec![Trigger::once("active", now)])
        .await
        .unwrap();
    let lease = store
        .claim_for(&workers[0], 1, Duration::from_secs(60))
        .await
        .unwrap()[0]
        .lease;
    let delay = store.idle_delay(&workers, fallback).await.unwrap();
    assert!((50..=60).contains(&delay.as_secs()), "{delay:?}");
    store.complete_trigger(lease).await.unwrap();
}
