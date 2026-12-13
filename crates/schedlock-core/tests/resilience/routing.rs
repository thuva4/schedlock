use super::*;

#[tokio::test]
async fn priority_claims_higher_priority_due_jobs_first() {
    let store = Arc::new(MemoryStore::default());
    let due = Utc::now() - chrono::Duration::seconds(5);
    let low = Trigger::once("prio", due).with_priority(Priority::Low);
    let normal = Trigger::once("prio", due).with_priority(Priority::Normal);
    let high = Trigger::once("prio", due).with_priority(Priority::High);
    let critical = Trigger::once("prio", due).with_priority(Priority::Critical);
    let expected = vec![critical.id, high.id, normal.id, low.id];
    store
        .insert_batch(&Route::default(), vec![low, normal, high, critical])
        .await
        .unwrap();

    let mut scheduler = Scheduler::new(
        store,
        Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(10),
            ..Config::default()
        },
    )
    .unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("prio", move |job| {
        let log = log.clone();
        let done = done.clone();
        async move {
            let mut guard = log.lock().unwrap();
            guard.push(job.id);
            if guard.len() == 4 {
                done.cancel();
            }
            Ok(())
        }
    });
    timeout(SECOND * 2, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), expected);
}

#[tokio::test]
async fn dynamic_partition_rebalancing_and_failover() {
    let store = Arc::new(MemoryStore::default());
    let base = Route::new("dyn", 0, 1).unwrap();
    store.declare_queue(&base, 0).await.unwrap();
    let cfg = Config {
        concurrency: 2,
        poll_interval: Duration::from_millis(10),
        lease_duration: Duration::from_millis(500),
        heartbeat_interval: Duration::from_millis(20),
    };
    let mut sched_a = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("pod-a", base.clone()).unwrap())
        .with_dynamic_partitions(store.clone(), 4, 4)
        .unwrap();
    let mut sched_b = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("pod-b", base).unwrap())
        .with_dynamic_partitions(store.clone(), 4, 4)
        .unwrap();
    sched_a.register("work", |_| async { Ok(()) });
    sched_b.register("work", |_| async { Ok(()) });

    let stop_a = CancellationToken::new();
    let stop_b = CancellationToken::new();
    let run_a = tokio::spawn(sched_a.run(stop_a.clone()));
    timeout(SECOND * 2, async {
        while store.active_partition_owners("dyn").await.unwrap() != vec!["pod-a"] {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let run_b = tokio::spawn(sched_b.run(stop_b.clone()));
    timeout(SECOND * 2, async {
        while store.active_partition_owners("dyn").await.unwrap() != vec!["pod-a", "pod-b"] {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    stop_a.cancel();
    timeout(SECOND * 2, run_a).await.unwrap().unwrap().unwrap();

    let mut ids = Vec::new();
    for part in 0..4u16 {
        let route = Route::new("dyn", part, 1).unwrap();
        let job = Trigger::once("work", Utc::now() - chrono::Duration::seconds(1));
        ids.push(job.id);
        store.insert_batch(&route, vec![job]).await.unwrap();
    }
    timeout(SECOND * 2, async {
        for &id in &ids {
            while store.get(id).await.unwrap().unwrap().state != State::Completed {
                sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .unwrap();
    stop_b.cancel();
    timeout(SECOND * 2, run_b).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn wakeup_interrupts_idle_polling() {
    let store = Arc::new(MemoryStore::default());
    let wakeup = Arc::new(ChannelWakeup::new());
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            concurrency: 1,
            poll_interval: Duration::from_secs(5),
            ..Config::default()
        },
    )
    .unwrap()
    .with_wakeup(wakeup.clone());
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("fast", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    let run = tokio::spawn(scheduler.run(stop));
    sleep(Duration::from_millis(30)).await;
    let started = std::time::Instant::now();
    store
        .insert(Trigger::once(
            "fast",
            Utc::now() - chrono::Duration::seconds(1),
        ))
        .await
        .unwrap();
    wakeup.notify_one();
    timeout(Duration::from_millis(500), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(400));
}
