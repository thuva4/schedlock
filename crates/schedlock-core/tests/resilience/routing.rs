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

fn timed_store() -> (Arc<MemoryStore>, Timestamp) {
    let started = tokio::time::Instant::now();
    let epoch = Utc::now();
    let store =
        MemoryStore::with_clock(move || epoch + started.elapsed()).with_retry_jitter(Jitter::None);
    (Arc::new(store), epoch)
}

fn deadline_scheduler(store: Arc<MemoryStore>, wakeup: Arc<ChannelWakeup>) -> Scheduler {
    Scheduler::new(
        store,
        Config {
            poll_interval: 5 * SECOND,
            ..Config::default()
        },
    )
    .unwrap()
    .with_wakeup(wakeup)
}

#[tokio::test(start_paused = true)]
async fn earlier_deadline_interrupts_sleep_and_missed_wakeup_uses_fallback() {
    let (store, now) = timed_store();
    store
        .insert(Trigger::once("later", now + 60 * SECOND))
        .await
        .unwrap();
    let wakeup = Arc::new(ChannelWakeup::new());
    let mut scheduler = deadline_scheduler(store.clone(), wakeup.clone());
    let metrics = scheduler.metrics();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    scheduler.register("early", move |job| {
        tx.send(job.id).unwrap();
        async { Ok(()) }
    });
    let stop = CancellationToken::new();
    let run = tokio::spawn(scheduler.run(stop.clone()));
    sleep(SECOND).await;
    assert!(metrics.prometheus().contains("schedlock_polls_total 1\n"));

    let job = Trigger::once("early", now + 2 * SECOND);
    let id = job.id;
    store.insert(job).await.unwrap();
    wakeup.notify_one();
    sleep(SECOND / 2).await;
    assert!(metrics.prometheus().contains("schedlock_polls_total 2\n"));
    assert_eq!(timeout(SECOND, rx.recv()).await.unwrap(), Some(id));

    // Let the completion persist and the next idle sweep finish.
    sleep(SECOND / 2).await;
    let job = Trigger::once("early", now);
    let id = job.id;
    store.insert(job).await.unwrap();
    assert!(timeout(3 * SECOND, rx.recv()).await.is_err());
    assert_eq!(timeout(2 * SECOND, rx.recv()).await.unwrap(), Some(id));
    stop.cancel();
    run.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn retry_and_recurring_deadlines_replace_the_running_lease_deadline() {
    let (store, now) = timed_store();
    store
        .insert(
            Trigger::interval("tick", now, 2 * SECOND)
                .with_retry(RetryPolicy::exponential(SECOND, SECOND).with_max_retries(1)),
        )
        .await
        .unwrap();
    let mut scheduler = deadline_scheduler(store, Arc::new(ChannelWakeup::new()));
    let stop = CancellationToken::new();
    let done = stop.clone();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    scheduler.register("tick", move |job| {
        tx.send(job.retries).unwrap();
        if job.scheduled_at > now {
            done.cancel();
        }
        async move {
            // Let the scheduler observe the running lease before persistence.
            sleep(Duration::from_millis(10)).await;
            if job.retries == 0 && job.scheduled_at <= now {
                return Err("retry".into());
            }
            Ok(())
        }
    });
    timeout(3 * SECOND, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        [
            rx.try_recv().unwrap(),
            rx.try_recv().unwrap(),
            rx.try_recv().unwrap()
        ],
        [0, 1, 0]
    );
}

#[tokio::test(start_paused = true)]
async fn idle_sweep_uses_earliest_owned_partition_and_compatible_revision() {
    let (store, now) = timed_store();
    let route = Route::new("deadlines", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    for (partition, revision, seconds) in [(0, 1, 2), (1, 1, 4), (0, 2, 1), (2, 1, 1)] {
        let target = Route::new(route.queue(), partition, revision).unwrap();
        store
            .insert_batch(&target, vec![Trigger::once("run", now + seconds * SECOND)])
            .await
            .unwrap();
    }
    let mut scheduler = deadline_scheduler(store.clone(), Arc::new(ChannelWakeup::new()))
        .with_worker(Worker::new("pod", route).unwrap())
        .with_dynamic_partitions(store, 2, 2)
        .unwrap();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("run", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    let metrics = scheduler.metrics();
    let run = tokio::spawn(scheduler.run(stop));
    sleep(SECOND + SECOND / 2).await;
    assert!(metrics.prometheus().contains("schedlock_polls_total 2\n"));
    timeout(SECOND, run).await.unwrap().unwrap().unwrap();
}
