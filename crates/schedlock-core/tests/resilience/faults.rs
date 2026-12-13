use super::*;

#[tokio::test]
async fn outage_hung_poll_and_uncertain_commit() {
    for ambiguous in [false, true] {
        let store = Arc::new(Faults {
            ambiguous,
            ..Faults::default()
        });
        let t = Trigger::once("work", Utc::now());
        let id = t.id;
        store.insert(t).await.unwrap();
        let mut scheduler = runner(store.clone());
        let metrics = scheduler.metrics();
        let health = scheduler.health();
        let stop = CancellationToken::new();
        let done = stop.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        scheduler.register("work", move |_| {
            assert!(health.is_ready());
            counter.fetch_add(1, SeqCst);
            done.cancel();
            async { Ok(()) }
        });
        let result = timeout(SECOND * 4, scheduler.run(stop)).await.unwrap();
        result.unwrap();
        let text = metrics.prometheus();
        assert!(
            text.contains(&format!(
                "schedlock_lease_losses_total {}\n",
                usize::from(ambiguous)
            )),
            "{text}"
        );
        assert_eq!(store.writes.load(SeqCst), 2);
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_poll_errors_total 3\n")
        );
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_write_errors_total 1\n")
        );
        assert_eq!(calls.load(SeqCst), 1);
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_store_errors_total 4\n")
        );
    }
}

#[tokio::test]
async fn lost_heartbeat_aborts_handler() {
    let store = Arc::new(MemoryStore::default());
    let t = Trigger::once("work", Utc::now());
    let id = t.id;
    store.insert(t).await.unwrap();
    let started = CancellationToken::new();
    let ready = started.clone();
    let mut scheduler = runner(store.clone());
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    scheduler.register("work", move |_| {
        ready.cancel();
        std::future::pending()
    });
    let task = tokio::spawn(scheduler.run(stop.clone()));
    timeout(SECOND, started.cancelled()).await.unwrap();
    store.administer(id, Command::Cancel).await.unwrap();
    stop.cancel();
    timeout(SECOND * 2, task).await.unwrap().unwrap().unwrap();
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_lease_losses_total 1\n")
    );
    assert_eq!(
        store
            .history(id, 0, 10)
            .await
            .unwrap()
            .last()
            .unwrap()
            .event
            .kind,
        EventKind::Cancelled
    );
}

#[tokio::test]
async fn crashed_replica_is_replaced() {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("work", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let first = store
        .claim_due_triggers(1, Duration::from_millis(50))
        .await
        .unwrap()
        .pop()
        .unwrap();
    sleep(Duration::from_millis(80)).await;
    let stop = CancellationToken::new();
    let done = stop.clone();
    let mut scheduler = runner(store.clone());
    scheduler.register("work", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    timeout(SECOND * 2, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.complete_trigger(first.lease).await,
        Err(SchedError::LeaseLost)
    ));
    assert_eq!(
        store.history(id, 0, 10).await.unwrap()[1].event.kind,
        EventKind::Reclaimed
    );
}

#[tokio::test]
async fn temporary_renewal_error_preserves_the_handler() {
    let store = Arc::new(Faults {
        fail_first_renewal: true,
        polls: AtomicUsize::new(3),
        ..Faults::default()
    });
    let trigger = Trigger::once("slow", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let stop = CancellationToken::new();
    let mut scheduler = Scheduler::builder(store.clone())
        .config(Config {
            concurrency: 1,
            heartbeat_interval: Duration::from_millis(20),
            lease_duration: SECOND,
            ..Config::default()
        })
        .build()
        .unwrap();
    let health = scheduler.health();
    let (calls, done, probe) = (store.clone(), stop.clone(), health.clone());
    scheduler.register_with_context("slow", move |ctx| {
        let (calls, done, health) = (calls.clone(), done.clone(), probe.clone());
        async move {
            let mut saw_unready = false;
            while calls.writes.load(SeqCst) < 2 || !health.is_ready() {
                if !health.is_ready() {
                    saw_unready = true;
                }
                sleep(Duration::from_millis(1)).await;
            }
            assert!(!ctx.cancellation.is_cancelled());
            assert!(saw_unready);
            assert!(health.is_live() && health.is_ready());
            done.cancel();
            while health.is_ready() {
                sleep(Duration::from_millis(1)).await;
            }
            assert!(health.is_live() && !health.is_ready());
            Ok(())
        }
    });
    let metrics = scheduler.metrics();
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(!health.is_live() && !health.is_ready());
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_renew_errors_total 1\n")
    );
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn a_failing_partition_does_not_strand_an_existing_claim() {
    let store = Arc::new(Faults {
        polls: AtomicUsize::new(3),
        writes: AtomicUsize::new(1),
        ..Faults::default()
    });
    let trigger = Trigger::once("work", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let mut scheduler = Scheduler::builder(store.clone())
        .concurrency(2)
        .build()
        .unwrap()
        .with_dynamic_partitions(Arc::new(MemoryStore::default()), 2, 2)
        .unwrap();
    scheduler.register("work", |_| async { Ok(()) });
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    let running = tokio::spawn(scheduler.run(stop.clone()));
    timeout(SECOND, async {
        while !metrics
            .prometheus()
            .contains("schedlock_poll_errors_total 1\n")
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    running.await.unwrap().unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}
