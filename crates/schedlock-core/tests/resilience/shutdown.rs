use super::*;

#[tokio::test]
async fn timeout_drains_and_dead_letters() {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("secret-handler", Utc::now()).payload("secret-data");
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let mut scheduler = runner(store.clone());
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("secret-handler", move |_| {
        done.cancel();
        std::future::pending()
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.state, State::DeadLetter);
    assert_eq!(row.last_error.as_deref(), Some("execution timeout"));
    let text = metrics.prometheus();
    for line in [
        "schedlock_timeouts_total 1",
        "schedlock_active 0",
        "schedlock_failures_total 1",
        "schedlock_execution_seconds_count 1",
        "schedlock_execution_seconds_bucket{le=\"+Inf\"} 1",
    ] {
        assert!(text.lines().any(|l| l == line), "{text}");
    }
    assert!(!text.contains("secret") && !text.contains(&id.to_string()));
}

#[tokio::test]
async fn readiness_and_draining() {
    let store = Arc::new(MemoryStore::default());
    let mut scheduler = Scheduler::new(store.clone(), Config::default())
        .unwrap()
        .with_completion_batching();
    let health = scheduler.health();
    assert!(!health.is_live() && !health.is_ready());
    let stop = CancellationToken::new();
    let release = CancellationToken::new();
    let began = CancellationToken::new();
    let (wait, signal) = (release.clone(), began.clone());
    scheduler.register("wait", move |_| {
        let (wait, signal) = (wait.clone(), signal.clone());
        async move {
            signal.cancel();
            wait.cancelled().await;
            Ok(())
        }
    });
    let job = Trigger::once("wait", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let running = tokio::spawn(scheduler.run(stop.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        began.cancelled().await;
        assert!(health.is_live() && health.is_ready());
        stop.cancel();
        while health.is_ready() {
            tokio::task::yield_now().await;
        }
        assert!(health.is_live());
        release.cancel();
        running.await.unwrap().unwrap();
        assert!(!health.is_live() && !health.is_ready());
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cooperative_handlers_observe_shutdown_and_lease_revocation() {
    for revoke in [false, true] {
        let store = Arc::new(MemoryStore::default());
        let trigger = Trigger::once("wait", Utc::now());
        let id = trigger.id;
        store.insert(trigger).await.unwrap();
        let mut scheduler = Scheduler::new(
            store.clone(),
            Config {
                heartbeat_interval: Duration::from_millis(20),
                lease_duration: SECOND,
                ..Config::default()
            },
        )
        .unwrap();
        let metrics = scheduler.metrics();
        let started = CancellationToken::new();
        let observed = CancellationToken::new();
        let saw_shutdown = Arc::new(AtomicUsize::new(0));
        let saw_lease_lost = Arc::new(AtomicUsize::new(0));
        let (ready, signal, s_flag, l_flag) = (
            started.clone(),
            observed.clone(),
            saw_shutdown.clone(),
            saw_lease_lost.clone(),
        );
        scheduler.register_with_context("wait", move |ctx| {
            let (ready, signal, s_flag, l_flag) = (
                ready.clone(),
                signal.clone(),
                s_flag.clone(),
                l_flag.clone(),
            );
            async move {
                assert_eq!(ctx.job.id, id);
                ready.cancel();
                ctx.cancellation.cancelled().await;
                s_flag.store(usize::from(ctx.shutdown.is_cancelled()), SeqCst);
                l_flag.store(usize::from(ctx.lease_lost.is_cancelled()), SeqCst);
                signal.cancel();
                Ok(())
            }
        });
        let stop = CancellationToken::new();
        let run = tokio::spawn(scheduler.run(stop.clone()));
        timeout(SECOND, started.cancelled()).await.unwrap();
        if revoke {
            store.administer(id, Command::Cancel).await.unwrap();
        } else {
            stop.cancel();
        }
        timeout(SECOND, observed.cancelled()).await.unwrap();
        stop.cancel();
        timeout(SECOND, run).await.unwrap().unwrap().unwrap();
        assert_eq!(saw_shutdown.load(SeqCst), usize::from(!revoke));
        assert_eq!(saw_lease_lost.load(SeqCst), usize::from(revoke));
        assert!(metrics.prometheus().contains(&format!(
            "schedlock_lease_losses_total {}\n",
            usize::from(revoke)
        )));
        let history = store.history(id, 0, 5).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            history[1].event.kind,
            if revoke {
                EventKind::Cancelled
            } else {
                EventKind::Succeeded
            }
        );
    }
}

#[tokio::test]
async fn execution_timeout_cancels_handler_before_abort() {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("slow", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let observed = CancellationToken::new();
    let seen = observed.clone();
    let stop = CancellationToken::new();
    let done = stop.clone();
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(10),
            heartbeat_interval: Duration::from_millis(200),
            lease_duration: SECOND,
        },
    )
    .unwrap()
    .with_resilience(Resilience {
        execution_timeout: Duration::from_millis(60),
        store_timeout: Duration::from_millis(40),
        max_poll_backoff: Duration::from_millis(80),
    })
    .unwrap()
    .with_cancellation_grace(Duration::from_millis(80))
    .unwrap();
    let metrics = scheduler.metrics();
    scheduler.register_with_context("slow", move |ctx| {
        let (seen, done) = (seen.clone(), done.clone());
        async move {
            ctx.cancellation.cancelled().await;
            assert!(!ctx.shutdown.is_cancelled());
            assert!(!ctx.lease_lost.is_cancelled());
            seen.cancel();
            done.cancel();
            std::future::pending::<()>().await;
            Ok(())
        }
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(observed.is_cancelled());
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.state, State::DeadLetter);
    assert_eq!(row.last_error.as_deref(), Some("execution timeout"));
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_timeouts_total 1\n")
    );
}

#[tokio::test]
async fn shutdown_is_bounded_even_with_a_stuck_handler() {
    let store = Arc::new(MemoryStore::default());
    store
        .insert(Trigger::once("stuck", Utc::now()))
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let mut s = Scheduler::new(store, Config::default())
        .unwrap()
        .with_persistence_limits(SECOND, Duration::from_millis(50))
        .unwrap();
    let health = s.health();
    s.register("stuck", move |_| {
        cancel.cancel();
        std::future::pending()
    });
    let err = timeout(SECOND, s.run(stop)).await.unwrap().unwrap_err();
    assert_eq!(err.diagnostic_code(), "timeout");
    assert!(!health.is_live());
}

#[tokio::test(start_paused = true)]
async fn default_drain_allows_a_long_handler_to_finish() {
    let store = Arc::new(MemoryStore::default());
    let job = Trigger::once("work", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let mut scheduler = Scheduler::new(store.clone(), Config::default()).unwrap();
    scheduler.register("work", move |_| {
        cancel.cancel();
        async {
            sleep(SECOND * 120).await;
            Ok(())
        }
    });
    scheduler.run(stop).await.unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}
