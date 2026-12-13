use super::*;

#[tokio::test]
async fn slow_interval_handler_preserves_alignment_and_rechecks_grace() {
    for policy in [
        MisfirePolicy::SkipMissed,
        MisfirePolicy::FireOnceNow,
        MisfirePolicy::CatchUpAll,
    ] {
        let base = Timestamp::from_timestamp(1_800_000_000, 0).unwrap();
        let seconds = Arc::new(AtomicUsize::new(0));
        let clock = seconds.clone();
        let store = MemoryStore::with_clock(move || base + SECOND * clock.load(SeqCst) as u32);
        let trigger = Trigger::interval("slow", base, SECOND * 60)
            .with_grace(SECOND * 5)
            .with_misfire(policy);
        let id = trigger.id;
        store.insert(trigger).await.unwrap();
        let first = store
            .claim_due_triggers(1, SECOND * 300)
            .await
            .unwrap()
            .pop()
            .unwrap();
        seconds.store(90, SeqCst);
        assert!(
            store
                .claim_due_triggers(1, SECOND * 300)
                .await
                .unwrap()
                .is_empty()
        );
        store.complete_trigger(first.lease).await.unwrap();
        let mut next = store.claim_due_triggers(1, SECOND * 300).await.unwrap();
        if policy == MisfirePolicy::SkipMissed {
            assert!(next.is_empty());
            assert_eq!(
                store.get(id).await.unwrap().unwrap().scheduled_at,
                base + SECOND * 120
            );
        } else {
            let second = next.pop().unwrap();
            assert_eq!(second.job.scheduled_at, base + SECOND * 60);
            seconds.store(180, SeqCst);
            store.complete_trigger(second.lease).await.unwrap();
            let third = store
                .claim_due_triggers(1, SECOND * 300)
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(third.job.scheduled_at, base + SECOND * 120);
            store.complete_trigger(third.lease).await.unwrap();
            assert_eq!(
                store.get(id).await.unwrap().unwrap().scheduled_at,
                base + SECOND
                    * if policy == MisfirePolicy::CatchUpAll {
                        180
                    } else {
                        240
                    }
            );
        }
    }
}

#[tokio::test]
async fn strict_registration_preserves_unhandled_occurrences_for_recovery() {
    let store = Arc::new(MemoryStore::default());
    let job = Trigger::once("v2", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let s = Scheduler::new(store.clone(), Config::default())
        .unwrap()
        .with_strict_handlers();
    let result = timeout(SECOND, s.run(CancellationToken::new()))
        .await
        .unwrap();
    assert!(matches!(result, Err(SchedError::Invalid(_))));
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.state, State::Running);
    assert_eq!(row.retries, 0);
}

#[tokio::test]
async fn handler_limits_serialize_and_pause_new_starts_after_failure() {
    let store = Arc::new(MemoryStore::default());
    for _ in 0..3 {
        store
            .insert(Trigger::once("api", Utc::now()))
            .await
            .unwrap();
    }
    let mut scheduler = Scheduler::new(store, Config::default()).unwrap();
    scheduler
        .limit_handler(
            "api",
            1,
            Duration::from_millis(25),
            Some((1, Duration::from_millis(80))),
        )
        .unwrap();
    let times = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = times.clone();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    scheduler.register("api", move |_| {
        let n = {
            let mut starts = observed.lock().unwrap();
            starts.push(tokio::time::Instant::now());
            starts.len()
        };
        let done = cancel.clone();
        async move {
            if n == 1 {
                return Err("upstream unavailable".to_owned());
            }
            if n == 2 {
                sleep(Duration::from_millis(50)).await;
            }
            if n == 3 {
                done.cancel();
            }
            Ok(())
        }
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    let starts = times.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(starts[1] - starts[0] >= Duration::from_millis(80));
    assert!(starts[2] - starts[1] >= Duration::from_millis(50));
}

#[tokio::test(start_paused = true)]
async fn open_breaker_does_not_charge_execution_timeout_before_start() {
    let store = Arc::new(MemoryStore::default());
    for _ in 0..2 {
        store
            .insert(Trigger::once("limited", Utc::now()))
            .await
            .unwrap();
    }
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let mut scheduler = Scheduler::new(store.clone(), Config::default())
        .unwrap()
        .with_resilience(Resilience {
            execution_timeout: SECOND,
            ..Resilience::default()
        })
        .unwrap();
    scheduler
        .limit_handler("limited", 1, Duration::ZERO, Some((1, SECOND * 10)))
        .unwrap();
    let starts = Arc::new(AtomicUsize::new(0));
    let calls = starts.clone();
    let metrics = scheduler.metrics();
    scheduler.register("limited", move |_| {
        let first = calls.fetch_add(1, SeqCst) == 0;
        let done = cancel.clone();
        async move {
            if first {
                return Err("retry later".into());
            }
            done.cancel();
            Ok(())
        }
    });
    timeout(SECOND * 15, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(starts.load(SeqCst), 2);
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_timeouts_total 0\n")
    );
}
