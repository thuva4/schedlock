use schedlock_core::*;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn at(seconds: i64) -> Timestamp {
    DateTime::from_timestamp(1_735_689_600 + seconds, 0).unwrap() // 2025-01-01, Wednesday
}

const TTL: Duration = Duration::from_secs(10);

#[test]
fn cron_formats_weekdays_and_exhaustion() {
    assert_eq!(next_cron_tick("*/5 * * * *", at(0)).unwrap(), Some(at(300)));
    assert_eq!(
        next_cron_tick("10 0 0 ? * 4 2025", at(0)).unwrap(),
        Some(at(10))
    );
    for expr in ["0 0 * * 0", "0 0 * * 7", "0 0 0 ? * 1 *", "0 0 0 ? * SUN *"] {
        assert_eq!(
            next_cron_tick(expr, at(0)).unwrap(),
            Some(at(4 * 86400)),
            "{expr}"
        );
    }
    assert_eq!(next_cron_tick("0 0 0 1 1 ? 2025", at(0)).unwrap(), None);
    assert!(next_cron_tick("0 0 * * * *", at(0)).is_err());
    assert!(next_cron_tick("60 * * * *", at(0)).is_err());
    assert!(Record::pending(Trigger::cron("test", "0 0 0 1 1 ? 2024", at(0))).is_err());
}

#[test]
fn misfire_boundaries_and_alignment() {
    for (policy, runs, next) in [
        (MisfirePolicy::SkipMissed, false, 40),
        (MisfirePolicy::FireOnceNow, true, 40),
        (MisfirePolicy::CatchUpAll, true, 10),
    ] {
        let mut t = Trigger::interval("tick", at(0), TTL);
        t.misfire = policy;
        let mut row = Record::pending(t.clone()).unwrap();
        assert!(row.claim(at(-1), TTL).unwrap().is_none());
        let claim = row.claim(at(35), TTL).unwrap();
        assert_eq!(claim.is_some(), runs);
        if let Some(c) = claim {
            assert_eq!(c.job.scheduled_at, at(0));
            row.apply(c.lease, at(36), Update::Complete).unwrap();
        }
        assert_eq!(row.scheduled_at, at(next));
        assert_eq!(row.state, State::Pending);
        let mut on_boundary = Record::pending(t).unwrap();
        assert!(on_boundary.claim(at(1), TTL).unwrap().is_some());
    }
    let mut t = Trigger::once("skip", at(0));
    t.misfire = MisfirePolicy::SkipMissed;
    let mut row = Record::pending(t).unwrap();
    assert!(row.claim(at(2), TTL).unwrap().is_none());
    assert_eq!(row.state, State::Completed);
}

#[test]
fn exponential_backoff_and_frozen_successor() {
    let trigger = Trigger::interval("retry", at(0), TTL).with_retry(
        RetryPolicy::exponential(Duration::from_secs(2), Duration::from_secs(5))
            .with_max_retries(4),
    );
    let mut row = Record::pending(trigger).unwrap();
    let mut now = 25;
    for delay in [2, 4, 5, 5] {
        let claim = row.claim(at(now), TTL).unwrap().unwrap();
        assert_eq!(claim.job.scheduled_at, at(0));
        row.apply(claim.lease, at(now), Update::Fail("error".into()))
            .unwrap();
        now += delay;
        assert_eq!(row.available_at, at(now));
        assert!(row.claim(at(now - 1), TTL).unwrap().is_none());
    }
    let retry = row.claim(at(now), TTL).unwrap().unwrap();
    row.apply(retry.lease, at(now), Update::Complete).unwrap();
    assert_eq!(row.scheduled_at, at(30));
    assert_eq!(row.retries, 0);
    assert!(row.last_error.is_none());
}

#[tokio::test]
async fn clock_jumps_and_exact_expiry() {
    let time = Arc::new(Mutex::new(at(0)));
    let clock = time.clone();
    let store = MemoryStore::with_clock(move || *clock.lock().unwrap());
    let trigger = Trigger::delayed("tick", at(0), TTL).unwrap();
    store.insert(trigger).await.unwrap();
    assert!(store.claim_due_triggers(1, TTL).await.unwrap().is_empty());
    *time.lock().unwrap() = at(10);
    let old = store
        .claim_due_triggers(1, TTL)
        .await
        .unwrap()
        .pop()
        .unwrap();
    *time.lock().unwrap() = at(-100);
    store.extend_lease(old.lease, TTL).await.unwrap();
    *time.lock().unwrap() = at(19);
    assert!(store.claim_due_triggers(1, TTL).await.unwrap().is_empty());
    *time.lock().unwrap() = at(20);
    assert!(matches!(
        store.complete_trigger(old.lease).await,
        Err(SchedError::LeaseLost)
    ));
    let new = store
        .claim_due_triggers(1, TTL)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete_trigger(new.lease).await.unwrap();
    *time.lock().unwrap() = at(1000000);
    assert!(store.claim_due_triggers(1, TTL).await.unwrap().is_empty());
}

#[test]
fn invalid_input() {
    assert!(Record::pending(Trigger::interval("tick", at(0), Duration::ZERO)).is_err());
    assert!(Record::pending(Trigger::interval("tick", at(0), Duration::from_nanos(1))).is_err());
    assert!(Record::pending(Trigger::once(" ", at(0))).is_err());
    assert!(
        Record::pending(
            Trigger::once("tick", at(0)).with_retry(RetryPolicy::exponential(
                Duration::from_secs(1),
                Duration::from_secs(11 * 365 * 86_400),
            ))
        )
        .is_err()
    );
    assert!(Record::pending(Trigger::once("a".repeat(MAX_HANDLER_LEN + 1), at(0))).is_err());
    assert!(Record::pending(Trigger::once("bad\0name", at(0))).is_err());
    assert!(
        Record::pending(
            Trigger::once("big", at(0)).payload("x".repeat(DEFAULT_MAX_PAYLOAD_BYTES + 1)),
        )
        .is_err()
    );
    assert!(SchedError::store(std::io::Error::other("io")).is_retryable());
    assert!(!SchedError::Invalid("bad").is_retryable());
    assert!(!SchedError::LeaseLost.is_retryable());
    assert!(!SchedError::Duplicate.is_retryable());
    assert!(
        Scheduler::new(
            Arc::new(MemoryStore::default()),
            Config {
                heartbeat_interval: TTL,
                lease_duration: TTL,
                ..Config::default()
            }
        )
        .is_err()
    );
}

#[tokio::test]
async fn missing_and_panicking_handlers_are_isolated() {
    let store = Arc::new(MemoryStore::default());
    let mut scheduler = Scheduler::new(store.clone(), Config::default()).unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    scheduler.register("panic", |_| async { panic!("handler panic") });
    scheduler.register("ok", move |_| {
        cancel.cancel();
        async { Ok(()) }
    });
    let mut ids = vec![];
    for name in ["missing", "panic", "ok"] {
        let trigger = Trigger::once(name, at(0));
        ids.push(trigger.id);
        store.insert(trigger).await.unwrap();
    }
    tokio::time::timeout(TTL, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    for (id, expected) in
        ids.into_iter()
            .zip([State::DeadLetter, State::DeadLetter, State::Completed])
    {
        assert_eq!(store.get(id).await.unwrap().unwrap().state, expected);
    }
}

#[test]
fn replay_keeps_the_successor_from_the_first_claim() {
    for policy in [
        MisfirePolicy::FireOnceNow,
        MisfirePolicy::SkipMissed,
        MisfirePolicy::CatchUpAll,
    ] {
        let trigger = Trigger::interval("report", at(0), TTL).with_misfire(policy);
        let mut row = Record::pending(trigger).unwrap();
        let first = row.claim(at(0), TTL).unwrap().unwrap();
        row.apply(first.lease, at(1), Update::Permanent("failed".into()))
            .unwrap();
        row.administer(&mut Control::Active, Command::Replay, at(35))
            .unwrap();
        let retry = row.claim(at(35), TTL).unwrap().unwrap();
        assert_eq!(retry.job.scheduled_at, at(0));
        row.apply(retry.lease, at(36), Update::Complete).unwrap();
        assert_eq!(row.scheduled_at, at(10));
    }
}

#[test]
fn retry_overflow_dead_letters_instead_of_reclaim_loop() {
    let near_max = Timestamp::from_timestamp(253_402_300_780, 0).unwrap(); // 9999-12-31T23:59:40Z
    let trigger = Trigger::once("overflow", at(0)).with_retry(
        RetryPolicy::exponential(Duration::from_secs(60), Duration::from_secs(60))
            .with_max_retries(1),
    );
    let mut row = Record::pending(trigger).unwrap();
    let claim = row.claim(near_max, TTL).unwrap().unwrap();
    row.apply(claim.lease, near_max, Update::Fail("boom".into()))
        .unwrap();
    assert_eq!(row.state, State::DeadLetter);
    assert!(row.lease_id.is_none());
    assert!(row.locked_until.is_none());
    assert_eq!(
        row.last_error.as_deref(),
        Some("retry backoff timestamp overflow: boom")
    );
    assert_eq!(Trigger::once("v7", at(0)).id.get_version_num(), 7);
}

#[tokio::test]
async fn zoned_cron_survives_storage_and_clock_changes() {
    let utc = |s: &str| s.parse::<Timestamp>().unwrap();
    for (base, first, next) in [
        (
            "2026-03-29T00:00:00Z",
            "2026-03-29T01:00:00Z",
            "2026-03-30T00:30:00Z",
        ),
        (
            "2026-10-24T23:00:00Z",
            "2026-10-25T00:30:00Z",
            "2026-10-26T01:30:00Z",
        ),
    ] {
        let at = utc(first);
        let store = MemoryStore::with_clock(move || at);
        let job =
            Trigger::cron_in_timezone("local", "30 1 * * *", "Europe/London", utc(base)).unwrap();
        let id = job.id;
        let restored = serde_json::from_value(serde_json::to_value(&job).unwrap()).unwrap();
        store.insert(restored).await.unwrap();
        let claim = store
            .claim_due_triggers(1, std::time::Duration::from_secs(30))
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.job.scheduled_at, at);
        store.complete_trigger(claim.lease).await.unwrap();
        assert_eq!(
            store.get(id).await.unwrap().unwrap().scheduled_at,
            utc(next)
        );
    }
    assert!(Trigger::cron_in_timezone("bad", "0 9 * * *", "Nowhere/Invalid", Utc::now()).is_err());
}
