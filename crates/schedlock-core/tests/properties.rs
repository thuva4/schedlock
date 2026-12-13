//! Use integer microseconds as a reference model independent of the scheduler clock.
use proptest::prelude::*;
use schedlock_core::*;
use std::time::Duration;

fn at(us: u64) -> Timestamp {
    Timestamp::from_timestamp_micros(1_735_689_600_000_000 + us as i64).unwrap()
}

proptest! {
    #[test]
    fn intervals_stay_aligned_across_misfires(
        step in 1u64..86_400_000_000,
        missed in 0u64..100_000,
        offset in 0u64..86_400_000_000,
        grace in 0u64..86_400_000_000,
        policy in prop_oneof![Just(MisfirePolicy::SkipMissed), Just(MisfirePolicy::FireOnceNow),
                              Just(MisfirePolicy::CatchUpAll)],
    ) {
        let elapsed = missed * step + offset % step;
        let now = at(elapsed);
        let mut row = Record::pending(
            Trigger::interval("tick", at(0), Duration::from_micros(step))
                .with_grace(Duration::from_micros(grace)).with_misfire(policy)
        ).unwrap();
        let claim = row.claim(now, Duration::from_secs(10)).unwrap();
        let late = elapsed > grace;
        prop_assert_eq!(claim.is_none(), late && policy == MisfirePolicy::SkipMissed);
        if let Some(claim) = claim {
            prop_assert_eq!(claim.job.scheduled_at, at(0));
            row.apply(claim.lease, now, Update::Complete).unwrap();
        }
        let next = if late && policy != MisfirePolicy::CatchUpAll { missed + 1 } else { 1 };
        prop_assert_eq!(row.scheduled_at, at(next * step));
        prop_assert_eq!(row.available_at, row.scheduled_at);
        prop_assert_eq!(row.state, State::Pending);
    }

    #[test]
    fn renewals_and_reclaims_fence_every_stale_write(
        ttl_us in 1u64..100_000_000,
        renewals in prop::collection::vec((0u64..100_000_000, 1u64..100_000_000), 0..16),
    ) {
        let ttl = Duration::from_micros(ttl_us);
        let mut row = Record::pending(Trigger::once("work", at(0))).unwrap();
        let first = row.claim(at(0), ttl).unwrap().unwrap();
        let mut expiry = ttl_us;
        for (instant, length) in renewals {
            // A clock correction or shorter renewal must never shorten a lease.
            let now = instant % expiry;
            row.apply(first.lease, at(now), Update::Renew(Duration::from_micros(length))).unwrap();
            expiry = expiry.max(now + length);
            prop_assert_eq!(row.locked_until, Some(at(expiry)));
        }
        prop_assert!(row.claim(at(expiry - 1), ttl).unwrap().is_none());
        prop_assert!(matches!(row.apply(first.lease, at(expiry), Update::Complete), Err(SchedError::LeaseLost)));
        let replacement = row.claim(at(expiry), ttl).unwrap().unwrap();
        prop_assert_ne!(first.lease, replacement.lease);
        prop_assert_eq!(first.job.scheduled_at, replacement.job.scheduled_at);
        for update in [Update::Complete, Update::Renew(ttl), Update::Fail("late".into()), Update::Permanent("late".into())] {
            prop_assert!(matches!(row.apply(first.lease, at(expiry), update), Err(SchedError::LeaseLost)));
            prop_assert_eq!(row.lease_id, Some(replacement.lease.token));
            prop_assert_eq!(row.state, State::Running);
        }
        row.apply(replacement.lease, at(expiry), Update::Complete).unwrap();
        prop_assert_eq!(row.state, State::Completed);
        prop_assert!(row.claim(at(expiry + ttl_us), ttl).unwrap().is_none());
    }
}
