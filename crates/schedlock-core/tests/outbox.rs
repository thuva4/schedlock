use schedlock_core::*;
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn full_payload_does_not_stop_dispatcher_or_block_following_work() {
    let store = Arc::new(MemoryStore::default());
    let target = Route::new("publish", 0, 1).unwrap();
    store.declare_queue(&target, 0).await.unwrap();
    let due = Utc::now() - Duration::from_secs(10);
    let full = Trigger::once("large", due).payload("x".repeat(DEFAULT_MAX_PAYLOAD_BYTES - 2));
    let small = Trigger::once("small", due + Duration::from_secs(1));
    let ids = [full.id, small.id];
    store
        .insert_batch(&Route::default(), vec![full, small])
        .await
        .unwrap();
    let dispatcher = Scheduler::dispatcher(
        store.clone(),
        Config {
            concurrency: 1,
            ..Config::default()
        },
        target.clone(),
    )
    .unwrap();
    let stop = CancellationToken::new();
    let run = dispatcher.run(stop.clone());
    let observe = async {
        while store.queue_stats(&target).await.unwrap().due < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.cancel();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(run, async {
            observe.await;
            Ok(())
        })
        .unwrap();
    })
    .await
    .unwrap();
    for id in ids {
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    }
    assert_eq!(store.queue_stats(&target).await.unwrap().due, 2);
}

#[test]
fn stored_envelope_allowance_is_limited_to_one_valid_wrapper() {
    let job = Trigger::once("large", Utc::now()).payload("x".repeat(DEFAULT_MAX_PAYLOAD_BYTES - 2));
    let delivery = Record::pending(job).unwrap().delivery();
    assert!(delivery.validate_stored().is_ok());
    assert!(Record::pending(delivery.clone()).is_err());
    let mut extra = delivery.clone();
    extra.payload["extra"] = true.into();
    assert!(extra.validate_stored().is_err());
    let mut malformed = delivery.clone();
    malformed.payload["trigger_id"] = "z".repeat(36).into();
    assert!(malformed.validate_stored().is_err());
    let mut oversized = delivery;
    oversized.payload["payload"] = "x".repeat(DEFAULT_MAX_PAYLOAD_BYTES - 1).into();
    assert!(oversized.validate_stored().is_err());
}
