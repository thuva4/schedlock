//! Exercise control operations, dead-letter replay, history and metrics.
use schedlock::*;
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("refresh", Utc::now() + Duration::from_secs(3600));
    let id = trigger.id;
    store.insert(trigger).await?;
    store.administer(id, Command::Pause).await?;
    store
        .administer(id, Command::Reschedule(Schedule::Once(Utc::now())))
        .await?;
    store.administer(id, Command::Resume).await?;

    // Simulate a worker reporting a failure before the dependency recovers.
    let claim = store
        .claim_due_triggers(1, Duration::from_secs(30))
        .await?
        .pop()
        .unwrap();
    store
        .fail_trigger(claim.lease, "dependency offline".into())
        .await?;
    assert_eq!(store.dead_letters(None, 10).await?[0].id, id);
    store.administer(id, Command::Replay).await?;

    let mut scheduler =
        Scheduler::new(store.clone(), Config::default())?.with_resilience(Resilience {
            execution_timeout: Duration::from_secs(60),
            ..Resilience::default()
        })?;
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("refresh", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    scheduler.run(stop).await?;
    for entry in store.history(id, 0, 100).await? {
        println!("{} {:?}", entry.sequence, entry.event.kind);
    }
    assert_eq!(store.get(id).await?.unwrap().state, State::Completed);
    print!("{}", metrics.prometheus());
    Ok(())
}
