//! Run one job and drain the scheduler after the handler returns.
use schedlock::*;
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut scheduler = Scheduler::new(store.clone(), Config::default())?;
    let stop = CancellationToken::new();
    let done = stop.clone();

    scheduler.register("greet", move |job| {
        let done = done.clone();
        async move {
            println!(
                "Hello, {}! ({})",
                job.payload.as_str().unwrap_or("world"),
                job.id
            );
            done.cancel();
            Ok(())
        }
    });

    let trigger =
        Trigger::delayed("greet", Utc::now(), Duration::from_millis(100))?.payload("schedlock");
    let id = trigger.id;
    store.insert(trigger).await?;
    scheduler.run(stop).await?;
    assert_eq!(store.get(id).await?.unwrap().state, State::Completed);
    Ok(())
}
