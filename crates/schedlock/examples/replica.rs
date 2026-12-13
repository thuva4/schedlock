//! Start the same binary in every pod after applying migrations once.
//! cargo run -p schedlock --example replica --features postgres
#[cfg(all(unix, feature = "postgres"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use schedlock::{
        ClusterStore, Config, PostgresStore, Route, ScheduleKey, Scheduler, Trigger, Utc, Worker,
    };
    use std::{env, sync::Arc, time::Duration};

    let store = Arc::new(
        PostgresStore::connect(&env::var("DATABASE_URL")?)
            .await?
            .with_partition_notifications(),
    );
    let route = Route::new("reports", 0, 1)?;
    store.declare_queue(&route, 12).await?;
    let id = store
        .register_once(
            &ScheduleKey::new("billing", "report", "daily")?,
            &route,
            Trigger::cron("report", "0 6 * * *", Utc::now()),
        )
        .await?;
    let wakeup = store.partition_wakeup(&route);
    let worker = Worker::new(&env::var("POD_UID")?, route)?;
    let config = Config {
        poll_interval: Duration::from_secs(5),
        ..Config::default()
    };
    let mut scheduler = Scheduler::new(store, config)?
        .with_wakeup(wakeup)
        .with_worker(worker)
        .with_completion_batching();
    scheduler.register("report", |job| async move {
        // Use this occurrence key for idempotency in the downstream service.
        println!("report {} scheduled for {}", job.id, job.scheduled_at);
        Ok(())
    });
    println!("Registered {id}");
    scheduler.run_until_sigterm().await?;
    Ok(())
}

#[cfg(not(all(unix, feature = "postgres")))]
fn main() {
    eprintln!("Run this example on Unix with --features postgres");
}
