//! A bounded ledger writer for the throughput workload. Each handler waits
//! for its own acknowledgement after the database commits the whole batch.
use super::{AdaptiveBatch, Database, Duration, Job, PAYLOAD_BYTES, Utc, sqlx};
use tokio::sync::{mpsc, oneshot};

struct Entry {
    id: String,
    due: i64,
    started: i64,
    ack: oneshot::Sender<Result<(), String>>,
}

#[derive(Clone)]
pub(super) struct Ledger(mpsc::Sender<Entry>);

impl Ledger {
    pub(super) fn start(db: Database, worker: i32) -> Self {
        let (tx, mut rx) = mpsc::channel(256);
        tokio::spawn(async move {
            let mut batch = Vec::with_capacity(128);
            let mut writer = AdaptiveBatch::new(Duration::from_millis(1));
            while writer.receive(&mut rx, &mut batch).await > 0 {
                let start = tokio::time::Instant::now();
                let result = write(&db, worker, &batch).await.map_err(|e| e.to_string());
                if result.is_ok() {
                    super::diagnostics::record("effect", batch.len(), start);
                }
                for entry in batch.drain(..) {
                    let _ = entry.ack.send(result.clone());
                }
            }
        });
        Self(tx)
    }

    pub(super) async fn record(&self, job: &Job) -> Result<(), String> {
        assert_eq!(job.payload.as_str().unwrap().len(), PAYLOAD_BYTES);
        let (ack, receipt) = oneshot::channel();
        self.0
            .send(Entry {
                id: job.id.to_string(),
                due: job.scheduled_at.timestamp_micros(),
                started: Utc::now().timestamp_micros(),
                ack,
            })
            .await
            .map_err(|_| "ledger stopped")?;
        receipt.await.map_err(|_| "ledger acknowledgement lost")?
    }
}

async fn write(db: &Database, worker: i32, batch: &[Entry]) -> sqlx::Result<()> {
    macro_rules! insert {
        ($pool:expr, $conflict:literal) => {{
            let mut query = sqlx::QueryBuilder::new("INSERT INTO effects ");
            query.push_values(batch, |mut row, entry| {
                row.push_bind(&entry.id)
                    .push_bind(entry.due)
                    .push_bind(entry.started)
                    .push_bind(1_i32)
                    .push_bind(worker);
            });
            query
                .push($conflict)
                .build()
                .persistent(false)
                .execute($pool)
                .await?;
        }};
    }
    match db {
        Database::Pg(pool) => insert!(
            pool,
            " ON CONFLICT (id,scheduled_us) DO UPDATE SET attempts=effects.attempts+1"
        ),
        Database::Maria(pool) => insert!(pool, " ON DUPLICATE KEY UPDATE attempts=attempts+1"),
    }
    Ok(())
}
