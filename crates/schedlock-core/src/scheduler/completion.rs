//! Batch successful writes and return one result per waiting handler.
use crate::{AdaptiveBatch, JobStore, Lease, Result, SchedError};
use std::{sync::Arc, time::Duration};
use tracing::error;

type Completion = (Lease, tokio::sync::oneshot::Sender<Result<()>>);
pub(super) type CompletionSender = tokio::sync::mpsc::Sender<Completion>;

pub(super) async fn persist(
    store: Arc<dyn JobStore>,
    mut rx: tokio::sync::mpsc::Receiver<Completion>,
    timeout: Duration,
) {
    let mut batch = Vec::with_capacity(128);
    let mut writer = AdaptiveBatch::new(Duration::from_millis(1).min(timeout / 10));
    while writer.receive(&mut rx, &mut batch).await > 0 {
        batch.retain(|(_, tx)| !tx.is_closed());
        if batch.is_empty() {
            continue;
        }
        let leases: Vec<_> = batch.iter().map(|(lease, _)| *lease).collect();
        let result = tokio::time::timeout(timeout, store.complete_batch(&leases)).await;
        match result {
            Ok(Ok(results)) if results.len() == batch.len() => {
                for ((_, tx), result) in batch.drain(..).zip(results) {
                    let _ = tx.send(result);
                }
            }
            Ok(Ok(results)) => {
                error!(
                    expected = batch.len(),
                    actual = results.len(),
                    "complete_batch returned mismatched result count"
                );
                for (_, tx) in batch.drain(..) {
                    let _ = tx.send(Err(SchedError::Invalid("invalid completion count")));
                }
            }
            failed => {
                let err = match failed {
                    Ok(Err(err)) => err,
                    Err(elapsed) => SchedError::store(elapsed),
                    _ => unreachable!(),
                };
                error!(
                    code = err.diagnostic_code(),
                    batch = batch.len(),
                    "completion batch failed"
                );
                let code = err.diagnostic_code().to_owned();
                let retryable = err.is_retryable();
                let shared = Arc::new(err);
                for (_, tx) in batch.drain(..) {
                    let _ = tx.send(Err(SchedError::database(
                        code.clone(),
                        retryable,
                        shared.clone(),
                    )));
                }
            }
        }
    }
}
