//! Bounded batching for the scheduler and transactional handler writers.
use std::time::Duration;
use tokio::{sync::mpsc::Receiver, time::Instant};

/// Collect bursts of up to 128 entries. A quiet channel incurs no timer delay.
/// Use one collector per writer and drain the output after each transaction.
#[derive(Debug)]
pub struct AdaptiveBatch {
    target: usize,
    window: Duration,
}

impl AdaptiveBatch {
    /// Set the maximum coalescing window after the first receive.
    /// A zero window or a deadline outside the clock's range drains only
    /// the entries already available.
    pub fn new(window: Duration) -> Self {
        Self { target: 16, window }
    }

    /// Append one batch and return the number received, or zero on closure.
    /// A full burst raises the next target. A timeout lowers it. Always take
    /// already queued work, even when the current target is small.
    pub async fn receive<T>(&mut self, rx: &mut Receiver<T>, output: &mut Vec<T>) -> usize {
        const LIMIT: usize = 128;
        let mut count = rx.recv_many(output, LIMIT).await;
        if count == 0 || self.window.is_zero() {
            return count;
        }
        // Start collecting only when there is evidence of a burst. After a
        // busy batch, allow the next burst to start with a single entry.
        if count == 1 && self.target == 16 {
            return count;
        }
        let Some(deadline) = Instant::now().checked_add(self.window) else {
            return count;
        };
        while count < self.target && Instant::now() < deadline {
            match tokio::time::timeout_at(deadline, rx.recv_many(output, LIMIT - count)).await {
                Ok(0) | Err(_) => break,
                Ok(n) => count += n,
            }
        }
        self.target = if count >= self.target {
            (count * 2).min(LIMIT)
        } else {
            count.next_power_of_two().min(self.target / 2).max(16)
        };
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test(start_paused = true)]
    async fn unrepresentable_window_flushes_queued_items() {
        let (tx, mut rx) = mpsc::channel(4);
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        let mut output = Vec::new();
        let mut writer = AdaptiveBatch::new(Duration::MAX);
        let start = Instant::now();
        assert_eq!(writer.receive(&mut rx, &mut output).await, 2);
        assert_eq!(output, [1, 2]);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn burst_grows_then_returns_to_idle() {
        let (tx, mut rx) = mpsc::channel(256);
        let mut writer = AdaptiveBatch::new(Duration::from_millis(1));
        let mut output = Vec::new();
        let start = Instant::now();
        tx.try_send(0).unwrap();
        assert_eq!(writer.receive(&mut rx, &mut output).await, 1);
        for i in 1..=129 {
            tx.try_send(i).unwrap();
        }
        assert_eq!(writer.receive(&mut rx, &mut output).await, 128);
        assert_eq!(writer.target, 128);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(writer.receive(&mut rx, &mut output).await, 1);
        assert_eq!(start.elapsed(), Duration::from_millis(1));
        assert_eq!(writer.target, 16);
        assert_eq!(output, (0..=129).collect::<Vec<_>>());
    }

    #[tokio::test(start_paused = true)]
    async fn joins_arrivals_and_flushes_on_close() {
        let (tx, mut rx) = mpsc::channel(32);
        let mut writer = AdaptiveBatch::new(Duration::from_millis(10));
        let mut output = Vec::new();
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        let start = Instant::now();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2)).await;
            tx.send(3).await.unwrap();
        });
        assert_eq!(writer.receive(&mut rx, &mut output).await, 3);
        assert_eq!(output, [1, 2, 3]);
        assert_eq!(start.elapsed(), Duration::from_millis(2));
        assert_eq!(writer.receive(&mut rx, &mut output).await, 0);
    }
}
