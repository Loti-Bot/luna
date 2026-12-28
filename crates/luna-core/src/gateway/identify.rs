//! Identify coordination: Discord allows one identify per 5 seconds in each
//! `shard_id % max_concurrency` bucket, and a daily number of session starts across all shards.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

pub const IDENTIFY_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error, Clone)]
pub enum GateError {
    #[error("only {remaining} session starts left today (reserve is {reserve}); resets in {reset_in:?}")]
    DailyLimit { remaining: u32, reserve: u32, reset_in: Duration },
    #[error("identify coordinator unavailable: {0}")]
    Backend(String),
}

pub type GateFuture<'a> = Pin<Box<dyn Future<Output = Result<(), GateError>> + Send + 'a>>;

/// Decides when a shard may send Identify. Implementations must be shared by every process
/// that identifies with the same token, otherwise the 5 second buckets are not respected.
pub trait IdentifyGate: Send + Sync + Debug {
    fn acquire(&self, shard_id: u32) -> GateFuture<'_>;
}

#[derive(Debug, Clone, Copy)]
pub struct SessionStartLimit {
    pub total: u32,
    pub remaining: u32,
    pub reset_after: Duration,
    pub max_concurrency: u32,
}

#[derive(Debug)]
struct DailyStarts {
    remaining: u32,
    reset_at: Instant,
}

/// In-process gate. Correct when one process owns every shard for the token.
#[derive(Debug)]
pub struct LocalIdentifyGate {
    buckets: Box<[AsyncMutex<Option<Instant>>]>,
    daily: Mutex<DailyStarts>,
    reserve: u32,
    total: u32,
}

impl LocalIdentifyGate {
    #[must_use]
    pub fn new(limit: SessionStartLimit, reserve: u32) -> Self {
        let bucket_count = limit.max_concurrency.max(1) as usize;

        Self {
            buckets: (0..bucket_count).map(|_| AsyncMutex::new(None)).collect(),
            daily: Mutex::new(DailyStarts { remaining: limit.remaining, reset_at: Instant::now() + limit.reset_after }),
            reserve,
            total: limit.total,
        }
    }

    /// Stops at the reserve because running out of session starts terminates every session and
    /// resets the bot token.
    fn take_daily(&self) -> Result<(), GateError> {
        let mut daily = self.daily.lock();
        let now = Instant::now();
        if now >= daily.reset_at {
            daily.remaining = self.total;
            daily.reset_at = now + Duration::from_hours(24);
        }

        if daily.remaining <= self.reserve {
            return Err(GateError::DailyLimit {
                remaining: daily.remaining,
                reserve: self.reserve,
                reset_in: daily.reset_at - now,
            });
        }

        daily.remaining -= 1;
        Ok(())
    }
}

impl IdentifyGate for LocalIdentifyGate {
    fn acquire(&self, shard_id: u32) -> GateFuture<'_> {
        Box::pin(async move {
            let bucket = &self.buckets[shard_id as usize % self.buckets.len()];
            let mut last_identify = bucket.lock().await;
            if let Some(identified_at) = *last_identify {
                tokio::time::sleep_until(identified_at + IDENTIFY_INTERVAL).await;
            }

            self.take_daily()?;
            *last_identify = Some(Instant::now());
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit(remaining: u32, max_concurrency: u32) -> SessionStartLimit {
        SessionStartLimit { total: 1000, remaining, reset_after: Duration::from_secs(3600), max_concurrency }
    }

    #[tokio::test(start_paused = true)]
    async fn same_bucket_waits_five_seconds() {
        let gate = LocalIdentifyGate::new(limit(1000, 2), 0);
        let start = Instant::now();
        gate.acquire(0).await.unwrap();
        gate.acquire(1).await.unwrap();
        assert!(start.elapsed() < Duration::from_secs(1));
        gate.acquire(2).await.unwrap();
        assert!(start.elapsed() >= IDENTIFY_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn refuses_to_spend_reserve() {
        let gate = LocalIdentifyGate::new(limit(3, 1), 2);
        gate.acquire(0).await.unwrap();
        assert!(matches!(gate.acquire(0).await, Err(GateError::DailyLimit { remaining: 2, .. })));
    }
}
