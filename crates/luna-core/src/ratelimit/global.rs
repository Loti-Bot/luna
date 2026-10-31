//! The bot-wide limit of 50 requests per second, plus blocks imposed by global 429s.
//!
//! Large bots can be granted a higher global limit by Discord; it is configurable for that
//! reason. When several processes share one token, the limit is per process unless the
//! budget is split between them by the caller.

use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

#[derive(Debug)]
struct Window {
    started: Instant,
    used: u32,
    blocked_until: Option<Instant>,
}

#[derive(Debug)]
pub struct GlobalLimiter {
    per_second: u32,
    window: Mutex<Window>,
}

impl GlobalLimiter {
    #[must_use]
    pub fn new(per_second: u32) -> Self {
        Self {
            per_second: per_second.max(1),
            window: Mutex::new(Window { started: Instant::now(), used: 0, blocked_until: None }),
        }
    }

    pub async fn acquire(&self) {
        loop {
            let wait = {
                let mut w = self.window.lock();
                let now = Instant::now();
                if let Some(until) = w.blocked_until {
                    if now < until {
                        Some(until - now)
                    } else {
                        w.blocked_until = None;
                        continue;
                    }
                } else {
                    if now.duration_since(w.started) >= Duration::from_secs(1) {
                        w.started = now;
                        w.used = 0;
                    }
                    if w.used < self.per_second {
                        w.used += 1;
                        None
                    } else {
                        Some(Duration::from_secs(1).saturating_sub(now.duration_since(w.started)))
                    }
                }
            };
            match wait {
                None => return,
                Some(d) => tokio::time::sleep(d).await,
            }
        }
    }

    /// Called after a 429 with `X-RateLimit-Global` or `"global": true`.
    pub fn block(&self, retry_after: Duration) {
        let mut w = self.window.lock();
        let until = Instant::now() + retry_after;
        if w.blocked_until.is_none_or(|u| u < until) {
            w.blocked_until = Some(until);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn spreads_requests_over_seconds() {
        let limiter = GlobalLimiter::new(3);
        let start = Instant::now();
        for _ in 0..7 {
            limiter.acquire().await;
        }
        assert!(start.elapsed() >= Duration::from_secs(2));
        assert!(start.elapsed() < Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn block_delays_next_request() {
        let limiter = GlobalLimiter::new(50);
        limiter.block(Duration::from_secs(5));
        let start = Instant::now();
        limiter.acquire().await;
        assert!(start.elapsed() >= Duration::from_secs(5));
    }
}
