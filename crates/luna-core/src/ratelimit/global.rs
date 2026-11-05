//! The bot-wide limit of 50 requests per second, plus blocks imposed by global 429s.
//!
//! Large bots can be granted a higher global limit by Discord; it is configurable for that
//! reason. When several processes share one token, the limit is per process unless the
//! budget is split between them by the caller.
//!
//! The window slides: a request waits only until the request `per_second` grants before it is
//! a second old. A fixed window would both stall needlessly (51 requests spread over 0.9 s
//! straddling no boundary wait for the window to end) and allow twice the limit across a
//! boundary (50 at 0.99 s and 50 more at 1.01 s), which is how bots earn a global 429.

use std::collections::VecDeque;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

#[derive(Debug)]
struct Window {
    /// When each of the last `per_second` requests was let through, oldest first.
    granted: VecDeque<Instant>,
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
            window: Mutex::new(Window { granted: VecDeque::new(), blocked_until: None }),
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
                    let full = w.granted.len() >= self.per_second as usize;
                    match w.granted.front() {
                        Some(&oldest) if full && now.duration_since(oldest) < SECOND => {
                            Some(SECOND.saturating_sub(now.duration_since(oldest)))
                        }
                        _ => {
                            if full {
                                w.granted.pop_front();
                            }
                            w.granted.push_back(now);
                            None
                        }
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
    async fn never_exceeds_the_limit_in_any_second() {
        let limiter = GlobalLimiter::new(5);
        let mut at = Vec::new();
        for i in 0..23 {
            if i % 4 == 0 {
                tokio::time::advance(Duration::from_millis(130)).await;
            }
            limiter.acquire().await;
            at.push(Instant::now());
        }
        for (i, t) in at.iter().enumerate() {
            let in_window = at[i..].iter().take_while(|u| u.duration_since(*t) < SECOND).count();
            assert!(in_window <= 5, "{in_window} requests within a second");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn waits_only_until_the_oldest_request_is_a_second_old() {
        let limiter = GlobalLimiter::new(4);
        let start = Instant::now();
        for _ in 0..4 {
            limiter.acquire().await;
        }
        tokio::time::advance(Duration::from_millis(600)).await;
        let before = Instant::now();
        limiter.acquire().await;
        assert!(before.duration_since(start) >= Duration::from_millis(600));
        assert_eq!(Instant::now().duration_since(start), SECOND, "waits only until the first request is a second old");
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
