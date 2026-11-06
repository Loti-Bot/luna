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
//!
//! Requests that have to wait queue in FIFO order and only the head of the queue sleeps.
//! Each slot that frees up wakes one task, where letting every waiter sleep on its own would
//! wake them all at once to race for a single slot.

use std::collections::VecDeque;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

#[derive(Debug)]
struct Window {
    /// When each of the last `per_second` requests was let through, oldest first.
    granted: VecDeque<Instant>,
    blocked_until: Option<Instant>,
    /// Requests in the queue. New arrivals join it while it is not empty.
    waiters: usize,
}

impl Window {
    /// Grants a slot, or says when to look again.
    fn take(&mut self, now: Instant, per_second: usize) -> Result<(), Instant> {
        if let Some(until) = self.blocked_until {
            if now < until {
                return Err(until);
            }
            self.blocked_until = None;
        }
        if self.granted.len() >= per_second {
            let oldest = self.granted[0];
            if now.duration_since(oldest) < SECOND {
                return Err(oldest + SECOND);
            }
            self.granted.pop_front();
        }
        self.granted.push_back(now);
        Ok(())
    }
}

#[derive(Debug)]
pub struct GlobalLimiter {
    per_second: usize,
    window: Mutex<Window>,
    queue: AsyncMutex<()>,
}

/// Counts a request as queued for as long as it lives, including when the caller drops
/// the `acquire` future while it waits.
struct Queued<'a>(&'a Mutex<Window>);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.lock().waiters -= 1;
    }
}

impl GlobalLimiter {
    #[must_use]
    pub fn new(per_second: u32) -> Self {
        let per_second = usize::try_from(per_second.max(1)).unwrap_or(usize::MAX);
        Self {
            per_second,
            window: Mutex::new(Window {
                granted: VecDeque::with_capacity(per_second.min(1024)),
                blocked_until: None,
                waiters: 0,
            }),
            queue: AsyncMutex::new(()),
        }
    }

    pub async fn acquire(&self) {
        {
            let mut w = self.window.lock();
            if w.waiters == 0 && w.take(Instant::now(), self.per_second).is_ok() {
                return;
            }
            w.waiters += 1;
        }
        let _queued = Queued(&self.window);
        let _turn = self.queue.lock().await;
        loop {
            let next = self.window.lock().take(Instant::now(), self.per_second);
            match next {
                Ok(()) => return,
                // A global 429 arriving meanwhile only moves the time later, which the
                // next look at the window picks up.
                Err(at) => tokio::time::sleep_until(at).await,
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
    use std::sync::Arc;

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
    async fn concurrent_requests_never_exceed_the_limit() {
        let limiter = Arc::new(GlobalLimiter::new(5));
        let at = Arc::new(Mutex::new(Vec::new()));
        let tasks: Vec<_> = (0..40)
            .map(|_| {
                let (limiter, at) = (Arc::clone(&limiter), Arc::clone(&at));
                tokio::spawn(async move {
                    limiter.acquire().await;
                    at.lock().push(Instant::now());
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        let mut at = at.lock().clone();
        at.sort();
        for (i, t) in at.iter().enumerate() {
            let in_window = at[i..].iter().take_while(|u| u.duration_since(*t) < SECOND).count();
            assert!(in_window <= 5, "{in_window} requests within a second");
        }
        assert_eq!(
            at.last().unwrap().duration_since(at[0]),
            Duration::from_secs(7),
            "40 requests at 5/s take 7 s after the first"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn queued_requests_are_served_in_arrival_order() {
        let limiter = Arc::new(GlobalLimiter::new(2));
        limiter.acquire().await;
        limiter.acquire().await;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for i in 0..6 {
            let (limiter, order) = (Arc::clone(&limiter), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                limiter.acquire().await;
                order.lock().push(i);
            }));
            tokio::task::yield_now().await;
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(*order.lock(), (0..6).collect::<Vec<_>>());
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

    #[tokio::test(start_paused = true)]
    async fn a_global_429_during_the_wait_extends_it() {
        let limiter = Arc::new(GlobalLimiter::new(1));
        limiter.acquire().await;
        let start = Instant::now();
        let waiter = tokio::spawn({
            let limiter = Arc::clone(&limiter);
            async move { limiter.acquire().await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        limiter.block(Duration::from_secs(3));
        waiter.await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(3_500));
    }
}
