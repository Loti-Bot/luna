//! The bot-wide limit of 50 requests per second, plus blocks imposed by global 429s.
//!
//! Large bots can be granted a higher global limit by Discord; it is configurable for that
//! reason. When several processes share one token, the limit is per process unless the
//! budget is split between them by the caller, and [`GlobalLimiter::set_per_second`] lets the
//! caller move that split while requests are in flight.
//!
//! The window slides: a request waits only until the request `per_second` grants before it is
//! a second old. A fixed window would both stall needlessly (51 requests spread over 0.9 s
//! straddling no boundary wait for the window to end) and allow twice the limit across a
//! boundary (50 at 0.99 s and 50 more at 1.01 s), which is how bots earn a global 429.
//!
//! Requests wait in two FIFO lanes. [`Lane::Urgent`] is for someone waiting on the answer, such
//! as a command's reply; it goes first, except that after [`URGENT_RUN`] urgent grants in a row
//! a waiting [`Lane::Normal`] request gets one, so a busy command can't stall everything else.
//! Only the head of each lane sleeps, and each freed slot wakes the heads, where letting every
//! waiter sleep on its own would wake them all at once to race for a single slot.

use std::collections::VecDeque;
use std::pin::pin;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

/// Urgent grants in a row before a waiting normal request is let through.
pub const URGENT_RUN: u32 = 3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Lane {
    Urgent,
    #[default]
    Normal,
}

impl Lane {
    const fn index(self) -> usize {
        match self {
            Self::Urgent => 0,
            Self::Normal => 1,
        }
    }
}

/// Counters for one lane. `requests` and `waited` only grow; `queued` is the current queue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LaneStats {
    pub requests: u64,
    pub queued: usize,
    /// Time requests of this lane spent waiting for the limiter, summed.
    pub waited: Duration,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GlobalStats {
    pub per_second: u32,
    pub urgent: LaneStats,
    pub normal: LaneStats,
}

#[derive(Debug)]
struct Window {
    /// When each request still inside the last second was let through, oldest first.
    granted: VecDeque<Instant>,
    blocked_until: Option<Instant>,
    per_second: usize,
    lanes: [LaneStats; 2],
    urgent_run: u32,
}

impl Window {
    /// Grants a slot, or says when to look again.
    fn take(&mut self, now: Instant) -> Result<(), Instant> {
        if let Some(until) = self.blocked_until {
            if now < until {
                return Err(until);
            }
            self.blocked_until = None;
        }
        while self.granted.front().is_some_and(|&at| now.duration_since(at) >= SECOND) {
            self.granted.pop_front();
        }
        // After the rate drops there can be more grants in the window than the new rate allows;
        // the next slot opens when enough of them have aged out.
        if self.granted.len() >= self.per_second {
            return Err(self.granted[self.granted.len() - self.per_second] + SECOND);
        }
        self.granted.push_back(now);
        Ok(())
    }

    /// Whether `lane` has to let the other lane's waiting request go first.
    fn yields(&self, lane: Lane) -> bool {
        let waiting = |l: Lane| self.lanes[l.index()].queued > 0;
        match lane {
            Lane::Urgent => waiting(Lane::Normal) && self.urgent_run >= URGENT_RUN,
            Lane::Normal => waiting(Lane::Urgent) && self.urgent_run < URGENT_RUN,
        }
    }

    fn granted_to(&mut self, lane: Lane) {
        self.urgent_run = match lane {
            Lane::Urgent => self.urgent_run.saturating_add(1),
            Lane::Normal => 0,
        };
    }
}

#[derive(Debug)]
pub struct GlobalLimiter {
    window: Mutex<Window>,
    lanes: [AsyncMutex<()>; 2],
    /// Wakes lane heads when a grant, a departure or a new rate may let them through.
    changed: Notify,
}

/// Counts a request as queued for as long as it lives, including when the caller drops
/// the `acquire` future while it waits.
struct Queued<'a> {
    limiter: &'a GlobalLimiter,
    lane: Lane,
}

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.limiter.window.lock().lanes[self.lane.index()].queued -= 1;
        self.limiter.changed.notify_waiters();
    }
}

impl GlobalLimiter {
    #[must_use]
    pub fn new(per_second: u32) -> Self {
        let per_second = Self::clamp(per_second);
        Self {
            window: Mutex::new(Window {
                granted: VecDeque::with_capacity(per_second.min(1024)),
                blocked_until: None,
                per_second,
                lanes: [LaneStats::default(); 2],
                urgent_run: 0,
            }),
            lanes: [AsyncMutex::new(()), AsyncMutex::new(())],
            changed: Notify::new(),
        }
    }

    fn clamp(per_second: u32) -> usize {
        usize::try_from(per_second.max(1)).unwrap_or(usize::MAX)
    }

    pub async fn acquire(&self, lane: Lane) {
        let start = Instant::now();
        {
            let mut w = self.window.lock();
            w.lanes[lane.index()].requests += 1;
            if w.lanes[lane.index()].queued == 0 && !w.yields(lane) && w.take(start).is_ok() {
                w.granted_to(lane);
                return;
            }
            w.lanes[lane.index()].queued += 1;
        }
        let _queued = Queued { limiter: self, lane };
        let _turn = self.lanes[lane.index()].lock().await;
        loop {
            // Registered before looking, so a change between the look and the wait still wakes us.
            let mut notified = pin!(self.changed.notified());
            notified.as_mut().enable();
            let now = Instant::now();
            let retry = {
                let mut w = self.window.lock();
                if w.yields(lane) {
                    None
                } else {
                    match w.take(now) {
                        Ok(()) => {
                            w.granted_to(lane);
                            w.lanes[lane.index()].waited += now.duration_since(start);
                            return;
                        }
                        Err(at) => Some(at),
                    }
                }
            };
            match retry {
                None => notified.await,
                Some(at) => {
                    tokio::select! {
                        () = tokio::time::sleep_until(at) => {}
                        () = notified => {}
                    }
                }
            }
        }
    }

    /// Changes the rate from now on. Requests already let through still count against it.
    pub fn set_per_second(&self, per_second: u32) {
        self.window.lock().per_second = Self::clamp(per_second);
        self.changed.notify_waiters();
    }

    #[must_use]
    pub fn stats(&self) -> GlobalStats {
        let w = self.window.lock();
        GlobalStats {
            per_second: u32::try_from(w.per_second).unwrap_or(u32::MAX),
            urgent: w.lanes[Lane::Urgent.index()],
            normal: w.lanes[Lane::Normal.index()],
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
            limiter.acquire(Lane::Normal).await;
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
            limiter.acquire(Lane::Normal).await;
            at.push(Instant::now());
        }
        assert_within_limit(&at, 5);
    }

    fn assert_within_limit(at: &[Instant], limit: usize) {
        let mut at = at.to_vec();
        at.sort();
        for (i, t) in at.iter().enumerate() {
            let in_window = at[i..].iter().take_while(|u| u.duration_since(*t) < SECOND).count();
            assert!(in_window <= limit, "{in_window} requests within a second");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_requests_never_exceed_the_limit() {
        let limiter = Arc::new(GlobalLimiter::new(5));
        let at = Arc::new(Mutex::new(Vec::new()));
        let tasks: Vec<_> = (0..40)
            .map(|i| {
                let (limiter, at) = (Arc::clone(&limiter), Arc::clone(&at));
                let lane = if i % 3 == 0 { Lane::Urgent } else { Lane::Normal };
                tokio::spawn(async move {
                    limiter.acquire(lane).await;
                    at.lock().push(Instant::now());
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        let mut at = at.lock().clone();
        at.sort();
        assert_within_limit(&at, 5);
        assert_eq!(
            at.last().unwrap().duration_since(at[0]),
            Duration::from_secs(7),
            "40 requests at 5/s take 7 s after the first"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn queued_requests_are_served_in_arrival_order() {
        let limiter = Arc::new(GlobalLimiter::new(2));
        limiter.acquire(Lane::Normal).await;
        limiter.acquire(Lane::Normal).await;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for i in 0..6 {
            let (limiter, order) = (Arc::clone(&limiter), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                limiter.acquire(Lane::Normal).await;
                order.lock().push(i);
            }));
            tokio::task::yield_now().await;
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(*order.lock(), (0..6).collect::<Vec<_>>());
    }

    /// Fills the window, queues `normal` normal requests and then `urgent` urgent ones, and
    /// returns the order they were served in.
    async fn served(normal: usize, urgent: usize) -> Vec<(Lane, usize)> {
        let limiter = Arc::new(GlobalLimiter::new(1));
        limiter.acquire(Lane::Normal).await;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        let lanes = std::iter::repeat_n(Lane::Normal, normal).chain(std::iter::repeat_n(Lane::Urgent, urgent));
        let mut counts = [0; 2];
        for lane in lanes {
            let n = counts[lane.index()];
            counts[lane.index()] += 1;
            let (limiter, order) = (Arc::clone(&limiter), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                limiter.acquire(lane).await;
                order.lock().push((lane, n));
            }));
            tokio::task::yield_now().await;
        }
        for t in tasks {
            t.await.unwrap();
        }
        order.lock().clone()
    }

    #[tokio::test(start_paused = true)]
    async fn urgent_requests_overtake_the_normal_queue() {
        let order = served(5, 2).await;
        assert_eq!(&order[..2], &[(Lane::Urgent, 0), (Lane::Urgent, 1)]);
        let normal: Vec<_> = order.iter().filter(|(l, _)| *l == Lane::Normal).map(|(_, n)| *n).collect();
        assert_eq!(normal, (0..5).collect::<Vec<_>>(), "each lane stays in arrival order");
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_urgent_lane_still_lets_normal_requests_through() {
        let order = served(2, 8).await;
        let first_normal = order.iter().position(|(l, _)| *l == Lane::Normal).unwrap();
        assert_eq!(first_normal, URGENT_RUN as usize, "a normal request after {URGENT_RUN} urgent ones");
        let second_normal = order.iter().rposition(|(l, _)| *l == Lane::Normal).unwrap();
        assert_eq!(second_normal, 2 * URGENT_RUN as usize + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_urgent_request_skips_the_queue_when_a_slot_is_free() {
        let limiter = GlobalLimiter::new(10);
        let start = Instant::now();
        limiter.acquire(Lane::Urgent).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(limiter.stats().urgent.requests, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_raised_rate_wakes_waiting_requests() {
        let limiter = Arc::new(GlobalLimiter::new(1));
        limiter.acquire(Lane::Normal).await;
        let waiting = {
            let limiter = Arc::clone(&limiter);
            tokio::spawn(async move { limiter.acquire(Lane::Normal).await })
        };
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        assert_eq!(limiter.stats().normal.queued, 1);
        let start = Instant::now();
        limiter.set_per_second(5);
        waiting.await.unwrap();
        assert!(start.elapsed() < Duration::from_millis(10), "served at once, not after the old second");
        assert_eq!(limiter.stats().normal.queued, 0);
        assert!(limiter.stats().normal.waited >= Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lowered_rate_counts_requests_already_sent() {
        let limiter = GlobalLimiter::new(10);
        let mut at = Vec::new();
        for _ in 0..6 {
            limiter.acquire(Lane::Normal).await;
            at.push(Instant::now());
        }
        limiter.set_per_second(3);
        for _ in 0..6 {
            limiter.acquire(Lane::Normal).await;
            at.push(Instant::now());
        }
        assert_within_limit(&at[6..], 3);
        assert!(at[6].duration_since(at[0]) >= SECOND, "waited for the six earlier grants to age out");
    }
}
