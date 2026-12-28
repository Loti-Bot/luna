//! The bot-wide limit of 50 requests per second, plus blocks imposed by global 429s. Discord grants
//! large bots more, so the rate is configurable.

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
    /// For someone waiting on the answer, such as a command's reply. Goes first, except that a
    /// waiting [`Lane::Normal`] request gets a slot after every [`URGENT_RUN`] urgent grants.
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
    /// Summed over all requests of this lane.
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
    /// Grants of the last second, oldest first. The window slides because a fixed one allows twice
    /// the limit across a boundary, which earns a global 429.
    granted: VecDeque<Instant>,
    blocked_until: Option<Instant>,
    per_second: usize,
    lanes: [LaneStats; 2],
    urgent_run: u32,
}

enum Wait {
    /// The other lane's waiting request goes first.
    OtherLane,
    Until(Instant),
}

impl Window {
    fn grant(&mut self, lane: Lane, now: Instant) -> Result<(), Wait> {
        if self.yields(lane) {
            return Err(Wait::OtherLane);
        }

        self.take(now).map_err(Wait::Until)?;
        self.urgent_run = match lane {
            Lane::Urgent => self.urgent_run.saturating_add(1),
            Lane::Normal => 0,
        };

        Ok(())
    }

    /// Takes a slot, or says when to look again.
    fn take(&mut self, now: Instant) -> Result<(), Instant> {
        if let Some(blocked_until) = self.blocked_until
            && now < blocked_until
        {
            return Err(blocked_until);
        }
        self.blocked_until = None;

        while self.granted.front().is_some_and(|&granted_at| now.duration_since(granted_at) >= SECOND) {
            self.granted.pop_front();
        }

        // After the rate drops, more grants can be in the window than the new rate allows. The next
        // slot opens when enough of them have aged out.
        if self.granted.len() >= self.per_second {
            return Err(self.granted[self.granted.len() - self.per_second] + SECOND);
        }

        self.granted.push_back(now);
        Ok(())
    }

    /// Whether `lane` has to let the other lane's waiting request go first.
    fn yields(&self, lane: Lane) -> bool {
        let waiting = |lane: Lane| self.lanes[lane.index()].queued > 0;

        match lane {
            Lane::Urgent => waiting(Lane::Normal) && self.urgent_run >= URGENT_RUN,
            Lane::Normal => waiting(Lane::Urgent) && self.urgent_run < URGENT_RUN,
        }
    }
}

/// Limits one process. Processes sharing a token have to split its budget between them.
#[derive(Debug)]
pub struct GlobalLimiter {
    window: Mutex<Window>,
    /// Waiters line up on their lane's lock in FIFO order. Only its holder sleeps, so a freed slot
    /// does not wake every waiter to race for it.
    lanes: [AsyncMutex<()>; 2],
    /// Wakes lane heads when a grant, a departure or a new rate may let them through.
    changed: Notify,
}

/// A guard, so a caller that drops the `acquire` future while it waits leaves the queue too.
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
            let mut window = self.window.lock();
            window.lanes[lane.index()].requests += 1;

            if window.lanes[lane.index()].queued == 0 && window.grant(lane, start).is_ok() {
                return;
            }

            window.lanes[lane.index()].queued += 1;
        }

        let _queued = Queued { limiter: self, lane };
        let _turn = self.lanes[lane.index()].lock().await;

        loop {
            // Registered before looking, so a change between the look and the wait still wakes us.
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();

            let now = Instant::now();
            let granted = {
                let mut window = self.window.lock();
                let granted = window.grant(lane, now);
                if granted.is_ok() {
                    window.lanes[lane.index()].waited += now.duration_since(start);
                }
                granted
            };

            match granted {
                Ok(()) => return,
                Err(Wait::OtherLane) => changed.await,
                Err(Wait::Until(slot_at)) => {
                    tokio::select! {
                        () = tokio::time::sleep_until(slot_at) => {}
                        () = changed => {}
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
        let window = self.window.lock();

        GlobalStats {
            per_second: u32::try_from(window.per_second).unwrap_or(u32::MAX),
            urgent: window.lanes[Lane::Urgent.index()],
            normal: window.lanes[Lane::Normal.index()],
        }
    }

    /// Called after a 429 with `X-RateLimit-Global` or `"global": true`.
    pub fn block(&self, retry_after: Duration) {
        let mut window = self.window.lock();
        let blocked_until = Instant::now() + retry_after;

        if window.blocked_until.is_none_or(|current| current < blocked_until) {
            window.blocked_until = Some(blocked_until);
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
        let mut granted_at = Vec::new();
        for request_index in 0..23 {
            if request_index % 4 == 0 {
                tokio::time::advance(Duration::from_millis(130)).await;
            }
            limiter.acquire(Lane::Normal).await;
            granted_at.push(Instant::now());
        }
        assert_within_limit(&granted_at, 5);
    }

    fn assert_within_limit(granted_at: &[Instant], limit: usize) {
        let mut granted_at = granted_at.to_vec();
        granted_at.sort();

        for (index, start) in granted_at.iter().enumerate() {
            let in_window = granted_at[index..].iter().take_while(|at| at.duration_since(*start) < SECOND).count();
            assert!(in_window <= limit, "{in_window} requests within a second");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_requests_never_exceed_the_limit() {
        let limiter = Arc::new(GlobalLimiter::new(5));
        let granted_at = Arc::new(Mutex::new(Vec::new()));
        let tasks: Vec<_> = (0..40)
            .map(|request_index| {
                let (limiter, granted_at) = (Arc::clone(&limiter), Arc::clone(&granted_at));
                let lane = if request_index % 3 == 0 { Lane::Urgent } else { Lane::Normal };
                tokio::spawn(async move {
                    limiter.acquire(lane).await;
                    granted_at.lock().push(Instant::now());
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }

        let mut granted_at = granted_at.lock().clone();
        granted_at.sort();
        assert_within_limit(&granted_at, 5);
        assert_eq!(
            granted_at.last().unwrap().duration_since(granted_at[0]),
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
        for request_index in 0..6 {
            let (limiter, order) = (Arc::clone(&limiter), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                limiter.acquire(Lane::Normal).await;
                order.lock().push(request_index);
            }));
            tokio::task::yield_now().await;
        }
        for task in tasks {
            task.await.unwrap();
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
            let lane_position = counts[lane.index()];
            counts[lane.index()] += 1;
            let (limiter, order) = (Arc::clone(&limiter), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                limiter.acquire(lane).await;
                order.lock().push((lane, lane_position));
            }));
            tokio::task::yield_now().await;
        }
        for task in tasks {
            task.await.unwrap();
        }
        order.lock().clone()
    }

    #[tokio::test(start_paused = true)]
    async fn urgent_requests_overtake_the_normal_queue() {
        let order = served(5, 2).await;
        assert_eq!(&order[..2], &[(Lane::Urgent, 0), (Lane::Urgent, 1)]);
        let normal: Vec<_> =
            order.iter().filter(|(lane, _)| *lane == Lane::Normal).map(|(_, position)| *position).collect();
        assert_eq!(normal, (0..5).collect::<Vec<_>>(), "each lane stays in arrival order");
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_urgent_lane_still_lets_normal_requests_through() {
        let order = served(2, 8).await;
        let first_normal = order.iter().position(|(lane, _)| *lane == Lane::Normal).unwrap();
        assert_eq!(first_normal, URGENT_RUN as usize, "a normal request after {URGENT_RUN} urgent ones");
        let second_normal = order.iter().rposition(|(lane, _)| *lane == Lane::Normal).unwrap();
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
        let mut granted_at = Vec::new();
        for _ in 0..6 {
            limiter.acquire(Lane::Normal).await;
            granted_at.push(Instant::now());
        }
        limiter.set_per_second(3);
        for _ in 0..6 {
            limiter.acquire(Lane::Normal).await;
            granted_at.push(Instant::now());
        }
        assert_within_limit(&granted_at[6..], 3);
        assert!(granted_at[6].duration_since(granted_at[0]) >= SECOND, "waited for the six earlier grants to age out");
    }
}
