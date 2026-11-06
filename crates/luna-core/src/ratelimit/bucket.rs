//! Per-route buckets learned from response headers.
//!
//! Discord asks clients not to hard-code limits, so a bucket starts unknown and admits one
//! request at a time until the first response reports `X-RateLimit-Limit`. After that,
//! requests are admitted while `remaining > 0` and queue in FIFO order otherwise.
//!
//! The counters sit behind a plain mutex that is never held across an `.await`, so a response
//! can always record its headers at once. Requests that have to wait line up on a separate
//! async mutex: only the head of the line sleeps, until the window resets or a response
//! changes the counters, then takes its slot and hands the line on. A reset therefore wakes
//! one task, not every task queued on the bucket.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use reqwest::header::HeaderMap;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::Instant;

use super::Route;

type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

/// How long an exhausted bucket waits when Discord sent no reset time.
const UNKNOWN_RESET: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Default, PartialEq)]
pub struct BucketHeaders {
    pub limit: Option<u32>,
    pub remaining: Option<u32>,
    pub reset_after: Option<Duration>,
    pub bucket: Option<Box<str>>,
    pub scope: Option<Box<str>>,
    pub global: bool,
}

impl BucketHeaders {
    #[must_use]
    pub fn parse(headers: &HeaderMap) -> Self {
        let text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        Self {
            limit: text("x-ratelimit-limit").and_then(|v| v.parse().ok()),
            remaining: text("x-ratelimit-remaining").and_then(|v| v.parse().ok()),
            reset_after: text("x-ratelimit-reset-after").and_then(parse_seconds),
            bucket: text("x-ratelimit-bucket").map(Into::into),
            scope: text("x-ratelimit-scope").map(Into::into),
            global: headers.contains_key("x-ratelimit-global"),
        }
    }
}

/// Parses a non-negative, finite number of seconds such as `"1.25"`.
#[must_use]
pub fn parse_seconds(v: &str) -> Option<Duration> {
    v.trim().parse().ok().and_then(seconds)
}

/// Converts a non-negative, finite number of seconds, capped at a day.
#[must_use]
pub fn seconds(secs: f64) -> Option<Duration> {
    (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs.min(86_400.0)))
}

#[derive(Debug)]
struct State {
    known: bool,
    /// A request is out learning the limits of an unknown bucket.
    discovering: bool,
    limit: u32,
    remaining: u32,
    reset_at: Option<Instant>,
    /// Counts the windows this bucket has refilled for. A response is only trusted about the
    /// window its request was sent in.
    window: u64,
    /// Requests queued on the bucket. New arrivals join the queue while it is not empty, so
    /// they cannot take a slot ahead of a request that has been waiting for it.
    waiters: usize,
}

/// A slot in a bucket.
#[derive(Debug, Clone, Copy)]
struct Grant {
    /// The caller is the one request discovering the limits of an unknown bucket.
    discovering: bool,
    window: u64,
}

/// Why a request cannot have a slot yet.
enum Wait {
    /// Another request is discovering the limits; only its response can change that.
    Discovery,
    Until(Instant),
}

impl State {
    const fn unknown() -> Self {
        Self { known: false, discovering: false, limit: 1, remaining: 1, reset_at: None, window: 0, waiters: 0 }
    }

    fn take(&mut self, now: Instant) -> Result<Grant, Wait> {
        if self.reset_at.is_some_and(|r| now >= r) {
            self.remaining = self.limit;
            self.reset_at = None;
            self.window += 1;
        }
        if !self.known {
            if self.discovering {
                return Err(Wait::Discovery);
            }
            self.discovering = true;
            return Ok(Grant { discovering: true, window: self.window });
        }
        if self.remaining == 0 {
            return Err(Wait::Until(*self.reset_at.get_or_insert(now + UNKNOWN_RESET)));
        }
        self.remaining -= 1;
        Ok(Grant { discovering: false, window: self.window })
    }

    /// Applies a response. `window` is the window its request was sent in; `None` applies it
    /// as current, for a bucket the request did not take a slot from.
    fn apply(&mut self, h: &BucketHeaders, now: Instant, window: Option<u64>) {
        let Some(limit) = h.limit else {
            // No rate limit headers: the route is not limited per bucket.
            self.known = true;
            self.limit = u32::MAX;
            self.remaining = u32::MAX;
            self.reset_at = None;
            return;
        };
        self.limit = limit;
        if self.known && window.is_some_and(|w| w != self.window) {
            // Sent before the bucket last refilled: its counts describe a finished window, and
            // applying them would reopen slots that requests of this window already hold.
            return;
        }
        let header_reset = h.reset_after.map(|d| now + d);
        let remaining = h.remaining.unwrap_or(0);
        // Our count already includes every request sent this window, some of which Discord
        // has not seen yet, so a header can only lower it. The exception is a response that
        // shows Discord already in a later window than ours.
        let later_window = match (self.reset_at, header_reset) {
            (Some(ours), Some(theirs)) => theirs > ours + Duration::from_millis(500),
            (None, Some(_)) => false,
            (_, None) => true,
        };
        self.remaining = if later_window || !self.known { remaining } else { self.remaining.min(remaining) };
        self.reset_at = header_reset.or(self.reset_at);
        self.known = true;
    }
}

#[derive(Debug)]
struct Bucket {
    state: Mutex<State>,
    queue: AsyncMutex<()>,
    /// Wakes the head of the queue when a response or a 429 changes the counters.
    changed: Notify,
}

impl Bucket {
    fn new() -> Self {
        Self { state: Mutex::new(State::unknown()), queue: AsyncMutex::new(()), changed: Notify::new() }
    }

    /// Runs `f` on the counters and wakes the queue if anyone is in it.
    fn modify(&self, f: impl FnOnce(&mut State)) {
        let mut state = self.state.lock();
        f(&mut state);
        let waiting = state.waiters > 0;
        drop(state);
        if waiting {
            self.changed.notify_waiters();
        }
    }
}

/// Counts a request as queued for as long as it lives, including when the caller drops
/// the `acquire` future while it waits.
struct Queued<'a>(&'a Bucket);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.state.lock().waiters -= 1;
    }
}

/// Permission to send one request. Must be passed back to [`Buckets::update`].
#[derive(Debug)]
pub struct Ticket {
    bucket: Arc<Bucket>,
    /// Whether `bucket` was found through the bucket hash rather than the route key.
    hashed: bool,
    discovering: bool,
    window: u64,
}

impl Drop for Ticket {
    /// A discovery request that never got a response (transport error, cancellation) lets
    /// the next request in line try instead.
    fn drop(&mut self) {
        if self.discovering {
            self.bucket.modify(|s| s.discovering = false);
        }
    }
}

#[derive(Debug, Default)]
pub struct Buckets {
    /// Route key to the bucket hash Discord reported for it.
    hashes: Mutex<FastMap<Box<str>, Arc<str>>>,
    buckets: Mutex<FastMap<String, Arc<Bucket>>>,
}

impl Buckets {
    fn key(&self, route: &Route) -> (String, bool) {
        let route_key = route.route_key();
        match self.hashes.lock().get(route_key) {
            Some(hash) => (bucket_key(hash, route), true),
            None => (bucket_key(route_key, route), false),
        }
    }

    fn bucket(&self, key: String) -> Arc<Bucket> {
        Arc::clone(self.buckets.lock().entry(key).or_insert_with(|| Arc::new(Bucket::new())))
    }

    pub async fn acquire(&self, route: &Route) -> Ticket {
        let (key, hashed) = self.key(route);
        let bucket = self.bucket(key);
        let ticket =
            |g: Grant| Ticket { bucket: Arc::clone(&bucket), hashed, discovering: g.discovering, window: g.window };
        {
            let mut state = bucket.state.lock();
            if state.waiters == 0
                && let Ok(grant) = state.take(Instant::now())
            {
                return ticket(grant);
            }
            state.waiters += 1;
        }
        let _queued = Queued(&bucket);
        let _turn = bucket.queue.lock().await;
        loop {
            // Registered before the counters are read, so a change in between is not missed.
            let mut changed = pin!(bucket.changed.notified());
            changed.as_mut().enable();
            let wait = bucket.state.lock().take(Instant::now());
            match wait {
                Ok(grant) => return ticket(grant),
                Err(Wait::Discovery) => changed.await,
                Err(Wait::Until(at)) => {
                    tracing::debug!(route = %route.route_key(), wait = ?at.saturating_duration_since(Instant::now()), "bucket exhausted, waiting for reset");
                    let _ = tokio::time::timeout_at(at, changed).await;
                }
            }
        }
    }

    pub fn update(&self, route: &Route, mut ticket: Ticket, headers: &BucketHeaders) {
        let now = Instant::now();
        let mut learned = false;
        if let Some(hash) = &headers.bucket {
            let route_key = route.route_key();
            let mut hashes = self.hashes.lock();
            if hashes.get(route_key).is_none_or(|h| **h != **hash) {
                hashes.insert(route_key.into(), Arc::from(&**hash));
                learned = true;
            }
        }
        ticket.bucket.modify(|s| {
            s.apply(headers, now, Some(ticket.window));
            if ticket.discovering {
                s.discovering = false;
            }
        });
        ticket.discovering = false;
        // The hash bucket only needs the headers when this request did not already use it.
        if headers.bucket.is_some() && (learned || !ticket.hashed) {
            let hashed = self.bucket(self.key(route).0);
            if !Arc::ptr_eq(&hashed, &ticket.bucket) {
                hashed.modify(|s| s.apply(headers, now, None));
            }
        }
    }

    /// Applies a per-route 429 so queued requests wait for `retry_after`.
    pub fn block(&self, route: &Route, retry_after: Duration) {
        let until = Instant::now() + retry_after;
        self.bucket(self.key(route).0).modify(|s| {
            s.known = true;
            s.remaining = 0;
            s.reset_at = Some(until);
        });
    }

    /// Drops idle buckets whose window has passed. Large bots touch one bucket per channel,
    /// so without this the map grows with every channel the bot has ever written to.
    pub fn sweep(&self) -> usize {
        let now = Instant::now();
        let mut buckets = self.buckets.lock();
        let before = buckets.len();
        buckets.retain(|_, b| Arc::strong_count(b) > 1 || b.state.lock().reset_at.is_some_and(|r| r > now));
        before - buckets.len()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.buckets.lock().len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn bucket_key(prefix: &str, route: &Route) -> String {
    let major = route.major();
    let mut key = String::with_capacity(prefix.len() + 1 + major.len());
    key.push_str(prefix);
    key.push(':');
    key.push_str(major);
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn headers(limit: u32, remaining: u32, reset_after: &str, hash: &str) -> BucketHeaders {
        let mut h = HeaderMap::new();
        h.insert("x-ratelimit-limit", HeaderValue::from_str(&limit.to_string()).unwrap());
        h.insert("x-ratelimit-remaining", HeaderValue::from_str(&remaining.to_string()).unwrap());
        h.insert("x-ratelimit-reset-after", HeaderValue::from_str(reset_after).unwrap());
        h.insert("x-ratelimit-bucket", HeaderValue::from_str(hash).unwrap());
        BucketHeaders::parse(&h)
    }

    fn messages(channel: &str) -> Route {
        Route::new("POST", "/channels/{channel_id}/messages", &[("channel_id", channel)]).unwrap()
    }

    #[test]
    fn parses_headers() {
        let h = headers(5, 4, "1.5", "abc");
        assert_eq!(h.limit, Some(5));
        assert_eq!(h.remaining, Some(4));
        assert_eq!(h.reset_after, Some(Duration::from_millis(1500)));
        assert_eq!(h.bucket.as_deref(), Some("abc"));
        assert_eq!(parse_seconds("-1"), None);
        assert_eq!(parse_seconds("NaN"), None);
    }

    #[test]
    fn reset_after_keeps_millisecond_precision() {
        assert_eq!(parse_seconds("0.001"), Some(Duration::from_millis(1)));
        assert_eq!(parse_seconds("64.57"), Some(Duration::from_millis(64_570)));
        assert_eq!(seconds(0.123), Some(Duration::from_millis(123)));
        assert_eq!(seconds(1e12), Some(Duration::from_hours(24)));
        assert_eq!(seconds(f64::INFINITY), None);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_when_exhausted() {
        let buckets = Buckets::default();
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(2, 1, "2", "h"));
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(2, 0, "2", "h"));

        let start = Instant::now();
        let t = buckets.acquire(&route).await;
        assert!(start.elapsed() >= Duration::from_secs(2));
        drop(t);
    }

    #[tokio::test(start_paused = true)]
    async fn major_params_partition_buckets() {
        let buckets = Buckets::default();
        let (a, b) = (messages("1"), messages("2"));
        let t = buckets.acquire(&a).await;
        buckets.update(&a, t, &headers(1, 0, "10", "h"));

        let start = Instant::now();
        let t = buckets.acquire(&b).await;
        assert!(start.elapsed() < Duration::from_secs(1));
        drop(t);
    }

    #[tokio::test(start_paused = true)]
    async fn sweep_drops_expired_buckets() {
        let buckets = Buckets::default();
        let route = Route::new("GET", "/channels/{channel_id}", &[("channel_id", "1")]).unwrap();
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(5, 4, "1", "h"));
        assert_eq!(buckets.sweep(), 0);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(buckets.sweep() >= 1);
    }

    /// The old limiter slept on an exhausted bucket while holding its lock, so a response
    /// already received could not record its headers (and reach the caller) until the reset.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_request_does_not_hold_up_responses() {
        let buckets = Arc::new(Buckets::default());
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(1, 1, "5", "h"));
        let in_flight = buckets.acquire(&route).await;

        let waiter = tokio::spawn({
            let (buckets, route) = (Arc::clone(&buckets), route.clone());
            async move { drop(buckets.acquire(&route).await) }
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // Recording a response is synchronous now, so it cannot wait behind the sleeper.
        let start = Instant::now();
        buckets.update(&route, in_flight, &headers(1, 0, "5", "h"));
        assert_eq!(start.elapsed(), Duration::ZERO);
        waiter.await.unwrap();
    }

    /// A response that reports a fresh window wakes the queue at once instead of leaving it
    /// asleep until the reset time it computed earlier.
    #[tokio::test(start_paused = true)]
    async fn fresh_headers_wake_the_queue() {
        let buckets = Arc::new(Buckets::default());
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(2, 2, "1", "h"));
        let a = buckets.acquire(&route).await;
        let _b = buckets.acquire(&route).await;

        let start = Instant::now();
        let waiter = tokio::spawn({
            let (buckets, route) = (Arc::clone(&buckets), route.clone());
            async move { drop(buckets.acquire(&route).await) }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        buckets.update(&route, a, &headers(2, 1, "10", "h"));
        waiter.await.unwrap();
        assert!(start.elapsed() < Duration::from_millis(200), "woke after {:?}", start.elapsed());
    }

    /// After a refill the local count covers every request sent in the new window, while a
    /// response only knows about the requests Discord had seen. Trusting the header, or a
    /// late response from the previous window, would send more than the limit.
    #[tokio::test(start_paused = true)]
    async fn responses_never_reopen_slots_already_taken() {
        let buckets = Buckets::default();
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(2, 1, "1", "h"));
        let previous = buckets.acquire(&route).await;

        tokio::time::advance(Duration::from_secs(1)).await;
        let a = buckets.acquire(&route).await;
        let b = buckets.acquire(&route).await;
        buckets.update(&route, previous, &headers(2, 1, "0.001", "h"));
        buckets.update(&route, a, &headers(2, 1, "1", "h"));
        assert!(
            tokio::time::timeout(Duration::from_millis(500), buckets.acquire(&route)).await.is_err(),
            "a third request went out in a window of two"
        );
        drop(b);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_requests_are_served_in_arrival_order() {
        let buckets = Arc::new(Buckets::default());
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(1, 0, "1", "h"));

        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for i in 0..8 {
            let (buckets, route, order) = (Arc::clone(&buckets), route.clone(), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let t = buckets.acquire(&route).await;
                order.lock().push(i);
                buckets.update(&route, t, &headers(1, 0, "1", "h"));
            }));
            // Let each task reach the queue before the next one starts.
            tokio::task::yield_now().await;
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(*order.lock(), (0..8).collect::<Vec<_>>());
    }

    #[tokio::test(start_paused = true)]
    async fn one_request_discovers_an_unknown_bucket() {
        let buckets = Arc::new(Buckets::default());
        let route = messages("1");
        let first = buckets.acquire(&route).await;

        let second = tokio::spawn({
            let (buckets, route) = (Arc::clone(&buckets), route.clone());
            async move { drop(buckets.acquire(&route).await) }
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!second.is_finished(), "a second request went out before the limits were known");
        buckets.update(&route, first, &headers(5, 4, "1", "h"));
        second.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_discovery_lets_the_next_request_try() {
        let buckets = Arc::new(Buckets::default());
        let route = messages("1");
        let first = buckets.acquire(&route).await;
        let second = tokio::spawn({
            let (buckets, route) = (Arc::clone(&buckets), route.clone());
            async move { buckets.acquire(&route).await.discovering }
        });
        tokio::task::yield_now().await;
        drop(first);
        assert!(second.await.unwrap(), "the next request takes over discovery");
    }

    #[tokio::test(start_paused = true)]
    async fn block_holds_requests_until_retry_after() {
        let buckets = Buckets::default();
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(5, 4, "1", "h"));
        buckets.block(&route, Duration::from_millis(1_250));

        let start = Instant::now();
        drop(buckets.acquire(&route).await);
        assert_eq!(start.elapsed(), Duration::from_millis(1_250));
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_waiter_leaves_the_queue() {
        let buckets = Buckets::default();
        let route = messages("1");
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(1, 0, "1", "h"));
        assert!(tokio::time::timeout(Duration::from_millis(10), buckets.acquire(&route)).await.is_err());

        tokio::time::advance(Duration::from_secs(1)).await;
        let bucket = buckets.bucket(buckets.key(&route).0);
        assert_eq!(bucket.state.lock().waiters, 0);
        drop(buckets.acquire(&route).await);
    }
}
