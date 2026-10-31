//! Per-route buckets learned from response headers.
//!
//! Discord asks clients not to hard-code limits, so a bucket starts unknown and admits one
//! request at a time until the first response reports `X-RateLimit-Limit`. After that,
//! requests are admitted while `remaining > 0` and queue in FIFO order otherwise.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use reqwest::header::HeaderMap;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;

use super::Route;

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
    let secs: f64 = v.trim().parse().ok()?;
    (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs.min(86_400.0)))
}

#[derive(Debug)]
struct State {
    known: bool,
    limit: u32,
    remaining: u32,
    reset_at: Option<Instant>,
}

impl State {
    const fn unknown() -> Self {
        Self { known: false, limit: 1, remaining: 1, reset_at: None }
    }

    fn apply(&mut self, h: &BucketHeaders, now: Instant) {
        let Some(limit) = h.limit else {
            // No rate limit headers: the route is not limited per bucket.
            *self = Self { known: true, limit: u32::MAX, remaining: u32::MAX, reset_at: None };
            return;
        };
        let header_reset = h.reset_after.map(|d| now + d);
        let remaining = h.remaining.unwrap_or(0);
        let new_window = match (self.reset_at, header_reset) {
            (Some(ours), Some(theirs)) => theirs > ours + Duration::from_millis(500),
            _ => true,
        };
        self.remaining = if new_window || !self.known { remaining } else { self.remaining.min(remaining) };
        self.limit = limit;
        self.reset_at = header_reset.or(self.reset_at);
        self.known = true;
    }
}

type Bucket = Arc<AsyncMutex<State>>;

/// Permission to send one request. Must be passed back to [`Buckets::update`].
#[derive(Debug)]
pub struct Ticket {
    bucket: Bucket,
    /// Held while the bucket is unknown, so only one request discovers its limits.
    guard: Option<OwnedMutexGuard<State>>,
}

#[derive(Debug, Default)]
pub struct Buckets {
    hashes: Mutex<HashMap<String, Arc<str>>>,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl Buckets {
    fn key(&self, route: &Route) -> String {
        let route_key = route.route_key();
        match self.hashes.lock().get(&route_key) {
            Some(hash) => format!("{hash}:{}", route.major()),
            None => format!("{route_key}:{}", route.major()),
        }
    }

    fn bucket(&self, key: String) -> Bucket {
        self.buckets.lock().entry(key).or_insert_with(|| Arc::new(AsyncMutex::new(State::unknown()))).clone()
    }

    pub async fn acquire(&self, route: &Route) -> Ticket {
        let bucket = self.bucket(self.key(route));
        let mut state = bucket.clone().lock_owned().await;
        let now = Instant::now();
        if state.reset_at.is_some_and(|r| now >= r) {
            state.remaining = state.limit;
            state.reset_at = None;
        }
        if !state.known {
            return Ticket { bucket, guard: Some(state) };
        }
        if state.remaining == 0 {
            let wait = state.reset_at.map_or(Duration::from_secs(1), |r| r.saturating_duration_since(now));
            tracing::debug!(route = %route.route_key(), ?wait, "bucket exhausted, waiting for reset");
            tokio::time::sleep(wait).await;
            state.remaining = state.limit;
            state.reset_at = None;
        }
        state.remaining -= 1;
        Ticket { bucket, guard: None }
    }

    pub async fn update(&self, route: &Route, ticket: Ticket, headers: &BucketHeaders) {
        let now = Instant::now();
        if let Some(hash) = &headers.bucket {
            let route_key = route.route_key();
            let mut hashes = self.hashes.lock();
            if hashes.get(&route_key).is_none_or(|h| **h != **hash) {
                hashes.insert(route_key, Arc::from(&**hash));
            }
        }
        let Ticket { bucket, guard } = ticket;
        match guard {
            Some(mut state) => state.apply(headers, now),
            None => bucket.lock().await.apply(headers, now),
        }
        if headers.bucket.is_some() {
            let hashed = self.bucket(self.key(route));
            if !Arc::ptr_eq(&hashed, &bucket) {
                hashed.lock().await.apply(headers, now);
            }
        }
    }

    /// Applies a per-route 429 so queued requests wait for `retry_after`.
    pub async fn block(&self, route: &Route, retry_after: Duration) {
        let bucket = self.bucket(self.key(route));
        let mut state = bucket.lock().await;
        state.known = true;
        state.remaining = 0;
        state.reset_at = Some(Instant::now() + retry_after);
    }

    /// Drops idle buckets whose window has passed. Large bots touch one bucket per channel,
    /// so without this the map grows with every channel the bot has ever written to.
    pub fn sweep(&self) -> usize {
        let now = Instant::now();
        let mut buckets = self.buckets.lock();
        let before = buckets.len();
        buckets.retain(|_, b| {
            if Arc::strong_count(b) > 1 {
                return true;
            }
            b.try_lock().map_or(true, |s| s.reset_at.is_some_and(|r| r > now))
        });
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

    #[tokio::test(start_paused = true)]
    async fn waits_when_exhausted() {
        let buckets = Buckets::default();
        let route = Route::new("POST", "/channels/{channel_id}/messages", &[("channel_id", "1")]).unwrap();
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(2, 1, "2", "h")).await;
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(2, 0, "2", "h")).await;

        let start = tokio::time::Instant::now();
        let t = buckets.acquire(&route).await;
        assert!(start.elapsed() >= Duration::from_secs(2));
        drop(t);
    }

    #[tokio::test(start_paused = true)]
    async fn major_params_partition_buckets() {
        let buckets = Buckets::default();
        let a = Route::new("POST", "/channels/{channel_id}/messages", &[("channel_id", "1")]).unwrap();
        let b = Route::new("POST", "/channels/{channel_id}/messages", &[("channel_id", "2")]).unwrap();
        let t = buckets.acquire(&a).await;
        buckets.update(&a, t, &headers(1, 0, "10", "h")).await;

        let start = tokio::time::Instant::now();
        let t = buckets.acquire(&b).await;
        assert!(start.elapsed() < Duration::from_secs(1));
        drop(t);
    }

    #[tokio::test(start_paused = true)]
    async fn sweep_drops_expired_buckets() {
        let buckets = Buckets::default();
        let route = Route::new("GET", "/channels/{channel_id}", &[("channel_id", "1")]).unwrap();
        let t = buckets.acquire(&route).await;
        buckets.update(&route, t, &headers(5, 4, "1", "h")).await;
        assert_eq!(buckets.sweep(), 0);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(buckets.sweep() >= 1);
    }
}
