//! Sliding-window counter for the invalid request limit.
//!
//! Discord bans an IP after 10,000 responses with status 401, 403 or 429 inside any
//! 10 minute window. A 429 carrying `X-RateLimit-Scope: shared` is exempt. The guard
//! keeps one counter per second of the window so the total is exact to one second,
//! and it halts outgoing traffic before the ban threshold instead of after it.

use std::time::{Duration, Instant};

use parking_lot::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidKind {
    Unauthorized,
    Forbidden,
    TooManyRequests,
}

impl InvalidKind {
    /// Classifies a response. `scope` is the value of `X-RateLimit-Scope`, if present.
    #[must_use]
    pub fn classify(status: u16, scope: Option<&str>) -> Option<Self> {
        match status {
            401 => Some(Self::Unauthorized),
            403 => Some(Self::Forbidden),
            429 if scope == Some("shared") => None,
            429 => Some(Self::TooManyRequests),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct InvalidRequestConfig {
    pub window: Duration,
    pub limit: u32,
    /// Fraction of `limit` at which [`GuardState::Warn`] is reported.
    pub warn_ratio: f32,
    /// Fraction of `limit` at which requests stop until the window drains below it.
    pub halt_ratio: f32,
}

impl Default for InvalidRequestConfig {
    fn default() -> Self {
        Self { window: Duration::from_secs(600), limit: 10_000, warn_ratio: 0.5, halt_ratio: 0.9 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardState {
    Ok,
    Warn,
    /// Requests must not be sent for at least this long.
    Halt(Duration),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InvalidSnapshot {
    pub unauthorized: u32,
    pub forbidden: u32,
    pub too_many_requests: u32,
}

impl InvalidSnapshot {
    #[must_use]
    pub fn total(&self) -> u32 {
        self.unauthorized + self.forbidden + self.too_many_requests
    }

    fn add(&mut self, other: InvalidSnapshot) {
        self.unauthorized += other.unauthorized;
        self.forbidden += other.forbidden;
        self.too_many_requests += other.too_many_requests;
    }
}

#[derive(Debug)]
struct Window {
    /// `slots[i]` holds counts for the second `seconds[i]`; stale slots are reset lazily.
    slots: Box<[InvalidSnapshot]>,
    seconds: Box<[u64]>,
}

impl Window {
    fn live(&self, second: u64) -> impl Iterator<Item = (u64, InvalidSnapshot)> + '_ {
        let span = self.slots.len() as u64;
        self.slots
            .iter()
            .zip(self.seconds.iter())
            .filter(move |(_, sec)| **sec != u64::MAX && **sec <= second && second - **sec < span)
            .map(|(slot, sec)| (*sec, *slot))
    }
}

#[derive(Debug)]
pub struct InvalidRequestGuard {
    config: InvalidRequestConfig,
    origin: Instant,
    window: Mutex<Window>,
}

impl InvalidRequestGuard {
    #[must_use]
    pub fn new(config: InvalidRequestConfig) -> Self {
        let len = usize::try_from(config.window.as_secs().max(1)).unwrap_or(usize::MAX);
        Self {
            config,
            origin: Instant::now(),
            window: Mutex::new(Window {
                slots: vec![InvalidSnapshot::default(); len].into_boxed_slice(),
                seconds: vec![u64::MAX; len].into_boxed_slice(),
            }),
        }
    }

    #[must_use]
    pub fn config(&self) -> InvalidRequestConfig {
        self.config
    }

    fn second(&self) -> u64 {
        self.origin.elapsed().as_secs()
    }

    pub fn record(&self, kind: InvalidKind) {
        self.record_at(kind, self.second());
    }

    #[must_use]
    pub fn counts(&self) -> InvalidSnapshot {
        self.counts_at(self.second())
    }

    #[must_use]
    pub fn state(&self) -> GuardState {
        self.state_at(self.second())
    }

    fn record_at(&self, kind: InvalidKind, second: u64) {
        let mut w = self.window.lock();
        let idx = slot_index(second, w.slots.len());
        if w.seconds[idx] != second {
            w.seconds[idx] = second;
            w.slots[idx] = InvalidSnapshot::default();
        }
        let slot = &mut w.slots[idx];
        match kind {
            InvalidKind::Unauthorized => slot.unauthorized += 1,
            InvalidKind::Forbidden => slot.forbidden += 1,
            InvalidKind::TooManyRequests => slot.too_many_requests += 1,
        }
    }

    fn counts_at(&self, second: u64) -> InvalidSnapshot {
        let w = self.window.lock();
        let mut total = InvalidSnapshot::default();
        for (_, slot) in w.live(second) {
            total.add(slot);
        }
        total
    }

    fn threshold(&self, ratio: f32) -> u32 {
        #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
        let t = (self.config.limit as f32 * ratio) as u32;
        t.max(1)
    }

    fn state_at(&self, second: u64) -> GuardState {
        let halt = self.threshold(self.config.halt_ratio);
        let warn = self.threshold(self.config.warn_ratio);
        let w = self.window.lock();
        let span = w.slots.len() as u64;
        let mut live: Vec<(u64, u32)> = w.live(second).map(|(sec, slot)| (sec, slot.total())).collect();
        drop(w);
        let total: u32 = live.iter().map(|(_, n)| n).sum();
        if total < halt {
            return if total >= warn { GuardState::Warn } else { GuardState::Ok };
        }
        // Walk from the oldest second until enough counts expire to fall below the threshold.
        live.sort_unstable_by_key(|(sec, _)| *sec);
        let mut remaining = total;
        for (sec, n) in live {
            remaining -= n;
            if remaining < halt {
                return GuardState::Halt(Duration::from_secs(sec + span - second));
            }
        }
        GuardState::Halt(self.config.window)
    }
}

#[expect(clippy::cast_possible_truncation)]
fn slot_index(second: u64, len: usize) -> usize {
    (second % len as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guard(limit: u32) -> InvalidRequestGuard {
        InvalidRequestGuard::new(InvalidRequestConfig { limit, ..InvalidRequestConfig::default() })
    }

    #[test]
    fn shared_scope_429_is_not_counted() {
        assert_eq!(InvalidKind::classify(429, Some("shared")), None);
        assert_eq!(InvalidKind::classify(429, Some("user")), Some(InvalidKind::TooManyRequests));
        assert_eq!(InvalidKind::classify(429, None), Some(InvalidKind::TooManyRequests));
        assert_eq!(InvalidKind::classify(401, None), Some(InvalidKind::Unauthorized));
        assert_eq!(InvalidKind::classify(403, None), Some(InvalidKind::Forbidden));
        assert_eq!(InvalidKind::classify(404, None), None);
    }

    #[test]
    fn counts_expire_after_window() {
        let g = guard(10_000);
        g.record_at(InvalidKind::Forbidden, 0);
        g.record_at(InvalidKind::Unauthorized, 300);
        assert_eq!(g.counts_at(599).total(), 2);
        assert_eq!(g.counts_at(600).total(), 1);
        assert_eq!(g.counts_at(900).total(), 0);
    }

    #[test]
    fn halts_before_limit_and_reports_drain_time() {
        let g = guard(100);
        for _ in 0..50 {
            g.record_at(InvalidKind::Forbidden, 10);
        }
        assert_eq!(g.state_at(10), GuardState::Warn);
        for _ in 0..40 {
            g.record_at(InvalidKind::TooManyRequests, 20);
        }
        // 90 is 90% of 100. Once the 50 from second 10 expire at 610 the total is 40.
        assert_eq!(g.state_at(30), GuardState::Halt(Duration::from_secs(580)));
        assert_eq!(g.state_at(610), GuardState::Ok);
    }

    #[test]
    fn slot_reuse_resets_stale_counts() {
        let g = guard(10_000);
        g.record_at(InvalidKind::Forbidden, 5);
        g.record_at(InvalidKind::Forbidden, 605);
        assert_eq!(g.counts_at(605).forbidden, 1);
    }
}
