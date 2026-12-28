//! Per-event dispatch counters, read periodically for metrics.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;

#[derive(Debug, Default)]
struct Counter {
    received: AtomicU64,
    forwarded: AtomicU64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventCount {
    pub name: String,
    /// Dispatches received from Discord, filtered or not.
    pub received: u64,
    /// Dispatches handed to the consumer.
    pub forwarded: u64,
}

/// Totals since the manager was created. Event names come from Discord's fixed set, so the map
/// stays small.
#[derive(Debug, Default)]
pub struct EventCounts {
    by_name: RwLock<HashMap<Box<str>, Counter>>,
}

impl EventCounts {
    pub fn record(&self, name: &str, forwarded: bool) {
        let bump = |counter: &Counter| {
            counter.received.fetch_add(1, Ordering::Relaxed);
            if forwarded {
                counter.forwarded.fetch_add(1, Ordering::Relaxed);
            }
        };

        if let Some(counter) = self.by_name.read().get(name) {
            bump(counter);
            return;
        }

        bump(self.by_name.write().entry(name.into()).or_default());
    }

    #[must_use]
    pub fn snapshot(&self) -> Vec<EventCount> {
        let mut counts: Vec<EventCount> = self
            .by_name
            .read()
            .iter()
            .map(|(name, counter)| EventCount {
                name: name.to_string(),
                received: counter.received.load(Ordering::Relaxed),
                forwarded: counter.forwarded.load(Ordering::Relaxed),
            })
            .collect();
        counts.sort_unstable_by(|left, right| left.name.cmp(&right.name));

        counts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_received_and_forwarded() {
        let counts = EventCounts::default();
        counts.record("MESSAGE_CREATE", true);
        counts.record("MESSAGE_CREATE", false);
        counts.record("GUILD_CREATE", false);
        assert_eq!(
            counts.snapshot(),
            vec![
                EventCount { name: "GUILD_CREATE".into(), received: 1, forwarded: 0 },
                EventCount { name: "MESSAGE_CREATE".into(), received: 2, forwarded: 1 },
            ]
        );
    }
}
