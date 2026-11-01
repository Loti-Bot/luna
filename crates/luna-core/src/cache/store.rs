//! A map with per-entry access times, TTL and batched approximate-LRU eviction.
//!
//! Each entry carries two `u32` second counters instead of a linked list, so recency costs
//! 8 bytes per entry and reads only need a shared lock. When the store overflows, the oldest
//! sixteenth is found with a selection pass and removed in one batch.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use parking_lot::RwLock;

use super::ResourcePolicy;

/// Cache keys are snowflakes, so a fast seeded hash beats the default `SipHash` on every lookup.
pub type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;
pub type FastSet<K> = HashSet<K, foldhash::fast::RandomState>;

#[derive(Debug, Clone, Copy)]
pub struct Clock(Instant);

impl Default for Clock {
    fn default() -> Self {
        Self(Instant::now())
    }
}

impl Clock {
    #[must_use]
    pub fn now(&self) -> u32 {
        u32::try_from(self.0.elapsed().as_secs()).unwrap_or(u32::MAX)
    }
}

/// A `touched` value that marks an entry as pinned: never evicted and never expired.
const PINNED: u32 = u32::MAX;

#[derive(Debug)]
struct Slot<V> {
    value: Arc<V>,
    touched: AtomicU32,
    written: u32,
}

impl<V> Slot<V> {
    fn pinned(&self) -> bool {
        self.touched.load(Ordering::Relaxed) == PINNED
    }

    fn touch(&self, now: u32) {
        if !self.pinned() {
            self.touched.store(now.min(PINNED - 1), Ordering::Relaxed);
        }
    }

    fn expired(&self, policy: &ResourcePolicy, now: u32) -> bool {
        !self.pinned() && policy.ttl.is_some_and(|ttl| u64::from(now.saturating_sub(self.written)) >= ttl.as_secs())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreStats {
    pub len: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Debug)]
pub struct Store<K, V> {
    map: RwLock<FastMap<K, Slot<V>>>,
    policy: RwLock<ResourcePolicy>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl<K: Eq + Hash + Copy, V> Store<K, V> {
    #[must_use]
    pub fn new(policy: ResourcePolicy) -> Self {
        Self {
            map: RwLock::new(FastMap::default()),
            policy: RwLock::new(policy),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    pub fn set_policy(&self, policy: ResourcePolicy, now: u32) {
        *self.policy.write() = policy;
        if policy.enabled {
            self.sweep(now);
            self.enforce_capacity();
        } else {
            self.clear();
        }
    }

    #[must_use]
    pub fn enabled(&self) -> bool {
        self.policy.read().enabled
    }

    fn expired(policy: &ResourcePolicy, written: u32, now: u32) -> bool {
        policy.ttl.is_some_and(|ttl| u64::from(now.saturating_sub(written)) >= ttl.as_secs())
    }

    #[must_use]
    pub fn get(&self, key: &K, now: u32) -> Option<Arc<V>> {
        let policy = *self.policy.read();
        let map = self.map.read();
        match map.get(key) {
            Some(slot) if !slot.expired(&policy, now) => {
                slot.touch(now);
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(Arc::clone(&slot.value))
            }
            _ => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Like [`Store::get`] but without updating recency or hit counters.
    #[must_use]
    pub fn peek(&self, key: &K) -> Option<Arc<V>> {
        self.map.read().get(key).map(|s| Arc::clone(&s.value))
    }

    pub fn insert(&self, key: K, value: V, now: u32) {
        self.insert_arc(key, Arc::new(value), now);
    }

    pub fn insert_arc(&self, key: K, value: Arc<V>, now: u32) {
        self.put(key, value, now, now.min(PINNED - 1));
    }

    /// Inserts an entry that capacity eviction and TTL leave alone until it is removed or
    /// replaced, for the few entries the library itself depends on.
    pub fn insert_pinned(&self, key: K, value: V, now: u32) {
        self.put(key, Arc::new(value), now, PINNED);
    }

    fn put(&self, key: K, value: Arc<V>, now: u32, touched: u32) {
        let policy = *self.policy.read();
        if !policy.enabled {
            return;
        }
        let len = {
            let mut map = self.map.write();
            map.insert(key, Slot { value, touched: AtomicU32::new(touched), written: now });
            map.len()
        };
        if policy.max_entries.is_some_and(|max| len > max) {
            self.enforce_capacity();
        }
    }

    /// Replaces an existing entry with `f(old)`. Missing entries are left missing.
    pub fn update(&self, key: &K, now: u32, f: impl FnOnce(&V) -> V) -> bool {
        let mut map = self.map.write();
        let Some(slot) = map.get_mut(key) else { return false };
        slot.value = Arc::new(f(&slot.value));
        slot.written = now;
        slot.touch(now);
        true
    }

    pub fn remove(&self, key: &K) -> Option<Arc<V>> {
        self.map.write().remove(key).map(|s| s.value)
    }

    pub fn retain(&self, mut keep: impl FnMut(&K, &V) -> bool) -> usize {
        let mut map = self.map.write();
        let before = map.len();
        map.retain(|k, s| keep(k, &s.value));
        before - map.len()
    }

    pub fn clear(&self) {
        let mut map = self.map.write();
        map.clear();
        map.shrink_to_fit();
    }

    /// Removes expired entries and gives unused capacity back to the allocator.
    pub fn sweep(&self, now: u32) -> usize {
        let policy = *self.policy.read();
        let mut map = self.map.write();
        let before = map.len();
        if policy.ttl.is_some() {
            map.retain(|_, s| !s.expired(&policy, now));
        }
        if map.capacity() > map.len().saturating_mul(2).max(64) {
            map.shrink_to_fit();
        }
        before - map.len()
    }

    fn enforce_capacity(&self) {
        let Some(max) = self.policy.read().max_entries else { return };
        let mut map = self.map.write();
        if map.len() <= max {
            return;
        }
        let target = max.saturating_sub(max / 16);
        let mut times: Vec<u32> = map.values().filter(|s| !s.pinned()).map(|s| s.touched.load(Ordering::Relaxed)).collect();
        let excess = (map.len() - target).min(times.len());
        if excess == 0 {
            return;
        }
        let (_, cutoff, _) = times.select_nth_unstable(excess - 1);
        let cutoff = *cutoff;
        let mut removed = 0;
        map.retain(|_, s| {
            if removed < excess && !s.pinned() && s.touched.load(Ordering::Relaxed) <= cutoff {
                removed += 1;
                false
            } else {
                true
            }
        });
        self.evictions.fetch_add(removed as u64, Ordering::Relaxed);
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.map.read().len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn stats(&self) -> StoreStats {
        StoreStats {
            len: self.len(),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    /// Values with their age in seconds, for snapshots.
    #[must_use]
    pub fn export(&self, now: u32) -> Vec<(Arc<V>, u32)> {
        self.map.read().values().map(|s| (Arc::clone(&s.value), now.saturating_sub(s.written))).collect()
    }

    pub fn filter_values(&self, mut f: impl FnMut(&V) -> bool) -> Vec<Arc<V>> {
        self.map.read().values().filter(|s| f(&s.value)).map(|s| Arc::clone(&s.value)).collect()
    }

    pub(crate) fn insert_aged(&self, key: K, value: V, now: u32, age: u32) {
        let policy = *self.policy.read();
        let written = now.saturating_sub(age);
        if !policy.enabled || Self::expired(&policy, written, now) {
            return;
        }
        self.map.write().insert(key, Slot { value: Arc::new(value), touched: AtomicU32::new(now), written });
    }

    pub(crate) fn finish_import(&self) {
        self.enforce_capacity();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn evicts_least_recently_touched() {
        let store: Store<u64, u64> = Store::new(ResourcePolicy::bounded(32));
        for i in 0..32 {
            store.insert(i, i, u32::try_from(i).unwrap());
        }
        assert!(store.get(&0, 100).is_some());
        store.insert(99, 99, 101);
        assert!(store.len() <= 32);
        assert!(store.peek(&0).is_some(), "recently read entry survives");
        assert!(store.peek(&1).is_none(), "oldest untouched entry is evicted");
        assert!(store.stats().evictions > 0);
    }

    #[test]
    fn pinned_entries_survive_eviction_and_ttl() {
        let policy = ResourcePolicy { enabled: true, max_entries: Some(16), ttl: Some(Duration::from_secs(10)) };
        let store: Store<u64, u64> = Store::new(policy);
        store.insert_pinned(0, 0, 0);
        for i in 1..100 {
            store.insert(i, i, u32::try_from(i).unwrap());
        }
        assert!(store.len() <= 16);
        assert!(store.get(&0, 1000).is_some(), "pinned entry is neither evicted nor expired");
        store.sweep(1000);
        assert!(store.peek(&0).is_some());
        store.insert(0, 0, 1000);
        store.sweep(2000);
        assert!(store.is_empty(), "a plain insert replaces the pin");
    }

    #[test]
    fn ttl_hides_and_sweeps() {
        let policy = ResourcePolicy { enabled: true, max_entries: None, ttl: Some(Duration::from_secs(10)) };
        let store: Store<u64, u64> = Store::new(policy);
        store.insert(1, 1, 0);
        assert!(store.get(&1, 9).is_some());
        assert!(store.get(&1, 10).is_none());
        assert_eq!(store.sweep(10), 1);
    }

    #[test]
    fn disabled_store_ignores_writes() {
        let store: Store<u64, u64> = Store::new(ResourcePolicy::DISABLED);
        store.insert(1, 1, 0);
        assert!(store.is_empty());
    }

    #[test]
    fn shrinking_policy_evicts_immediately() {
        let store: Store<u64, u64> = Store::new(ResourcePolicy::UNBOUNDED);
        for i in 0..100 {
            store.insert(i, i, 0);
        }
        store.set_policy(ResourcePolicy::bounded(10), 0);
        assert!(store.len() <= 10);
    }
}
