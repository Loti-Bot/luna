//! A map with per-entry access times, TTL and batched approximate-LRU eviction.
//!
//! Each entry carries two `u32` second counters instead of a linked list, so recency costs
//! 8 bytes per entry and reads only need a shared lock. When the store overflows, the oldest
//! sixteenth is found with a selection pass and removed in one batch.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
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
        let now = now.min(PINNED - 1);
        // Reads of a hot entry would otherwise all write the same cache line; the clock only
        // ticks once a second, so most reads find the value already current and skip the store.
        let touched = self.touched.load(Ordering::Relaxed);
        if touched != PINNED && touched != now {
            self.touched.store(now, Ordering::Relaxed);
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

/// Groups entries (members by guild, emojis by guild) so a group can be listed without a scan.
pub type GroupOf<K, V> = fn(&K, &V) -> u64;

#[derive(Debug)]
struct Inner<K, V> {
    slots: FastMap<K, Slot<V>>,
    /// Only filled when the store has a `GroupOf`; changes with every change to `slots`.
    groups: FastMap<u64, FastSet<K>>,
    /// Kept under the map's lock so a read or write takes one lock, not two.
    policy: ResourcePolicy,
}

#[derive(Debug)]
pub struct Store<K, V> {
    map: RwLock<Inner<K, V>>,
    group: Option<GroupOf<K, V>>,
    /// Mirrors `policy.enabled` for the checks the cache makes before decoding anything.
    enabled: AtomicBool,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl<K: Eq + Hash + Copy, V> Inner<K, V> {
    fn insert(&mut self, group: Option<GroupOf<K, V>>, key: K, slot: Slot<V>) {
        if let Some(group) = group {
            if let Some(old) = self.slots.get(&key) {
                let g = group(&key, &old.value);
                self.ungroup(g, &key);
            }
            self.groups.entry(group(&key, &slot.value)).or_default().insert(key);
        }
        self.slots.insert(key, slot);
    }

    fn remove(&mut self, group: Option<GroupOf<K, V>>, key: &K) -> Option<Slot<V>> {
        let slot = self.slots.remove(key)?;
        if let Some(group) = group {
            self.ungroup(group(key, &slot.value), key);
        }
        Some(slot)
    }

    fn ungroup(&mut self, g: u64, key: &K) {
        ungroup(&mut self.groups, g, key);
    }

    fn retain(&mut self, group: Option<GroupOf<K, V>>, mut keep: impl FnMut(&K, &Slot<V>) -> bool) -> usize {
        let before = self.slots.len();
        match group {
            None => self.slots.retain(|k, s| keep(k, s)),
            Some(group) => {
                let groups = &mut self.groups;
                self.slots.retain(|k, s| {
                    let kept = keep(k, s);
                    if !kept {
                        ungroup(groups, group(k, &s.value), k);
                    }
                    kept
                });
            }
        }
        before - self.slots.len()
    }

    fn shrink(&mut self) {
        self.slots.shrink_to_fit();
        self.groups.shrink_to_fit();
    }
}

fn ungroup<K: Eq + Hash>(groups: &mut FastMap<u64, FastSet<K>>, g: u64, key: &K) {
    if let Some(set) = groups.get_mut(&g) {
        set.remove(key);
        if set.is_empty() {
            groups.remove(&g);
        }
    }
}

impl<K: Eq + Hash + Copy, V> Store<K, V> {
    #[must_use]
    pub fn new(policy: ResourcePolicy) -> Self {
        Self::build(policy, None)
    }

    /// A store that can also list one group's entries, such as one guild's members, without a scan.
    #[must_use]
    pub fn grouped(policy: ResourcePolicy, group: GroupOf<K, V>) -> Self {
        Self::build(policy, Some(group))
    }

    fn build(policy: ResourcePolicy, group: Option<GroupOf<K, V>>) -> Self {
        Self {
            map: RwLock::new(Inner { slots: FastMap::default(), groups: FastMap::default(), policy }),
            group,
            enabled: AtomicBool::new(policy.enabled),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    pub fn set_policy(&self, policy: ResourcePolicy, now: u32) {
        let mut map = self.map.write();
        map.policy = policy;
        self.enabled.store(policy.enabled, Ordering::Relaxed);
        if policy.enabled {
            Self::sweep_locked(&mut map, self.group, now);
            self.enforce_capacity(&mut map);
        } else {
            map.slots.clear();
            map.groups.clear();
            map.shrink();
        }
    }

    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    fn expired(policy: &ResourcePolicy, written: u32, now: u32) -> bool {
        policy.ttl.is_some_and(|ttl| u64::from(now.saturating_sub(written)) >= ttl.as_secs())
    }

    #[must_use]
    pub fn get(&self, key: &K, now: u32) -> Option<Arc<V>> {
        let map = self.map.read();
        match map.slots.get(key) {
            Some(slot) if !slot.expired(&map.policy, now) => {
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
        self.map.read().slots.get(key).map(|s| Arc::clone(&s.value))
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
        let mut map = self.map.write();
        if !map.policy.enabled {
            return;
        }
        map.insert(self.group, key, Slot { value, touched: AtomicU32::new(touched), written: now });
        self.enforce_capacity(&mut map);
    }

    /// Inserts many entries with the same result as calling [`Store::insert`] for each, but
    /// takes the lock once per chunk. Entries for which `unchanged(old, new)` holds are left
    /// as they are, like a caller that peeks before inserting.
    pub fn insert_many(&self, entries: impl IntoIterator<Item = (K, V)>, now: u32, unchanged: impl Fn(&V, &V) -> bool) {
        // Bounded so a 100k-member guild does not block readers for the whole batch.
        const CHUNK: usize = 1024;
        let mut entries = entries.into_iter().peekable();
        while entries.peek().is_some() {
            let mut map = self.map.write();
            if !map.policy.enabled {
                return;
            }
            for (key, value) in entries.by_ref().take(CHUNK) {
                if map.slots.get(&key).is_some_and(|s| unchanged(&s.value, &value)) {
                    continue;
                }
                let slot = Slot { value: Arc::new(value), touched: AtomicU32::new(now.min(PINNED - 1)), written: now };
                map.insert(self.group, key, slot);
                self.enforce_capacity(&mut map);
            }
        }
    }

    /// Replaces an existing entry with `f(old)`. Missing entries are left missing.
    pub fn update(&self, key: &K, now: u32, f: impl FnOnce(&V) -> V) -> bool {
        let mut map = self.map.write();
        let Some(slot) = map.slots.get_mut(key) else { return false };
        let value = Arc::new(f(&slot.value));
        let moved = self.group.map(|group| (group(key, &slot.value), group(key, &value)));
        slot.value = value;
        slot.written = now;
        slot.touch(now);
        if let Some((old, new)) = moved
            && old != new
        {
            map.ungroup(old, key);
            map.groups.entry(new).or_default().insert(*key);
        }
        true
    }

    pub fn remove(&self, key: &K) -> Option<Arc<V>> {
        self.map.write().remove(self.group, key).map(|s| s.value)
    }

    pub fn retain(&self, mut keep: impl FnMut(&K, &V) -> bool) -> usize {
        self.map.write().retain(self.group, |k, s| keep(k, &s.value))
    }

    /// Removes one group's entries through the index; a store without one scans instead.
    pub fn remove_group(&self, group: u64) -> usize {
        let Some(group_of) = self.group else { return 0 };
        let mut map = self.map.write();
        let Some(keys) = map.groups.remove(&group) else { return 0 };
        let mut removed = 0;
        for k in &keys {
            // A key is only in the index of the group its value belongs to, so no other set holds it.
            if map.slots.get(k).is_some_and(|s| group_of(k, &s.value) == group) {
                let _ = map.slots.remove(k);
                removed += 1;
            }
        }
        removed
    }

    pub fn clear(&self) {
        let mut map = self.map.write();
        map.slots.clear();
        map.groups.clear();
        map.shrink();
    }

    /// Removes expired entries and gives unused capacity back to the allocator.
    pub fn sweep(&self, now: u32) -> usize {
        Self::sweep_locked(&mut self.map.write(), self.group, now)
    }

    fn sweep_locked(map: &mut Inner<K, V>, group: Option<GroupOf<K, V>>, now: u32) -> usize {
        let policy = map.policy;
        let removed = if policy.ttl.is_some() { map.retain(group, |_, s| !s.expired(&policy, now)) } else { 0 };
        if map.slots.capacity() > map.slots.len().saturating_mul(2).max(64) {
            map.shrink();
        }
        removed
    }

    fn enforce_capacity(&self, map: &mut Inner<K, V>) {
        let Some(max) = map.policy.max_entries else { return };
        if map.slots.len() <= max {
            return;
        }
        let target = max.saturating_sub(max / 16);
        let mut times: Vec<u32> =
            map.slots.values().filter(|s| !s.pinned()).map(|s| s.touched.load(Ordering::Relaxed)).collect();
        let excess = (map.slots.len() - target).min(times.len());
        if excess == 0 {
            return;
        }
        let (_, cutoff, _) = times.select_nth_unstable(excess - 1);
        let cutoff = *cutoff;
        let mut removed = 0;
        let _ = map.retain(self.group, |_, s| {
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
        self.map.read().slots.len()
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
        self.map.read().slots.values().map(|s| (Arc::clone(&s.value), now.saturating_sub(s.written))).collect()
    }

    pub fn filter_values(&self, mut f: impl FnMut(&V) -> bool) -> Vec<Arc<V>> {
        self.map.read().slots.values().filter(|s| f(&s.value)).map(|s| Arc::clone(&s.value)).collect()
    }

    /// One group's entries, from the index of a [`Store::grouped`] store; empty for any other store.
    #[must_use]
    pub fn group_values(&self, group: u64) -> Vec<Arc<V>> {
        let map = self.map.read();
        map.groups
            .get(&group)
            .map(|keys| keys.iter().filter_map(|k| map.slots.get(k)).map(|s| Arc::clone(&s.value)).collect())
            .unwrap_or_default()
    }

    pub(crate) fn insert_aged(&self, key: K, value: V, now: u32, age: u32) {
        let mut map = self.map.write();
        let written = now.saturating_sub(age);
        if !map.policy.enabled || Self::expired(&map.policy, written, now) {
            return;
        }
        map.insert(self.group, key, Slot { value: Arc::new(value), touched: AtomicU32::new(now), written });
    }

    pub(crate) fn finish_import(&self) {
        self.enforce_capacity(&mut self.map.write());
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

    fn grouped(policy: ResourcePolicy) -> Store<(u64, u64), u64> {
        Store::grouped(policy, |&(g, _), _| g)
    }

    fn sorted(store: &Store<(u64, u64), u64>, g: u64) -> Vec<u64> {
        let mut v: Vec<u64> = store.group_values(g).iter().map(|v| **v).collect();
        v.sort_unstable();
        v
    }

    #[test]
    fn groups_follow_inserts_removals_and_eviction() {
        let store = grouped(ResourcePolicy::bounded(64));
        for g in 0..4 {
            for u in 0..10 {
                store.insert((g, u), g * 100 + u, 0);
            }
        }
        assert_eq!(sorted(&store, 2), (200..210).collect::<Vec<_>>());
        store.insert((2, 3), 999, 0);
        assert_eq!(store.group_values(2).len(), 10, "a replaced entry is not listed twice");
        assert!(store.remove(&(2, 0)).is_some());
        assert_eq!(store.group_values(2).len(), 9);
        assert_eq!(store.remove_group(1), 10);
        assert!(store.group_values(1).is_empty());
        assert_eq!(store.len(), 29);
        for u in 0..100 {
            store.insert((9, u), u, 1);
        }
        let listed: usize = (0..10).map(|g| store.group_values(g).len()).sum();
        assert_eq!(listed, store.len(), "eviction keeps the index in step with the map");
    }

    #[test]
    fn groups_drop_expired_entries_on_sweep() {
        let policy = ResourcePolicy { enabled: true, max_entries: None, ttl: Some(Duration::from_secs(10)) };
        let store = grouped(policy);
        store.insert((1, 1), 1, 0);
        store.insert((1, 2), 2, 5);
        assert_eq!(store.sweep(12), 1);
        assert_eq!(sorted(&store, 1), vec![2]);
        assert_eq!(store.sweep(20), 1);
        assert!(store.group_values(1).is_empty());
    }

    #[test]
    fn ungrouped_store_lists_no_groups() {
        let store: Store<(u64, u64), u64> = Store::new(ResourcePolicy::UNBOUNDED);
        store.insert((1, 1), 1, 0);
        assert!(store.group_values(1).is_empty());
        assert_eq!(store.remove_group(1), 0);
    }

    #[test]
    fn disabled_store_ignores_writes() {
        let store: Store<u64, u64> = Store::new(ResourcePolicy::DISABLED);
        store.insert(1, 1, 0);
        assert!(store.is_empty());
    }

    #[test]
    fn policy_changes_reach_reads_and_writes() {
        let store: Store<u64, u64> = Store::new(ResourcePolicy::UNBOUNDED);
        store.insert(1, 1, 0);
        store.set_policy(ResourcePolicy::DISABLED, 0);
        assert!(!store.enabled());
        assert!(store.is_empty(), "disabling clears");
        store.insert(2, 2, 0);
        assert!(store.is_empty(), "disabled store ignores writes");
        let ttl = ResourcePolicy { enabled: true, max_entries: None, ttl: Some(Duration::from_secs(5)) };
        store.set_policy(ttl, 0);
        assert!(store.enabled());
        store.insert(3, 3, 0);
        assert!(store.get(&3, 4).is_some());
        assert!(store.get(&3, 5).is_none(), "the new TTL applies to reads");
    }

    #[test]
    fn repeated_reads_keep_recency_without_unpinning() {
        let store: Store<u64, u64> = Store::new(ResourcePolicy::bounded(16));
        store.insert_pinned(0, 0, 0);
        for _ in 0..3 {
            assert!(store.get(&0, 7).is_some());
        }
        for i in 1..100 {
            store.insert(i, i, 10);
        }
        assert!(store.peek(&0).is_some(), "a read never turns a pin into a timestamp");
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
