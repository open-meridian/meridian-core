//! What each layer of the hot store holds its keys in: values by key, within
//! a bound of bytes ([`Lru`]).

use std::collections::BTreeMap;

/// A key's rows held, least recently read evicted first past a bound.
pub(super) struct Lru<K: Ord + Clone, V> {
    held: BTreeMap<K, (V, usize, u64)>,
    by_use: BTreeMap<u64, K>,
    pub(super) bytes: usize,
    bound: usize,
    tick: u64,
}

impl<K: Ord + Clone, V> Lru<K, V> {
    pub(super) fn new(bound: usize) -> Self {
        Self {
            held: BTreeMap::new(),
            by_use: BTreeMap::new(),
            bytes: 0,
            bound,
            tick: 0,
        }
    }

    pub(super) fn get(&mut self, key: &K) -> Option<&V> {
        self.tick += 1;
        let tick = self.tick;
        let (_, _, used) = self.held.get_mut(key)?;
        self.by_use.remove(used);
        *used = tick;
        self.by_use.insert(tick, key.clone());
        self.held.get(key).map(|(value, _, _)| value)
    }

    pub(super) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.held.get_mut(key).map(|(value, _, _)| value)
    }

    pub(super) fn contains(&self, key: &K) -> bool {
        self.held.contains_key(key)
    }

    pub(super) fn put(&mut self, key: K, value: V, size: usize) {
        self.remove(&key);
        self.tick += 1;
        self.bytes += size;
        self.by_use.insert(self.tick, key.clone());
        self.held.insert(key, (value, size, self.tick));
        self.trim();
    }

    /// A held value's size changed.
    pub(super) fn resize(&mut self, key: &K, size: usize) {
        if let Some((_, held, _)) = self.held.get_mut(key) {
            self.bytes = self.bytes - *held + size;
            *held = size;
        }
        self.trim();
    }

    pub(super) fn remove(&mut self, key: &K) {
        if let Some((_, size, used)) = self.held.remove(key) {
            self.bytes -= size;
            self.by_use.remove(&used);
        }
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&K) -> bool) {
        let gone: Vec<K> = self.held.keys().filter(|k| !keep(k)).cloned().collect();
        for key in gone {
            self.remove(&key);
        }
    }

    fn trim(&mut self) {
        while self.bytes > self.bound {
            let Some((_, key)) = self.by_use.pop_first() else {
                break;
            };
            if let Some((_, size, _)) = self.held.remove(&key) {
                self.bytes -= size;
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        self.held.len()
    }
}
