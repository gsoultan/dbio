//! Prepared statements and the cache of them.

use crate::meta::Meta;
use dbio_core::hash::FxHashMap;

/// A prepared statement: its id and what it takes and returns.
#[derive(Debug)]
pub(crate) struct Prepared {
    pub(crate) id: Vec<u8>,
    /// The id of the result's columns, sent with each execution, on v5 and
    /// where ScyllaDB offers it on v4.
    pub(crate) meta_id: Vec<u8>,
    pub(crate) cql: Box<str>,
    pub(crate) params: Meta,
    /// The result's columns: with `meta_id` rows come without them, until
    /// they change.
    pub(crate) result: Meta,
    last_used: u64,
}

impl Prepared {
    pub(crate) fn new(id: Vec<u8>, cql: Box<str>, params: Meta, result: Meta) -> Self {
        Prepared { id, meta_id: Vec::new(), cql, params, result, last_used: 0 }
    }
}

/// An LRU of prepared statements keyed by their CQL. A lookup hashes the
/// text and allocates nothing; only a statement seen for the first time
/// allocates its entry. Nothing has to be closed on the server: Cassandra
/// keeps its own cache of statements and evicts them itself.
pub(crate) struct Cache {
    map: FxHashMap<Box<str>, u32>,
    slots: Vec<Option<Prepared>>,
    free: Vec<u32>,
    capacity: usize,
    clock: u64,
}

impl Cache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self { map: FxHashMap::default(), slots: Vec::new(), free: Vec::new(), capacity: capacity.max(1), clock: 0 }
    }

    /// The slot of a cached statement, marking it used.
    #[inline]
    pub(crate) fn lookup(&mut self, cql: &str) -> Option<u32> {
        let &slot = self.map.get(cql)?;
        self.clock += 1;
        if let Some(Some(p)) = self.slots.get_mut(slot as usize) {
            p.last_used = self.clock;
        }
        Some(slot)
    }

    /// The slot of a cached statement, leaving its use as it was.
    #[inline]
    pub(crate) fn peek(&self, cql: &str) -> Option<u32> {
        self.map.get(cql).copied()
    }

    #[inline]
    pub(crate) fn get(&self, slot: u32) -> crate::Result<&Prepared> {
        self.slots.get(slot as usize).and_then(Option::as_ref).ok_or(MISSING)
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, slot: u32) -> crate::Result<&mut Prepared> {
        self.slots.get_mut(slot as usize).and_then(Option::as_mut).ok_or(MISSING)
    }

    /// Adds a statement, making room by evicting the least recently used,
    /// unless it is `keep`.
    pub(crate) fn insert(&mut self, mut p: Prepared, keep: Option<u32>) -> u32 {
        if self.map.len() >= self.capacity {
            let victim = self
                .slots
                .iter()
                .enumerate()
                .filter(|(i, s)| s.is_some() && Some(*i as u32) != keep)
                .min_by_key(|(_, s)| s.as_ref().map_or(0, |p| p.last_used))
                .map(|(i, _)| i as u32);
            if let Some(v) = victim {
                self.remove(v);
            }
        }
        self.clock += 1;
        p.last_used = self.clock;
        let key = p.cql.clone();
        let slot = match self.free.pop() {
            Some(i) => {
                if let Some(s) = self.slots.get_mut(i as usize) {
                    *s = Some(p);
                }
                i
            }
            None => {
                self.slots.push(Some(p));
                (self.slots.len() - 1) as u32
            }
        };
        self.map.insert(key, slot);
        slot
    }

    pub(crate) fn remove(&mut self, slot: u32) {
        if let Some(s) = self.slots.get_mut(slot as usize) {
            if let Some(p) = s.take() {
                self.map.remove(&*p.cql);
                self.free.push(slot);
            }
        }
    }

    /// Forgets every statement, as after the keyspace changed, which
    /// changes what their unqualified table names mean.
    pub(crate) fn clear(&mut self) {
        self.map.clear();
        self.slots.clear();
        self.free.clear();
    }
}

/// A slot the code refers to always holds a statement; this is the error
/// should it not, rather than a panic.
const MISSING: crate::Error = crate::Error::Protocol("statement missing from the cache");
