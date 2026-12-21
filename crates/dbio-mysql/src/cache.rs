//! Prepared statements and the cache of them.

use crate::row::Column;
use dbio_core::hash::FxHashMap;

/// What the server said a prepared statement takes and returns.
pub(crate) struct StmtInfo {
    pub(crate) id: u32,
    pub(crate) sql: Box<str>,
    pub(crate) params: usize,
    /// The result's columns. Each execution describes them again, and they
    /// are refreshed in place from that, which allocates nothing when they
    /// have not changed.
    pub(crate) columns: Vec<Column>,
    /// A read-only cursor is open on the server, with rows still to fetch.
    pub(crate) cursor: bool,
    /// With MySQL's optional metadata: `columns` came from an execution
    /// with the parameter types in `meta_types`, so another with the same
    /// types may leave them out. A prepare's columns are not enough: the
    /// server types `SELECT ?` by the value an execution binds.
    pub(crate) meta_ok: bool,
    pub(crate) meta_types: Vec<u8>,
}

struct Slot {
    info: Option<StmtInfo>,
    last_used: u64,
    pinned: bool,
    /// Distinguishes the statements a slot has held, so a [`Statement`]
    /// handle to a closed one is refused rather than running another.
    generation: u64,
}

/// A statement prepared with `Conn::prepare`. It stays on the server until
/// `Conn::close_statement`, whatever the cache evicts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Statement {
    pub(crate) slot: u32,
    pub(crate) generation: u64,
}

/// An LRU of statements keyed by SQL. Lookups hash the SQL text and allocate
/// nothing; only a statement seen for the first time allocates its entry.
pub(crate) struct Cache {
    map: FxHashMap<Box<str>, u32>,
    slots: Vec<Slot>,
    free: Vec<u32>,
    capacity: usize,
    clock: u64,
    /// While a batch is built, the statements it refers to must not be
    /// evicted: none used at or after this clock value is.
    pub(crate) guard: u64,
}

impl Cache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            map: FxHashMap::default(),
            slots: Vec::new(),
            free: Vec::new(),
            capacity: capacity.max(1),
            clock: 0,
            guard: u64::MAX,
        }
    }

    pub(crate) fn clock(&self) -> u64 {
        self.clock
    }

    /// The slot of a cached statement, marking it used.
    #[inline]
    pub(crate) fn lookup(&mut self, sql: &str) -> Option<u32> {
        let &slot = self.map.get(sql)?;
        self.clock += 1;
        self.slots.get_mut(slot as usize)?.last_used = self.clock;
        Some(slot)
    }

    #[inline]
    pub(crate) fn info(&self, slot: u32) -> crate::Result<&StmtInfo> {
        self.slots.get(slot as usize).and_then(|s| s.info.as_ref()).ok_or(MISSING)
    }

    #[inline]
    pub(crate) fn info_mut(&mut self, slot: u32) -> crate::Result<&mut StmtInfo> {
        self.slots.get_mut(slot as usize).and_then(|s| s.info.as_mut()).ok_or(MISSING)
    }

    pub(crate) fn resolve(&self, s: Statement) -> Option<u32> {
        let slot = self.slots.get(s.slot as usize)?;
        (slot.generation == s.generation && slot.info.is_some()).then_some(s.slot)
    }

    pub(crate) fn handle(&self, slot: u32) -> Statement {
        Statement { slot, generation: self.slots.get(slot as usize).map_or(0, |s| s.generation) }
    }

    /// Takes out the least recently used statement that may go, returning
    /// its id to close on the server.
    pub(crate) fn evict(&mut self) -> Option<u32> {
        if self.map.len() < self.capacity {
            return None;
        }
        let guard = self.guard;
        let (victim, _) = self
            .slots
            .iter()
            .enumerate()
            .filter(|(_, s)| s.info.is_some() && !s.pinned && s.last_used < guard)
            .min_by_key(|(_, s)| s.last_used)?;
        self.remove(victim as u32)
    }

    /// Removes a statement, returning its id.
    pub(crate) fn remove(&mut self, slot: u32) -> Option<u32> {
        let s = self.slots.get_mut(slot as usize)?;
        let info = s.info.take()?;
        s.generation += 1;
        if !s.pinned {
            self.map.remove(&*info.sql);
        }
        s.pinned = false;
        self.free.push(slot);
        Some(info.id)
    }

    pub(crate) fn insert(&mut self, info: StmtInfo, pinned: bool) -> u32 {
        self.clock += 1;
        let sql = if pinned { None } else { Some(info.sql.clone()) };
        let slot = match self.free.pop().and_then(|i| Some((i, self.slots.get_mut(i as usize)?))) {
            Some((i, s)) => {
                s.info = Some(info);
                s.last_used = self.clock;
                s.pinned = pinned;
                i
            }
            None => {
                self.slots.push(Slot { info: Some(info), last_used: self.clock, pinned, generation: 0 });
                (self.slots.len() - 1) as u32
            }
        };
        if let Some(sql) = sql {
            self.map.insert(sql, slot);
        }
        slot
    }

    /// Forgets everything, as after a reset, returning the ids to close.
    pub(crate) fn clear(&mut self) -> Vec<u32> {
        let mut ids = Vec::new();
        for i in 0..self.slots.len() {
            if let Some(id) = self.remove(i as u32) {
                ids.push(id);
            }
        }
        ids
    }
}

/// A slot the code refers to always holds a statement; this is the error
/// should it not, rather than a panic.
const MISSING: crate::Error = crate::Error::Protocol("statement missing from the cache");
