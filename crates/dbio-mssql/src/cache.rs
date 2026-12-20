//! The cache of prepared statements, by SQL text.

use crate::row::Column;
use dbio_core::hash::FxHashMap;

/// A handle the server has not given yet: the statement's first run, with
/// `sp_prepexec`, is under way.
pub(crate) const NO_HANDLE: i32 = -1;

/// A statement prepared on the server.
pub(crate) struct StmtInfo {
    pub(crate) handle: i32,
    pub(crate) sql: Box<str>,
    /// The parameter declaration it was prepared with: a statement run with
    /// parameters of other types is prepared again.
    pub(crate) decl: Box<[u8]>,
    /// The first result's COLMETADATA as it came, and what was read from
    /// it: a later run whose metadata is the same byte for byte reuses the
    /// columns, allocating nothing.
    pub(crate) meta: Vec<u8>,
    pub(crate) columns: Vec<Column>,
}

struct Slot {
    info: Option<StmtInfo>,
    last_used: u64,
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

/// A slot the code refers to always holds a statement; this is the error
/// should it not, rather than a panic.
const MISSING: crate::Error = crate::Error::Protocol("statement missing from the cache");

impl Cache {
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn new(capacity: usize) -> Self {
        Self { map: FxHashMap::default(), slots: Vec::new(), free: Vec::new(), capacity, clock: 0, guard: u64::MAX }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.capacity > 0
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

    /// Takes out the least recently used statement that may go, returning
    /// its handle to release on the server.
    pub(crate) fn evict(&mut self) -> Option<i32> {
        if self.map.len() < self.capacity {
            return None;
        }
        let guard = self.guard;
        let (victim, _) = self
            .slots
            .iter()
            .enumerate()
            .filter(|(_, s)| s.info.is_some() && s.last_used < guard)
            .min_by_key(|(_, s)| s.last_used)?;
        self.remove(victim as u32)
    }

    /// Removes a statement, returning its handle if the server gave one.
    pub(crate) fn remove(&mut self, slot: u32) -> Option<i32> {
        let s = self.slots.get_mut(slot as usize)?;
        let info = s.info.take()?;
        self.map.remove(&*info.sql);
        self.free.push(slot);
        (info.handle != NO_HANDLE).then_some(info.handle)
    }

    pub(crate) fn insert(&mut self, info: StmtInfo) -> u32 {
        self.clock += 1;
        let sql = info.sql.clone();
        let slot = match self.free.pop().and_then(|i| Some((i, self.slots.get_mut(i as usize)?))) {
            Some((i, s)) => {
                s.info = Some(info);
                s.last_used = self.clock;
                i
            }
            None => {
                self.slots.push(Slot { info: Some(info), last_used: self.clock });
                (self.slots.len() - 1) as u32
            }
        };
        self.map.insert(sql, slot);
        slot
    }

    /// Removes every statement, putting the handles to release in `out`.
    pub(crate) fn drain_handles(&mut self, out: &mut Vec<i32>) {
        for s in &mut self.slots {
            if let Some(info) = s.info.take() {
                if info.handle != NO_HANDLE {
                    out.push(info.handle);
                }
            }
        }
        self.clear();
    }

    /// Forgets everything, as after a session reset, which released every
    /// handle on the server.
    pub(crate) fn clear(&mut self) {
        for s in &mut self.slots {
            s.info = None;
        }
        self.map.clear();
        self.free.clear();
        self.free.extend((0..self.slots.len() as u32).rev());
    }
}
