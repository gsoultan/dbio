//! Statements and the cache of them.

use crate::row::Column;
use crate::types::{Oid, binary_result};
use dbio_core::hash::FxHashMap;

/// What the server said a statement takes and returns.
pub(crate) struct StmtInfo {
    /// The server-side name, empty for an unnamed statement that is parsed
    /// again each time it runs.
    pub(crate) name: Box<str>,
    /// The SQL, kept for an unnamed statement.
    pub(crate) sql: Box<str>,
    pub(crate) params: Box<[Oid]>,
    pub(crate) columns: Box<[Column]>,
    /// The result format codes for Bind, compacted: none when every column is
    /// text, one when every column is binary.
    pub(crate) result_formats: Box<[i16]>,
}

impl StmtInfo {
    pub(crate) fn named(&self) -> bool {
        !self.name.is_empty()
    }

    /// The formats to ask for `columns` in: binary where it is read best.
    pub(crate) fn compact_formats(columns: &[Column]) -> Box<[i16]> {
        if !columns.iter().any(|c| binary_result(c.type_oid)) {
            Box::new([])
        } else if columns.iter().all(|c| binary_result(c.type_oid)) {
            Box::new([1])
        } else {
            columns.iter().map(|c| i16::from(binary_result(c.type_oid))).collect()
        }
    }
}

struct Slot {
    info: Option<StmtInfo>,
    last_used: u64,
    pinned: bool,
    /// The server refused it since: see [`Cache::mark_stale`].
    stale: bool,
    /// Distinguishes the statements a slot has held, so a [`Statement`]
    /// handle to a deallocated one is refused rather than running another.
    generation: u64,
}

/// A statement prepared with `Conn::prepare`. It stays on the server until
/// `Conn::deallocate`, whatever the cache evicts, and runs with no Parse.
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
    next_name: u64,
    /// While a batch is built, the statements it refers to must not be
    /// evicted: none used at or after this clock value is.
    pub(crate) guard: u64,
    /// The server-side names of statements that went stale, each to be
    /// closed along with a statement described later.
    pub(crate) replaced: Vec<Box<str>>,
}

impl Cache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            map: FxHashMap::default(),
            slots: Vec::new(),
            free: Vec::new(),
            capacity,
            clock: 0,
            next_name: 0,
            guard: u64::MAX,
            replaced: Vec::new(),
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
        let s = self.slots.get_mut(slot as usize)?;
        if s.stale {
            let name = self.remove(slot);
            self.replaced.extend(name);
            return None;
        }
        s.last_used = self.clock;
        Some(slot)
    }

    #[inline]
    pub(crate) fn info(&self, slot: u32) -> crate::Result<&StmtInfo> {
        self.slots
            .get(slot as usize)
            .and_then(|s| s.info.as_ref())
            .ok_or(crate::Error::Protocol("statement missing from the cache"))
    }

    pub(crate) fn resolve(&self, s: Statement) -> Option<u32> {
        let slot = self.slots.get(s.slot as usize)?;
        (slot.generation == s.generation && slot.info.is_some()).then_some(s.slot)
    }

    pub(crate) fn handle(&self, slot: u32) -> Statement {
        Statement { slot, generation: self.slots.get(slot as usize).map_or(0, |s| s.generation) }
    }

    /// A fresh server-side name, or an empty one when statements are not kept
    /// on the server.
    pub(crate) fn new_name(&mut self, named: bool) -> Box<str> {
        if !named {
            return "".into();
        }
        self.next_name += 1;
        format!("dbio_{}", self.next_name).into()
    }

    pub(crate) fn keeps_named(&self) -> bool {
        self.capacity > 0
    }

    fn limit(&self) -> usize {
        // With no server-side statements the cache still keeps descriptions.
        if self.capacity == 0 { super::config::DEFAULT_STATEMENT_CACHE } else { self.capacity }
    }

    /// Takes out the least recently used statement that may go, returning
    /// its server-side name if it has one to close there.
    pub(crate) fn evict(&mut self) -> Option<Option<Box<str>>> {
        if self.map.len() < self.limit() {
            return None;
        }
        let guard = self.guard;
        let (victim, _) = self
            .slots
            .iter()
            .enumerate()
            .filter(|(_, s)| s.info.is_some() && !s.pinned && s.last_used < guard)
            .min_by_key(|(_, s)| s.last_used)?;
        Some(self.remove(victim as u32))
    }

    /// Removes a statement, returning its server-side name.
    pub(crate) fn remove(&mut self, slot: u32) -> Option<Box<str>> {
        let s = self.slots.get_mut(slot as usize)?;
        let info = s.info.take()?;
        s.generation += 1;
        if !s.pinned {
            self.map.remove(&*info.sql);
        }
        s.pinned = false;
        s.stale = false;
        self.free.push(slot);
        info.named().then_some(info.name)
    }

    /// Notes that the server refused a statement as gone stale: the next
    /// [`lookup`](Self::lookup) does not find it. It stays until then, for
    /// a batch that runs it more than once.
    pub(crate) fn mark_stale(&mut self, slot: u32) {
        if let Some(s) = self.slots.get_mut(slot as usize) {
            // One from `prepare` is the caller's to let go of.
            s.stale = !s.pinned;
        }
    }

    /// Takes over the columns the server describes in place of those cached.
    #[cold]
    pub(crate) fn set_columns(&mut self, slot: u32, columns: Box<[Column]>) {
        if let Some(info) = self.slots.get_mut(slot as usize).and_then(|s| s.info.as_mut()) {
            // Asked for next time in the formats read best.
            info.result_formats = StmtInfo::compact_formats(&columns);
            info.columns = columns;
        }
    }

    pub(crate) fn insert(&mut self, info: StmtInfo, pinned: bool) -> u32 {
        self.clock += 1;
        let sql = info.sql.clone();
        let slot = match self.free.pop().and_then(|i| Some((i, self.slots.get_mut(i as usize)?))) {
            Some((i, s)) => {
                s.info = Some(info);
                s.last_used = self.clock;
                s.pinned = pinned;
                i
            }
            None => {
                self.slots.push(Slot { info: Some(info), last_used: self.clock, pinned, stale: false, generation: 0 });
                (self.slots.len() - 1) as u32
            }
        };
        if !pinned {
            self.map.insert(sql, slot);
        }
        slot
    }

    /// Forgets everything, as after `DISCARD ALL` or a reconnect.
    pub(crate) fn clear(&mut self) -> Vec<Box<str>> {
        let mut names = std::mem::take(&mut self.replaced);
        for i in 0..self.slots.len() {
            if self.slots.get(i).is_some_and(|s| s.info.is_some()) {
                if let Some(n) = self.remove(i as u32) {
                    names.push(n);
                }
            }
        }
        names
    }
}
