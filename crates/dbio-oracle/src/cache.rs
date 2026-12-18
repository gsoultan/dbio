//! The cache of statements, by SQL text: each one a cursor parsed on the
//! server, run again with its new values and no parse.

use crate::row::Column;
use dbio_core::hash::FxHashMap;

/// A statement parsed on the server.
pub(crate) struct StmtInfo {
    pub(crate) sql: Box<str>,
    /// The server's cursor; 0 while the first run, which parses it, is
    /// under way.
    pub(crate) cursor: u32,
    /// The bind descriptions it was parsed with: values of other types
    /// parse it again.
    pub(crate) meta: Box<[u8]>,
    pub(crate) columns: Vec<Column>,
    /// The query's LOB or `LONG` columns are fetched as `LONG` values,
    /// which a define before the first fetch asks for.
    pub(crate) needs_define: bool,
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
}

/// A slot the code refers to always holds a statement; this is the error
/// should it not, rather than a panic.
const MISSING: crate::Error = crate::Error::Protocol("statement missing from the cache");

impl Cache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self { map: FxHashMap::default(), slots: Vec::new(), free: Vec::new(), capacity, clock: 0 }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.capacity > 0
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
        self.slots.get(slot as usize).and_then(|s| s.info.as_ref()).ok_or_else(|| MISSING)
    }

    #[inline]
    pub(crate) fn info_mut(&mut self, slot: u32) -> crate::Result<&mut StmtInfo> {
        self.slots.get_mut(slot as usize).and_then(|s| s.info.as_mut()).ok_or_else(|| MISSING)
    }

    /// Takes out the least recently used statement if the cache is full,
    /// returning its cursor to close on the server.
    pub(crate) fn evict(&mut self) -> Option<u32> {
        if self.map.len() < self.capacity {
            return None;
        }
        let (victim, _) =
            self.slots.iter().enumerate().filter(|(_, s)| s.info.is_some()).min_by_key(|(_, s)| s.last_used)?;
        self.remove(victim as u32)
    }

    /// Removes a statement, returning its cursor if the server gave one.
    pub(crate) fn remove(&mut self, slot: u32) -> Option<u32> {
        let s = self.slots.get_mut(slot as usize)?;
        let info = s.info.take()?;
        self.map.remove(&*info.sql);
        self.free.push(slot);
        (info.cursor != 0).then_some(info.cursor)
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

    /// Removes every statement, putting the cursors to close in `out`.
    pub(crate) fn drain_cursors(&mut self, out: &mut Vec<u32>) {
        for s in &mut self.slots {
            if let Some(info) = s.info.take() {
                if info.cursor != 0 {
                    out.push(info.cursor);
                }
            }
        }
        self.map.clear();
        self.free.clear();
        self.free.extend((0..self.slots.len() as u32).rev());
    }
}
