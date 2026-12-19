//! Logical replication: a slot read through the `pgoutput` plugin as a
//! change data capture source.
//!
//! A connection opened with `replication=database` runs the replication
//! commands (`IDENTIFY_SYSTEM`, `CREATE_REPLICATION_SLOT`, ...) and then
//! streams a slot's changes. Every message is decoded in place from the
//! connection's read buffer: once each table has been seen, a change costs
//! no allocation.

use crate::conn::Core;
use crate::error::{DbError, Error, Result};
use crate::proto;
use crate::row::{Column, ColumnIndex};
use crate::types::{Format, FromSql, Oid, Timestamp};
use dbio_core::buf::{BufMut, Reader};
use dbio_core::cdc::Position;
pub use dbio_core::cdc::{Op, Table};
use dbio_core::connect::Connect;
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// ---- LSN -------------------------------------------------------------------

/// A position in the write-ahead log, as `X/Y` in hex: what a slot confirms,
/// and where a stream resumes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub u64);

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

impl std::str::FromStr for Lsn {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let bad = || Error::Config("an LSN is two hex numbers, as 16/B374D848");
        let (hi, lo) = s.split_once('/').ok_or_else(bad)?;
        if hi.is_empty() || lo.is_empty() || hi.len() > 8 || lo.len() > 8 {
            return Err(bad());
        }
        let hi = u32::from_str_radix(hi, 16).map_err(|_| bad())?;
        let lo = u32::from_str_radix(lo, 16).map_err(|_| bad())?;
        Ok(Lsn((u64::from(hi) << 32) | u64::from(lo)))
    }
}

impl Position for Lsn {}

// ---- options ---------------------------------------------------------------

/// Which slot and publications a [`ReplicationStream`](crate::ReplicationStream) reads, and how.
#[derive(Clone, Debug)]
pub struct ReplicationOptions {
    pub(crate) slot: String,
    pub(crate) publications: Vec<String>,
    pub(crate) start: Lsn,
    pub(crate) create_slot: bool,
    pub(crate) temporary: bool,
    pub(crate) binary: Option<bool>,
    pub(crate) messages: bool,
    pub(crate) status_interval: Duration,
    pub(crate) server_timeout: Duration,
}

impl ReplicationOptions {
    /// Reads `slot`, which must use `pgoutput`, from where it last confirmed.
    pub fn new(slot: &str) -> Self {
        Self {
            slot: slot.into(),
            publications: Vec::new(),
            start: Lsn(0),
            create_slot: false,
            temporary: false,
            binary: None,
            messages: false,
            status_interval: Duration::from_secs(10),
            server_timeout: Duration::from_secs(60),
        }
    }

    /// Follows the tables of `publication`. At least one is needed.
    pub fn publication(&mut self, publication: &str) -> &mut Self {
        self.publications.push(publication.into());
        self
    }

    /// Resumes after `lsn`, a [`Commit::position`] given before. The slot's
    /// own confirmed position wins where it is later.
    pub fn start_at(&mut self, lsn: Lsn) -> &mut Self {
        self.start = lsn;
        self
    }

    /// Creates the slot first if it does not exist; a temporary one is
    /// dropped when the connection ends.
    pub fn create_slot(&mut self, temporary: bool) -> &mut Self {
        self.create_slot = true;
        self.temporary = temporary;
        self
    }

    /// Whether values come in their binary form, read as query results are.
    /// By default they do on PostgreSQL 14 and later, which can send them;
    /// otherwise they come as text.
    pub fn binary(&mut self, on: bool) -> &mut Self {
        self.binary = Some(on);
        self
    }

    /// Also streams `pg_logical_emit_message` messages (PostgreSQL 14 on).
    pub fn messages(&mut self, on: bool) -> &mut Self {
        self.messages = on;
        self
    }

    /// How often the stream tells the server how far it has read and what
    /// is acknowledged, while it waits. Ten seconds by default.
    pub fn status_interval(&mut self, d: Duration) -> &mut Self {
        self.status_interval = d.max(Duration::from_millis(10));
        self
    }

    /// How long the server may send nothing at all, not even a keepalive,
    /// before the stream gives up on it. The server sends keepalives every
    /// half `wal_sender_timeout` (a minute by default) at the latest. Sixty
    /// seconds by default.
    pub fn server_timeout(&mut self, d: Duration) -> &mut Self {
        self.server_timeout = d.max(Duration::from_millis(10));
        self
    }
}

/// A slot name may hold lower-case letters, digits and underscores, up to 63.
fn valid_slot(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 63
        || !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(Error::Config("a slot name is 1 to 63 lower-case letters, digits and underscores"));
    }
    Ok(())
}

// ---- what the server says about the system and slots -----------------------

/// What `IDENTIFY_SYSTEM` reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemIdentity {
    /// The cluster's unique system identifier.
    pub system_id: String,
    /// The current timeline.
    pub timeline: u32,
    /// The current write-ahead log flush position.
    pub xlog_pos: Lsn,
    /// The database connected to, if any.
    pub dbname: Option<String>,
}

/// What `CREATE_REPLICATION_SLOT` reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotInfo {
    /// The slot's name.
    pub slot_name: String,
    /// The first position the slot can stream from.
    pub consistent_point: Lsn,
    /// The exported snapshot, if one was asked for.
    pub snapshot_name: Option<String>,
    /// The output plugin.
    pub output_plugin: Option<String>,
}

// ---- relations ---------------------------------------------------------------

/// A table as the stream describes it, before its first change in a session
/// and again whenever its definition changes.
#[derive(Debug, Clone)]
pub struct Relation {
    id: Oid,
    schema: Box<str>,
    name: Box<str>,
    replica_identity: u8,
    columns: Box<[Column]>,
    keys: Box<[bool]>,
}

impl Relation {
    /// The table's OID.
    pub fn id(&self) -> Oid {
        self.id
    }
    /// The schema; `pg_catalog` is sent as the empty string.
    pub fn schema(&self) -> &str {
        &self.schema
    }
    /// The table's name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The schema and name as a [`Table`].
    pub fn table(&self) -> Table<'_> {
        Table { database: "", schema: &self.schema, table: &self.name }
    }
    /// `REPLICA IDENTITY`: `d`efault (the primary key), `n`othing, `f`ull
    /// (every column), or `i`ndex.
    pub fn replica_identity(&self) -> u8 {
        self.replica_identity
    }
    /// The columns, in order. Their format is that of the stream's values.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }
    /// Whether column `i` is part of the replica identity, the key.
    pub fn is_key(&self, i: usize) -> bool {
        self.keys.get(i).copied().unwrap_or(false)
    }
}

// ---- events ------------------------------------------------------------------

/// A transaction starting. Its changes follow, then its [`Commit`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Begin {
    /// The position of the transaction's commit record.
    pub final_lsn: Lsn,
    /// When it committed.
    pub commit_time: Timestamp,
    /// Its transaction ID.
    pub xid: u32,
}

/// A transaction ending: every change of it has been delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Commit {
    /// The position of the commit record.
    pub commit_lsn: Lsn,
    /// The position just past it.
    pub end_lsn: Lsn,
    /// When it committed.
    pub commit_time: Timestamp,
    /// Its transaction ID.
    pub xid: u32,
}

impl Commit {
    /// Where to resume to read on after this transaction: what to save, to
    /// [`ReplicationStream::ack`](crate::ReplicationStream::ack), and to give
    /// [`ReplicationOptions::start_at`] after a restart.
    pub fn position(&self) -> Lsn {
        self.end_lsn
    }
}

/// One value of a row, as the stream sent it.
#[derive(Clone, Copy, Debug)]
struct TupleCol {
    /// `n`ull, `u`nchanged TOAST, `t`ext or `b`inary.
    kind: u8,
    start: u32,
    len: u32,
}

/// A row before or after a change, read in place.
#[derive(Clone, Copy)]
pub struct Tuple<'a> {
    data: &'a [u8],
    cols: &'a [TupleCol],
    rel: &'a Relation,
}

impl fmt::Debug for Tuple<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tuple").field("table", &self.rel.table()).field("len", &self.cols.len()).finish()
    }
}

impl<'a> Tuple<'a> {
    /// The number of values. A table that gained columns since the row was
    /// written may send fewer than it has.
    pub fn len(&self) -> usize {
        self.cols.len()
    }
    /// Whether there are no values.
    pub fn is_empty(&self) -> bool {
        self.cols.is_empty()
    }
    /// The table's columns.
    pub fn columns(&self) -> &'a [Column] {
        &self.rel.columns
    }
    /// Whether value `i` is NULL.
    pub fn is_null(&self, i: usize) -> bool {
        self.cols.get(i).is_some_and(|c| c.kind == b'n')
    }
    /// Whether value `i` was left out: a TOASTed value the change did not
    /// touch, which the server does not send again. This is not NULL.
    pub fn is_unchanged(&self, i: usize) -> bool {
        self.cols.get(i).is_some_and(|c| c.kind == b'u')
    }
    /// The format of value `i`, `None` for NULL or unchanged.
    pub fn format(&self, i: usize) -> Option<Format> {
        match self.cols.get(i)?.kind {
            b't' => Some(Format::Text),
            b'b' => Some(Format::Binary),
            _ => None,
        }
    }
    /// The raw bytes of value `i` in its [`format`](Self::format); `None`
    /// for NULL, unchanged, or past the end.
    pub fn raw(&self, i: usize) -> Option<&'a [u8]> {
        let c = self.cols.get(i)?;
        if c.kind != b't' && c.kind != b'b' {
            return None;
        }
        self.data.get(c.start as usize..c.start as usize + c.len as usize)
    }

    /// Value `idx`, by position or column name, converted as a query's
    /// column is. A value left out because it did not change is an error;
    /// see [`is_unchanged`](Self::is_unchanged).
    pub fn get<T: FromSql<'a>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        let i = idx.index(&self.rel.columns).ok_or_else(|| Error::ColumnNotFound)?;
        let ty = self.rel.columns.get(i).map_or(0, |c| c.type_oid);
        let Some(c) = self.cols.get(i) else { return Err(Error::ColumnNotFound) };
        match c.kind {
            b'n' => T::from_null(ty),
            b't' | b'b' => {
                let raw = self
                    .data
                    .get(c.start as usize..c.start as usize + c.len as usize)
                    .ok_or_else(|| Error::Protocol("tuple value outside its message"))?;
                T::from_sql(ty, if c.kind == b'b' { Format::Binary } else { Format::Text }, raw)
            }
            _ => Err(Error::conversion(ty, std::any::type_name::<T>(), "value unchanged and not sent (TOAST)")),
        }
    }
}

/// A row inserted, updated or deleted.
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    op: Op,
    rel: &'a Relation,
    old: Option<Tuple<'a>>,
    old_is_key: bool,
    new: Option<Tuple<'a>>,
    xid: u32,
    commit_time: Timestamp,
}

impl<'a> Change<'a> {
    /// `Insert`, `Update` or `Delete`.
    pub fn op(&self) -> Op {
        self.op
    }
    /// The table.
    pub fn table(&self) -> Table<'a> {
        self.rel.table()
    }
    /// The table as the stream described it.
    pub fn relation(&self) -> &'a Relation {
        self.rel
    }
    /// The row before: for a delete, and for an update that changed the key
    /// or of a table with `REPLICA IDENTITY FULL`. It holds the key columns
    /// only, the others NULL, unless [`before_is_key`](Self::before_is_key)
    /// is false.
    pub fn before(&self) -> Option<Tuple<'a>> {
        self.old
    }
    /// Whether [`before`](Self::before) holds the key alone rather than the
    /// whole old row.
    pub fn before_is_key(&self) -> bool {
        self.old_is_key
    }
    /// The row after, for an insert or an update. Values that did not change
    /// and were TOASTed are left out; see [`Tuple::is_unchanged`].
    pub fn after(&self) -> Option<Tuple<'a>> {
        self.new
    }
    /// The transaction's ID.
    pub fn xid(&self) -> u32 {
        self.xid
    }
    /// When the transaction committed.
    pub fn commit_time(&self) -> Timestamp {
        self.commit_time
    }
}

/// Tables emptied by one `TRUNCATE`.
#[derive(Clone, Copy, Debug)]
pub struct Truncate<'a> {
    ids: &'a [Oid],
    relations: &'a HashMap<Oid, Relation>,
    /// `CASCADE` was given.
    pub cascade: bool,
    /// `RESTART IDENTITY` was given.
    pub restart_identity: bool,
    /// The transaction's ID.
    pub xid: u32,
}

impl<'a> Truncate<'a> {
    /// The tables, as [`Relation`]s.
    pub fn relations(&self) -> impl Iterator<Item = &'a Relation> + 'a {
        let rels = self.relations;
        self.ids.iter().filter_map(move |id| rels.get(id))
    }
}

/// A message written with `pg_logical_emit_message`.
#[derive(Clone, Copy, Debug)]
pub struct Message<'a> {
    /// Whether it was written inside a transaction, and arrives with it.
    pub transactional: bool,
    /// Its position.
    pub lsn: Lsn,
    /// Its prefix.
    pub prefix: &'a str,
    /// Its content.
    pub content: &'a [u8],
}

/// What a [`ReplicationStream`](crate::ReplicationStream) reads next.
#[derive(Clone, Copy, Debug)]
pub enum Event<'a> {
    /// A transaction begins.
    Begin(Begin),
    /// A table's definition, sent before its first change in the session
    /// and after it changes.
    Relation(&'a Relation),
    /// A row changed.
    Change(Change<'a>),
    /// Tables were emptied.
    Truncate(Truncate<'a>),
    /// A logical decoding message.
    Message(Message<'a>),
    /// A transaction committed: save and acknowledge its position.
    Commit(Commit),
}

// ---- the stream's state ------------------------------------------------------

/// What the stream keeps between messages.
pub(crate) struct ReplState {
    relations: HashMap<Oid, Relation>,
    old_cols: Vec<TupleCol>,
    new_cols: Vec<TupleCol>,
    truncated: Vec<Oid>,
    /// The furthest position the server has sent.
    received: Lsn,
    /// The furthest position acknowledged.
    flushed: Lsn,
    xid: u32,
    commit_time: Timestamp,
    status_interval: Duration,
    server_timeout: Duration,
    last_status: Instant,
    last_recv: Instant,
    /// The message just read: where the pgoutput data sits in the read buffer.
    data: (usize, usize),
}

/// What the last message turned out to be, before it is lent out.
enum Ready {
    Begin(Begin),
    Commit(Commit),
    Relation(Oid),
    Change { op: Op, rel: Oid, old: bool, old_is_key: bool, new: bool },
    Truncate { cascade: bool, restart: bool },
    Message { transactional: bool, lsn: Lsn, prefix: (usize, usize), content: (usize, usize) },
}

/// Microseconds since 2000-01-01, the server's clock.
fn pg_now() -> i64 {
    let us = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_micros() as i64);
    Timestamp::from_unix_micros(us).0
}

fn lsn(r: &mut Reader<'_>) -> Result<Lsn> {
    r.i64().map(|v| Lsn(v as u64)).ok_or_else(|| Error::Protocol("short replication message"))
}

fn short() -> Error {
    Error::Protocol("short replication message")
}

/// Reads a TupleData at the reader's position into `cols`, with offsets
/// from the start of `data`.
fn read_tuple(data: &[u8], r: &mut Reader<'_>, cols: &mut Vec<TupleCol>) -> Result<()> {
    cols.clear();
    let n = r.i16().ok_or_else(short)?;
    if n < 0 {
        return Err(Error::Protocol("negative column count"));
    }
    for _ in 0..n {
        let kind = r.u8().ok_or_else(short)?;
        match kind {
            b'n' | b'u' => cols.push(TupleCol { kind, start: 0, len: 0 }),
            b't' | b'b' => {
                let len = r.i32().ok_or_else(short)?;
                let len = usize::try_from(len).map_err(|_| Error::Protocol("negative value length"))?;
                let start = data.len() - r.rest().len();
                r.bytes(len).ok_or_else(short)?;
                cols.push(TupleCol {
                    kind,
                    start: u32::try_from(start).map_err(|_| Error::Protocol("message too large"))?,
                    len: u32::try_from(len).map_err(|_| Error::Protocol("message too large"))?,
                });
            }
            _ => return Err(Error::Protocol("unknown tuple value kind")),
        }
    }
    Ok(())
}

fn utf8(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| Error::Protocol("name not UTF-8"))
}

impl ReplState {
    fn new(opts: &ReplicationOptions) -> Self {
        let now = Instant::now();
        Self {
            relations: HashMap::new(),
            old_cols: Vec::with_capacity(16),
            new_cols: Vec::with_capacity(16),
            truncated: Vec::new(),
            received: opts.start,
            flushed: opts.start,
            xid: 0,
            commit_time: Timestamp(0),
            status_interval: opts.status_interval,
            server_timeout: opts.server_timeout,
            last_status: now,
            last_recv: now,
            data: (0, 0),
        }
    }

    pub(crate) fn received(&self) -> Lsn {
        self.received
    }

    pub(crate) fn acknowledged(&self) -> Lsn {
        self.flushed
    }

    pub(crate) fn relation(&self, id: Oid) -> Option<&Relation> {
        self.relations.get(&id)
    }

    pub(crate) fn ack(&mut self, lsn: Lsn) {
        if lsn > self.flushed {
            self.flushed = lsn;
        }
    }

    /// Queues a standby status update.
    fn write_status<S>(&mut self, core: &mut Core<S>, reply: bool) {
        let w = &mut core.io.wbuf;
        w.put_u8(b'd');
        let at = w.reserve_len();
        w.put_u8(b'r');
        let written = self.received.max(self.flushed);
        w.put_i64(written.0 as i64);
        w.put_i64(self.flushed.0 as i64);
        w.put_i64(self.flushed.0 as i64);
        w.put_i64(pg_now());
        w.put_u8(u8::from(reply));
        w.patch_len(at);
        self.last_status = Instant::now();
    }

    /// Sends a standby status update now.
    pub(crate) async fn send_status<S: Connect>(&mut self, core: &mut Core<S>) -> Result<()> {
        core.check()?;
        self.write_status(core, false);
        core.flush().await
    }

    /// Reads up to the next event; `None` once `deadline` passes.
    pub(crate) async fn next<'a, S: Connect>(
        &'a mut self,
        core: &'a mut Core<S>,
        deadline: Option<Instant>,
    ) -> Result<Option<Event<'a>>> {
        let ready = loop {
            core.check()?;
            match self.step(core, deadline).await {
                Ok(Some(r)) => break r,
                Ok(None) => {
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        return Ok(None);
                    }
                }
                Err(e) => {
                    core.broken = true;
                    return Err(e);
                }
            }
        };
        let (s, e) = self.data;
        let data = core.io.body(s, e);
        Ok(Some(match ready {
            Ready::Begin(b) => Event::Begin(b),
            Ready::Commit(c) => Event::Commit(c),
            Ready::Relation(id) => {
                Event::Relation(self.relations.get(&id).ok_or_else(|| Error::Protocol("relation lost"))?)
            }
            Ready::Change { op, rel, old, old_is_key, new } => {
                let rel = self.relations.get(&rel).ok_or_else(|| Error::Protocol("change to an unknown relation"))?;
                let tuple = |cols: &'a [TupleCol]| Tuple { data, cols, rel };
                Event::Change(Change {
                    op,
                    rel,
                    old: old.then(|| tuple(&self.old_cols)),
                    old_is_key,
                    new: new.then(|| tuple(&self.new_cols)),
                    xid: self.xid,
                    commit_time: self.commit_time,
                })
            }
            Ready::Truncate { cascade, restart } => Event::Truncate(Truncate {
                ids: &self.truncated,
                relations: &self.relations,
                cascade,
                restart_identity: restart,
                xid: self.xid,
            }),
            Ready::Message { transactional, lsn, prefix, content } => Event::Message(Message {
                transactional,
                lsn,
                prefix: utf8(data.get(prefix.0..prefix.1).unwrap_or_default())?,
                content: data.get(content.0..content.1).unwrap_or_default(),
            }),
        }))
    }

    /// Reads one message; `None` when it yields no event or the wait ends.
    async fn step<S: Connect>(&mut self, core: &mut Core<S>, deadline: Option<Instant>) -> Result<Option<Ready>> {
        let now = Instant::now();
        if now.duration_since(self.last_status) >= self.status_interval {
            self.write_status(core, false);
            core.flush().await?;
        }
        let silent = now.duration_since(self.last_recv);
        if silent >= self.server_timeout {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the replication server sent nothing, not even a keepalive",
            )));
        }
        let mut wait = (self.status_interval.saturating_sub(now.duration_since(self.last_status)))
            .min(self.server_timeout - silent);
        if let Some(d) = deadline {
            wait = wait.min(d.saturating_duration_since(now));
        }
        // A message read in part before the wait ends stays buffered, so
        // timing out here loses nothing.
        let (tag, s, e) = if core.io.has_buffered() && wait.is_zero() {
            core.io.read_msg().await?
        } else {
            core.io.stream.set_timeout(Some(wait.max(Duration::from_millis(1))))?;
            let r = core.io.read_msg().await;
            core.io.stream.set_timeout(core.io_timeout)?;
            match r {
                Ok(m) => m,
                Err(Error::Io(e))
                    if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
                {
                    core.io.interrupted = false;
                    return Ok(None);
                }
                Err(e) => return Err(e),
            }
        };
        self.last_recv = Instant::now();
        match tag {
            b'd' => {}
            b'N' => {
                core.notice(s, e);
                return Ok(None);
            }
            b'S' => {
                core.parameter_status(s, e);
                return Ok(None);
            }
            b'E' => return Err(Error::Db(Box::new(DbError::parse(core.io.body(s, e))))),
            b'c' => return Err(Error::Protocol("the server ended the replication stream")),
            _ => return Err(Error::Protocol("unexpected message in the replication stream")),
        }
        let body = core.io.body(s, e);
        let mut r = Reader::new(body);
        match r.u8() {
            Some(b'k') => {
                let end = lsn(&mut r)?;
                let _clock = r.i64().ok_or_else(short)?;
                let reply = r.u8().ok_or_else(short)? != 0;
                if end > self.received {
                    self.received = end;
                }
                if reply {
                    self.write_status(core, false);
                    core.flush().await?;
                }
                Ok(None)
            }
            Some(b'w') => {
                let _start = lsn(&mut r)?;
                let end = lsn(&mut r)?;
                let _clock = r.i64().ok_or_else(short)?;
                if end > self.received {
                    self.received = end;
                }
                let data_start = s + 25;
                if data_start > e {
                    return Err(short());
                }
                self.data = (data_start, e);
                self.decode(core.io.body(data_start, e))
            }
            _ => Ok(None),
        }
    }

    /// Decodes one pgoutput message.
    fn decode(&mut self, data: &[u8]) -> Result<Option<Ready>> {
        let mut r = Reader::new(data);
        let Some(tag) = r.u8() else { return Ok(None) };
        match tag {
            b'B' => {
                let final_lsn = lsn(&mut r)?;
                let commit_time = Timestamp(r.i64().ok_or_else(short)?);
                let xid = r.u32().ok_or_else(short)?;
                self.xid = xid;
                self.commit_time = commit_time;
                Ok(Some(Ready::Begin(Begin { final_lsn, commit_time, xid })))
            }
            b'C' => {
                let _flags = r.u8().ok_or_else(short)?;
                let commit_lsn = lsn(&mut r)?;
                let end_lsn = lsn(&mut r)?;
                let commit_time = Timestamp(r.i64().ok_or_else(short)?);
                Ok(Some(Ready::Commit(Commit { commit_lsn, end_lsn, commit_time, xid: self.xid })))
            }
            b'R' => {
                let id = r.u32().ok_or_else(short)?;
                let schema = utf8(r.cstr().ok_or_else(short)?)?;
                let name = utf8(r.cstr().ok_or_else(short)?)?;
                let replica_identity = r.u8().ok_or_else(short)?;
                let n = r.i16().ok_or_else(short)?;
                let n = usize::try_from(n).map_err(|_| Error::Protocol("negative column count"))?;
                // Each column takes at least 10 bytes: no count beyond what
                // the message holds sizes the allocation.
                let cap = n.min(r.rest().len() / 10);
                let mut columns = Vec::with_capacity(cap);
                let mut keys = Vec::with_capacity(cap);
                for i in 0..n {
                    let flags = r.u8().ok_or_else(short)?;
                    let cname = utf8(r.cstr().ok_or_else(short)?)?;
                    let type_oid = r.u32().ok_or_else(short)?;
                    let _typmod = r.i32().ok_or_else(short)?;
                    columns.push(Column {
                        name: cname.into(),
                        type_oid,
                        table_oid: id,
                        column_id: i16::try_from(i + 1).unwrap_or(i16::MAX),
                        format: Format::Binary,
                    });
                    keys.push(flags & 1 != 0);
                }
                self.relations.insert(
                    id,
                    Relation {
                        id,
                        schema: schema.into(),
                        name: name.into(),
                        replica_identity,
                        columns: columns.into(),
                        keys: keys.into(),
                    },
                );
                Ok(Some(Ready::Relation(id)))
            }
            b'I' => {
                let rel = r.u32().ok_or_else(short)?;
                if r.u8() != Some(b'N') {
                    return Err(Error::Protocol("insert without a new tuple"));
                }
                read_tuple(data, &mut r, &mut self.new_cols)?;
                self.known(rel)?;
                Ok(Some(Ready::Change { op: Op::Insert, rel, old: false, old_is_key: false, new: true }))
            }
            b'U' => {
                let rel = r.u32().ok_or_else(short)?;
                let mut old = false;
                let mut old_is_key = false;
                let mut kind = r.u8().ok_or_else(short)?;
                if kind == b'K' || kind == b'O' {
                    read_tuple(data, &mut r, &mut self.old_cols)?;
                    old = true;
                    old_is_key = kind == b'K';
                    kind = r.u8().ok_or_else(short)?;
                }
                if kind != b'N' {
                    return Err(Error::Protocol("update without a new tuple"));
                }
                read_tuple(data, &mut r, &mut self.new_cols)?;
                self.known(rel)?;
                Ok(Some(Ready::Change { op: Op::Update, rel, old, old_is_key, new: true }))
            }
            b'D' => {
                let rel = r.u32().ok_or_else(short)?;
                let kind = r.u8().ok_or_else(short)?;
                if kind != b'K' && kind != b'O' {
                    return Err(Error::Protocol("delete without an old tuple"));
                }
                read_tuple(data, &mut r, &mut self.old_cols)?;
                self.known(rel)?;
                Ok(Some(Ready::Change { op: Op::Delete, rel, old: true, old_is_key: kind == b'K', new: false }))
            }
            b'T' => {
                let n = r.i32().ok_or_else(short)?;
                let n = usize::try_from(n).map_err(|_| Error::Protocol("negative relation count"))?;
                let opts = r.u8().ok_or_else(short)?;
                self.truncated.clear();
                for _ in 0..n {
                    self.truncated.push(r.u32().ok_or_else(short)?);
                }
                Ok(Some(Ready::Truncate { cascade: opts & 1 != 0, restart: opts & 2 != 0 }))
            }
            b'M' => {
                let flags = r.u8().ok_or_else(short)?;
                let at = lsn(&mut r)?;
                let p0 = data.len() - r.rest().len();
                let prefix = r.cstr().ok_or_else(short)?;
                let p1 = p0 + prefix.len();
                let len = r.i32().ok_or_else(short)?;
                let len = usize::try_from(len).map_err(|_| Error::Protocol("negative message length"))?;
                let c0 = data.len() - r.rest().len();
                r.bytes(len).ok_or_else(short)?;
                Ok(Some(Ready::Message {
                    transactional: flags & 1 != 0,
                    lsn: at,
                    prefix: (p0, p1),
                    content: (c0, c0 + len),
                }))
            }
            // Origin and Type need nothing from the reader; the streamed and
            // two-phase messages need protocol versions this does not ask for.
            _ => Ok(None),
        }
    }

    fn known(&self, rel: Oid) -> Result<()> {
        if self.relations.contains_key(&rel) {
            Ok(())
        } else {
            Err(Error::Protocol("change to a relation the stream never described"))
        }
    }
}

// ---- commands on the connection ----------------------------------------------

/// Appends `s` as a quoted SQL literal.
fn quote_literal(out: &mut String, s: &str) {
    out.push('\'');
    for c in s.chars() {
        if c == '\'' {
            out.push('\'');
        }
        if c != '\0' {
            out.push(c);
        }
    }
    out.push('\'');
}

impl<S: Connect> Core<S> {
    /// Runs a statement with the simple protocol and returns its rows as text.
    pub(crate) async fn simple_rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        self.check()?;
        if self.pending_begin.is_some() {
            return Err(Error::Config("replication commands cannot run inside a transaction"));
        }
        proto::query(&mut self.io.wbuf, &[sql]);
        self.flush().await?;
        let mut rows = Vec::new();
        let mut err = None;
        loop {
            let (tag, s, e) = self.recv().await?;
            match tag {
                b'D' => {
                    let mut r = Reader::new(self.body(s, e));
                    let n = r.i16().ok_or_else(short)?;
                    let mut row = Vec::with_capacity(usize::try_from(n).unwrap_or(0).min(64));
                    for _ in 0..n {
                        let len = r.i32().ok_or_else(short)?;
                        row.push(match usize::try_from(len) {
                            Ok(len) => Some(String::from_utf8_lossy(r.bytes(len).ok_or_else(short)?).into_owned()),
                            Err(_) => None,
                        });
                    }
                    rows.push(row);
                }
                b'T' | b'C' | b'I' => {}
                b'E' => err = Some(DbError::parse(self.body(s, e))),
                b'Z' => {
                    self.status = self.body(s, e).first().copied().unwrap_or(b'I');
                    return match err {
                        Some(e) => Err(Error::Db(Box::new(e))),
                        None => Ok(rows),
                    };
                }
                _ => return Err(self.unexpected(tag, s, e).await),
            }
        }
    }

    pub(crate) async fn identify_system(&mut self) -> Result<SystemIdentity> {
        let rows = self.simple_rows("IDENTIFY_SYSTEM").await?;
        let row = rows.first().ok_or_else(|| Error::Protocol("IDENTIFY_SYSTEM returned no row"))?;
        let col = |i: usize| row.get(i).cloned().flatten();
        Ok(SystemIdentity {
            system_id: col(0).unwrap_or_default(),
            timeline: col(1).and_then(|t| t.parse().ok()).unwrap_or(0),
            xlog_pos: col(2).ok_or_else(|| Error::Protocol("IDENTIFY_SYSTEM without a position"))?.parse()?,
            dbname: col(3),
        })
    }

    /// Creates a logical slot with `plugin`; `Ok(None)` if it exists and
    /// `if_missing` is set.
    pub(crate) async fn create_replication_slot(
        &mut self,
        name: &str,
        plugin: &str,
        temporary: bool,
        if_missing: bool,
    ) -> Result<Option<SlotInfo>> {
        valid_slot(name)?;
        if plugin.is_empty() || !plugin.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(Error::Config("an output plugin's name is letters, digits and underscores"));
        }
        let sql = format!(
            "CREATE_REPLICATION_SLOT \"{name}\" {}LOGICAL {plugin} NOEXPORT_SNAPSHOT",
            if temporary { "TEMPORARY " } else { "" }
        );
        let rows = match self.simple_rows(&sql).await {
            Ok(r) => r,
            Err(Error::Db(e)) if if_missing && e.code == "42710" => return Ok(None),
            Err(e) => return Err(e),
        };
        let row = rows.first().ok_or_else(|| Error::Protocol("CREATE_REPLICATION_SLOT returned no row"))?;
        let col = |i: usize| row.get(i).cloned().flatten();
        Ok(Some(SlotInfo {
            slot_name: col(0).unwrap_or_default(),
            consistent_point: col(1).ok_or_else(|| Error::Protocol("slot without a consistent point"))?.parse()?,
            snapshot_name: col(2),
            output_plugin: col(3),
        }))
    }

    pub(crate) async fn drop_replication_slot(&mut self, name: &str, wait: bool) -> Result<()> {
        valid_slot(name)?;
        let sql = format!("DROP_REPLICATION_SLOT \"{name}\"{}", if wait { " WAIT" } else { "" });
        self.simple_rows(&sql).await.map(drop)
    }

    /// Starts streaming the slot; the connection is the stream's from then on.
    pub(crate) async fn start_replication(&mut self, opts: &ReplicationOptions) -> Result<ReplState> {
        valid_slot(&opts.slot)?;
        if opts.publications.is_empty() {
            return Err(Error::Config("a replication stream needs at least one publication"));
        }
        if opts.create_slot {
            self.create_replication_slot(&opts.slot, "pgoutput", opts.temporary, true).await?;
        }
        let major = self
            .parameter("server_version")
            .and_then(|v| v.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);
        let binary = opts.binary.unwrap_or(major >= 14);
        let mut names = String::new();
        for (i, p) in opts.publications.iter().enumerate() {
            if i > 0 {
                names.push(',');
            }
            names.push('"');
            names.push_str(&p.replace('"', "\"\"").replace('\0', ""));
            names.push('"');
        }
        let mut sql = format!(
            "START_REPLICATION SLOT \"{}\" LOGICAL {} (proto_version '1', publication_names ",
            opts.slot, opts.start
        );
        quote_literal(&mut sql, &names);
        if binary {
            sql.push_str(", binary 'true'");
        }
        if opts.messages {
            sql.push_str(", messages 'true'");
        }
        sql.push(')');
        self.check()?;
        proto::query(&mut self.io.wbuf, &[&sql]);
        self.flush().await?;
        // The reply is bounded as the stream is: a server that never answers
        // is given up on after the server timeout.
        self.io.stream.set_timeout(Some(opts.server_timeout))?;
        let r = self.recv().await;
        self.io.stream.set_timeout(self.io_timeout)?;
        let (tag, s, e) = r?;
        if tag != b'W' {
            return Err(self.unexpected(tag, s, e).await);
        }
        // From here the connection speaks only CopyData: nothing else may use it.
        self.status = b'R';
        Ok(ReplState::new(opts))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsn_text() {
        let l: Lsn = "16/B374D848".parse().unwrap();
        assert_eq!(l, Lsn(0x16_B374_D848));
        assert_eq!(l.to_string(), "16/B374D848");
        assert_eq!(Lsn(0).to_string(), "0/0");
        for bad in ["", "/", "1/", "/1", "x/1", "1/2/3", "123456789/0"] {
            assert!(bad.parse::<Lsn>().is_err(), "{bad}");
        }
    }

    #[test]
    fn slot_names() {
        assert!(valid_slot("dbio_slot_1").is_ok());
        for bad in ["", "Upper", "a-b", "a b", "x\"y", &"a".repeat(64)] {
            assert!(valid_slot(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn literal_quoting() {
        let mut s = String::new();
        quote_literal(&mut s, "a'b\0c");
        assert_eq!(s, "'a''bc'");
    }

    fn rel_msg() -> Vec<u8> {
        let mut m = vec![b'R'];
        m.extend_from_slice(&16384u32.to_be_bytes());
        m.extend_from_slice(b"public\0t\0d");
        m.extend_from_slice(&2i16.to_be_bytes());
        m.push(1);
        m.extend_from_slice(b"id\0");
        m.extend_from_slice(&20u32.to_be_bytes());
        m.extend_from_slice(&(-1i32).to_be_bytes());
        m.push(0);
        m.extend_from_slice(b"note\0");
        m.extend_from_slice(&25u32.to_be_bytes());
        m.extend_from_slice(&(-1i32).to_be_bytes());
        m
    }

    #[test]
    fn decodes_relation_and_insert() {
        let mut st = ReplState::new(&ReplicationOptions::new("s"));
        assert!(matches!(st.decode(&rel_msg()).unwrap(), Some(Ready::Relation(16384))));
        let rel = st.relation(16384).unwrap();
        assert_eq!(rel.table().to_string(), "public.t");
        assert!(rel.is_key(0) && !rel.is_key(1));

        let mut m = vec![b'I'];
        m.extend_from_slice(&16384u32.to_be_bytes());
        m.push(b'N');
        m.extend_from_slice(&2i16.to_be_bytes());
        m.push(b'b');
        m.extend_from_slice(&8i32.to_be_bytes());
        m.extend_from_slice(&7i64.to_be_bytes());
        m.push(b'u');
        let Some(Ready::Change { op, new, .. }) = st.decode(&m).unwrap() else { panic!() };
        assert_eq!(op, Op::Insert);
        assert!(new);
        let t = Tuple { data: &m, cols: &st.new_cols, rel: st.relation(16384).unwrap() };
        assert_eq!(t.get::<i64, _>("id").unwrap(), 7);
        assert!(t.is_unchanged(1));
        assert!(t.get::<&str, _>(1).is_err());
    }

    #[test]
    fn change_to_unknown_relation_fails() {
        let mut st = ReplState::new(&ReplicationOptions::new("s"));
        let mut m = vec![b'D'];
        m.extend_from_slice(&1u32.to_be_bytes());
        m.push(b'K');
        m.extend_from_slice(&0i16.to_be_bytes());
        assert!(st.decode(&m).is_err());
    }
}
