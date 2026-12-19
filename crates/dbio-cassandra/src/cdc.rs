//! Change data capture from ScyllaDB's CDC log tables.
//!
//! ScyllaDB writes each change to a table with CDC on into the table's log,
//! `<table>_scylla_cdc_log`, partitioned by streams that change with each
//! CDC generation as the cluster's topology changes.
//! [`CdcStream`](crate::CdcStream) follows the generations in
//! `system_distributed.cdc_generation_timestamps` and
//! `cdc_streams_descriptions_v2`, reads every stream of each table in
//! windows of time that stay [`confidence_window`](CdcOptions::confidence_window)
//! behind the present, so that a write whose timestamp is a little in the
//! past still lands before its window is read, and merges them in time
//! order.
//!
//! ```sql
//! CREATE TABLE shop.orders (id int PRIMARY KEY, total int)
//!     WITH cdc = {'enabled': true, 'preimage': true, 'postimage': true};
//! ```
//!
//! Each CQL write is a [`Change`]: an insert is [`Op::Insert`], an update
//! [`Op::Update`], a row's, a range's or a partition's deletion
//! [`Op::Delete`] (its [`kind`](Change::kind) tells which). The change's
//! [`row`](Change::row) is its log row: the key, the columns the write set,
//! and `cdc$deleted_<column>` for those it set to null (see
//! [`deleted`](Change::deleted)). With `'preimage'` on,
//! [`before`](Change::before) is the row as it was; with `'postimage'`,
//! [`after`](Change::after) is the row as it became, and without it the
//! write's own row. All are [`Row`]s, read as a query's.
//!
//! The changes of one write share its `cdc$time`; after the last of them
//! comes a [`Commit`] whose [`position`](Commit::position), that time, is
//! what to save: [`CdcOptions::after`] resumes after it.
//!
//! Apache Cassandra's own CDC writes commit log segments to each node's
//! disk, not to tables a client can read; this source reads ScyllaDB's.
//!
//! Once warm (each table seen once, the window's buffers grown to its
//! size), reading allocates nothing.

use crate::error::{Error, Result};
use crate::meta::{Meta, Type};
use crate::proto::Consistency;
use crate::row::{Row, Span};
use crate::types::{IsNull, ToCql, Uuid};
use std::cmp::Ordering;
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use crate::commitlog::{CommitLogOptions, CommitLogPosition, LogBound, LogChange, LogCommit, LogEvent, LogKind};
pub use dbio_core::cdc::{Op, Table};

/// 100-nanosecond intervals from 1582-10-15, the Gregorian reform, to the
/// Unix epoch: the origin of a `timeuuid`'s time.
const GREGORIAN: u64 = 0x01b2_1dd2_1381_4000;
/// Ticks of 100 ns in a millisecond.
const TICKS_MS: u64 = 10_000;
/// Streams read by one statement.
pub(crate) const CHUNK: usize = 100;
/// A stream id's length.
const STREAM: usize = 16;
/// Kept between windows: what a window held, above this, is let go.
const KEEP: usize = 1 << 20;

/// Where a stream reads from: after a `cdc$time`. Prints as the `timeuuid`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CdcPosition(pub Uuid);

impl fmt::Display for CdcPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::str::FromStr for CdcPosition {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let u: Uuid = s.parse().map_err(|_| Error::Usage("a CDC position is a timeuuid"))?;
        if u.version() != 1 {
            return Err(Error::Usage("a CDC position is a timeuuid"));
        }
        Ok(CdcPosition(u))
    }
}

impl dbio_core::cdc::Position for CdcPosition {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    Now,
    Beginning,
    After(Uuid),
}

/// What a [`CdcStream`](crate::CdcStream) reads, and from when.
#[derive(Clone, Debug)]
pub struct CdcOptions {
    pub(crate) tables: Vec<(String, String)>,
    pub(crate) start: Start,
    pub(crate) confidence: Duration,
    pub(crate) window: Duration,
    pub(crate) poll: Duration,
    pub(crate) consistency: Option<Consistency>,
    pub(crate) bad: bool,
}

impl CdcOptions {
    /// Reads these tables, each `keyspace.table` with CDC on, from now.
    pub fn new(tables: &[&str]) -> Self {
        let mut bad = tables.is_empty();
        let tables = tables
            .iter()
            .filter_map(|t| match t.split_once('.') {
                Some((k, n)) if !k.is_empty() && !n.is_empty() => Some((k.to_owned(), n.to_owned())),
                _ => {
                    bad = true;
                    None
                }
            })
            .collect();
        CdcOptions {
            tables,
            start: Start::Now,
            confidence: Duration::from_secs(30),
            window: Duration::from_secs(60),
            poll: Duration::from_secs(1),
            consistency: None,
            bad,
        }
    }

    /// Resumes after a [`Commit::position`].
    pub fn after(&mut self, position: CdcPosition) -> &mut Self {
        self.start = Start::After(position.0);
        self
    }

    /// Reads every change the logs still hold (their TTL is a day by
    /// default), not only those from now.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// How far behind the present reading stays: 30 seconds by default.
    /// A write's `cdc$time` is its timestamp, which a client may set a
    /// little in the past; one older than this when it is written is
    /// missed.
    pub fn confidence_window(&mut self, d: Duration) -> &mut Self {
        self.confidence = d;
        self
    }

    /// The time one read covers at most: a minute by default, between
    /// 1 ms and an hour. A window's changes are held in memory together.
    pub fn window(&mut self, d: Duration) -> &mut Self {
        self.window = d.clamp(Duration::from_millis(1), Duration::from_secs(3600));
        self
    }

    /// How long to wait when caught up: a second by default, between
    /// 10 ms and an hour.
    pub fn poll_interval(&mut self, d: Duration) -> &mut Self {
        self.poll = d.clamp(Duration::from_millis(10), Duration::from_secs(3600));
        self
    }

    /// The consistency of the log reads; the connection's by default.
    pub fn consistency(&mut self, c: Consistency) -> &mut Self {
        self.consistency = Some(c);
        self
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.bad {
            return Err(Error::Usage("CDC tables are each keyspace.table, and there is at least one"));
        }
        Ok(())
    }
}

/// `"name"`, with its quotes doubled.
fn quote(out: &mut String, name: &str) {
    out.push('"');
    for c in name.chars() {
        if c == '"' {
            out.push('"');
        }
        out.push(c);
    }
    out.push('"');
}

pub(crate) const COLUMNS_CQL: &str =
    "SELECT column_name, kind, position FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?";
pub(crate) const GENERATIONS_CQL: &str =
    "SELECT time FROM system_distributed.cdc_generation_timestamps WHERE key = 'timestamps'";
pub(crate) const STREAMS_CQL: &str =
    "SELECT streams FROM system_distributed.cdc_streams_descriptions_v2 WHERE time = ?";

/// A table whose log is read.
#[derive(Debug)]
pub(crate) struct TableInfo {
    pub(crate) keyspace: String,
    pub(crate) name: String,
    pub(crate) partition: Vec<String>,
    pub(crate) clustering: Vec<String>,
    /// The statement that reads a window of its log.
    pub(crate) read: String,
}

impl TableInfo {
    /// The table, its key's columns from `system_schema.columns` as
    /// (name, kind, position).
    pub(crate) fn new(keyspace: &str, name: &str, mut cols: Vec<(String, String, i32)>) -> Result<Self> {
        cols.sort_by_key(|c| c.2);
        let pick = |kind: &str| cols.iter().filter(|c| c.1 == kind).map(|c| c.0.clone()).collect::<Vec<_>>();
        let partition = pick("partition_key");
        if partition.is_empty() {
            return Err(Error::Usage("a CDC table that does not exist"));
        }
        let mut read = String::from("SELECT * FROM ");
        quote(&mut read, keyspace);
        read.push('.');
        quote(&mut read, &format!("{name}_scylla_cdc_log"));
        read.push_str(" WHERE \"cdc$stream_id\" IN ? AND \"cdc$time\" > ? AND \"cdc$time\" < ?");
        Ok(TableInfo {
            keyspace: keyspace.to_owned(),
            name: name.to_owned(),
            partition,
            clustering: pick("clustering"),
            read,
        })
    }
}

/// Stream ids, 16 bytes each, bound as a `list<blob>`.
pub(crate) struct StreamIds<'a>(pub(crate) &'a [u8]);

impl ToCql for StreamIds<'_> {
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.elem().is_none() {
            return Err(Error::Usage("stream ids bound to a column that is not a list"));
        }
        let n = self.0.len() / STREAM;
        out.extend_from_slice(&(n as i32).to_be_bytes());
        for id in self.0.chunks_exact(STREAM) {
            out.extend_from_slice(&(STREAM as i32).to_be_bytes());
            out.extend_from_slice(id);
        }
        Ok(IsNull::No)
    }
}

// ---- timeuuids ------------------------------------------------------------

/// A `timeuuid`'s time, in 100 ns ticks from 1582-10-15.
pub(crate) fn ticks(u: &Uuid) -> u64 {
    let b = u.0;
    let low = u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]]));
    let mid = u64::from(u16::from_be_bytes([b[4], b[5]]));
    let hi = u64::from(u16::from_be_bytes([b[6], b[7]]) & 0x0fff);
    hi << 48 | mid << 32 | low
}

/// The `timeuuid` of a time with these last eight bytes.
fn at(t: u64, lsb: u8) -> Uuid {
    let mut b = [lsb; 16];
    b[0..4].copy_from_slice(&(t as u32).to_be_bytes());
    b[4..6].copy_from_slice(&((t >> 32) as u16).to_be_bytes());
    b[6..8].copy_from_slice(&(((t >> 48) as u16 & 0x0fff) | 0x1000).to_be_bytes());
    Uuid(b)
}

/// The least `timeuuid` of a time, as `minTimeuuid` makes it: the server
/// compares the last eight bytes as signed.
pub(crate) fn min_at(t: u64) -> Uuid {
    at(t, 0x80)
}

/// The greatest `timeuuid` of a time.
pub(crate) fn max_at(t: u64) -> Uuid {
    at(t, 0x7f)
}

/// Orders `timeuuid`s as the server does: by time, then by the last eight
/// bytes, signed.
pub(crate) fn cmp_time(a: &Uuid, b: &Uuid) -> Ordering {
    ticks(a).cmp(&ticks(b)).then_with(|| {
        let [.., x8, x9, x10, x11, x12, x13, x14, x15] = a.0;
        let [.., y8, y9, y10, y11, y12, y13, y14, y15] = b.0;
        let s = |b: [u8; 8]| b.map(|v| v as i8);
        s([x8, x9, x10, x11, x12, x13, x14, x15]).cmp(&s([y8, y9, y10, y11, y12, y13, y14, y15]))
    })
}

/// Now, in ticks.
pub(crate) fn now_ticks() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => GREGORIAN.saturating_add((d.as_nanos() / 100) as u64),
        Err(_) => GREGORIAN,
    }
}

/// A CQL timestamp, in ticks.
pub(crate) fn ms_ticks(ms: i64) -> u64 {
    if ms >= 0 { GREGORIAN.saturating_add((ms as u64).saturating_mul(TICKS_MS)) } else { GREGORIAN }
}

/// Ticks as a CQL timestamp.
pub(crate) fn ticks_time(t: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(t.saturating_sub(GREGORIAN) / TICKS_MS)
}

fn dur_ticks(d: Duration) -> u64 {
    (d.as_nanos() / 100).min(u128::from(u64::MAX)) as u64
}

// ---- events ---------------------------------------------------------------

/// The log's `cdc$operation`s.
mod opc {
    pub const PRE_IMAGE: i8 = 0;
    pub const UPDATE: i8 = 1;
    pub const INSERT: i8 = 2;
    pub const ROW_DELETE: i8 = 3;
    pub const PARTITION_DELETE: i8 = 4;
    pub const RANGE_START_INCL: i8 = 5;
    pub const RANGE_START_EXCL: i8 = 6;
    pub const RANGE_END_INCL: i8 = 7;
    pub const RANGE_END_EXCL: i8 = 8;
    pub const POST_IMAGE: i8 = 9;
}

/// What a change's write was, as the log tells it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    /// An `UPDATE`.
    Update,
    /// An `INSERT`.
    Insert,
    /// A row's deletion.
    RowDelete,
    /// A partition's deletion: the row holds the partition key only.
    PartitionDelete,
    /// A deletion of a range of rows in a partition, from
    /// [`range_start`](Change::range_start) to the row, each bound
    /// included or not.
    RangeDelete {
        /// Whether the start is included; `true` with no start.
        start_inclusive: bool,
        /// Whether the end is included.
        end_inclusive: bool,
    },
}

/// A change read from a CDC log, or the end of a write.
#[derive(Debug)]
pub enum Event<'a> {
    /// A change to a row, a range or a partition.
    Change(Change<'a>),
    /// The last change of a write came before: its position resumes after
    /// it.
    Commit(Commit),
}

/// After the changes of a write.
#[derive(Clone, Copy, Debug)]
pub struct Commit {
    time: Uuid,
}

impl Commit {
    /// The write's `cdc$time`.
    pub fn time(&self) -> Uuid {
        self.time
    }

    /// When the write was made.
    pub fn commit_time(&self) -> SystemTime {
        self.time.time().unwrap_or(UNIX_EPOCH)
    }

    /// What to save: [`CdcOptions::after`] resumes after this write.
    pub fn position(&self) -> CdcPosition {
        CdcPosition(self.time)
    }
}

/// One change of a CDC log.
pub struct Change<'a> {
    kind: ChangeKind,
    table: &'a TableInfo,
    time: Uuid,
    row: Row<'a>,
    pre: Option<Row<'a>>,
    post: Option<Row<'a>>,
    start: Option<Row<'a>>,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change")
            .field("kind", &self.kind)
            .field("table", &self.table())
            .field("time", &self.time)
            .finish_non_exhaustive()
    }
}

impl<'a> Change<'a> {
    /// What the change did.
    pub fn op(&self) -> Op {
        match self.kind {
            ChangeKind::Insert => Op::Insert,
            ChangeKind::Update => Op::Update,
            _ => Op::Delete,
        }
    }

    /// The write, as the log tells it.
    pub fn kind(&self) -> ChangeKind {
        self.kind
    }

    /// The table: its keyspace as `database`.
    pub fn table(&self) -> Table<'a> {
        Table { database: &self.table.keyspace, schema: "", table: &self.table.name }
    }

    /// The write's `cdc$time`, which its changes share.
    pub fn time(&self) -> Uuid {
        self.time
    }

    /// When the write was made: its timestamp.
    pub fn commit_time(&self) -> SystemTime {
        self.time.time().unwrap_or(UNIX_EPOCH)
    }

    /// The partition key's columns.
    pub fn partition_key(&self) -> &'a [String] {
        &self.table.partition
    }

    /// The clustering key's columns.
    pub fn clustering_key(&self) -> &'a [String] {
        &self.table.clustering
    }

    /// The change's log row: the key (the partition key alone for a
    /// partition's deletion, the range's end for a range's), and for an
    /// insert or update the columns it set. Its columns are the table's
    /// and the log's own `cdc$` ones.
    pub fn row(&self) -> &Row<'a> {
        &self.row
    }

    /// The row as it was, if the table has `'preimage'` on and the row
    /// was there.
    pub fn before(&self) -> Option<&Row<'a>> {
        self.pre.as_ref()
    }

    /// For an insert or update, the row as it became if the table has
    /// `'postimage'` on, otherwise the write's own row, which holds what
    /// it set; `None` for a deletion.
    pub fn after(&self) -> Option<&Row<'a>> {
        match self.kind {
            ChangeKind::Insert | ChangeKind::Update => Some(self.post.as_ref().unwrap_or(&self.row)),
            _ => None,
        }
    }

    /// For a range's deletion, the row with the range's start; `None` if it
    /// runs from the partition's first row.
    pub fn range_start(&self) -> Option<&Row<'a>> {
        self.start.as_ref()
    }

    /// Whether the write set `column` to null, or for a collection
    /// overwrote it whole: its `cdc$deleted_` flag.
    pub fn deleted(&self, column: &str) -> bool {
        let meta = self.row.meta;
        (0..meta.len())
            .find(|&i| meta.name(i).strip_prefix("cdc$deleted_") == Some(column))
            .is_some_and(|i| self.row.get::<Option<bool>, usize>(i).ok().flatten() == Some(true))
    }
}

// ---- the window -----------------------------------------------------------

const NONE: u32 = u32::MAX;

/// One row of a log.
#[derive(Clone, Copy, Debug)]
struct Rec {
    table: u32,
    stream: [u8; STREAM],
    time: Uuid,
    seq: i32,
    op: i8,
    /// Its first span in `Window::spans`.
    cells: u32,
}

#[derive(Clone, Copy, Debug)]
enum Item {
    Change { kind: ChangeKind, rec: u32, pre: u32, post: u32, start: u32 },
    Commit { time: Uuid },
}

/// The rows of a window, copied out of the frames they came in.
#[derive(Debug, Default)]
pub(crate) struct Window {
    /// Each table's log columns, and where its `cdc$` keys are.
    metas: Vec<Meta>,
    keys: Vec<[usize; 4]>,
    /// The window a table's columns were taken in, and whether the current
    /// statement's were checked against them.
    taken: Vec<u64>,
    checked: bool,
    /// The log's columns changed while the window was read.
    changed: bool,
    id: u64,
    table: u32,
    body: Vec<u8>,
    spans: Vec<Span>,
    recs: Vec<Rec>,
}

impl Window {
    /// Starts reading table `t`'s rows of the next statement.
    pub(crate) fn begin(&mut self, t: usize) {
        self.table = t as u32;
        self.checked = false;
    }

    /// Takes a log row.
    pub(crate) fn take(&mut self, row: &Row<'_>) -> Result<()> {
        let t = self.table as usize;
        if !self.checked {
            self.checked = true;
            let (Some(meta), Some(taken)) = (self.metas.get_mut(t), self.taken.get_mut(t)) else {
                return Err(Error::Usage("a CDC table went missing"));
            };
            if *taken != self.id {
                *taken = self.id;
                meta.copy_from(row.meta);
                let key = |n| meta.position(n).ok_or(Error::Usage("a CDC log without its cdc$ columns"));
                let k = [key("cdc$stream_id")?, key("cdc$time")?, key("cdc$batch_seq_no")?, key("cdc$operation")?];
                if let Some(slot) = self.keys.get_mut(t) {
                    *slot = k;
                }
            } else if !meta.same(row.meta) {
                self.changed = true;
            }
        }
        if self.changed {
            return Ok(());
        }
        let [ks, kt, kq, ko] = self.keys.get(t).copied().unwrap_or_default();
        let stream: &[u8] = row.get(ks)?;
        let stream: [u8; STREAM] = stream.try_into().map_err(|_| Error::Usage("a CDC stream id not 16 bytes"))?;
        let time: Uuid = row.get(kt)?;
        let seq: i32 = row.get(kq)?;
        let op: i8 = row.get(ko)?;
        let cells = u32::try_from(self.spans.len()).map_err(|_| Error::Usage("a CDC window too large"))?;
        for i in 0..row.len() {
            let span = match row.raw(i)? {
                Some(v) => {
                    let start = u32::try_from(self.body.len()).map_err(|_| Error::Usage("a CDC window over 4 GiB"))?;
                    self.body.extend_from_slice(v);
                    Span { start, len: v.len() as i32 }
                }
                None => Span { start: 0, len: -1 },
            };
            self.spans.push(span);
        }
        self.recs.push(Rec { table: self.table, stream, time, seq, op, cells });
        Ok(())
    }

    fn row<'a>(&'a self, i: u32) -> Option<Row<'a>> {
        let r = self.recs.get(i as usize)?;
        let meta = self.metas.get(r.table as usize)?;
        let a = r.cells as usize;
        let spans = self.spans.get(a..a + meta.len())?;
        Some(Row { body: &self.body, spans, meta })
    }
}

/// What a stream holds between reads: the generations, the current one's
/// streams, the window read and its changes in order.
#[derive(Debug)]
pub(crate) struct CdcState {
    pub(crate) tables: Vec<TableInfo>,
    /// Generations' starts, in ticks, oldest first.
    pub(crate) gens: Vec<u64>,
    /// The streams of generation `streams_of`, 16 bytes each.
    pub(crate) streams: Vec<u8>,
    pub(crate) streams_of: Option<u64>,
    /// The exclusive lower bound of the next window.
    pub(crate) after: Uuid,
    pub(crate) win: Window,
    items: Vec<Item>,
    pos: usize,
}

impl CdcState {
    pub(crate) fn new(tables: Vec<TableInfo>, start: Start) -> Self {
        let n = tables.len();
        let after = match start {
            Start::After(u) => u,
            Start::Beginning => max_at(GREGORIAN),
            Start::Now => max_at(now_ticks().saturating_sub(1)),
        };
        let mut win = Window::default();
        win.metas.resize_with(n, Meta::default);
        win.keys.resize(n, [0; 4]);
        win.taken.resize(n, u64::MAX);
        CdcState {
            tables,
            gens: Vec::new(),
            streams: Vec::new(),
            streams_of: None,
            after,
            win,
            items: Vec::new(),
            pos: 0,
        }
    }

    /// Whether an event is ready.
    pub(crate) fn has_ready(&self) -> bool {
        self.pos < self.items.len()
    }

    /// The window to read next, `(generation start, to)` in ticks, if one
    /// is due; the streams of the generation are to be read when it is not
    /// `streams_of`.
    pub(crate) fn next_window(&self, confidence: Duration, size: Duration) -> Option<(u64, u64)> {
        let from = ticks(&self.after);
        let first = *self.gens.first()?;
        let mut g = first;
        let mut end = None;
        for (i, &s) in self.gens.iter().enumerate() {
            if s <= from {
                g = s;
                end = self.gens.get(i + 1).copied();
            }
        }
        if g == first && first > from {
            end = self.gens.get(1).copied();
        }
        let from = from.max(g);
        let mut to = now_ticks().saturating_sub(dur_ticks(confidence));
        to = to.min(from.saturating_add(dur_ticks(size)));
        if let Some(e) = end {
            to = to.min(e);
        }
        (to > from).then_some((g, to))
    }

    /// Readies a window's reading.
    pub(crate) fn start_window(&mut self) {
        let w = &mut self.win;
        w.id = w.id.wrapping_add(1);
        w.changed = false;
        w.body.clear();
        w.spans.clear();
        w.recs.clear();
        self.items.clear();
        self.pos = 0;
        if w.body.capacity() > KEEP {
            w.body.shrink_to(64 << 10);
        }
        if w.spans.capacity() * size_of::<Span>() > KEEP {
            w.spans.shrink_to(4096);
        }
        if w.recs.capacity() * size_of::<Rec>() > KEEP {
            w.recs.shrink_to(1024);
        }
        if self.items.capacity() * size_of::<Item>() > KEEP {
            self.items.shrink_to(1024);
        }
    }

    /// Ends a window read up to `to`: orders its rows, pairs the images
    /// with their changes. `false` if a log's columns changed while it was
    /// read: it is to be read again.
    pub(crate) fn end_window(&mut self, to: u64) -> bool {
        if self.win.changed {
            self.win.changed = false;
            self.win.taken.iter_mut().for_each(|t| *t = u64::MAX);
            return false;
        }
        let w = &mut self.win;
        w.recs.sort_unstable_by(|a, b| {
            cmp_time(&a.time, &b.time).then_with(|| a.stream.cmp(&b.stream)).then_with(|| a.seq.cmp(&b.seq))
        });
        let mut pre = NONE;
        let mut start = NONE;
        let mut last: Option<usize> = None;
        for (i, r) in w.recs.iter().enumerate() {
            let i = i as u32;
            let kind = match r.op {
                opc::PRE_IMAGE => {
                    pre = i;
                    continue;
                }
                opc::POST_IMAGE => {
                    if let Some(Item::Change { post, rec, .. }) = last.and_then(|l| self.items.get_mut(l)) {
                        let same = w.recs.get(*rec as usize).is_some_and(|c| c.time == r.time && c.stream == r.stream);
                        if same {
                            *post = i;
                        }
                    }
                    continue;
                }
                opc::RANGE_START_INCL | opc::RANGE_START_EXCL => {
                    start = i;
                    continue;
                }
                opc::UPDATE => ChangeKind::Update,
                opc::INSERT => ChangeKind::Insert,
                opc::ROW_DELETE => ChangeKind::RowDelete,
                opc::PARTITION_DELETE => ChangeKind::PartitionDelete,
                opc::RANGE_END_INCL | opc::RANGE_END_EXCL => {
                    let s = w.recs.get(start as usize).filter(|s| s.time == r.time && s.stream == r.stream);
                    ChangeKind::RangeDelete {
                        start_inclusive: s.is_none_or(|s| s.op == opc::RANGE_START_INCL),
                        end_inclusive: r.op == opc::RANGE_END_INCL,
                    }
                }
                _ => continue,
            };
            let p = if w.recs.get(pre as usize).is_some_and(|p| p.time == r.time && p.stream == r.stream) {
                pre
            } else {
                NONE
            };
            let s = match kind {
                ChangeKind::RangeDelete { .. } => w
                    .recs
                    .get(start as usize)
                    .filter(|s| s.time == r.time && s.stream == r.stream)
                    .map_or(NONE, |_| start),
                _ => NONE,
            };
            // A new write: the last one ended.
            if let Some(Item::Change { rec, .. }) = last.and_then(|l| self.items.get(l)) {
                if let Some(prev) = w.recs.get(*rec as usize) {
                    if prev.time != r.time {
                        self.items.push(Item::Commit { time: prev.time });
                    }
                }
            }
            pre = NONE;
            start = NONE;
            last = Some(self.items.len());
            self.items.push(Item::Change { kind, rec: i, pre: p, post: NONE, start: s });
        }
        if let Some(Item::Change { rec, .. }) = last.and_then(|l| self.items.get(l)) {
            if let Some(prev) = w.recs.get(*rec as usize) {
                self.items.push(Item::Commit { time: prev.time });
            }
        }
        self.after = max_at(to.saturating_sub(1));
        true
    }

    /// The next event of the window read.
    pub(crate) fn pop(&mut self) -> Option<Event<'_>> {
        let item = *self.items.get(self.pos)?;
        self.pos += 1;
        match item {
            Item::Commit { time } => Some(Event::Commit(Commit { time })),
            Item::Change { kind, rec, pre, post, start } => {
                let w = &self.win;
                let r = w.recs.get(rec as usize)?;
                let table = self.tables.get(r.table as usize)?;
                Some(Event::Change(Change {
                    kind,
                    table,
                    time: r.time,
                    row: w.row(rec)?,
                    pre: w.row(pre),
                    post: w.row(post),
                    start: w.row(start),
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeuuids() {
        let t = now_ticks();
        let (lo, hi) = (min_at(t), max_at(t));
        assert_eq!(ticks(&lo), t);
        assert_eq!(ticks(&hi), t);
        assert_eq!(lo.version(), 1);
        assert_eq!(cmp_time(&lo, &hi), Ordering::Less);
        let mid = Uuid::time_based(ticks_time(t));
        assert_eq!(cmp_time(&max_at(t + 1), &min_at(t + 2)), Ordering::Less);
        assert_eq!(cmp_time(&min_at(ticks(&mid)), &mid), Ordering::Less);
        assert_eq!(cmp_time(&mid, &max_at(ticks(&mid))), Ordering::Less);
        assert_eq!(ms_ticks(1000) - ms_ticks(0), 10_000_000);
        let p: CdcPosition = mid.to_string().parse().unwrap();
        assert_eq!(p.0, mid);
        assert!("00000000-0000-4000-8000-000000000000".parse::<CdcPosition>().is_err());
    }

    #[test]
    fn options() {
        assert!(CdcOptions::new(&[]).check().is_err());
        assert!(CdcOptions::new(&["nodot"]).check().is_err());
        let o = CdcOptions::new(&["ks.t"]);
        assert!(o.check().is_ok());
        let t = TableInfo::new(
            "ks",
            "t\"x",
            vec![
                ("c".into(), "clustering".into(), 0),
                ("p".into(), "partition_key".into(), 0),
                ("v".into(), "regular".into(), -1),
            ],
        )
        .unwrap();
        assert_eq!(
            t.read,
            "SELECT * FROM \"ks\".\"t\"\"x_scylla_cdc_log\" WHERE \"cdc$stream_id\" IN ? AND \"cdc$time\" > ? AND \"cdc$time\" < ?"
        );
        assert_eq!(t.partition, ["p"]);
        assert_eq!(t.clustering, ["c"]);
        assert!(TableInfo::new("ks", "t", vec![]).is_err());
    }

    /// Any order and mix of log rows pairs up without a panic: images with
    /// no change, ranges with no end, ops the log does not have.
    #[test]
    fn broken_logs_never_panic() {
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut rnd = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let mut s = CdcState::new(Vec::new(), Start::Beginning);
        for _ in 0..2000 {
            s.start_window();
            let n = rnd() % 40;
            for _ in 0..n {
                let r = rnd();
                let mut stream = [0u8; STREAM];
                stream[0] = (r % 3) as u8;
                s.win.recs.push(Rec {
                    table: (r >> 8) as u32 % 2,
                    stream,
                    time: min_at(GREGORIAN + (r >> 16) % 4),
                    seq: ((r >> 24) % 4) as i32,
                    op: ((r >> 32) % 12) as i8 - 1,
                    cells: ((r >> 40) % 8) as u32,
                });
            }
            assert!(s.end_window(GREGORIAN + 10));
            let mut commits = 0;
            while s.has_ready() {
                if let Some(Event::Commit(_)) = s.pop() {
                    commits += 1;
                }
            }
            let changes = s.items.iter().filter(|i| matches!(i, Item::Change { .. })).count();
            assert!(commits <= changes);
            assert_eq!(commits == 0, changes == 0);
        }
    }

    #[test]
    fn windows() {
        let mut s = CdcState::new(Vec::new(), Start::Beginning);
        assert_eq!(s.next_window(Duration::ZERO, Duration::from_secs(60)), None);
        let g1 = ms_ticks(1_000_000);
        let g2 = ms_ticks(2_000_000);
        s.gens = vec![g1, g2];
        // From the first generation's start, a window long.
        let (g, to) = s.next_window(Duration::ZERO, Duration::from_secs(60)).unwrap();
        assert_eq!((g, to), (g1, g1 + 600_000_000));
        // Up to the next generation, not past it.
        s.after = max_at(g2 - 10);
        let (g, to) = s.next_window(Duration::ZERO, Duration::from_secs(60)).unwrap();
        assert_eq!((g, to), (g1, g2));
        s.after = max_at(g2);
        let (g, _) = s.next_window(Duration::ZERO, Duration::from_secs(60)).unwrap();
        assert_eq!(g, g2);
        // Caught up with the present less the confidence window.
        s.after = max_at(now_ticks());
        assert_eq!(s.next_window(Duration::from_secs(30), Duration::from_secs(60)), None);
    }
}
