//! The binary log as a change data capture source.
//!
//! A connection becomes a binlog stream as a replica does: it registers with
//! the server and asks for every event from a file and position, or after a
//! GTID set. [`BinlogStream`](crate::BinlogStream) hands over what the
//! events say: transactions begin and commit, tables are mapped, rows are
//! inserted, updated and deleted, statements (DDL above all) run. Rows are
//! read in place from the event: once each table has been mapped, reading a
//! change allocates nothing.
//!
//! The account needs `REPLICATION SLAVE` (and `REPLICATION CLIENT` for
//! [`binlog_status`](crate::Conn::binlog_status)), and the server `log_bin`
//! with `binlog_format = ROW`. Column names come with the events when
//! `binlog_row_metadata = FULL`; otherwise the stream reads them from
//! `information_schema` on a second connection, once per table map.

mod crc32;
mod gtid;
mod value;

pub use dbio_core::cdc::{Op, Table};
pub use gtid::{Gtid, GtidSet, MariaDbGtid, MySqlGtid};
pub use value::{ColumnInfo, Date, DateTime, Decimal, FromValue, Json, Set, Time, Timestamp, Value, ty};

use crate::conn::Core;
use crate::error::{DbError, Error, Result};
use crate::proto::{ERR, OK};
use dbio_core::cdc::Position;
use dbio_core::connect::Connect;
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

const COM_BINLOG_DUMP: u8 = 0x12;
const COM_REGISTER_SLAVE: u8 = 0x15;
const COM_BINLOG_DUMP_GTID: u8 = 0x1e;
const HEADER: usize = 19;
/// MariaDB sends GTID events as they are, rather than rewritten as BEGIN.
const MARIADB_CAPABILITY_GTID: u32 = 4;
/// Table maps kept at once; a server that reopens tables often mints new
/// ids, and the oldest go when there are more.
const MAX_TABLES: usize = 4096;
const MAX_COLUMNS: usize = 4096;

// ---- positions ---------------------------------------------------------------

/// A place in the server's binary logs: a file and the offset of an event in
/// it, printed as `file:offset`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct BinlogPosition {
    /// The binary log file.
    pub file: String,
    /// The offset in it.
    pub pos: u64,
}

impl fmt::Display for BinlogPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.file, self.pos)
    }
}

impl std::str::FromStr for BinlogPosition {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let bad = || Error::Config("a binlog position is file:offset");
        let (file, pos) = s.rsplit_once(':').ok_or_else(bad)?;
        if file.is_empty() {
            return Err(bad());
        }
        Ok(BinlogPosition { file: file.into(), pos: pos.parse().map_err(|_| bad())? })
    }
}

impl Position for BinlogPosition {}
impl Position for GtidSet {}

/// A position lent by the stream, printed as `file:offset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PositionRef<'a> {
    /// The binary log file.
    pub file: &'a str,
    /// The offset in it.
    pub pos: u64,
}

impl<'a> PositionRef<'a> {
    /// The binary log file.
    pub fn file(&self) -> &'a str {
        self.file
    }
    /// The offset in it.
    pub fn pos(&self) -> u64 {
        self.pos
    }
    /// An owned copy.
    pub fn to_owned(&self) -> BinlogPosition {
        BinlogPosition { file: self.file.into(), pos: self.pos }
    }
}

impl fmt::Display for PositionRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.file, self.pos)
    }
}

/// What `SHOW BINARY LOG STATUS` (`SHOW MASTER STATUS`) reports: where the
/// server is writing now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinlogStatus {
    /// The file and offset the next event goes to.
    pub position: BinlogPosition,
    /// MySQL's `gtid_executed`, or MariaDB's `gtid_binlog_pos`; empty
    /// without GTIDs.
    pub gtid_set: String,
}

// ---- options -----------------------------------------------------------------

/// Where a [`BinlogStream`](crate::BinlogStream) starts and how it behaves.
#[derive(Clone, Debug)]
pub struct BinlogOptions {
    pub(crate) server_id: u32,
    pub(crate) start: Start,
    pub(crate) heartbeat: Duration,
    pub(crate) server_timeout: Duration,
    pub(crate) lookup_names: bool,
    pub(crate) non_blocking: bool,
}

#[derive(Clone, Debug)]
pub(crate) enum Start {
    Oldest,
    Now,
    At(BinlogPosition),
    After(GtidSet),
}

impl BinlogOptions {
    /// A stream that replicates as `server_id`, which must be non-zero and
    /// differ from the server's and every other replica's (a server ends
    /// the older of two streams with the same id). It starts where the
    /// server is writing now.
    pub fn new(server_id: u32) -> Self {
        Self {
            server_id,
            start: Start::Now,
            heartbeat: Duration::from_secs(10),
            server_timeout: Duration::from_secs(30),
            lookup_names: true,
            non_blocking: false,
        }
    }

    /// Starts at an event of a binary log file, as a [`Commit::position`]
    /// gave it before.
    pub fn position(&mut self, pos: BinlogPosition) -> &mut Self {
        self.start = Start::At(pos);
        self
    }

    /// Starts after these transactions instead: a GTID set from
    /// [`BinlogStream::gtid_set`](crate::BinlogStream::gtid_set), MySQL's
    /// with `gtid_mode = ON`, or MariaDB's.
    pub fn after_gtids(&mut self, set: GtidSet) -> &mut Self {
        self.start = Start::After(set);
        self
    }

    /// Starts at the oldest binary log the server keeps.
    pub fn from_oldest(&mut self) -> &mut Self {
        self.start = Start::Oldest;
        self
    }

    /// How often an idle server sends a heartbeat. Ten seconds by default.
    pub fn heartbeat(&mut self, d: Duration) -> &mut Self {
        self.heartbeat = d.max(Duration::from_millis(1));
        self
    }

    /// How long the server may send nothing, heartbeats included, before
    /// the stream gives up on it. Thirty seconds by default; keep it longer
    /// than the heartbeat.
    pub fn server_timeout(&mut self, d: Duration) -> &mut Self {
        self.server_timeout = d.max(Duration::from_millis(10));
        self
    }

    /// Whether to read column names and keys from `information_schema`,
    /// on a second connection, when the log does not carry them
    /// (`binlog_row_metadata` other than `FULL`). On by default. The names
    /// are the table's as it is now.
    pub fn lookup_column_names(&mut self, on: bool) -> &mut Self {
        self.lookup_names = on;
        self
    }

    /// Ends the stream at the end of the last binary log rather than
    /// waiting for more: [`BinlogStream::next`](crate::BinlogStream::next)
    /// then returns [`Event::End`] there.
    pub fn non_blocking(&mut self, on: bool) -> &mut Self {
        self.non_blocking = on;
        self
    }
}

// ---- tables --------------------------------------------------------------------

/// A table as a table map event describes it.
#[derive(Debug, Clone)]
pub struct TableMap {
    id: u64,
    schema: Box<str>,
    name: Box<str>,
    columns: Box<[ColumnInfo]>,
    named: bool,
    /// Whether `information_schema` was asked already: a table whose columns
    /// no longer match it is asked once, not on every map.
    looked_up: bool,
    /// The event's body, to tell a repeated map from a changed one.
    raw: Box<[u8]>,
}

impl TableMap {
    /// The server's id for the table, valid until the table is reopened.
    pub fn id(&self) -> u64 {
        self.id
    }
    /// The database.
    pub fn schema(&self) -> &str {
        &self.schema
    }
    /// The table's name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The database and name as a [`Table`].
    pub fn table(&self) -> Table<'_> {
        Table { database: &self.schema, schema: "", table: &self.name }
    }
    /// The columns, in order.
    pub fn columns(&self) -> &[ColumnInfo] {
        &self.columns
    }
    /// Whether the columns have names.
    pub fn has_names(&self) -> bool {
        self.named
    }
    fn index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| &*c.name == name)
    }
}

/// A column position or name.
pub trait ColumnIndex {
    /// The position, if there is such a column.
    fn index(&self, t: &TableMap) -> Option<usize>;
}

impl ColumnIndex for usize {
    fn index(&self, t: &TableMap) -> Option<usize> {
        (*self < t.columns.len()).then_some(*self)
    }
}

impl ColumnIndex for &str {
    fn index(&self, t: &TableMap) -> Option<usize> {
        t.index(self)
    }
}

/// A reader over an event's fields; the first read past the end sets
/// `bad`, after which every read returns zero.
struct R<'a> {
    b: &'a [u8],
    bad: bool,
}

impl<'a> R<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, bad: false }
    }
    fn take(&mut self, n: usize) -> &'a [u8] {
        if self.bad || n > self.b.len() {
            self.bad = true;
            self.b = &[];
            return &[];
        }
        let (h, t) = self.b.split_at(n);
        self.b = t;
        h
    }
    fn uint(&mut self, n: usize) -> u64 {
        self.take(n).iter().rev().fold(0u64, |v, &c| v << 8 | u64::from(c))
    }
    fn u8(&mut self) -> u8 {
        self.uint(1) as u8
    }
    fn u16(&mut self) -> u16 {
        self.uint(2) as u16
    }
    fn u32(&mut self) -> u32 {
        self.uint(4) as u32
    }
    fn u64(&mut self) -> u64 {
        self.uint(8)
    }
    fn lenenc(&mut self) -> u64 {
        match self.u8() {
            0xfc => self.uint(2),
            0xfd => self.uint(3),
            0xfe => self.uint(8),
            0xfb | 0xff => {
                self.bad = true;
                0
            }
            c => u64::from(c),
        }
    }
    /// A count of things of at least `min` bytes each, refused if the rest
    /// cannot hold them.
    fn count(&mut self, min: usize) -> usize {
        let n = self.lenenc();
        if self.bad || n > (self.b.len() / min.max(1)) as u64 {
            self.bad = true;
            return 0;
        }
        n as usize
    }
    fn lenenc_bytes(&mut self) -> &'a [u8] {
        let n = self.lenenc();
        if n > self.b.len() as u64 {
            self.bad = true;
            return &[];
        }
        self.take(n as usize)
    }
    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.b)
    }
}

fn text(b: &[u8]) -> Box<str> {
    String::from_utf8_lossy(b).into()
}

fn malformed() -> Error {
    Error::Protocol("binlog event malformed")
}

/// Unpacks a STRING column's metadata into its real type and length.
fn string_type(meta: u16) -> (u8, u16) {
    let (b0, b1) = ((meta >> 8) as u8, meta as u8);
    if b0 & 0x30 != 0x30 {
        (b0 | 0x30, u16::from(b1) | u16::from((b0 & 0x30) ^ 0x30) << 4)
    } else {
        (b0, u16::from(b1))
    }
}

fn parse_table_map(body: &[u8], id_len: usize) -> Result<TableMap> {
    let mut r = R::new(body);
    let id = r.uint(id_len);
    let _flags = r.u16();
    let n = r.u8() as usize;
    let schema = text(r.take(n));
    r.u8();
    let n = r.u8() as usize;
    let name = text(r.take(n));
    r.u8();
    let n = r.count(1);
    if r.bad || n > MAX_COLUMNS {
        return Err(malformed());
    }
    let types = r.take(n);
    let mut meta = R::new(r.lenenc_bytes());
    let nulls = r.take(n.div_ceil(8));
    if r.bad {
        return Err(malformed());
    }
    let mut columns: Vec<ColumnInfo> = Vec::with_capacity(n);
    for (i, &t) in types.iter().enumerate() {
        let mut c = ColumnInfo { ty: t, ..Default::default() };
        match value::meta_len(t) {
            1 => c.meta = u16::from(meta.u8()),
            2 => {
                let p = meta.take(2);
                if let [a, b] = *p {
                    if matches!(t, ty::STRING | ty::ENUM | ty::SET) {
                        (c.ty, c.meta) = string_type(u16::from(a) << 8 | u16::from(b));
                    } else {
                        c.meta = u16::from_le_bytes([a, b]);
                    }
                }
            }
            _ => {}
        }
        c.nullable = nulls.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0);
        columns.push(c);
    }
    if meta.bad {
        return Err(malformed());
    }
    let named = optional_metadata(&mut columns, r.rest())?;
    Ok(TableMap { id, schema, name, columns: columns.into(), named, looked_up: false, raw: body.into() })
}

/// Reads the optional metadata at the end of a table map; returns whether
/// it named the columns.
fn optional_metadata(cols: &mut [ColumnInfo], b: &[u8]) -> Result<bool> {
    let mut r = R::new(b);
    let mut named = false;
    while !r.b.is_empty() {
        let kind = r.u8();
        let mut f = R::new(r.lenenc_bytes());
        if r.bad {
            return Err(malformed());
        }
        match kind {
            // Signedness: a bit per numeric column, high bit first.
            1 => {
                for (bit, c) in cols.iter_mut().filter(|c| value::numeric(c.ty)).enumerate() {
                    let byte = f.b.get(bit / 8).ok_or_else(malformed)?;
                    c.unsigned = byte & (0x80 >> (bit % 8)) != 0;
                }
            }
            // Default charset, then exceptions by place among those covered.
            2 | 10 => {
                let want: fn(&ColumnInfo) -> bool =
                    if kind == 2 { |c| value::character(c.ty) } else { |c| matches!(c.ty, ty::ENUM | ty::SET) };
                let def = f.lenenc();
                for c in cols.iter_mut().filter(|c| want(c)) {
                    c.collation = def;
                }
                while !f.b.is_empty() && !f.bad {
                    let (i, cs) = (f.lenenc(), f.lenenc());
                    let c = cols.iter_mut().filter(|c| want(c)).nth(i as usize).ok_or_else(malformed)?;
                    c.collation = cs;
                }
            }
            3 | 11 => {
                let want: fn(&ColumnInfo) -> bool =
                    if kind == 3 { |c| value::character(c.ty) } else { |c| matches!(c.ty, ty::ENUM | ty::SET) };
                for c in cols.iter_mut().filter(|c| want(c)) {
                    c.collation = f.lenenc();
                }
            }
            4 => {
                for c in cols.iter_mut() {
                    let n = f.lenenc() as usize;
                    c.name = text(f.take(n));
                }
                named = !f.bad;
            }
            5 | 6 => {
                let want = if kind == 5 { ty::SET } else { ty::ENUM };
                for c in cols.iter_mut().filter(|c| c.ty == want) {
                    let n = f.count(1);
                    let mut labels = Vec::with_capacity(n);
                    for _ in 0..n {
                        let len = f.lenenc() as usize;
                        labels.push(text(f.take(len)));
                    }
                    c.labels = labels.into();
                }
            }
            8 | 9 => {
                while !f.b.is_empty() && !f.bad {
                    let i = f.lenenc() as usize;
                    if kind == 9 {
                        f.lenenc();
                    }
                    cols.get_mut(i).ok_or_else(malformed)?.key = true;
                }
            }
            12 => {
                for (i, c) in cols.iter_mut().enumerate() {
                    let byte = f.b.get(i / 8).ok_or_else(malformed)?;
                    c.invisible = byte & (0x80 >> (i % 8)) == 0;
                }
            }
            // Geometry types and kinds this reader does not know are skipped:
            // the format is built to be read that way.
            _ => {}
        }
        if f.bad {
            return Err(malformed());
        }
    }
    Ok(named)
}

// ---- events ------------------------------------------------------------------

/// A transaction beginning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Begin {
    /// Its GTID, when the server uses them.
    pub gtid: Option<Gtid>,
}

/// A statement the log carries as text: DDL above all.
#[derive(Clone, Copy, Debug)]
pub struct Query<'a> {
    /// The default database it ran in, where an unqualified name is.
    pub schema: &'a str,
    /// The statement.
    pub query: &'a str,
    /// Its error code; 0 for a statement that succeeded.
    pub error_code: u16,
}

/// A transaction, or a statement outside one, ending: every change of it
/// has been delivered.
#[derive(Clone, Copy, Debug)]
pub struct Commit<'a> {
    /// The XID that committed it, for a transactional table.
    pub xid: Option<u64>,
    /// Its GTID, when the server uses them.
    pub gtid: Option<Gtid>,
    file: &'a str,
    pos: u64,
}

impl<'a> Commit<'a> {
    /// Where a new stream resumes after this transaction: what to save, as
    /// `file:offset`, to give [`BinlogOptions::position`].
    pub fn position(&self) -> PositionRef<'a> {
        PositionRef { file: self.file, pos: self.pos }
    }
}

#[derive(Clone, Copy, Debug)]
struct Cell {
    /// 0 left out of the image, 1 NULL, 2 a value.
    kind: u8,
    start: u32,
    len: u32,
}

const NO_IMAGE: u32 = u32::MAX;

/// One row of a rows event, before or after the change.
#[derive(Clone, Copy)]
pub struct Image<'a> {
    data: &'a [u8],
    cells: &'a [Cell],
    table: &'a TableMap,
}

impl fmt::Debug for Image<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut l = f.debug_list();
        for i in 0..self.len() {
            match self.value(i) {
                Ok(Some(v)) => l.entry(&format_args!("{v}")),
                Ok(None) => l.entry(&format_args!("<missing>")),
                Err(_) => l.entry(&format_args!("<malformed>")),
            };
        }
        l.finish()
    }
}

impl<'a> Image<'a> {
    /// The number of columns.
    pub fn len(&self) -> usize {
        self.cells.len()
    }
    /// Whether the table has no columns.
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }
    /// The table.
    pub fn table(&self) -> &'a TableMap {
        self.table
    }
    /// Whether column `i` was left out of the image (`binlog_row_image`
    /// `MINIMAL` or `NOBLOB`). Left out is not NULL.
    pub fn is_missing(&self, i: usize) -> bool {
        self.cells.get(i).is_some_and(|c| c.kind == 0)
    }
    /// Whether column `i` is NULL.
    pub fn is_null(&self, i: usize) -> bool {
        self.cells.get(i).is_some_and(|c| c.kind == 1)
    }
    /// The value of column `i`: `None` if the image left it out.
    pub fn value(&self, i: usize) -> Result<Option<Value<'a>>> {
        let (Some(cell), Some(col)) = (self.cells.get(i), self.table.columns.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        match cell.kind {
            0 => Ok(None),
            1 => Ok(Some(Value::Null)),
            _ => {
                let raw = self
                    .data
                    .get(cell.start as usize..cell.start as usize + cell.len as usize)
                    .ok_or_else(malformed)?;
                value::decode(col, raw).map(Some)
            }
        }
    }
    /// Column `idx`, by position or name, converted. A column the image
    /// left out is an error; see [`is_missing`](Self::is_missing).
    pub fn get<T: FromValue<'a>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        let i = idx.index(self.table).ok_or_else(|| Error::ColumnNotFound)?;
        let col = self.table.columns.get(i).ok_or_else(|| Error::ColumnNotFound)?;
        match self.value(i)? {
            Some(v) => T::from_value(col, v),
            None => Err(Error::conversion(col.ty, std::any::type_name::<T>(), "column left out of the row image")),
        }
    }
}

/// One changed row.
#[derive(Clone, Copy, Debug)]
pub struct RowChange<'a> {
    /// `Insert`, `Update` or `Delete`.
    pub op: Op,
    /// The row before: for an update and a delete.
    pub before: Option<Image<'a>>,
    /// The row after: for an insert and an update.
    pub after: Option<Image<'a>>,
}

/// The rows one event changed in one table.
#[derive(Clone, Copy)]
pub struct Rows<'a> {
    op: Op,
    table: &'a TableMap,
    data: &'a [u8],
    cells: &'a [Cell],
    rows: &'a [(u32, u32)],
    gtid: Option<Gtid>,
}

impl fmt::Debug for Rows<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rows")
            .field("op", &self.op)
            .field("table", &self.table.table())
            .field("rows", &self.rows.len())
            .finish()
    }
}

impl<'a> Rows<'a> {
    /// `Insert`, `Update` or `Delete`.
    pub fn op(&self) -> Op {
        self.op
    }
    /// The table.
    pub fn table(&self) -> &'a TableMap {
        self.table
    }
    /// The transaction's GTID, when the server uses them.
    pub fn gtid(&self) -> Option<Gtid> {
        self.gtid
    }
    /// How many rows changed.
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    /// Whether no row changed.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    fn image(&self, start: u32) -> Option<Image<'a>> {
        if start == NO_IMAGE {
            return None;
        }
        let n = self.table.columns.len();
        let s = start as usize;
        Some(Image { data: self.data, cells: self.cells.get(s..s + n)?, table: self.table })
    }
    /// The changed rows, in order.
    pub fn iter(&self) -> impl Iterator<Item = RowChange<'a>> + 'a {
        let me = *self;
        self.rows.iter().map(move |&(b, a)| RowChange { op: me.op, before: me.image(b), after: me.image(a) })
    }
}

/// What a [`BinlogStream`](crate::BinlogStream) reads next.
#[derive(Clone, Copy, Debug)]
pub enum Event<'a> {
    /// The stream is now in binary log `file`, at `position`.
    Rotate {
        /// The file.
        file: &'a str,
        /// The offset.
        position: u64,
    },
    /// A transaction begins.
    Begin(Begin),
    /// A table is mapped before rows that change it.
    Table(&'a TableMap),
    /// Rows changed.
    Rows(Rows<'a>),
    /// A statement: DDL, or a change to a table under
    /// `binlog_format = STATEMENT`.
    Query(Query<'a>),
    /// A transaction, or a statement outside one, committed.
    Commit(Commit<'a>),
    /// The server is up to date and idle.
    Heartbeat,
    /// The end of the last binary log, for a non-blocking stream.
    End,
}

// ---- the stream's state ------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Checksum {
    Undefined,
    Off,
    Crc32,
}

/// What the stream keeps between events.
pub(crate) struct BinlogState {
    checksum: Checksum,
    post_header: Vec<u8>,
    tables: HashMap<u64, TableMap>,
    /// The file the stream is in.
    file: String,
    /// Where the last transaction ended, and its file.
    committed_file: String,
    committed_pos: u64,
    in_txn: bool,
    gtids: GtidSet,
    pending_gtid: Option<Gtid>,
    current_gtid: Option<Gtid>,
    /// A Commit owed after a statement that was a transaction of its own.
    commit_owed: bool,
    cells: Vec<Cell>,
    rows: Vec<(u32, u32)>,
    server_timeout: Duration,
    last_recv: Instant,
    /// The event just read: where its body sits in the read buffer.
    body: (usize, usize),
    /// A second connection that reads column names, if asked for.
    pub(crate) names: Option<NameLookup>,
}

/// One column as `information_schema` describes it.
pub(crate) struct LookedUp {
    name: String,
    key: bool,
    column_type: String,
    collation: Option<u64>,
}

/// Column names and keys from `information_schema`, per table.
pub(crate) struct NameLookup {
    pub(crate) config: crate::config::Config,
}

/// What the last event turned out to be, before it is lent out.
enum Ready {
    Rotate,
    Begin,
    Table(u64),
    Rows(Op, u64),
    Query { schema: (usize, usize), query: (usize, usize), error_code: u16 },
    Commit(Option<u64>),
    Heartbeat,
    End,
}

impl BinlogState {
    fn new(opts: &BinlogOptions, start: &BinlogPosition, gtids: GtidSet) -> Self {
        Self {
            checksum: Checksum::Undefined,
            post_header: Vec::new(),
            tables: HashMap::new(),
            file: start.file.clone(),
            committed_file: start.file.clone(),
            committed_pos: start.pos,
            in_txn: false,
            gtids,
            pending_gtid: None,
            current_gtid: None,
            commit_owed: false,
            cells: Vec::with_capacity(64),
            rows: Vec::with_capacity(16),
            server_timeout: opts.server_timeout,
            last_recv: Instant::now(),
            body: (0, 0),
            names: None,
        }
    }

    pub(crate) fn position(&self) -> PositionRef<'_> {
        PositionRef { file: &self.committed_file, pos: self.committed_pos }
    }

    pub(crate) fn gtid_set(&self) -> &GtidSet {
        &self.gtids
    }

    pub(crate) fn table(&self, id: u64) -> Option<&TableMap> {
        self.tables.get(&id)
    }

    fn post_header_len(&self, t: u8) -> Option<usize> {
        if t == 0 {
            return None;
        }
        self.post_header.get(t as usize - 1).map(|&n| n as usize)
    }

    /// How many bytes a table id takes: 4 before MySQL 5.1.4, else 6.
    fn id_len(&self, t: u8) -> usize {
        if self.post_header_len(t) == Some(6) { 4 } else { 6 }
    }

    fn end_transaction(&mut self, log_pos: u32) {
        self.in_txn = false;
        if log_pos != 0 {
            if self.committed_file != self.file {
                self.committed_file.clear();
                self.committed_file.push_str(&self.file);
            }
            self.committed_pos = u64::from(log_pos);
        }
        if let Some(g) = self.pending_gtid.take() {
            self.gtids.add(g);
        }
    }

    /// Reads up to the next event; `None` once `deadline` passes.
    pub(crate) async fn next<'a, S: Connect>(
        &'a mut self,
        core: &'a mut Core<S>,
        deadline: Option<Instant>,
    ) -> Result<Option<Event<'a>>> {
        let ready = loop {
            if core.io.interrupted {
                core.broken = true;
            }
            if core.broken {
                return Err(Error::Closed);
            }
            if self.commit_owed {
                self.commit_owed = false;
                break Ready::Commit(None);
            }
            match self.step(core, deadline).await {
                Ok(Some(r)) => break r,
                Ok(None) => {
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        return Ok(None);
                    }
                }
                Err(e) => {
                    if e.is_fatal() || matches!(e, Error::Db(_)) {
                        core.broken = true;
                        core.io.stream.shutdown();
                    }
                    return Err(e);
                }
            }
        };
        if let Ready::Table(id) = ready {
            if self.names.is_some() && self.tables.get(&id).is_some_and(|t| !t.named && !t.looked_up) {
                self.fill_names::<S>(id).await?;
            }
        }
        let (s, e) = self.body;
        let body = core.io.body(s, e);
        let gtid = self.current_gtid;
        Ok(Some(match ready {
            Ready::Rotate => Event::Rotate { file: &self.file, position: self.committed_pos },
            Ready::Begin => Event::Begin(Begin { gtid }),
            Ready::Table(id) => Event::Table(self.tables.get(&id).ok_or_else(malformed)?),
            Ready::Rows(op, id) => Event::Rows(Rows {
                op,
                table: self.tables.get(&id).ok_or_else(malformed)?,
                data: body,
                cells: &self.cells,
                rows: &self.rows,
                gtid,
            }),
            Ready::Query { schema, query, error_code } => {
                let s = body.get(schema.0..schema.1).unwrap_or_default();
                let q = body.get(query.0..query.1).unwrap_or_default();
                Event::Query(Query {
                    schema: std::str::from_utf8(s).map_err(|_| Error::Protocol("schema name not UTF-8"))?,
                    query: std::str::from_utf8(q).map_err(|_| Error::Protocol("statement not UTF-8"))?,
                    error_code,
                })
            }
            Ready::Commit(xid) => {
                Event::Commit(Commit { xid, gtid, file: &self.committed_file, pos: self.committed_pos })
            }
            Ready::Heartbeat => Event::Heartbeat,
            Ready::End => Event::End,
        }))
    }

    /// Reads one packet; `None` when it yields no event or the wait ends.
    async fn step<S: Connect>(&mut self, core: &mut Core<S>, deadline: Option<Instant>) -> Result<Option<Ready>> {
        let now = Instant::now();
        let silent = now.duration_since(self.last_recv);
        if silent >= self.server_timeout {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the server sent nothing, not even a heartbeat",
            )));
        }
        let mut wait = self.server_timeout - silent;
        if let Some(d) = deadline {
            wait = wait.min(d.saturating_duration_since(now));
        }
        // Wait for a packet's header with the bound: a timeout there
        // consumes nothing. The rest of the packet is read under the
        // server timeout, past which the stream is given up.
        core.io.stream.set_timeout(Some(wait.max(Duration::from_millis(1))))?;
        let r = core.io.wait_header().await;
        if let Err(e) = r {
            core.io.stream.set_timeout(core.config.io_timeout)?;
            return match e {
                Error::Io(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    core.io.interrupted = false;
                    Ok(None)
                }
                e => Err(e),
            };
        }
        core.io.stream.set_timeout(Some(self.server_timeout))?;
        let r = core.io.read_packet().await;
        core.io.stream.set_timeout(core.config.io_timeout)?;
        let (s, e) = r?;
        self.last_recv = Instant::now();
        let p = core.io.body(s, e);
        match p.first() {
            Some(&OK) => {}
            Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
            Some(&0xfe) if p.len() < 9 => return Ok(Some(Ready::End)),
            _ => return Err(Error::Protocol("unexpected packet in the binlog stream")),
        }
        // The event, after the OK byte.
        let (es, ee) = (s + 1, e);
        let ev = core.io.body(es, ee);
        if ev.len() < HEADER {
            return Err(malformed());
        }
        let mut h = R::new(ev);
        let _timestamp = h.u32();
        let ty = h.u8();
        let server_id = h.u32();
        let size = h.u32() as usize;
        let log_pos = h.u32();
        if h.bad || size != ev.len() {
            return Err(malformed());
        }
        if ty == 15 {
            self.format_description(ev)?;
            return Ok(None);
        }
        let mut end = ee;
        match self.checksum {
            Checksum::Crc32 => {
                if !verify(ev) {
                    return Err(Error::Protocol("binlog event checksum mismatch"));
                }
                end -= 4;
            }
            Checksum::Undefined => {
                // The Rotate the server makes up before the format
                // description carries a checksum if the stream does.
                if ev.len() >= HEADER + 4 && verify(ev) {
                    end -= 4;
                }
            }
            Checksum::Off => {}
        }
        let bs = es + HEADER;
        self.body = (bs, end);
        let body = core.io.body(bs, end);
        self.event(ty, log_pos, server_id, body)
    }

    fn format_description(&mut self, ev: &[u8]) -> Result<()> {
        let body = ev.get(HEADER..).unwrap_or_default();
        if body.len() < 57 {
            return Err(malformed());
        }
        let mut r = R::new(body);
        let version = r.u16();
        let server = r.take(50);
        let _created = r.u32();
        let header_len = r.u8();
        if r.bad || version != 4 || header_len as usize != HEADER {
            return Err(malformed());
        }
        let mut lengths = r.rest();
        let mut checksum = Checksum::Off;
        if checksum_aware(server) {
            let n = lengths.len().checked_sub(5).ok_or_else(malformed)?;
            checksum = match lengths.get(n) {
                Some(0) => Checksum::Off,
                Some(1) => Checksum::Crc32,
                _ => return Err(Error::Protocol("unknown binlog checksum algorithm")),
            };
            lengths = lengths.get(..n).unwrap_or_default();
            if checksum == Checksum::Crc32 && !verify(ev) {
                return Err(Error::Protocol("binlog event checksum mismatch"));
            }
        }
        self.post_header.clear();
        self.post_header.extend_from_slice(lengths);
        self.checksum = checksum;
        Ok(())
    }

    fn event(&mut self, ty: u8, log_pos: u32, server_id: u32, body: &[u8]) -> Result<Option<Ready>> {
        match ty {
            // Rotate
            4 => {
                let mut r = R::new(body);
                let pos = r.u64();
                if r.bad {
                    return Err(malformed());
                }
                let name = r.rest();
                self.file.clear();
                self.file.push_str(&String::from_utf8_lossy(name));
                if !self.in_txn {
                    self.committed_file.clear();
                    self.committed_file.push_str(&self.file);
                    self.committed_pos = pos;
                }
                Ok(Some(Ready::Rotate))
            }
            // Query
            2 => {
                let post = self.post_header_len(2).unwrap_or(13);
                let mut r = R::new(body);
                let _thread = r.u32();
                let _exec = r.u32();
                let schema_len = r.u8() as usize;
                let error_code = r.u16();
                let status_len = if post >= 13 { r.u16() as usize } else { 0 };
                r.take(post.saturating_sub(13));
                r.take(status_len);
                let schema_start = body.len() - r.b.len();
                r.take(schema_len);
                r.u8();
                if r.bad {
                    return Err(malformed());
                }
                let query_start = body.len() - r.b.len();
                let q = trim(body.get(query_start..).unwrap_or_default());
                if q.eq_ignore_ascii_case(b"BEGIN") || starts_with_ci(q, b"XA START") {
                    self.in_txn = true;
                    self.current_gtid = self.pending_gtid;
                    return Ok(Some(Ready::Begin));
                }
                if q.eq_ignore_ascii_case(b"COMMIT")
                    || q.eq_ignore_ascii_case(b"ROLLBACK")
                    || starts_with_ci(q, b"XA PREPARE")
                {
                    self.end_transaction(log_pos);
                    return Ok(Some(Ready::Commit(None)));
                }
                if !self.in_txn {
                    // A statement outside a transaction, DDL above all, is a
                    // transaction of its own: its Commit follows.
                    self.current_gtid = self.pending_gtid;
                    self.end_transaction(log_pos);
                    self.commit_owed = true;
                }
                Ok(Some(Ready::Query {
                    schema: (schema_start, schema_start + schema_len),
                    query: (query_start, body.len()),
                    error_code,
                }))
            }
            // XID
            16 => {
                let mut r = R::new(body);
                let xid = r.u64();
                if r.bad {
                    return Err(malformed());
                }
                self.end_transaction(log_pos);
                Ok(Some(Ready::Commit(Some(xid))))
            }
            // XA prepare
            38 => {
                self.end_transaction(log_pos);
                Ok(Some(Ready::Commit(None)))
            }
            // Table map
            19 => {
                let id_len = self.id_len(19);
                let id = R::new(body).uint(id_len);
                let same = self.tables.get(&id).is_some_and(|t| *t.raw == *body);
                if !same {
                    let t = parse_table_map(body, id_len)?;
                    if self.tables.len() >= MAX_TABLES {
                        self.tables.clear();
                    }
                    self.tables.insert(id, t);
                }
                Ok(Some(Ready::Table(id)))
            }
            23 | 30 => self.rows(Op::Insert, ty, body),
            24 | 31 => self.rows(Op::Update, ty, body),
            25 | 32 => self.rows(Op::Delete, ty, body),
            // MySQL GTID and anonymous GTID
            33 | 34 => {
                let mut r = R::new(body);
                let _flags = r.u8();
                let sid: [u8; 16] = r.take(16).try_into().unwrap_or([0; 16]);
                let gno = r.u64() as i64;
                if r.bad {
                    return Err(malformed());
                }
                self.pending_gtid = (ty == 33).then_some(Gtid::MySql(MySqlGtid { sid, gno }));
                Ok(None)
            }
            // MariaDB GTID
            162 => {
                let mut r = R::new(body);
                let sequence = r.u64();
                let domain = r.u32();
                let flags = r.u8();
                if r.bad {
                    return Err(malformed());
                }
                let g = Gtid::MariaDb(MariaDbGtid { domain, server_id, sequence });
                self.pending_gtid = Some(g);
                if flags & 0x01 == 0 {
                    // A transaction: no BEGIN query follows with this capability.
                    self.in_txn = true;
                    self.current_gtid = Some(g);
                    return Ok(Some(Ready::Begin));
                }
                Ok(None)
            }
            27 | 41 => Ok(Some(Ready::Heartbeat)),
            // Compressed and partial events this reader cannot decode.
            20..=22 | 39 | 40 | 165..=172 => Err(Error::Protocol(
                "binlog event type not supported (transaction compression, compressed or partial rows): turn it off on the server",
            )),
            _ => Ok(None),
        }
    }

    fn rows(&mut self, op: Op, ty: u8, body: &[u8]) -> Result<Option<Ready>> {
        let mut r = R::new(body);
        let id = r.uint(self.id_len(ty));
        let _flags = r.u16();
        if ty >= 30 {
            let extra = r.u16() as usize;
            if extra < 2 {
                return Err(malformed());
            }
            r.take(extra - 2);
        }
        let n = r.lenenc();
        if r.bad || n > MAX_COLUMNS as u64 {
            return Err(malformed());
        }
        let n = n as usize;
        let t = self.tables.get(&id).ok_or(Error::Protocol("rows for a table the stream never mapped"))?;
        if n != t.columns.len() {
            return Err(malformed());
        }
        let present_before = r.take(n.div_ceil(8));
        let present_after = if op == Op::Update { r.take(n.div_ceil(8)) } else { present_before };
        if r.bad {
            return Err(malformed());
        }
        self.cells.clear();
        self.rows.clear();
        let base = body.len() - r.b.len();
        let mut at = base;
        while at < body.len() {
            let before_at = at;
            let img = |present: &[u8], at: &mut usize, cells: &mut Vec<Cell>| -> Result<u32> {
                let start = u32::try_from(cells.len()).map_err(|_| malformed())?;
                read_image(t, present, body, at, cells)?;
                Ok(start)
            };
            let row = match op {
                Op::Insert => (NO_IMAGE, img(present_after, &mut at, &mut self.cells)?),
                Op::Delete => (img(present_before, &mut at, &mut self.cells)?, NO_IMAGE),
                _ => {
                    let b = img(present_before, &mut at, &mut self.cells)?;
                    (b, img(present_after, &mut at, &mut self.cells)?)
                }
            };
            if at == before_at {
                // An image of no columns takes no bytes: what remains would
                // be read as rows for ever.
                return Err(malformed());
            }
            self.rows.push(row);
        }
        Ok(Some(Ready::Rows(op, id)))
    }

    /// Looks up names for a table map without them, if a lookup is set.
    pub(crate) async fn fill_names<S: Connect>(&mut self, id: u64) -> Result<()> {
        let Some(lookup) = &self.names else { return Ok(()) };
        let Some(t) = self.tables.get(&id) else { return Ok(()) };
        if t.named || t.looked_up {
            return Ok(());
        }
        let (schema, name) = (t.schema.to_string(), t.name.to_string());
        let mut conn = Core::<S>::connect_config(&lookup.config).await?;
        let r = conn.column_names(&schema, &name).await;
        let _ = conn.close().await;
        let cols = r?;
        if let Some(t) = self.tables.get_mut(&id) {
            t.looked_up = true;
            if cols.len() == t.columns.len() {
                for (c, l) in t.columns.iter_mut().zip(cols) {
                    c.name = l.name.into();
                    c.key = l.key;
                    if value::numeric(c.ty) {
                        c.unsigned = l.column_type.contains("unsigned");
                    }
                    if matches!(c.ty, ty::ENUM | ty::SET) && c.labels.is_empty() {
                        c.labels = labels(&l.column_type);
                    }
                    if value::character(c.ty) && c.collation == 0 {
                        c.collation = l.collation.unwrap_or(0);
                    }
                }
                t.named = true;
            }
        }
        Ok(())
    }
}

/// The labels of an `enum('a','b')` or `set(...)` column type, with `''`
/// unescaped.
fn labels(column_type: &str) -> Box<[Box<str>]> {
    let Some(open) = column_type.find('(') else { return Box::default() };
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quoted = false;
    let mut chars = column_type.get(open + 1..).unwrap_or_default().chars().peekable();
    while let Some(ch) = chars.next() {
        match (quoted, ch) {
            (false, '\'') => quoted = true,
            (false, ')') => break,
            (false, _) => {}
            (true, '\'') if chars.peek() == Some(&'\'') => {
                chars.next();
                cur.push('\'');
            }
            (true, '\'') => {
                quoted = false;
                out.push(std::mem::take(&mut cur).into_boxed_str());
            }
            (true, c) => cur.push(c),
        }
    }
    out.into()
}

/// Reads one row image at `*at`: a NULL bitmap over the present columns,
/// then each present non-NULL value.
fn read_image(t: &TableMap, present: &[u8], body: &[u8], at: &mut usize, cells: &mut Vec<Cell>) -> Result<()> {
    let count: usize = present.iter().map(|b| b.count_ones() as usize).sum();
    let nulls = body.get(*at..*at + count.div_ceil(8)).ok_or_else(malformed)?;
    *at += nulls.len();
    let mut j = 0usize;
    for (i, c) in t.columns.iter().enumerate() {
        if present.get(i / 8).is_none_or(|b| b & (1 << (i % 8)) == 0) {
            cells.push(Cell { kind: 0, start: 0, len: 0 });
            continue;
        }
        let is_null = nulls.get(j / 8).is_some_and(|b| b & (1 << (j % 8)) != 0);
        j += 1;
        if is_null {
            cells.push(Cell { kind: 1, start: 0, len: 0 });
            continue;
        }
        let rest = body.get(*at..).ok_or_else(malformed)?;
        let n = value::value_len(c, rest).ok_or_else(malformed)?;
        cells.push(Cell {
            kind: 2,
            start: u32::try_from(*at).map_err(|_| malformed())?,
            len: u32::try_from(n).map_err(|_| malformed())?,
        });
        *at += n;
    }
    Ok(())
}

fn verify(ev: &[u8]) -> bool {
    let Some(n) = ev.len().checked_sub(4) else { return false };
    let (data, sum) = ev.split_at(n);
    sum.try_into().is_ok_and(|s: [u8; 4]| crc32::crc32(data) == u32::from_le_bytes(s))
}

/// Whether a server of this version writes the checksum algorithm into its
/// format description: MySQL 5.6.1 and later, every MariaDB that matters.
fn checksum_aware(version: &[u8]) -> bool {
    let v = std::str::from_utf8(version).unwrap_or("").trim_end_matches('\0');
    let mut parts = [0u32; 3];
    for (i, f) in v.splitn(3, '.').enumerate().take(3) {
        let digits: String = f.chars().take_while(char::is_ascii_digit).collect();
        if let Some(p) = parts.get_mut(i) {
            *p = digits.parse().unwrap_or(0);
        }
    }
    match (parts[0], parts[1]) {
        (a, _) if a != 5 => a > 5,
        (_, b) if b != 6 => b > 6,
        _ => parts[2] >= 1,
    }
}

fn trim(b: &[u8]) -> &[u8] {
    let s = b.iter().position(|c| !c.is_ascii_whitespace()).unwrap_or(b.len());
    let e = b.iter().rposition(|c| !c.is_ascii_whitespace()).map_or(s, |e| e + 1);
    b.get(s..e).unwrap_or_default()
}

fn starts_with_ci(b: &[u8], p: &[u8]) -> bool {
    b.get(..p.len()).is_some_and(|h| h.eq_ignore_ascii_case(p))
}

// ---- commands on the connection ----------------------------------------------

impl<S: Connect> Core<S> {
    /// Runs a text statement, discarding any rows.
    pub(crate) async fn exec_text(&mut self, sql: &str) -> Result<()> {
        if let crate::conn::Head::Rows = self.run_text(sql).await? {
            let mut rows = crate::conn::RawRows::new(self, crate::conn::Source::Text);
            rows.finish().await?;
        }
        Ok(())
    }

    /// Runs a text query and returns its first row's values as text.
    pub(crate) async fn text_row(&mut self, sql: &str) -> Result<Option<Vec<Option<String>>>> {
        let mut out = None;
        if let crate::conn::Head::Rows = self.run_text(sql).await? {
            let mut rows = crate::conn::RawRows::new(self, crate::conn::Source::Text);
            while let Some(row) = rows.next().await? {
                if out.is_none() {
                    let mut v = Vec::with_capacity(row.len());
                    for i in 0..row.len() {
                        v.push(row.raw(i).map(|b| String::from_utf8_lossy(b).into_owned()));
                    }
                    out = Some(v);
                }
            }
        }
        Ok(out)
    }

    pub(crate) async fn binlog_status(&mut self) -> Result<BinlogStatus> {
        let row = match self.text_row("SHOW BINARY LOG STATUS").await {
            Ok(r) => r,
            // Before MySQL 8.2, and MariaDB before 10.5.2.
            Err(Error::Db(_)) => self.text_row("SHOW MASTER STATUS").await?,
            Err(e) => return Err(e),
        };
        let row = row.ok_or(Error::Config("the server has no binary log: turn log_bin on"))?;
        let col = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
        let mut gtid_set = col(4);
        if self.is_mariadb() {
            gtid_set = self
                .text_row("SELECT @@global.gtid_binlog_pos")
                .await?
                .and_then(|r| r.into_iter().next().flatten())
                .unwrap_or_default();
        }
        Ok(BinlogStatus {
            position: BinlogPosition { file: col(0), pos: col(1).parse().unwrap_or(4) },
            gtid_set: gtid_set.split_whitespace().collect(),
        })
    }

    /// The columns of `schema.table` from `information_schema`.
    pub(crate) async fn column_names(&mut self, schema: &str, table: &str) -> Result<Vec<LookedUp>> {
        // A collation MariaDB 11 names but does not list (uca1400) falls
        // back to its character set's default: text either way. A column
        // with no character set is binary.
        let sql = "SELECT c.COLUMN_NAME, c.COLUMN_KEY, c.COLUMN_TYPE, c.CHARACTER_SET_NAME, COALESCE(co.ID, cd.ID) \
                   FROM information_schema.COLUMNS c \
                   LEFT JOIN information_schema.COLLATIONS co ON co.COLLATION_NAME = c.COLLATION_NAME \
                   LEFT JOIN information_schema.COLLATIONS cd \
                     ON cd.CHARACTER_SET_NAME = c.CHARACTER_SET_NAME AND cd.IS_DEFAULT = 'Yes' \
                   WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? ORDER BY c.ORDINAL_POSITION";
        type Row = (String, String, String, Option<String>, Option<u64>);
        let rows: Vec<Row> = self.query_all(crate::conn::StatementRef::Sql(sql), &(schema, table)).await?;
        Ok(rows
            .into_iter()
            .map(|(name, k, column_type, charset, id)| LookedUp {
                name,
                key: k == "PRI",
                column_type,
                collation: if charset.is_none() { Some(value::BINARY_COLLATION) } else { id },
            })
            .collect())
    }

    /// Registers as a replica and starts the dump.
    pub(crate) async fn start_binlog(&mut self, opts: &BinlogOptions) -> Result<BinlogState> {
        if opts.server_id == 0 {
            return Err(Error::Config("a binlog stream needs a non-zero server id"));
        }
        let mariadb = self.is_mariadb();
        let mut now_set = None;
        let (start, gtids) = match &opts.start {
            Start::Oldest => (BinlogPosition { file: String::new(), pos: 4 }, None),
            Start::At(p) => (p.clone(), None),
            Start::After(set) => {
                if !set.is_empty() && set.is_mariadb() != mariadb {
                    return Err(Error::Config("the GTID set is not in the server's form"));
                }
                (BinlogPosition::default(), Some(set.clone()))
            }
            Start::Now => {
                let st = self.binlog_status().await?;
                // What the server has written so far, so that the stream's
                // set names every transaction before its next one.
                let set = st.gtid_set.parse::<GtidSet>().unwrap_or_default();
                now_set = Some(set);
                (st.position, None)
            }
        };
        if gtids.is_none() && start.pos > u64::from(u32::MAX) {
            return Err(Error::Config("a binlog position must be below 4 GiB"));
        }
        let ns = opts.heartbeat.as_nanos().min(u128::from(u32::MAX) * 1_000_000_000);
        let mut setup = format!(
            "SET @master_binlog_checksum = @@global.binlog_checksum, @source_binlog_checksum = @@global.binlog_checksum, \
             @master_heartbeat_period = {ns}, @source_heartbeat_period = {ns}"
        );
        if mariadb {
            setup.push_str(&format!(", @mariadb_slave_capability = {MARIADB_CAPABILITY_GTID}"));
            if let Some(set) = &gtids {
                // Digits, dashes and commas, as GtidSet prints it.
                setup.push_str(&format!(
                    ", @slave_connect_state = '{set}', @slave_gtid_strict_mode = 0, @slave_gtid_ignore_duplicates = 0"
                ));
            }
        }
        self.exec_text(&setup).await?;

        // COM_REGISTER_SLAVE.
        self.check().await?;
        let at = self.io.begin();
        let w = &mut self.io.wbuf;
        w.push(COM_REGISTER_SLAVE);
        w.extend_from_slice(&opts.server_id.to_le_bytes());
        w.extend_from_slice(&[0, 0, 0]); // hostname, user, password: empty
        w.extend_from_slice(&0u16.to_le_bytes()); // port
        w.extend_from_slice(&0u32.to_le_bytes()); // rank
        w.extend_from_slice(&0u32.to_le_bytes()); // master id
        self.io.finish(at, 0);
        self.send(0).await?;
        let (s, e) = self.recv().await?;
        let p = self.io.body(s, e);
        match p.first() {
            Some(&OK) => {}
            Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
            _ => return Err(self.fatal(Error::Protocol("unexpected reply to COM_REGISTER_SLAVE"))),
        }

        let flags: u16 = if opts.non_blocking { 1 } else { 0 };
        let at = self.io.begin();
        match (&gtids, mariadb) {
            (Some(set), false) => {
                let w = &mut self.io.wbuf;
                w.push(COM_BINLOG_DUMP_GTID);
                w.extend_from_slice(&(flags | 0x04).to_le_bytes());
                w.extend_from_slice(&opts.server_id.to_le_bytes());
                w.extend_from_slice(&0u32.to_le_bytes()); // no file name
                w.extend_from_slice(&4u64.to_le_bytes());
                w.extend_from_slice(&(set.encoded_len() as u32).to_le_bytes());
                set.encode(w);
            }
            _ => {
                // MariaDB with GTIDs starts from @slave_connect_state.
                let (file, pos) = if gtids.is_some() { ("", 4) } else { (start.file.as_str(), start.pos.max(4)) };
                let w = &mut self.io.wbuf;
                w.push(COM_BINLOG_DUMP);
                w.extend_from_slice(&(pos as u32).to_le_bytes());
                w.extend_from_slice(&flags.to_le_bytes());
                w.extend_from_slice(&opts.server_id.to_le_bytes());
                w.extend_from_slice(file.as_bytes());
            }
        }
        self.io.finish(at, 0);
        self.send(0).await?;
        let mut st = BinlogState::new(opts, &start, gtids.or(now_set).unwrap_or_default());
        if opts.lookup_names {
            st.names = Some(NameLookup { config: (*self.config).clone() });
        }
        // From here the connection carries the stream alone.
        self.pending_begin = false;
        Ok(st)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions() {
        let p: BinlogPosition = "mysql-bin.000003:1234".parse().unwrap();
        assert_eq!(p, BinlogPosition { file: "mysql-bin.000003".into(), pos: 1234 });
        assert_eq!(p.to_string(), "mysql-bin.000003:1234");
        assert!(":1".parse::<BinlogPosition>().is_err());
        assert!("f:x".parse::<BinlogPosition>().is_err());
    }

    #[test]
    fn versions() {
        assert!(checksum_aware(b"8.4.0"));
        assert!(checksum_aware(b"10.11.14-MariaDB-log\0\0"));
        assert!(checksum_aware(b"5.6.1"));
        assert!(!checksum_aware(b"5.6.0"));
        assert!(!checksum_aware(b"5.5.62"));
    }

    #[test]
    fn enum_labels() {
        let l = labels("enum('red','it''s','a,b')");
        assert_eq!(&*l, &["red".into(), "it's".into(), "a,b".into()] as &[Box<str>]);
        assert!(labels("int").is_empty());
        assert!(labels("set(").is_empty());
    }

    #[test]
    fn string_types() {
        assert_eq!(string_type(0xfe << 8 | 40), (ty::STRING, 40));
        assert_eq!(string_type(0xf7 << 8 | 1), (ty::ENUM, 1));
        // CHAR(255) in utf8mb4: 1020 bytes, two bits folded into the type.
        let (t, len) = string_type(0xce << 8 | 0xfc);
        assert_eq!((t, len), (ty::STRING, 1020));
    }

    fn table_map() -> Vec<u8> {
        let mut b = vec![];
        b.extend_from_slice(&[7, 0, 0, 0, 0, 0]); // id
        b.extend_from_slice(&[1, 0]); // flags
        b.push(2);
        b.extend_from_slice(b"db\0");
        b.push(1);
        b.extend_from_slice(b"t\0");
        b.push(2); // columns
        b.extend_from_slice(&[ty::LONG, ty::VARCHAR]);
        b.push(2); // metadata length
        b.extend_from_slice(&40u16.to_le_bytes());
        b.push(0b10); // nullable: column 1
        // Optional metadata: names.
        b.push(4);
        b.push(6);
        b.extend_from_slice(&[2, b'i', b'd', 2, b'n', b'm']);
        b
    }

    #[test]
    fn table_maps_and_rows() {
        let mut st = BinlogState::new(&BinlogOptions::new(1), &BinlogPosition::default(), GtidSet::new());
        let tm = table_map();
        assert!(matches!(st.event(19, 100, 1, &tm).unwrap(), Some(Ready::Table(7))));
        let t = st.table(7).unwrap();
        assert!(t.has_names());
        assert_eq!(t.columns()[1].name(), "nm");
        assert_eq!(t.table().to_string(), "db.t");

        // WRITE_ROWS v2: two rows, (5, "ab") and (6, NULL).
        let mut b = vec![7, 0, 0, 0, 0, 0, 1, 0, 2, 0, 2, 0b11];
        b.extend_from_slice(&[0]);
        b.extend_from_slice(&5i32.to_le_bytes());
        b.extend_from_slice(&[2, b'a', b'b']);
        b.extend_from_slice(&[0b10]);
        b.extend_from_slice(&6i32.to_le_bytes());
        assert!(matches!(st.event(30, 200, 1, &b).unwrap(), Some(Ready::Rows(Op::Insert, 7))));
        let rows = Rows {
            op: Op::Insert,
            table: st.table(7).unwrap(),
            data: &b,
            cells: &st.cells,
            rows: &st.rows,
            gtid: None,
        };
        let got: Vec<(i32, Option<String>)> = rows
            .iter()
            .map(|r| {
                let a = r.after.unwrap();
                (a.get("id").unwrap(), a.get::<Option<String>, _>(1).unwrap())
            })
            .collect();
        assert_eq!(got, vec![(5, Some("ab".into())), (6, None)]);

        // A truncated row fails, never panics.
        assert!(st.event(30, 200, 1, &b[..b.len() - 2]).is_err());
        // Rows for an unmapped table fail.
        let mut b2 = b.clone();
        b2[0] = 9;
        assert!(st.event(30, 200, 1, &b2).is_err());
    }

    #[test]
    fn transactions_and_positions() {
        let mut st =
            BinlogState::new(&BinlogOptions::new(1), &BinlogPosition { file: "f.1".into(), pos: 4 }, GtidSet::new());
        let sid = [1u8; 16];
        let mut g = vec![1];
        g.extend_from_slice(&sid);
        g.extend_from_slice(&5i64.to_le_bytes());
        assert!(st.event(33, 0, 1, &g).unwrap().is_none());
        let mut q = vec![0u8; 13];
        q[8] = 0; // schema length
        q.push(0);
        q.extend_from_slice(b"BEGIN");
        assert!(matches!(st.event(2, 300, 1, &q).unwrap(), Some(Ready::Begin)));
        assert!(st.in_txn);
        assert!(matches!(st.event(16, 400, 1, &9u64.to_le_bytes()).unwrap(), Some(Ready::Commit(Some(9)))));
        assert_eq!(st.position().to_string(), "f.1:400");
        assert_eq!(st.gtid_set().to_string(), "01010101-0101-0101-0101-010101010101:5");
    }
}
