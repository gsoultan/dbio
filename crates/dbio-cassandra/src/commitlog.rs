//! Change data capture from Apache Cassandra's commit log.
//!
//! Cassandra 4.0 and later, with `cdc_enabled: true`, link each commit log
//! segment that holds a write to a table `WITH cdc = true` into the node's
//! `cdc_raw` directory, beside an index file that says how far the segment
//! is synced. A [`CommitLogStream`](crate::CommitLogStream) reads those
//! segments in order, as far as they are synced, and decodes their
//! mutations against the schema it reads from `system_schema` over its
//! connection, and again when a segment names a table or column it does
//! not know.
//!
//! It runs where it can read the node's `cdc_raw`, one stream per node.
//! Every replica of a write logs it, so a cluster's changes are read from
//! each node and arrive once per replica: a consumer that needs each write
//! once drops the copies, by key and write time.
//!
//! Each partition's update in a mutation gives its changes in order: the
//! partition's deletion is an [`Op::Delete`] of its key, a range deletion an
//! [`Op::Delete`] with its clustering bounds
//! ([`range_start`](LogChange::range_start),
//! [`range_end`](LogChange::range_end)), a static row's write an
//! [`Op::Update`], and a row an [`Op::Insert`] when the write set its
//! primary key's liveness (an `INSERT`), an [`Op::Update`] otherwise, or an
//! [`Op::Delete`] when it deleted the row. A change carries the columns
//! written ([`get`](LogChange::get)) and those set to null
//! ([`is_removed`](LogChange::is_removed)); for a collection or a
//! user-defined type that is not frozen, the elements or fields the write
//! added, or the whole value when it replaced it. The commit log has no
//! before image.
//!
//! After a mutation's changes comes a [`LogCommit`] whose
//! [`position`](LogCommit::position), the segment, the section and the
//! offset after the mutation, is what to save:
//! [`CommitLogOptions::after`] resumes after it.
//! [`ack`](crate::CommitLogStream::ack) removes the segments before a
//! position, with [`CommitLogOptions::delete_acked`]: Cassandra stops
//! taking writes to tables with CDC on once `cdc_raw` reaches
//! `cdc_total_space`, so something must.
//!
//! Segments compressed with LZ4, Snappy or Deflate are read; encrypted ones
//! are not. Once warm, reading a change allocates nothing.

use crate::codec::{arr2, arr4, crc_ints, crc32, snappy};
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::meta::{PRIMITIVES, Type};
use crate::types::{FromCql, List, Uuid, read_uvint};
use dbio_core::connect::Connect;
use dbio_core::zlib::inflate as inflate_zlib;
use std::fmt;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use dbio_core::cdc::{Op, Table};

const MIN_VERSION: i32 = 6;
const MAX_VERSION: i32 = 8;
/// What a mutation's encoding stats count timestamps from: 2015-09-22, in
/// microseconds.
const TIMESTAMP_EPOCH: i64 = 1_442_880_000 * 1_000_000;
/// A section's uncompressed length past this is refused.
const MAX_SECTION: usize = 1 << 30;
/// Read bytes already handed on are dropped from the front of the buffer
/// once there are more than this.
const KEEP: usize = 1 << 20;

const SEGMENT: Error = Error::Protocol("a malformed commit log segment");
const MUTATION: Error = Error::Protocol("a malformed commit log mutation");

// ---- positions --------------------------------------------------------------

/// Where a commit log stream stands: the segment's id, the offset of the
/// section's sync marker, and the offset just past the mutation in the
/// section, uncompressed. Its text is `segment:section:end`, as caduceus
/// writes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommitLogPosition {
    /// The segment's id.
    pub segment: i64,
    /// The section's marker offset.
    pub section: u32,
    /// The end of the mutation in the section.
    pub end: u32,
}

impl fmt::Display for CommitLogPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.segment, self.section, self.end)
    }
}

impl std::str::FromStr for CommitLogPosition {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        const BAD: Error = Error::Usage("a commit log position is segment:section:end");
        let mut it = s.split(':');
        let (Some(a), Some(b), Some(c), None) = (it.next(), it.next(), it.next(), it.next()) else { return Err(BAD) };
        let segment: i64 = a.parse().map_err(|_| BAD)?;
        if segment <= 0 {
            return Err(BAD);
        }
        Ok(CommitLogPosition { segment, section: b.parse().map_err(|_| BAD)?, end: c.parse().map_err(|_| BAD)? })
    }
}

impl dbio_core::cdc::Position for CommitLogPosition {}

// ---- options ------------------------------------------------------------------

/// What a [`CommitLogStream`](crate::CommitLogStream) reads.
#[derive(Clone, Debug)]
pub struct CommitLogOptions {
    pub(crate) dir: PathBuf,
    pub(crate) tables: Vec<String>,
    pub(crate) after: Option<CommitLogPosition>,
    pub(crate) poll: Duration,
    pub(crate) delete: bool,
}

impl CommitLogOptions {
    /// Reads the segments in `dir`, the node's `cdc_raw_directory`, from
    /// the oldest, for every table with CDC on.
    pub fn new(dir: impl AsRef<Path>) -> Self {
        CommitLogOptions {
            dir: dir.as_ref().to_path_buf(),
            tables: Vec::new(),
            after: None,
            poll: Duration::from_secs(1),
            delete: false,
        }
    }

    /// Reads only these tables, as `keyspace.table` or `keyspace.*`, of
    /// those with CDC on. A segment holds other tables' writes too, which
    /// are passed over.
    pub fn tables(&mut self, tables: &[&str]) -> &mut Self {
        self.tables = tables.iter().map(|t| (*t).to_owned()).collect();
        self
    }

    /// Resumes after a [`LogCommit::position`].
    pub fn after(&mut self, position: CommitLogPosition) -> &mut Self {
        self.after = Some(position);
        self
    }

    /// How long to wait when everything synced is read: a second by
    /// default, between 1 ms and an hour.
    pub fn poll_interval(&mut self, d: Duration) -> &mut Self {
        self.poll = d.clamp(Duration::from_millis(1), Duration::from_secs(3600));
        self
    }

    /// Lets [`ack`](crate::CommitLogStream::ack) remove the segments
    /// before the position it is given, and their index files.
    pub fn delete_acked(&mut self) -> &mut Self {
        self.delete = true;
        self
    }

    fn check(&self) -> Result<()> {
        if self.dir.as_os_str().is_empty() {
            return Err(Error::Usage("a commit log stream needs the cdc_raw directory"));
        }
        if self.tables.iter().any(|t| !t.split_once('.').is_some_and(|(k, n)| !k.is_empty() && !n.is_empty())) {
            return Err(Error::Usage("a table to read is keyspace.table or keyspace.*"));
        }
        Ok(())
    }

    fn wants(&self, keyspace: &str, table: &str) -> bool {
        self.tables.is_empty()
            || self
                .tables
                .iter()
                .any(|t| t.split_once('.').is_some_and(|(k, n)| k == keyspace && (n == "*" || n == table)))
    }
}

// ---- the schema -------------------------------------------------------------------

/// The tables of the cluster, as reading mutations needs them.
#[derive(Debug, Default)]
pub(crate) struct Schema {
    /// By id.
    tables: Vec<LogTable>,
}

#[derive(Debug)]
struct LogTable {
    id: [u8; 16],
    keyspace: String,
    name: String,
    cdc: bool,
    wanted: bool,
    cols: Vec<LogColumn>,
    /// The column indexes by name.
    by_name: Vec<u16>,
    partition: Vec<u16>,
    clustering: Vec<u16>,
}

#[derive(Debug)]
struct LogColumn {
    name: String,
    /// The type, encoded as the protocol writes it.
    ty: Vec<u8>,
    /// A collection or user-defined type that is not frozen: a cell per
    /// element or field.
    complex: bool,
    /// The length of a value of a fixed-size type, which has no length
    /// before it.
    fixed: Option<usize>,
    dropped: bool,
}

impl LogTable {
    fn column(&self, name: &[u8]) -> Option<u16> {
        let cols = &self.cols;
        self.by_name
            .binary_search_by(|&i| cols.get(usize::from(i)).map_or(&[][..], |c| c.name.as_bytes()).cmp(name))
            .ok()
            .and_then(|k| self.by_name.get(k).copied())
    }

    fn col(&self, i: u16) -> Option<&LogColumn> {
        self.cols.get(usize::from(i))
    }
}

impl Schema {
    fn table(&self, id: &[u8]) -> Option<(u32, &LogTable)> {
        let k = self.tables.binary_search_by(|t| t.id[..].cmp(id)).ok()?;
        Some((k as u32, self.tables.get(k)?))
    }

    /// Refuses a table named that is not there or has CDC off.
    pub(crate) fn check(&self, opts: &CommitLogOptions) -> Result<()> {
        for t in &opts.tables {
            let Some((ks, name)) = t.split_once('.') else { continue };
            if name == "*" {
                continue;
            }
            match self.tables.iter().find(|x| x.keyspace == ks && x.name == name) {
                None => return Err(Error::Usage("a table to read does not exist")),
                Some(x) if !x.cdc => return Err(Error::Usage("a table to read does not have cdc = true")),
                Some(_) => {}
            }
        }
        Ok(())
    }
}

/// A user-defined type as `system_schema.types` gives it.
struct UdtDef {
    keyspace: String,
    name: String,
    fields: Vec<String>,
    types: Vec<String>,
}

impl<S: Connect> Core<S> {
    /// Reads the tables, their columns and the user-defined types from
    /// `system_schema`.
    pub(crate) async fn log_schema(&mut self, opts: &CommitLogOptions) -> Result<Schema> {
        let mut udts = Vec::new();
        self.for_each(
            "SELECT keyspace_name, type_name, field_names, field_types FROM system_schema.types",
            &(),
            |row| {
                let names: List<'_, &str> = row.get(2)?;
                let types: List<'_, &str> = row.get(3)?;
                udts.push(UdtDef {
                    keyspace: row.get::<&str, _>(0)?.to_owned(),
                    name: row.get::<&str, _>(1)?.to_owned(),
                    fields: names.map(|n| n.map(str::to_owned)).collect::<Result<_>>()?,
                    types: types.map(|n| n.map(str::to_owned)).collect::<Result<_>>()?,
                });
                Ok(())
            },
        )
        .await?;
        let mut tables = Vec::new();
        self.for_each("SELECT keyspace_name, table_name, id, cdc FROM system_schema.tables", &(), |row| {
            let keyspace: &str = row.get(0)?;
            let name: &str = row.get(1)?;
            let id: Uuid = row.get(2)?;
            let cdc: Option<bool> = row.get(3)?;
            tables.push(LogTable {
                id: id.0,
                keyspace: keyspace.to_owned(),
                name: name.to_owned(),
                cdc: cdc == Some(true),
                wanted: cdc == Some(true) && opts.wants(keyspace, name),
                cols: Vec::new(),
                by_name: Vec::new(),
                partition: Vec::new(),
                clustering: Vec::new(),
            });
            Ok(())
        })
        .await?;
        tables.sort_unstable_by(|a, b| (&a.keyspace, &a.name).cmp(&(&b.keyspace, &b.name)));
        // Keys by position, to order afterwards.
        let mut keys: Vec<(usize, u8, i32, u16)> = Vec::new();
        self.for_each(
            "SELECT keyspace_name, table_name, column_name, kind, position, type FROM system_schema.columns",
            &(),
            |row| {
                let ks: &str = row.get(0)?;
                let table: &str = row.get(1)?;
                let Ok(k) = tables.binary_search_by(|t| (t.keyspace.as_str(), t.name.as_str()).cmp(&(ks, table)))
                else {
                    return Ok(());
                };
                let Some(t) = tables.get_mut(k) else { return Ok(()) };
                let col = new_column(row.get(2)?, row.get(5)?, ks, &udts)?;
                let i = t.cols.len() as u16;
                match row.get::<&str, _>(3)? {
                    "partition_key" => keys.push((k, 0, row.get(4)?, i)),
                    "clustering" => keys.push((k, 1, row.get(4)?, i)),
                    _ => {}
                }
                t.cols.push(col);
                Ok(())
            },
        )
        .await?;
        self.for_each(
            "SELECT keyspace_name, table_name, column_name, type FROM system_schema.dropped_columns",
            &(),
            |row| {
                let ks: &str = row.get(0)?;
                let table: &str = row.get(1)?;
                let name: &str = row.get(2)?;
                let Ok(k) = tables.binary_search_by(|t| (t.keyspace.as_str(), t.name.as_str()).cmp(&(ks, table)))
                else {
                    return Ok(());
                };
                let Some(t) = tables.get_mut(k) else { return Ok(()) };
                if t.cols.iter().any(|c| c.name == name) {
                    return Ok(());
                }
                // A dropped column's type has its user-defined types written as
                // tuples, so it parses without them.
                if let Ok(mut c) = new_column(name, row.get(3)?, ks, &udts) {
                    c.dropped = true;
                    t.cols.push(c);
                }
                Ok(())
            },
        )
        .await?;
        keys.sort_unstable();
        for (k, kind, _, i) in keys {
            if let Some(t) = tables.get_mut(k) {
                if kind == 0 { t.partition.push(i) } else { t.clustering.push(i) }
            }
        }
        for t in &mut tables {
            let mut by: Vec<u16> = (0..t.cols.len() as u16).collect();
            by.sort_unstable_by(|&a, &b| {
                let n = |i: u16| t.cols.get(usize::from(i)).map_or("", |c| c.name.as_str());
                n(a).cmp(n(b))
            });
            t.by_name = by;
        }
        tables.sort_unstable_by_key(|t| t.id);
        Ok(Schema { tables })
    }
}

// ---- CQL types, as system_schema writes them ----------------------------------------

fn new_column(name: &str, ty: &str, keyspace: &str, udts: &[UdtDef]) -> Result<LogColumn> {
    let mut p = TypeParser { s: ty.as_bytes(), i: 0, keyspace, udts };
    let mut enc = Vec::new();
    let frozen = p.parse(&mut enc, 0)?;
    p.space();
    if p.i != p.s.len() {
        return Err(BAD_TYPE);
    }
    let id = type_id(&enc);
    let complex = !frozen && matches!(id, 0x20 | 0x21 | 0x22 | 0x30);
    let fixed = if complex { None } else { fixed_len(&enc) };
    Ok(LogColumn { name: name.to_owned(), ty: enc, complex, fixed, dropped: false })
}

const BAD_TYPE: Error = Error::Protocol("a column type in system_schema that cannot be read");
const DURATION_CLASS: &str = "org.apache.cassandra.db.marshal.DurationType";
const MARSHAL: &str = "org.apache.cassandra.db.marshal.";

fn type_id(enc: &[u8]) -> u16 {
    match enc {
        [a, b, ..] => u16::from_be_bytes([*a, *b]),
        _ => 0,
    }
}

/// The length of a value Cassandra stores without one, as
/// `AbstractType.valueLengthIfFixed` gives it.
fn fixed_len(enc: &[u8]) -> Option<usize> {
    match type_id(enc) {
        0x04 => Some(1),
        0x08 | 0x09 => Some(4),
        0x02 | 0x07 | 0x0b => Some(8),
        0x0c | 0x0f => Some(16),
        0 => {
            let ty = Type::of(enc);
            let (elem, dim) = ty.vector()?;
            Some(fixed_len(elem.bytes())? * dim)
        }
        _ => None,
    }
}

fn put_string(out: &mut Vec<u8>, s: &[u8]) -> Result<()> {
    let n = u16::try_from(s.len()).map_err(|_| BAD_TYPE)?;
    out.extend_from_slice(&n.to_be_bytes());
    out.extend_from_slice(s);
    Ok(())
}

/// Parses a type as `system_schema.columns` writes it, such as
/// `frozen<map<text, list<int>>>`, into the protocol's encoding.
struct TypeParser<'s> {
    s: &'s [u8],
    i: usize,
    keyspace: &'s str,
    udts: &'s [UdtDef],
}

impl TypeParser<'_> {
    fn space(&mut self) {
        while self.s.get(self.i) == Some(&b' ') {
            self.i += 1;
        }
    }

    fn expect(&mut self, c: u8) -> Result<()> {
        self.space();
        if self.s.get(self.i) != Some(&c) {
            return Err(BAD_TYPE);
        }
        self.i += 1;
        Ok(())
    }

    fn ident(&mut self) -> Result<String> {
        self.space();
        if self.s.get(self.i) == Some(&b'"') {
            let mut out = Vec::new();
            self.i += 1;
            loop {
                match self.s.get(self.i) {
                    None => return Err(BAD_TYPE),
                    Some(b'"') if self.s.get(self.i + 1) == Some(&b'"') => {
                        out.push(b'"');
                        self.i += 2;
                    }
                    Some(b'"') => {
                        self.i += 1;
                        return String::from_utf8(out).map_err(|_| BAD_TYPE);
                    }
                    Some(&c) => {
                        out.push(c);
                        self.i += 1;
                    }
                }
            }
        }
        let start = self.i;
        while self.s.get(self.i).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'.') {
            self.i += 1;
        }
        let name = self.s.get(start..self.i).unwrap_or_default();
        if name.is_empty() {
            return Err(BAD_TYPE);
        }
        String::from_utf8(name.to_vec()).map_err(|_| BAD_TYPE)
    }

    /// Writes the type; whether it was frozen.
    fn parse(&mut self, out: &mut Vec<u8>, depth: u32) -> Result<bool> {
        if depth > 32 {
            return Err(BAD_TYPE);
        }
        self.space();
        if self.s.get(self.i) == Some(&b'\'') {
            let rest = self.s.get(self.i + 1..).unwrap_or_default();
            let end = rest.iter().position(|&c| c == b'\'').ok_or(BAD_TYPE)?;
            let class = rest.get(..end).unwrap_or_default();
            self.i += end + 2;
            if class == DURATION_CLASS.as_bytes() {
                out.extend_from_slice(&[0, 0x15]);
            } else {
                out.extend_from_slice(&[0, 0]);
                put_string(out, class)?;
            }
            return Ok(false);
        }
        let name = self.ident()?;
        let lower = name.to_ascii_lowercase();
        match lower.as_str() {
            "frozen" => {
                self.expect(b'<')?;
                self.parse(out, depth + 1)?;
                self.expect(b'>')?;
                return Ok(true);
            }
            "list" | "set" => {
                self.expect(b'<')?;
                out.extend_from_slice(&[0, if lower == "list" { 0x20 } else { 0x22 }]);
                self.parse(out, depth + 1)?;
                self.expect(b'>')?;
                return Ok(false);
            }
            "map" => {
                self.expect(b'<')?;
                out.extend_from_slice(&[0, 0x21]);
                self.parse(out, depth + 1)?;
                self.expect(b',')?;
                self.parse(out, depth + 1)?;
                self.expect(b'>')?;
                return Ok(false);
            }
            "tuple" => {
                self.expect(b'<')?;
                out.extend_from_slice(&[0, 0x31, 0, 0]);
                let at = out.len() - 2;
                let mut n = 0u16;
                loop {
                    self.parse(out, depth + 1)?;
                    n = n.checked_add(1).ok_or(BAD_TYPE)?;
                    self.space();
                    if self.s.get(self.i) == Some(&b',') {
                        self.i += 1;
                        continue;
                    }
                    break;
                }
                self.expect(b'>')?;
                if let Some(d) = out.get_mut(at..at + 2) {
                    d.copy_from_slice(&n.to_be_bytes());
                }
                return Ok(true);
            }
            "vector" => {
                self.expect(b'<')?;
                let mut elem = Vec::new();
                self.parse(&mut elem, depth + 1)?;
                self.expect(b',')?;
                self.space();
                let start = self.i;
                while self.s.get(self.i).is_some_and(u8::is_ascii_digit) {
                    self.i += 1;
                }
                let dim: usize = std::str::from_utf8(self.s.get(start..self.i).unwrap_or_default())
                    .ok()
                    .and_then(|d| d.parse().ok())
                    .filter(|&d| d > 0 && d <= 1 << 20)
                    .ok_or(BAD_TYPE)?;
                self.expect(b'>')?;
                let class = PRIMITIVES.iter().find(|(_, b)| b[..] == elem[..]).map(|(c, _)| *c).ok_or(BAD_TYPE)?;
                let text = format!("{MARSHAL}VectorType({MARSHAL}{class}, {dim})");
                out.extend_from_slice(&[0, 0]);
                put_string(out, text.as_bytes())?;
                return Ok(true);
            }
            _ => {}
        }
        let id = match lower.as_str() {
            "ascii" => 0x01,
            "bigint" => 0x02,
            "blob" => 0x03,
            "boolean" => 0x04,
            "counter" => 0x05,
            "decimal" => 0x06,
            "double" => 0x07,
            "float" => 0x08,
            "int" => 0x09,
            "timestamp" => 0x0b,
            "uuid" => 0x0c,
            "text" | "varchar" => 0x0d,
            "varint" => 0x0e,
            "timeuuid" => 0x0f,
            "inet" => 0x10,
            "date" => 0x11,
            "time" => 0x12,
            "smallint" => 0x13,
            "tinyint" => 0x14,
            "duration" => 0x15,
            _ => 0,
        };
        if id != 0 {
            out.extend_from_slice(&[0, id]);
            return Ok(false);
        }
        let (ks, ty) = match name.split_once('.') {
            Some((k, n)) => (k, n),
            None => (self.keyspace, name.as_str()),
        };
        let def = self.udts.iter().find(|u| u.keyspace == ks && u.name == ty).ok_or(BAD_TYPE)?;
        out.extend_from_slice(&[0, 0x30]);
        put_string(out, ks.as_bytes())?;
        put_string(out, ty.as_bytes())?;
        let n = def.fields.len().min(def.types.len());
        out.extend_from_slice(&u16::try_from(n).map_err(|_| BAD_TYPE)?.to_be_bytes());
        for (f, t) in def.fields.iter().zip(&def.types) {
            put_string(out, f.as_bytes())?;
            let mut sub = TypeParser { s: t.as_bytes(), i: 0, keyspace: ks, udts: self.udts };
            sub.parse(out, depth + 1)?;
        }
        Ok(false)
    }
}

// ---- reading a mutation ----------------------------------------------------------

/// A value: where it lies, in the section (`arena` false) or in the
/// stream's own buffer; `len` negative for null.
#[derive(Clone, Copy, Debug, Default)]
struct Val {
    arena: bool,
    start: u32,
    len: i32,
}

const NULL: Val = Val { arena: false, start: 0, len: -1 };

/// Reads a mutation in a section, keeping offsets.
struct Reader<'b> {
    b: &'b [u8],
    at: usize,
}

impl Reader<'_> {
    fn byte(&mut self) -> Result<u8> {
        let &c = self.b.get(self.at).ok_or(MUTATION)?;
        self.at += 1;
        Ok(c)
    }

    fn take(&mut self, n: usize) -> Result<Val> {
        if self.at + n > self.b.len() {
            return Err(MUTATION);
        }
        let v = Val { arena: false, start: self.at as u32, len: n as i32 };
        self.at += n;
        Ok(v)
    }

    fn u16(&mut self) -> Result<usize> {
        let v = self.take(2)?;
        let s = v.start as usize;
        let b = self.b.get(s..s + 2).ok_or(MUTATION)?;
        Ok(usize::from(u16::from_be_bytes(arr2(b))))
    }

    fn uvint(&mut self) -> Result<u64> {
        let mut rest = self.b.get(self.at..).ok_or(MUTATION)?;
        let before = rest.len();
        let v = read_uvint(&mut rest).ok_or(MUTATION)?;
        self.at += before - rest.len();
        Ok(v)
    }

    /// A count of things still to read, each at least a byte.
    fn count(&mut self) -> Result<usize> {
        let v = self.uvint()?;
        if v > (self.b.len() - self.at.min(self.b.len())) as u64 {
            return Err(MUTATION);
        }
        Ok(v as usize)
    }

    fn vbytes(&mut self) -> Result<Val> {
        let n = self.count()?;
        self.take(n)
    }

    fn value(&mut self, fixed: Option<usize>) -> Result<Val> {
        match fixed {
            Some(n) => self.take(n),
            None => self.vbytes(),
        }
    }

    fn bytes(&self, v: Val) -> &[u8] {
        self.b.get(v.start as usize..v.start as usize + v.len.max(0) as usize).unwrap_or_default()
    }

    fn timestamp(&mut self, base: i64) -> Result<i64> {
        Ok((self.uvint()? as i64).wrapping_add(base))
    }
}

/// The flags of an unfiltered row or marker.
const UF_END: u8 = 0x01;
const UF_MARKER: u8 = 0x02;
const UF_TIMESTAMP: u8 = 0x04;
const UF_TTL: u8 = 0x08;
const UF_DELETION: u8 = 0x10;
const UF_ALL_COLUMNS: u8 = 0x20;
const UF_COMPLEX_DELETION: u8 = 0x40;
const UF_EXTENSION: u8 = 0x80;

/// The flags of a cell.
const CELL_DELETED: u8 = 0x01;
const CELL_EXPIRING: u8 = 0x02;
const CELL_EMPTY: u8 = 0x04;
const CELL_ROW_TIMESTAMP: u8 = 0x08;
const CELL_ROW_TTL: u8 = 0x10;

/// The kinds of clustering bound a range tombstone marker has.
const EXCL_END: u8 = 0;
const INCL_START: u8 = 1;
const EXCL_END_INCL_START: u8 = 2;
const INCL_END_EXCL_START: u8 = 5;
const INCL_END: u8 = 6;
const EXCL_START: u8 = 7;

#[derive(Clone, Copy, Debug)]
struct Cell {
    col: u16,
    path: Val,
    value: Val,
    tombstone: bool,
}

/// A row of a partition's update, while it is read.
#[derive(Clone, Copy, Debug, Default)]
struct RowTmp {
    /// Its clustering values in `vals`.
    ck: (u32, u32),
    liveness: bool,
    deletion: bool,
    cells: (u32, u32),
    cleared: (u32, u32),
}

#[derive(Clone, Copy, Debug)]
struct MarkerTmp {
    kind: u8,
    vals: (u32, u32),
}

/// What kind of write a change is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LogKind {
    /// A row written or deleted.
    Row,
    /// The partition's static row written.
    Static,
    /// The whole partition deleted.
    Partition,
    /// A range of rows deleted.
    Range,
}

/// A change, while it waits to be handed on.
#[derive(Clone, Copy, Debug)]
struct Rec {
    op: Op,
    kind: LogKind,
    table: u32,
    /// The partition key's values, then the clustering's, in `vals`.
    key: (u32, u32),
    fields: (u32, u32),
    removed: (u32, u32),
    start: Option<(bool, (u32, u32))>,
    end: Option<(bool, (u32, u32))>,
    time: i64,
}

/// A column a change wrote, and its value.
#[derive(Clone, Copy, Debug)]
struct Field {
    col: u16,
    val: Val,
}

/// The buffers a mutation is decoded into, reused.
#[derive(Debug, Default)]
struct Decoded {
    recs: Vec<Rec>,
    vals: Vec<Val>,
    fields: Vec<Field>,
    removed: Vec<u16>,
    arena: Vec<u8>,
    // A partition's update while it is read.
    cells: Vec<Cell>,
    rows: Vec<RowTmp>,
    markers: Vec<MarkerTmp>,
    cleared: Vec<u16>,
    statics: Vec<u16>,
    regulars: Vec<u16>,
    subset: Vec<u16>,
    /// The table a mutation named that the schema does not have.
    unknown: Option<[u8; 16]>,
}

/// What decoding a mutation came to.
enum Outcome {
    Done,
    /// It names a table, or a column, the schema does not have.
    Unknown,
}

fn range(start: usize, end: usize) -> (u32, u32) {
    (start as u32, end as u32)
}

impl Decoded {
    fn clear(&mut self) {
        self.recs.clear();
        self.vals.clear();
        self.fields.clear();
        self.removed.clear();
        self.arena.clear();
    }

    /// Decodes a mutation into changes of the wanted tables.
    fn mutation(&mut self, b: &[u8], schema: &Schema) -> Result<Outcome> {
        self.clear();
        self.unknown = None;
        let mut r = Reader { b, at: 0 };
        let n = r.count()?;
        for _ in 0..n {
            let id = r.take(16)?;
            let Some((ti, t)) = schema.table(r.bytes(id)) else {
                self.unknown = r.bytes(id).try_into().ok();
                return Ok(Outcome::Unknown);
            };
            match self.partition(&mut r, ti, t)? {
                Outcome::Done => {}
                Outcome::Unknown => return Ok(Outcome::Unknown),
            }
        }
        Ok(Outcome::Done)
    }

    /// Reads a set of columns, by name.
    fn columns(r: &mut Reader<'_>, t: &LogTable, out: &mut Vec<u16>) -> Result<bool> {
        out.clear();
        let n = r.count()?;
        for _ in 0..n {
            let name = r.vbytes()?;
            match t.column(r.bytes(name)) {
                Some(i) => out.push(i),
                None => return Ok(false),
            }
        }
        Ok(true)
    }

    /// Reads `n` clustering values into `vals`, which carry a header of
    /// two bits per value for null and empty every 32 values.
    fn clustering(&mut self, r: &mut Reader<'_>, t: &LogTable, n: usize) -> Result<(u32, u32)> {
        if n > t.clustering.len() {
            return Err(MUTATION);
        }
        let start = self.vals.len();
        let mut header = 0u64;
        for i in 0..n {
            if i % 32 == 0 {
                header = r.uvint()?;
            }
            let shift = (i % 32) * 2;
            let v = if header & (1 << (shift + 1)) != 0 {
                NULL
            } else if header & (1 << shift) != 0 {
                Val { arena: false, start: r.at as u32, len: 0 }
            } else {
                let c = t.clustering.get(i).and_then(|&c| t.col(c)).ok_or(MUTATION)?;
                r.value(c.fixed)?
            };
            self.vals.push(v);
        }
        Ok(range(start, self.vals.len()))
    }

    fn partition(&mut self, r: &mut Reader<'_>, ti: u32, t: &LogTable) -> Result<Outcome> {
        let key = r.vbytes()?;
        let flags = r.byte()?;
        if flags & 0x01 != 0 {
            return Ok(Outcome::Done);
        }
        let (has_deletion, has_static, has_estimate) = (flags & 0x04 != 0, flags & 0x08 != 0, flags & 0x10 != 0);
        let base = (r.uvint()? as i64).wrapping_add(TIMESTAMP_EPOCH);
        r.uvint()?; // the minimum local deletion time
        r.uvint()?; // the minimum TTL
        let mut statics = std::mem::take(&mut self.statics);
        let mut regulars = std::mem::take(&mut self.regulars);
        let known = (!has_static || Self::columns(r, t, &mut statics)?) && Self::columns(r, t, &mut regulars)?;
        let out = if known {
            self.partition_body(r, ti, t, key, base, &statics, &regulars, has_deletion, has_static, has_estimate)
        } else {
            Ok(Outcome::Unknown)
        };
        self.statics = statics;
        self.regulars = regulars;
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_body(
        &mut self,
        r: &mut Reader<'_>,
        ti: u32,
        t: &LogTable,
        key: Val,
        base: i64,
        statics: &[u16],
        regulars: &[u16],
        has_deletion: bool,
        has_static: bool,
        has_estimate: bool,
    ) -> Result<Outcome> {
        self.cells.clear();
        self.rows.clear();
        self.markers.clear();
        self.cleared.clear();
        let mut latest = i64::MIN;
        let mut deleted = false;
        if has_deletion {
            let dt = r.timestamp(base)?;
            r.uvint()?;
            latest = latest.max(dt);
            deleted = true;
        }
        let mut stat = None;
        if has_static {
            let flags = r.byte()?;
            let ext = if flags & UF_EXTENSION != 0 { r.byte()? } else { 0 };
            if ext & 0x01 == 0 {
                return Err(MUTATION);
            }
            let mut row = RowTmp::default();
            self.row_body(r, &mut row, flags, statics, t, base, &mut latest)?;
            stat = Some(row);
        }
        if has_estimate {
            r.uvint()?;
        }
        loop {
            let flags = r.byte()?;
            if flags & UF_END != 0 {
                break;
            }
            if flags & UF_EXTENSION != 0 && r.byte()? & 0x01 != 0 {
                return Err(MUTATION);
            }
            if flags & UF_MARKER != 0 {
                let kind = r.byte()?;
                let n = r.u16()?;
                let vals = self.clustering(r, t, n)?;
                let mut dt = r.timestamp(base)?;
                r.uvint()?;
                if kind == EXCL_END_INCL_START || kind == INCL_END_EXCL_START {
                    dt = dt.max(r.timestamp(base)?);
                    r.uvint()?;
                }
                latest = latest.max(dt);
                self.markers.push(MarkerTmp { kind, vals });
                continue;
            }
            let ck = self.clustering(r, t, t.clustering.len())?;
            let mut row = RowTmp { ck, ..RowTmp::default() };
            self.row_body(r, &mut row, flags, regulars, t, base, &mut latest)?;
            self.rows.push(row);
        }
        if !t.wanted {
            return Ok(Outcome::Done);
        }
        self.changes(r.b, ti, t, key, deleted, stat, latest)?;
        Ok(Outcome::Done)
    }

    #[allow(clippy::too_many_arguments)]
    fn row_body(
        &mut self,
        r: &mut Reader<'_>,
        row: &mut RowTmp,
        flags: u8,
        header: &[u16],
        t: &LogTable,
        base: i64,
        latest: &mut i64,
    ) -> Result<()> {
        let mut row_ts = None;
        if flags & UF_TIMESTAMP != 0 {
            let ts = r.timestamp(base)?;
            row_ts = Some(ts);
            row.liveness = true;
            *latest = (*latest).max(ts);
            if flags & UF_TTL != 0 {
                r.uvint()?; // TTL
                r.uvint()?; // local expiration time
            }
        }
        if flags & UF_DELETION != 0 {
            let dt = r.timestamp(base)?;
            r.uvint()?;
            row.deletion = true;
            *latest = (*latest).max(dt);
        }
        let mut cols = std::mem::take(&mut self.subset);
        let out = self.row_cells(r, row, flags, header, &mut cols, t, row_ts, base, latest);
        self.subset = cols;
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn row_cells(
        &mut self,
        r: &mut Reader<'_>,
        row: &mut RowTmp,
        flags: u8,
        header: &[u16],
        cols: &mut Vec<u16>,
        t: &LogTable,
        row_ts: Option<i64>,
        base: i64,
        latest: &mut i64,
    ) -> Result<()> {
        if flags & UF_ALL_COLUMNS == 0 {
            Self::subset(r, header, cols)?;
        } else {
            cols.clear();
            cols.extend_from_slice(header);
        }
        row.cells.0 = self.cells.len() as u32;
        row.cleared.0 = self.cleared.len() as u32;
        for &ci in cols.iter() {
            let c = t.col(ci).ok_or(MUTATION)?;
            if !c.complex {
                let cell = Self::cell(r, ci, c, row_ts, base, latest)?;
                self.cells.push(cell);
                continue;
            }
            if flags & UF_COMPLEX_DELETION != 0 {
                // Every complex column has one when any has; the others'
                // are Long.MIN_VALUE, which is none.
                let dt = r.timestamp(base)?;
                r.uvint()?;
                if dt != i64::MIN {
                    self.cleared.push(ci);
                    *latest = (*latest).max(dt);
                }
            }
            let n = r.count()?;
            for _ in 0..n {
                let cell = Self::cell(r, ci, c, row_ts, base, latest)?;
                self.cells.push(cell);
            }
        }
        row.cells.1 = self.cells.len() as u32;
        row.cleared.1 = self.cleared.len() as u32;
        Ok(())
    }

    fn cell(
        r: &mut Reader<'_>,
        ci: u16,
        c: &LogColumn,
        row_ts: Option<i64>,
        base: i64,
        latest: &mut i64,
    ) -> Result<Cell> {
        let flags = r.byte()?;
        let tombstone = flags & CELL_DELETED != 0;
        let ts = if flags & CELL_ROW_TIMESTAMP == 0 { Some(r.timestamp(base)?) } else { row_ts };
        if let Some(ts) = ts {
            *latest = (*latest).max(ts);
        }
        if flags & (CELL_DELETED | CELL_EXPIRING) != 0 && flags & CELL_ROW_TTL == 0 {
            r.uvint()?; // local deletion time
        }
        if flags & CELL_EXPIRING != 0 && flags & CELL_ROW_TTL == 0 {
            r.uvint()?; // TTL
        }
        let path = if c.complex { r.vbytes()? } else { NULL };
        let value = if flags & CELL_EMPTY == 0 {
            r.value(c.fixed)?
        } else if tombstone {
            NULL
        } else {
            Val { arena: false, start: r.at as u32, len: 0 }
        };
        Ok(Cell { col: ci, path, value, tombstone })
    }

    /// Reads which of the header's columns a row has: a bitmap of the
    /// missing ones, or for 64 columns or more their count and then the
    /// indexes of the present or the missing ones.
    fn subset(r: &mut Reader<'_>, header: &[u16], out: &mut Vec<u16>) -> Result<()> {
        out.clear();
        let encoded = r.uvint()?;
        if encoded == 0 {
            out.extend_from_slice(header);
            return Ok(());
        }
        if header.len() < 64 {
            if encoded >> header.len() != 0 {
                return Err(MUTATION);
            }
            out.extend(header.iter().enumerate().filter(|(i, _)| encoded & (1 << i) == 0).map(|(_, &c)| c));
            return Ok(());
        }
        let missing = usize::try_from(encoded).map_err(|_| MUTATION)?;
        if missing > header.len() {
            return Err(MUTATION);
        }
        let present = header.len() - missing;
        if present < header.len() / 2 {
            for _ in 0..present {
                let i = usize::try_from(r.uvint()?).map_err(|_| MUTATION)?;
                out.push(*header.get(i).ok_or(MUTATION)?);
            }
            return Ok(());
        }
        // The missing ones' indexes, in increasing order: the rest are
        // present.
        let mut next = 0usize;
        for _ in 0..missing {
            let i = usize::try_from(r.uvint()?).map_err(|_| MUTATION)?;
            if i < next || i >= header.len() {
                return Err(MUTATION);
            }
            out.extend_from_slice(header.get(next..i).unwrap_or_default());
            next = i + 1;
        }
        out.extend_from_slice(header.get(next..).unwrap_or_default());
        Ok(())
    }

    /// Turns a partition's update into changes.
    #[allow(clippy::too_many_arguments)]
    fn changes(
        &mut self,
        b: &[u8],
        ti: u32,
        t: &LogTable,
        key: Val,
        deleted: bool,
        stat: Option<RowTmp>,
        time: i64,
    ) -> Result<()> {
        let pk_start = self.vals.len();
        if t.partition.len() == 1 {
            self.vals.push(key);
        } else {
            // Each column's value: a short length, the value, a zero.
            let end = key.start as usize + key.len.max(0) as usize;
            let mut r = Reader { b: b.get(..end).ok_or(MUTATION)?, at: key.start as usize };
            for _ in &t.partition {
                let n = r.u16()?;
                let v = r.take(n)?;
                r.byte()?;
                self.vals.push(v);
            }
        }
        let pk = range(pk_start, self.vals.len());
        let rec = |op, kind, key| Rec {
            op,
            kind,
            table: ti,
            key,
            fields: (0, 0),
            removed: (0, 0),
            start: None,
            end: None,
            time,
        };
        if deleted {
            self.recs.push(rec(Op::Delete, LogKind::Partition, pk));
        }
        let mut start: Option<MarkerTmp> = None;
        for k in 0..self.markers.len() {
            let Some(&m) = self.markers.get(k) else { break };
            match m.kind {
                INCL_START | EXCL_START => start = Some(m),
                EXCL_END | INCL_END | EXCL_END_INCL_START | INCL_END_EXCL_START => {
                    let mut c = rec(Op::Delete, LogKind::Range, pk);
                    c.start = start
                        .filter(|s| s.vals.0 < s.vals.1)
                        .map(|s| (!(s.kind == EXCL_START || s.kind == INCL_END_EXCL_START), s.vals));
                    c.end = (m.vals.0 < m.vals.1)
                        .then_some((!(m.kind == EXCL_END || m.kind == EXCL_END_INCL_START), m.vals));
                    self.recs.push(c);
                    start = (m.kind == EXCL_END_INCL_START || m.kind == INCL_END_EXCL_START).then_some(m);
                }
                _ => return Err(MUTATION),
            }
        }
        if let Some(s) = stat.filter(|s| s.cells.0 < s.cells.1) {
            let mut c = rec(Op::Update, LogKind::Static, pk);
            (c.fields, c.removed) = self.values(b, t, s)?;
            self.recs.push(c);
        }
        for k in 0..self.rows.len() {
            let Some(&row) = self.rows.get(k) else { break };
            let key_start = self.vals.len();
            for i in pk.0..pk.1 {
                let v = self.vals.get(i as usize).copied().ok_or(MUTATION)?;
                self.vals.push(v);
            }
            for i in row.ck.0..row.ck.1 {
                let v = self.vals.get(i as usize).copied().ok_or(MUTATION)?;
                self.vals.push(v);
            }
            let op = if row.deletion && row.cells.0 == row.cells.1 {
                Op::Delete
            } else if row.liveness {
                Op::Insert
            } else {
                Op::Update
            };
            let mut c = rec(op, LogKind::Row, range(key_start, self.vals.len()));
            if op != Op::Delete {
                (c.fields, c.removed) = self.values(b, t, row)?;
            }
            self.recs.push(c);
        }
        Ok(())
    }

    /// A row's columns written, and those set to null.
    fn values(&mut self, b: &[u8], t: &LogTable, row: RowTmp) -> Result<((u32, u32), (u32, u32))> {
        let (fs, rs) = (self.fields.len(), self.removed.len());
        let cleared = |this: &Self, col: u16| {
            this.cleared.get(row.cleared.0 as usize..row.cleared.1 as usize).is_some_and(|c| c.contains(&col))
        };
        let (mut i, end) = (row.cells.0 as usize, row.cells.1 as usize);
        while i < end {
            let col = self.cells.get(i).map(|c| c.col).ok_or(MUTATION)?;
            let mut j = i;
            while j < end && self.cells.get(j).is_some_and(|c| c.col == col) {
                j += 1;
            }
            let group = (i, j);
            i = j;
            let c = t.col(col).ok_or(MUTATION)?;
            if c.dropped {
                continue;
            }
            if !c.complex {
                let cell = self.cells.get(group.0).copied().ok_or(MUTATION)?;
                if cell.tombstone {
                    self.removed.push(col);
                } else {
                    self.fields.push(Field { col, val: cell.value });
                }
                continue;
            }
            let (val, n) = self.collection(b, c, group)?;
            if n > 0 {
                self.fields.push(Field { col, val });
            } else if cleared(self, col) {
                self.removed.push(col);
            }
        }
        // A collection deleted whole has no cells.
        for k in row.cleared.0..row.cleared.1 {
            let col = self.cleared.get(k as usize).copied().ok_or(MUTATION)?;
            if t.col(col).is_some_and(|c| c.dropped) {
                continue;
            }
            let written = self.fields.get(fs..).is_some_and(|f| f.iter().any(|f| f.col == col));
            let gone = self.removed.get(rs..).is_some_and(|r| r.contains(&col));
            if !written && !gone {
                self.removed.push(col);
            }
        }
        Ok((range(fs, self.fields.len()), range(rs, self.removed.len())))
    }

    /// Builds a collection's or a user-defined type's value, as the
    /// protocol sends it, from its live cells; and how many there were.
    fn collection(&mut self, b: &[u8], c: &LogColumn, group: (usize, usize)) -> Result<(Val, usize)> {
        let start = self.arena.len();
        let bytes = |v: Val| -> Option<&[u8]> {
            (v.len >= 0).then(|| b.get(v.start as usize..v.start as usize + v.len as usize).unwrap_or_default())
        };
        let put = |arena: &mut Vec<u8>, v: Option<&[u8]>| match v {
            Some(v) => {
                arena.extend_from_slice(&(v.len() as i32).to_be_bytes());
                arena.extend_from_slice(v);
            }
            None => arena.extend_from_slice(&(-1i32).to_be_bytes()),
        };
        let cells = self.cells.get(group.0..group.1).ok_or(MUTATION)?;
        let mut n = 0usize;
        match type_id(&c.ty) {
            id @ 0x20..=0x22 => {
                self.arena.extend_from_slice(&[0; 4]);
                for cell in cells.iter().filter(|c| !c.tombstone) {
                    match id {
                        0x20 => put(&mut self.arena, bytes(cell.value)),
                        0x22 => put(&mut self.arena, bytes(cell.path)),
                        _ => {
                            put(&mut self.arena, bytes(cell.path));
                            put(&mut self.arena, bytes(cell.value));
                        }
                    }
                    n += 1;
                }
                if let Some(d) = self.arena.get_mut(start..start + 4) {
                    d.copy_from_slice(&(n as i32).to_be_bytes());
                }
            }
            0x30 => {
                // A field's cell path is its index.
                let index =
                    |cell: &Cell| bytes(cell.path).and_then(|p| <[u8; 2]>::try_from(p).ok()).map(u16::from_be_bytes);
                let nf = Type::of(&c.ty).fields().count();
                let last = cells.iter().filter_map(index).filter(|&i| usize::from(i) < nf).max();
                if let Some(last) = last {
                    for f in 0..=last {
                        match cells.iter().find(|c| index(c) == Some(f)) {
                            Some(cell) => {
                                n += 1;
                                put(&mut self.arena, if cell.tombstone { None } else { bytes(cell.value) });
                            }
                            None => put(&mut self.arena, None),
                        }
                    }
                }
            }
            _ => return Err(MUTATION),
        }
        Ok((Val { arena: true, start: start as u32, len: (self.arena.len() - start) as i32 }, n))
    }
}

// ---- segments ---------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Compression {
    None,
    Lz4,
    Snappy,
    Deflate,
}

#[derive(Clone, Copy, Debug)]
struct Header {
    id: i64,
    compression: Compression,
    /// The header's length; 0 before it is read.
    size: usize,
}

impl Header {
    const NONE: Header = Header { id: 0, compression: Compression::None, size: 0 };

    /// Reads a segment's header: `None` if not all of it is there yet.
    fn read(b: &[u8]) -> Result<Option<Header>> {
        let Some(head) = b.get(..14) else { return Ok(None) };
        let int = |s: &[u8]| s.try_into().map(i32::from_be_bytes).unwrap_or(0);
        let version = int(head.get(..4).unwrap_or_default());
        let id = head.get(4..12).and_then(|s| s.try_into().ok()).map_or(0, i64::from_be_bytes);
        let n = head.get(12..14).and_then(|s| s.try_into().ok()).map_or(0, |s| usize::from(u16::from_be_bytes(s)));
        let Some(params) = b.get(14..14 + n) else { return Ok(None) };
        let Some(crc) = b.get(14 + n..18 + n) else { return Ok(None) };
        let want = crc32(crc_ints(0, &[version as u32, id as u32, (id as u64 >> 32) as u32, n as u32]), params);
        if want != u32::from_be_bytes(crc.try_into().unwrap_or_default()) {
            return Err(SEGMENT);
        }
        if !(MIN_VERSION..=MAX_VERSION).contains(&version) {
            return Err(Error::Usage("a commit log version other than 6 to 8 (Cassandra 3.0 to 5.0)"));
        }
        let params = std::str::from_utf8(params).map_err(|_| SEGMENT)?;
        if params.contains("\"encCipher\"") {
            return Err(Error::Usage("an encrypted commit log"));
        }
        let compression = match json_string(params, "compressionClass") {
            None => Compression::None,
            Some(c) => match c.rsplit('.').next().unwrap_or(c) {
                "LZ4Compressor" => Compression::Lz4,
                "SnappyCompressor" => Compression::Snappy,
                "DeflateCompressor" => Compression::Deflate,
                _ => return Err(Error::Usage("a commit log compressor other than LZ4, Snappy and Deflate")),
            },
        };
        Ok(Some(Header { id, compression, size: 18 + n }))
    }
}

/// The value of a string member of a flat JSON object, unescaped only as
/// far as a Java class name needs.
fn json_string<'a>(json: &'a str, key: &str) -> Option<&'a str> {
    let at = json.find(&format!("\"{key}\""))? + key.len() + 2;
    let rest = json.get(at..)?.trim_start().strip_prefix(':')?.trim_start().strip_prefix('"')?;
    rest.get(..rest.find('"')?)
}

/// How a stream reads the segments in `cdc_raw`, and the mutations of the
/// section under way.
#[derive(Debug)]
pub(crate) struct LogState {
    dir: PathBuf,
    pub(crate) poll: Duration,
    delete: bool,
    /// Resume after this; what it covers of its segment is passed over.
    after: Option<CommitLogPosition>,
    /// The segment being read: id, version, files, and how far.
    seg: i64,
    version: u32,
    file: Option<File>,
    log_path: PathBuf,
    idx_path: PathBuf,
    header: Header,
    /// The file's bytes from `base` to `read_to`.
    buf: Vec<u8>,
    base: usize,
    read_to: usize,
    /// The next section's marker, in the file and uncompressed.
    from: usize,
    ufrom: usize,
    synced: usize,
    complete: bool,
    done: bool,
    idx: Vec<u8>,
    ids: Vec<(i64, u32)>,
    /// The section under way: its mutations, uncompressed.
    sect: Vec<u8>,
    /// An uncompressed section is read where it is, in `buf`: its start and
    /// end there.
    raw_sect: Option<(usize, usize)>,
    sect_marker: usize,
    sect_off: usize,
    /// Where the mutation under way starts in `sect`: its values are
    /// offsets from there.
    mut_at: usize,
    in_sect: bool,
    next_from: (usize, usize),
    /// The changes of the mutation under way, then its commit.
    dec: Decoded,
    pos: usize,
    commit: Option<CommitLogPosition>,
    pub(crate) last: Option<CommitLogPosition>,
    /// The schema was read again for the mutation under way.
    pub(crate) retried: bool,
    /// Tables still unknown after the schema was read again: dropped, as an
    /// id is never used again. Their writes are passed over at once.
    gone: Vec<[u8; 16]>,
}

/// What a stream must do before a change is ready.
pub(crate) enum Step {
    Ready,
    /// Read the schema again: a mutation names what it does not have.
    Schema,
    /// Wait: everything synced is read.
    Wait,
}

impl LogState {
    pub(crate) fn new(opts: &CommitLogOptions) -> Result<Self> {
        opts.check()?;
        Ok(LogState {
            dir: opts.dir.clone(),
            poll: opts.poll,
            delete: opts.delete,
            after: opts.after,
            seg: opts.after.map_or(0, |p| p.segment),
            version: 0,
            file: None,
            log_path: PathBuf::new(),
            idx_path: PathBuf::new(),
            header: Header::NONE,
            buf: Vec::new(),
            base: 0,
            read_to: 0,
            from: 0,
            ufrom: 0,
            synced: 0,
            complete: false,
            done: false,
            idx: Vec::new(),
            ids: Vec::new(),
            sect: Vec::new(),
            raw_sect: None,
            sect_marker: 0,
            sect_off: 0,
            mut_at: 0,
            in_sect: false,
            next_from: (0, 0),
            dec: Decoded::default(),
            pos: 0,
            commit: None,
            last: opts.after,
            retried: false,
            gone: Vec::new(),
        })
    }

    /// Moves on until a change is ready, or something else must happen.
    pub(crate) fn step(&mut self, schema: &Schema) -> Result<Step> {
        loop {
            if self.pos < self.dec.recs.len() || self.commit.is_some() {
                return Ok(Step::Ready);
            }
            if self.in_sect {
                match self.next_mutation(schema)? {
                    Some(step) => return Ok(step),
                    None => continue,
                }
            }
            if self.next_section()? {
                continue;
            }
            if !self.read_more()? {
                return Ok(Step::Wait);
            }
        }
    }

    /// The mutations of the section under way.
    fn section(&self) -> &[u8] {
        match self.raw_sect {
            Some((a, b)) => self.buf.get(a..b).unwrap_or_default(),
            None => &self.sect,
        }
    }

    /// Decodes the section's next mutation: `None` to go on, or what must
    /// happen first.
    fn next_mutation(&mut self, schema: &Schema) -> Result<Option<Step>> {
        let off = self.sect_off;
        let sect = match self.raw_sect {
            Some((a, b)) => self.buf.get(a..b).unwrap_or_default(),
            None => &self.sect,
        };
        let Some(head) = sect.get(off..off + 8) else {
            self.end_section();
            return Ok(None);
        };
        let size = i32::from_be_bytes(arr4(head));
        if size == 0 {
            // Zeros past the last mutation.
            self.end_section();
            return Ok(None);
        }
        let size = usize::try_from(size).map_err(|_| SEGMENT)?;
        if size < 10 || off + 12 + size > sect.len() {
            return Err(SEGMENT);
        }
        let crc = crc_ints(0, &[size as u32]);
        if crc != u32::from_be_bytes(arr4(head.get(4..).unwrap_or_default())) {
            return Err(SEGMENT);
        }
        let data = sect.get(off + 8..off + 8 + size).ok_or(SEGMENT)?;
        let tail = sect.get(off + 8 + size..off + 12 + size).ok_or(SEGMENT)?;
        if crc32(crc, data) != u32::from_be_bytes(arr4(tail)) {
            return Err(SEGMENT);
        }
        let end = off + 12 + size;
        let here = CommitLogPosition { segment: self.seg, section: self.sect_marker as u32, end: end as u32 };
        if self.after.is_some_and(|a| here <= a) {
            self.sect_off = end;
            return Ok(None);
        }
        self.pos = 0;
        self.mut_at = off + 8;
        match self.dec.mutation(data, schema) {
            Ok(Outcome::Done) => {}
            Ok(Outcome::Unknown) => {
                let gone = self.dec.unknown.is_some_and(|id| self.gone.binary_search(&id).is_ok());
                if !gone && !self.retried {
                    return Ok(Some(Step::Schema));
                }
                // A table still unknown was dropped: its writes are passed
                // over, and its next ones without reading the schema again.
                if let (false, Some(id)) = (gone, self.dec.unknown) {
                    if self.gone.len() >= 4096 {
                        self.gone.clear();
                    }
                    if let Err(k) = self.gone.binary_search(&id) {
                        self.gone.insert(k, id);
                    }
                }
                self.dec.clear();
            }
            Err(e) => {
                self.dec.clear();
                if !self.retried {
                    return Ok(Some(Step::Schema));
                }
                return Err(e);
            }
        }
        self.retried = false;
        self.sect_off = end;
        if !self.dec.recs.is_empty() {
            self.commit = Some(here);
        }
        Ok(None)
    }

    fn end_section(&mut self) {
        self.in_sect = false;
        self.raw_sect = None;
        (self.from, self.ufrom) = self.next_from;
        // Bytes before the next section are not needed again: dropped once
        // moving what follows costs no more than they take, or they pass
        // KEEP, so the buffer stays as large as one read.
        let used = self.from.saturating_sub(self.base);
        if used > 0 && used <= self.buf.len() && (used > KEEP || self.buf.len() - used <= used) {
            self.buf.drain(..used);
            self.base = self.from;
        }
    }

    /// Takes the next synced section from the bytes read: whether there
    /// was one.
    fn next_section(&mut self) -> Result<bool> {
        let h = self.header;
        if h.size == 0 || self.file.is_none() {
            return Ok(false);
        }
        if self.from == 0 {
            (self.from, self.ufrom) = (h.size, h.size);
        }
        let pos = self.from;
        let at = pos - self.base.min(pos);
        let Some(m) = self.buf.get(at..at + 8) else { return Ok(false) };
        let next = i32::from_be_bytes(arr4(m));
        let crc = u32::from_be_bytes(arr4(m.get(4..).unwrap_or_default()));
        if crc != crc_ints(0, &[h.id as u32, (h.id as u64 >> 32) as u32, pos as u32]) {
            // A marker not yet written.
            return Ok(false);
        }
        let Ok(next) = usize::try_from(next) else { return Ok(false) };
        if next <= pos + 8 || next > self.read_to {
            // The segment's end, or a section not yet written.
            return Ok(false);
        }
        let data = self.buf.get(at + 8..next - self.base).ok_or(SEGMENT)?;
        let uend = if h.compression == Compression::None {
            next
        } else {
            let n = data.get(..4).map(|b| i32::from_be_bytes(arr4(b))).ok_or(SEGMENT)?;
            let n = usize::try_from(n).ok().filter(|&n| n <= MAX_SECTION).ok_or(SEGMENT)?;
            self.ufrom + 8 + n
        };
        if uend > self.synced {
            return Ok(false);
        }
        match h.compression {
            Compression::None => self.raw_sect = Some((at + 8, next - self.base)),
            c => {
                self.raw_sect = None;
                uncompress(c, data, &mut self.sect)?;
            }
        }
        self.sect_marker = pos;
        self.sect_off = 0;
        self.in_sect = true;
        self.next_from = (next, uend);
        Ok(true)
    }

    /// Reads what is new: the index, the segment's bytes, or the next
    /// segment. Whether anything changed.
    fn read_more(&mut self) -> Result<bool> {
        if self.file.is_none() || self.done {
            self.list()?;
            let (seg, done) = (self.seg, self.done);
            let next = self.ids.iter().find(|&&(id, _)| id > seg || (id == seg && !done)).copied();
            let Some((id, version)) = next else { return Ok(false) };
            self.open(id, version)?;
        }
        match self.read_index() {
            Ok(()) => {}
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                // Removed under the stream.
                self.close_file();
                self.done = true;
                return Ok(true);
            }
            Err(e) => return Err(e),
        }
        // An uncompressed segment is preallocated: what is synced is read.
        // A compressed one is written a section at a time, its index
        // counting uncompressed bytes: what the file holds is read.
        let want = match (self.header.compression, &self.file) {
            (Compression::None, _) => self.synced,
            (_, Some(f)) => f.metadata().map_err(Error::Io)?.len() as usize,
            (_, None) => 0,
        };
        // A read at a time is at most KEEP, so the buffer stays small and
        // moving what is left in it stays cheap.
        let want = want.min(self.read_to + KEEP);
        let before = self.read_to;
        if want > self.read_to {
            let n = want - self.read_to;
            let have = self.buf.len();
            self.buf.resize(have + n, 0);
            let mut got = 0;
            if let Some(f) = self.file.as_mut() {
                f.seek(SeekFrom::Start(self.read_to as u64)).map_err(Error::Io)?;
                while got < n {
                    let Some(dst) = self.buf.get_mut(have + got..have + n) else { break };
                    match f.read(dst) {
                        Ok(0) => break,
                        Ok(k) => got += k,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                        Err(e) => {
                            self.buf.truncate(have + got);
                            return Err(Error::Io(e));
                        }
                    }
                }
            }
            // Only the bytes read are kept: one not there yet is read again,
            // never taken as a zero.
            self.buf.truncate(have + got);
            self.read_to += got;
        }
        if self.header.size == 0 {
            match Header::read(&self.buf)? {
                Some(h) => self.header = h,
                None => return Ok(self.read_to != before),
            }
        }
        if self.read_to == before && self.complete {
            // Read to its end: on to the next segment.
            if !self.next_section()? {
                self.close_file();
                self.done = true;
            }
            return Ok(true);
        }
        Ok(self.read_to != before)
    }

    /// Lists the segments that have an index, by id.
    fn list(&mut self) -> Result<()> {
        self.ids.clear();
        for e in std::fs::read_dir(&self.dir).map_err(Error::Io)? {
            let e = e.map_err(Error::Io)?;
            let name = e.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(rest) = name.strip_prefix("CommitLog-").and_then(|n| n.strip_suffix("_cdc.idx")) else { continue };
            let Some((v, id)) = rest.split_once('-') else { continue };
            if let (Ok(v), Ok(id)) = (v.parse(), id.parse()) {
                self.ids.push((id, v));
            }
        }
        self.ids.sort_unstable();
        Ok(())
    }

    fn open(&mut self, id: i64, version: u32) -> Result<()> {
        self.close_file();
        self.log_path = self.dir.join(format!("CommitLog-{version}-{id}.log"));
        self.idx_path = self.dir.join(format!("CommitLog-{version}-{id}_cdc.idx"));
        let f = match File::open(&self.log_path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::Protocol("a commit log segment has an index but no log"));
            }
            Err(e) => return Err(Error::Io(e)),
        };
        self.seg = id;
        self.version = version;
        self.file = Some(f);
        self.header = Header::NONE;
        self.buf.clear();
        self.base = 0;
        self.read_to = 0;
        self.from = 0;
        self.ufrom = 0;
        self.synced = 0;
        self.complete = false;
        self.done = false;
        self.in_sect = false;
        Ok(())
    }

    fn close_file(&mut self) {
        self.file = None;
        self.raw_sect = None;
        self.buf.clear();
        if self.buf.capacity() > 4 * KEEP {
            self.buf = Vec::new();
        }
        self.in_sect = false;
    }

    /// Reads how far the segment is synced, and whether it is complete.
    fn read_index(&mut self) -> Result<()> {
        self.idx.clear();
        File::open(&self.idx_path).and_then(|mut f| f.read_to_end(&mut self.idx)).map_err(Error::Io)?;
        let text = std::str::from_utf8(&self.idx).unwrap_or("").trim();
        let (text, complete) = match text.strip_suffix("COMPLETED") {
            Some(t) => (t.trim(), true),
            None => (text, false),
        };
        // Cassandra rewrites the index in place: a read mid-write is
        // taken again at the next poll.
        if let Ok(n) = text.parse::<usize>() {
            self.synced = self.synced.max(n);
            self.complete = complete;
        }
        Ok(())
    }

    /// Removes the complete segments before `pos`'s, with their indexes.
    pub(crate) fn ack(&mut self, pos: &CommitLogPosition) -> Result<()> {
        if !self.delete {
            return Ok(());
        }
        let mut ids = std::mem::take(&mut self.ids);
        let out = self.remove_before(pos.segment.min(self.seg.max(1)), &mut ids);
        self.ids = ids;
        out
    }

    fn remove_before(&mut self, seg: i64, ids: &mut Vec<(i64, u32)>) -> Result<()> {
        std::mem::swap(ids, &mut self.ids);
        let listed = self.list();
        std::mem::swap(ids, &mut self.ids);
        listed?;
        for &(id, v) in ids.iter().filter(|(id, _)| *id < seg) {
            let idx = self.dir.join(format!("CommitLog-{v}-{id}_cdc.idx"));
            let complete = std::fs::read_to_string(&idx).is_ok_and(|t| t.trim_end().ends_with("COMPLETED"));
            if !complete {
                continue;
            }
            for p in [self.dir.join(format!("CommitLog-{v}-{id}.log")), idx] {
                match std::fs::remove_file(&p) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(Error::Io(e)),
                }
            }
        }
        Ok(())
    }

    /// The next event, once [`step`](Self::step) said one is ready.
    pub(crate) fn pop<'a>(&'a mut self, schema: &'a Schema) -> Option<LogEvent<'a>> {
        if let Some(&rec) = self.dec.recs.get(self.pos) {
            self.pos += 1;
            let (_, t) = schema.tables.get(rec.table as usize).map(|t| ((), t))?;
            return Some(LogEvent::Change(LogChange { st: self, t, rec }));
        }
        let position = self.commit.take()?;
        self.last = Some(position);
        Some(LogEvent::Commit(LogCommit { position }))
    }
}

fn uncompress(c: Compression, b: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let n = b.get(..4).map(|b| i32::from_be_bytes(arr4(b))).ok_or(SEGMENT)?;
    let n = usize::try_from(n).ok().filter(|&n| n <= MAX_SECTION).ok_or(SEGMENT)?;
    let b = b.get(4..).ok_or(SEGMENT)?;
    match c {
        Compression::Lz4 => {
            let len = b.get(..4).map(|b| u32::from_le_bytes(arr4(b)) as usize).ok_or(SEGMENT)?;
            if len != n {
                return Err(SEGMENT);
            }
            out.clear();
            out.resize(n, 0);
            crate::lz4::decode(out, b.get(4..).ok_or(SEGMENT)?).map_err(|_| SEGMENT)
        }
        Compression::Snappy => snappy(b, n, out).map_err(|_| SEGMENT),
        Compression::Deflate => inflate_zlib(b, n, out).map_err(|_| SEGMENT),
        Compression::None => {
            out.clear();
            out.extend_from_slice(b);
            Ok(())
        }
    }
}

// ---- events -------------------------------------------------------------------------

/// A change, or the end of a mutation's changes.
#[derive(Debug)]
pub enum LogEvent<'a> {
    /// A change of a partition's update.
    Change(LogChange<'a>),
    /// The mutation's changes came before; its position resumes after them.
    Commit(LogCommit),
}

/// After a mutation's changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogCommit {
    position: CommitLogPosition,
}

impl LogCommit {
    /// What to save: [`CommitLogOptions::after`] resumes after the
    /// mutation.
    pub fn position(&self) -> CommitLogPosition {
        self.position
    }
}

/// A change read from the commit log; its values point into the segment.
#[derive(Clone, Copy)]
pub struct LogChange<'a> {
    st: &'a LogState,
    t: &'a LogTable,
    rec: Rec,
}

impl fmt::Debug for LogChange<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogChange")
            .field("op", &self.rec.op)
            .field("kind", &self.rec.kind)
            .field("table", &self.table())
            .finish_non_exhaustive()
    }
}

/// A bound of a range deletion: clustering values, the first ones of the
/// clustering columns, and whether the bound is in the range.
#[derive(Clone, Copy)]
pub struct LogBound<'a> {
    c: LogChange<'a>,
    inclusive: bool,
    vals: (u32, u32),
}

impl<'a> LogBound<'a> {
    /// Whether the rows at the bound are in the range.
    pub fn inclusive(&self) -> bool {
        self.inclusive
    }

    /// How many clustering values the bound has.
    pub fn len(&self) -> usize {
        (self.vals.1 - self.vals.0) as usize
    }

    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The name of the clustering column of value `i`.
    pub fn name(&self, i: usize) -> Option<&'a str> {
        let c = self.c.t.clustering.get(i)?;
        self.c.t.col(*c).map(|c| c.name.as_str())
    }

    /// Value `i`, converted to `T`.
    pub fn get<T: FromCql<'a>>(&self, i: usize) -> Result<T> {
        if i >= self.len() {
            return Err(Error::ColumnNotFound);
        }
        let c = self.c.t.clustering.get(i).and_then(|&c| self.c.t.col(c)).ok_or(Error::ColumnNotFound)?;
        let v = self.c.st.dec.vals.get(self.vals.0 as usize + i).copied().ok_or(Error::ColumnNotFound)?;
        self.c.decode(&c.ty, v)
    }
}

impl<'a> LogChange<'a> {
    /// What the write did.
    pub fn op(&self) -> Op {
        self.rec.op
    }

    /// Which part of the partition it wrote.
    pub fn kind(&self) -> LogKind {
        self.rec.kind
    }

    /// The table: its keyspace as `database`.
    pub fn table(&self) -> Table<'a> {
        Table { database: &self.t.keyspace, schema: "", table: &self.t.name }
    }

    /// The write's time: the latest timestamp of the partition's update.
    pub fn time(&self) -> SystemTime {
        let us = self.rec.time;
        if us >= 0 {
            UNIX_EPOCH + Duration::from_micros(us as u64)
        } else {
            UNIX_EPOCH.checked_sub(Duration::from_micros(us.unsigned_abs())).unwrap_or(UNIX_EPOCH)
        }
    }

    /// The write's time in microseconds since the epoch, as `WRITETIME`
    /// gives it.
    pub fn write_time(&self) -> i64 {
        self.rec.time
    }

    fn bytes(&self, v: Val) -> Option<&'a [u8]> {
        if v.len < 0 {
            return None;
        }
        let (s, n) = (v.start as usize, v.len as usize);
        let st: &'a LogState = self.st;
        Some(
            if v.arena { st.dec.arena.get(s..s + n) } else { st.section().get(st.mut_at + s..st.mut_at + s + n) }
                .unwrap_or_default(),
        )
    }

    fn decode<T: FromCql<'a>>(&self, ty: &'a [u8], v: Val) -> Result<T> {
        let ty = Type::of(ty);
        match self.bytes(v) {
            Some(b) => T::from_cql(ty, b),
            None => T::from_null(ty),
        }
    }

    /// A key column's value: the partition key's, or for a row the
    /// clustering's, converted to `T`.
    pub fn key<T: FromCql<'a>>(&self, name: &str) -> Result<T> {
        let t = self.t;
        let (s, e) = self.rec.key;
        let pos = t
            .partition
            .iter()
            .chain(t.clustering.iter())
            .position(|&c| t.col(c).is_some_and(|c| c.name == name))
            .ok_or(Error::ColumnNotFound)?;
        let col = t
            .partition
            .iter()
            .chain(t.clustering.iter())
            .nth(pos)
            .and_then(|&c| t.col(c))
            .ok_or(Error::ColumnNotFound)?;
        let v =
            if (pos as u32) < e - s { self.st.dec.vals.get(s as usize + pos).copied().unwrap_or(NULL) } else { NULL };
        self.decode(&col.ty, v)
    }

    /// A column the write set, converted to `T`; one it set to null is
    /// null, and one it did not touch is [`Error::ColumnNotFound`]. A
    /// collection or user-defined type that is not frozen holds what the
    /// write added: elements, or fields (those not written read as null).
    pub fn get<T: FromCql<'a>>(&self, name: &str) -> Result<T> {
        let t = self.t;
        let ci = t.column(name.as_bytes()).ok_or(Error::ColumnNotFound)?;
        let col = t.col(ci).ok_or(Error::ColumnNotFound)?;
        if let Some(f) = self.fields().find(|f| f.col == ci) {
            return self.decode(&col.ty, f.val);
        }
        if self.removed_ids().any(|c| c == ci) {
            return T::from_null(Type::of(&col.ty));
        }
        Err(Error::ColumnNotFound)
    }

    fn fields(&self) -> impl Iterator<Item = Field> + 'a {
        let (s, e) = self.rec.fields;
        self.st.dec.fields.get(s as usize..e as usize).unwrap_or_default().iter().copied()
    }

    fn removed_ids(&self) -> impl Iterator<Item = u16> + 'a {
        let (s, e) = self.rec.removed;
        self.st.dec.removed.get(s as usize..e as usize).unwrap_or_default().iter().copied()
    }

    /// The columns the write set: name, type and value as the protocol
    /// sends it.
    pub fn written(&self) -> impl Iterator<Item = (&'a str, Type<'a>, &'a [u8])> + 'a {
        let c = *self;
        self.fields().filter_map(move |f| {
            let col = c.t.col(f.col)?;
            Some((col.name.as_str(), Type::of(&col.ty), c.bytes(f.val).unwrap_or_default()))
        })
    }

    /// The columns the write set to null, or deleted whole.
    pub fn removed(&self) -> impl Iterator<Item = &'a str> + 'a {
        let t = self.t;
        self.removed_ids().filter_map(move |c| t.col(c).map(|c| c.name.as_str()))
    }

    /// Whether the write set the column to null, or deleted it whole.
    pub fn is_removed(&self, name: &str) -> bool {
        self.t.column(name.as_bytes()).is_some_and(|ci| self.removed_ids().any(|c| c == ci))
    }

    /// A range deletion's start; `None` from the partition's first row.
    pub fn range_start(&self) -> Option<LogBound<'a>> {
        self.rec.start.map(|(inclusive, vals)| LogBound { c: *self, inclusive, vals })
    }

    /// A range deletion's end; `None` to the partition's last row.
    pub fn range_end(&self) -> Option<LogBound<'a>> {
        self.rec.end.map(|(inclusive, vals)| LogBound { c: *self, inclusive, vals })
    }
}

#[cfg(test)]
mod tests;
