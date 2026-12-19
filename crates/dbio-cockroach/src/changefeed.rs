//! CockroachDB's change data capture: a sinkless changefeed read as a
//! stream of changes in commit order.
//!
//! [`ChangefeedStream`](crate::ChangefeedStream) runs
//! `CREATE CHANGEFEED FOR ... WITH updated, diff, resolved` on a connection
//! of its own. The feed sends each row's change as JSON as soon as it is
//! written, in no order across ranges, and a resolved timestamp every
//! [`resolved`](ChangefeedOptions::resolved) interval: the promise that
//! nothing older is still to come. The stream holds changes until a resolved
//! timestamp covers them, then hands them on sorted by commit timestamp, so
//! the changes of one transaction come together, and then the
//! [`Event::Resolved`] timestamp, which is the position to save: a stream
//! started [`after`](ChangefeedOptions::after) it reads what came later,
//! once.
//!
//! A table of several column families is watched too: the families one
//! write changed are put back together into one change.
//!
//! Values are read in place as [`Json`]: numbers keep their digits
//! ([`Json::as_number`]), and CockroachDB writes most other types as
//! strings. Once warm, a change allocates nothing.
//!
//! Rangefeeds must be on: `SET CLUSTER SETTING kv.rangefeed.enabled = true`.

use crate::json::{self, Json, NULL};
use dbio_core::cdc::{Op, Position, Table};
use std::fmt;
use std::ops::Range;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// ---- timestamps -----------------------------------------------------------------

/// A hybrid logical clock timestamp, as CockroachDB writes it:
/// nanoseconds since the Unix epoch, a dot, and a logical counter of ten
/// digits. The position a changefeed resumes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Hlc {
    /// Wall time, in nanoseconds since the Unix epoch.
    pub wall: i64,
    /// The logical counter, which orders events of one wall time.
    pub logical: u32,
}

impl Hlc {
    /// The wall time as a [`SystemTime`].
    pub fn time(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_nanos(self.wall.max(0).unsigned_abs())
    }

    /// The timestamp at a time, logical counter 0.
    pub fn at(t: SystemTime) -> Self {
        let ns = t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
        Hlc { wall: i64::try_from(ns).unwrap_or(i64::MAX), logical: 0 }
    }

    fn parse_bytes(s: &[u8]) -> Option<Hlc> {
        let (wall, logical) = match s.iter().position(|&b| b == b'.') {
            Some(dot) => (s.get(..dot)?, s.get(dot + 1..)?),
            None => (s, &b""[..]),
        };
        let wall = digits(wall)?;
        if wall == 0 || wall > i64::MAX as u64 || logical.len() > 10 {
            return None;
        }
        let logical = if logical.is_empty() { 0 } else { digits(logical)? };
        Some(Hlc { wall: wall as i64, logical: u32::try_from(logical).ok()? })
    }
}

fn digits(s: &[u8]) -> Option<u64> {
    if s.is_empty() || s.len() > 19 {
        return None;
    }
    s.iter().try_fold(0u64, |v, &b| b.is_ascii_digit().then(|| v * 10 + u64::from(b - b'0')))
}

impl fmt::Display for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{:010}", self.wall, self.logical)
    }
}

impl FromStr for Hlc {
    type Err = crate::Error;

    fn from_str(s: &str) -> crate::Result<Hlc> {
        Hlc::parse_bytes(s.trim().as_bytes()).ok_or(crate::Error::Config("not a CockroachDB timestamp (wall.logical)"))
    }
}

impl Position for Hlc {}

// ---- options --------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) enum Start {
    Now,
    After(Hlc),
    At(SystemTime),
    InitialScan,
}

/// What a [`ChangefeedStream`](crate::ChangefeedStream) watches, and from
/// when.
#[derive(Clone, Debug)]
pub struct ChangefeedOptions {
    pub(crate) tables: Vec<String>,
    pub(crate) start: Start,
    pub(crate) resolved: Duration,
    pub(crate) extra: Vec<String>,
    pub(crate) restart: bool,
    pub(crate) server_timeout: Duration,
}

impl ChangefeedOptions {
    /// Watches `tables`, named as CockroachDB names them: `table`,
    /// `schema.table` or `database.schema.table`, parts in double quotes
    /// where they need it. The feed starts now: every change committed
    /// after the stream is opened is in it.
    pub fn new(tables: &[&str]) -> Self {
        ChangefeedOptions {
            tables: tables.iter().map(|t| (*t).to_owned()).collect(),
            start: Start::Now,
            resolved: Duration::from_secs(1),
            extra: Vec::new(),
            restart: true,
            server_timeout: Duration::from_secs(30),
        }
    }

    /// Starts after `position`, a resolved timestamp the stream gave
    /// ([`Event::Resolved`]); it must be within the tables' garbage
    /// collection window.
    pub fn after(&mut self, position: Hlc) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// Starts at a past time, within the tables' garbage collection window.
    pub fn cursor(&mut self, at: SystemTime) -> &mut Self {
        self.start = Start::At(at);
        self
    }

    /// First emits every row the tables hold, as inserts, then the changes.
    pub fn initial_scan(&mut self) -> &mut Self {
        self.start = Start::InitialScan;
        self
    }

    /// How often CockroachDB sends a resolved timestamp, which is when the
    /// stream hands on what it holds: 1 second by default, at least 10 ms.
    pub fn resolved(&mut self, every: Duration) -> &mut Self {
        self.resolved = every.max(Duration::from_millis(10));
        self
    }

    /// Adds a changefeed option, as `WITH` takes it, such as
    /// `"schema_change_policy = 'stop'"`. It is SQL, written as given.
    pub fn option(&mut self, sql: &str) -> &mut Self {
        self.extra.push(sql.to_owned());
        self
    }

    /// How long the feed may send nothing at all, not even a resolved
    /// timestamp, before it is taken as broken: 30 seconds by default, and
    /// never less than two resolved intervals.
    pub fn server_timeout(&mut self, d: Duration) -> &mut Self {
        self.server_timeout = d;
        self
    }

    pub(crate) fn silence(&self) -> Duration {
        self.server_timeout.max(self.resolved * 2)
    }

    /// Whether a feed that breaks (a node restarts, a connection drops) is
    /// started again, on a new connection, from the last resolved
    /// timestamp: on by default. A feed that breaks again before it sent
    /// anything is an error.
    pub fn restart(&mut self, on: bool) -> &mut Self {
        self.restart = on;
        self
    }
}

/// Quotes each part of a dotted name that needs it. A part already in
/// double quotes is kept as it is, dots and all, but only if it is one whole
/// quoted name: any other quote is quoted itself, so no name can end its
/// quotes early and run on as SQL.
pub(crate) fn quote_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    let mut rest = name;
    loop {
        let end = quoted_part(rest);
        let (part, after) = if end > 0 && (end == rest.len() || rest.as_bytes().get(end) == Some(&b'.')) {
            (rest.get(..end).unwrap_or(""), rest.get(end..).unwrap_or(""))
        } else {
            match rest.find('.') {
                Some(dot) => (rest.get(..dot).unwrap_or(""), rest.get(dot..).unwrap_or("")),
                None => (rest, ""),
            }
        };
        if end > 0 && part.len() == end {
            out.push_str(part);
        } else {
            quote_part(&mut out, part);
        }
        match after.strip_prefix('.') {
            Some(r) => {
                out.push('.');
                rest = r;
            }
            None => return out,
        }
    }
}

fn quoted_part(s: &str) -> usize {
    let b = s.as_bytes();
    if b.first() != Some(&b'"') {
        return 0;
    }
    let mut i = 1;
    while let Some(&c) = b.get(i) {
        if c == b'"' {
            if b.get(i + 1) == Some(&b'"') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    0
}

fn quote_part(out: &mut String, p: &str) {
    if !p.is_empty() && p.bytes().all(|b| b == b'_' || b.is_ascii_lowercase() || b.is_ascii_digit()) {
        out.push_str(p);
        return;
    }
    out.push('"');
    out.push_str(&p.replace('"', "\"\""));
    out.push('"');
}

/// The first `FAMILY` of a `CREATE TABLE` statement, which CockroachDB
/// writes only when a table has several.
pub(crate) fn first_family(create: &str) -> Option<String> {
    for line in create.lines() {
        let Some(rest) = line.trim().strip_prefix("FAMILY ") else { continue };
        if let Some(q) = rest.strip_prefix('"') {
            let mut name = String::new();
            let mut chars = q.chars().peekable();
            while let Some(c) = chars.next() {
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                        name.push('"');
                        continue;
                    }
                    break;
                }
                name.push(c);
            }
            return Some(name);
        }
        return Some(rest.split(' ').next().unwrap_or("").to_owned());
    }
    None
}

/// The `CREATE CHANGEFEED` statement.
pub(crate) fn create_sql(o: &ChangefeedOptions, start: &Start, now: Option<&str>) -> String {
    let every = format!("'{}ms'", o.resolved.as_millis());
    let mut sql = String::from("CREATE CHANGEFEED FOR ");
    for (i, t) in o.tables.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_name(t));
    }
    // min_checkpoint_frequency defaults to 30s, which would hold every
    // change that long. split_column_families lets the feed watch a table
    // of several families, which it otherwise refuses.
    sql.push_str(" WITH updated, diff, full_table_name, split_column_families, resolved = ");
    sql.push_str(&every);
    sql.push_str(", min_checkpoint_frequency = ");
    sql.push_str(&every);
    match (start, now) {
        (Start::After(h), _) => sql.push_str(&format!(", cursor = '{h}'")),
        (Start::At(t), _) => sql.push_str(&format!(", cursor = '{}'", Hlc::at(*t))),
        (Start::InitialScan, _) => sql.push_str(", initial_scan = 'yes'"),
        // A cursor read before the stream is returned, so every change
        // committed after that is in the feed; without one the feed would
        // start when the server got to the statement.
        (Start::Now, Some(now)) => {
            sql.push_str(", cursor = '");
            sql.push_str(now);
            sql.push('\'');
        }
        (Start::Now, None) => {}
    }
    for x in &o.extra {
        sql.push_str(", ");
        sql.push_str(x);
    }
    sql
}

/// A table's database, schema and name, from any name CockroachDB takes.
pub(crate) const TABLE_SQL: &str = "SELECT current_database(), n.nspname, c.relname \
     FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
     WHERE c.oid = $1::STRING::REGCLASS";

/// A table's primary key columns, in order.
pub(crate) const KEY_SQL: &str = "SELECT k.column_name::STRING \
     FROM information_schema.table_constraints c \
     JOIN information_schema.key_column_usage k \
       ON k.constraint_catalog = c.constraint_catalog AND k.constraint_schema = c.constraint_schema \
       AND k.constraint_name = c.constraint_name AND k.table_name = c.table_name \
     WHERE c.constraint_type = 'PRIMARY KEY' AND c.table_schema = $1 AND c.table_name = $2 \
     ORDER BY k.ordinal_position";

// ---- what the stream hands on ---------------------------------------------------

/// What [`ChangefeedStream::next`](crate::ChangefeedStream::next) returns.
#[derive(Debug)]
pub enum Event<'a> {
    /// A row's change.
    Change(Change<'a>),
    /// A resolved timestamp: every change at or before it has been handed
    /// on. The position to save.
    Resolved(Hlc),
}

/// A table the feed watches.
#[derive(Debug)]
pub(crate) struct TableInfo {
    /// `database.schema.table`, as the feed names it.
    pub(crate) full: String,
    /// Where the schema and the table start in `full`.
    pub(crate) dots: (usize, usize),
    pub(crate) key: Vec<String>,
    /// Its first column family, when it has several.
    pub(crate) first_family: Option<String>,
}

impl TableInfo {
    pub(crate) fn new(
        database: &str,
        schema: &str,
        table: &str,
        key: Vec<String>,
        first_family: Option<String>,
    ) -> Self {
        let full = format!("{database}.{schema}.{table}");
        TableInfo { dots: (database.len(), database.len() + 1 + schema.len()), full, key, first_family }
    }

    fn table(&self) -> Table<'_> {
        let (a, b) = self.dots;
        Table {
            database: self.full.get(..a).unwrap_or(""),
            schema: self.full.get(a + 1..b).unwrap_or(""),
            table: self.full.get(b + 1..).unwrap_or(""),
        }
    }
}

/// One column family's image of a row, as one feed message sent it; ranges
/// into the stream's buffer.
#[derive(Clone, Debug)]
pub(crate) struct Img {
    at: Hlc,
    group: u32,
    seq: u32,
    table: u16,
    family: Range<u32>,
    key: Range<u32>,
    before: Option<Range<u32>>,
    after: Option<Range<u32>>,
}

/// A row's change: one transaction's write to one row.
pub struct Change<'a> {
    imgs: &'a [Img],
    buf: &'a str,
    table: &'a TableInfo,
    op: Op,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change")
            .field("op", &self.op)
            .field("table", &self.table.full)
            .field("key", &self.key())
            .field("updated", &self.updated())
            .field("before", &self.before())
            .field("after", &self.after())
            .finish()
    }
}

fn slice<'a>(buf: &'a str, r: &Range<u32>) -> &'a str {
    buf.get(r.start as usize..r.end as usize).unwrap_or("")
}

impl<'a> Change<'a> {
    /// Insert, update or delete.
    pub fn op(&self) -> Op {
        self.op
    }

    /// The table.
    pub fn table(&self) -> Table<'a> {
        self.table.table()
    }

    /// The primary key's values, a JSON array in the order of
    /// [`key_columns`](Self::key_columns).
    pub fn key(&self) -> Json<'a> {
        self.imgs.first().map_or(NULL, |i| Json::checked(slice(self.buf, &i.key)))
    }

    /// The primary key's columns.
    pub fn key_columns(&self) -> &'a [String] {
        &self.table.key
    }

    /// The value of key column `name`.
    pub fn key_value(&self, name: &str) -> Option<Json<'a>> {
        let i = self.table.key.iter().position(|k| k == name)?;
        self.key().elements().nth(i)
    }

    /// The commit timestamp of the transaction that made the change.
    pub fn updated(&self) -> Hlc {
        self.imgs.first().map_or(Hlc::default(), |i| i.at)
    }

    /// The commit time.
    pub fn commit_time(&self) -> SystemTime {
        self.updated().time()
    }

    /// The row before: `None` for an insert. For a table of several column
    /// families, the columns of the families the change touched.
    pub fn before(&self) -> Option<Image<'a>> {
        (self.op != Op::Insert).then_some(Image { imgs: self.imgs, buf: self.buf, after: false })
    }

    /// The row after: `None` for a delete.
    pub fn after(&self) -> Option<Image<'a>> {
        (self.op != Op::Delete).then_some(Image { imgs: self.imgs, buf: self.buf, after: true })
    }
}

/// A row's columns before or after a change, read in place.
#[derive(Clone, Copy)]
pub struct Image<'a> {
    imgs: &'a [Img],
    buf: &'a str,
    after: bool,
}

impl fmt::Debug for Image<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut m = f.debug_map();
        for (k, v) in self.columns() {
            m.entry(&k, &v);
        }
        m.finish()
    }
}

impl<'a> Image<'a> {
    fn sides(&self, img: &Img) -> (Option<Json<'a>>, Option<Json<'a>>) {
        let (this, other) = if self.after { (&img.after, &img.before) } else { (&img.before, &img.after) };
        (
            this.as_ref().map(|r| Json::checked(slice(self.buf, r))),
            other.as_ref().map(|r| Json::checked(slice(self.buf, r))),
        )
    }

    /// Column `name`, or `None` if the image has no such column. A column
    /// of a family whose columns were all NULL on this side is NULL.
    pub fn get(&self, name: &str) -> Option<Json<'a>> {
        for img in self.imgs {
            match self.sides(img) {
                (Some(this), _) => {
                    if let Some(v) = this.get(name) {
                        return Some(v);
                    }
                }
                (None, Some(other)) => {
                    if other.get(name).is_some() {
                        return Some(NULL);
                    }
                }
                (None, None) => {}
            }
        }
        None
    }

    /// Every column: its name, as a JSON string, and its value.
    pub fn columns(&self) -> impl Iterator<Item = (Json<'a>, Json<'a>)> + 'a {
        let me = *self;
        self.imgs.iter().flat_map(move |img| {
            let (this, other) = me.sides(img);
            let null = this.is_none();
            this.or(other)
                .map(|j| j.entries())
                .into_iter()
                .flatten()
                .map(move |(k, v)| (k, if null { NULL } else { v }))
        })
    }
}

// ---- the stream's state ---------------------------------------------------------

/// What a feed's stream holds between calls: the tables, the changes not
/// yet covered by a resolved timestamp, and those ready to hand on.
#[derive(Debug)]
pub(crate) struct FeedState {
    pub(crate) tables: Vec<TableInfo>,
    /// The bytes of every held and ready change, checked UTF-8.
    buf: String,
    spare: String,
    held: Vec<Img>,
    ready: Vec<Img>,
    /// The next ready change.
    pos: usize,
    /// A resolved timestamp to hand on once the ready changes are.
    resolved_owed: Option<Hlc>,
    /// The last resolved timestamp handed on, or the one the feed started
    /// after: changes at or before it are not handed on again.
    pub(crate) resolved: Hlc,
    seq: u32,
    /// Whether the feed sent anything since it last started.
    pub(crate) fresh: bool,
}

/// What `take` made of one feed row.
pub(crate) enum Took {
    Held,
    Ready,
}

/// The largest buffer kept once it is empty again.
const KEEP: usize = 1 << 20;
const SHRINK_TO: usize = 64 << 10;

impl FeedState {
    pub(crate) fn new(tables: Vec<TableInfo>, after: Option<Hlc>) -> Self {
        FeedState {
            tables,
            buf: String::new(),
            spare: String::new(),
            held: Vec::new(),
            ready: Vec::new(),
            pos: 0,
            resolved_owed: None,
            resolved: after.unwrap_or_default(),
            seq: 0,
            fresh: false,
        }
    }

    /// Drops what a broken feed held: a feed started again from the last
    /// resolved timestamp sends it again.
    pub(crate) fn restarted(&mut self) {
        self.held.clear();
        self.fresh = false;
        if self.pos >= self.ready.len() && self.resolved_owed.is_none() {
            self.compact();
        }
    }

    /// Whether an event is ready to hand on.
    pub(crate) fn has_ready(&self) -> bool {
        self.pos < self.ready.len() || self.resolved_owed.is_some()
    }

    /// The next ready event.
    pub(crate) fn pop(&mut self) -> Option<Event<'_>> {
        if self.pos < self.ready.len() {
            let start = self.pos;
            let first = self.ready.get(start)?;
            let (at, group) = (first.at, first.group);
            let mut end = start + 1;
            while self.ready.get(end).is_some_and(|i| i.at == at && i.group == group) {
                end += 1;
            }
            self.pos = end;
            let imgs = self.ready.get(start..end)?;
            let table = self.tables.get(usize::from(first.table))?;
            let op = op_of(imgs, &self.buf, table);
            return Some(Event::Change(Change { imgs, buf: &self.buf, table, op }));
        }
        let at = self.resolved_owed.take()?;
        self.compact();
        Some(Event::Resolved(at))
    }

    /// Keeps only the held changes' bytes, at the start of the buffer.
    fn compact(&mut self) {
        self.ready.clear();
        self.pos = 0;
        if self.held.is_empty() {
            self.buf.clear();
        } else {
            self.spare.clear();
            for img in &mut self.held {
                for r in [Some(&mut img.family), Some(&mut img.key), img.before.as_mut(), img.after.as_mut()]
                    .into_iter()
                    .flatten()
                {
                    let start = self.spare.len() as u32;
                    self.spare.push_str(self.buf.get(r.start as usize..r.end as usize).unwrap_or(""));
                    *r = start..self.spare.len() as u32;
                }
            }
            std::mem::swap(&mut self.buf, &mut self.spare);
        }
        for b in [&mut self.buf, &mut self.spare] {
            if b.capacity() > KEEP && b.len() < SHRINK_TO {
                b.shrink_to(SHRINK_TO);
            }
        }
        if self.held.capacity() > 4096 && self.held.len() < 256 {
            self.held.shrink_to(256);
            self.ready.shrink_to(256);
        }
    }

    /// Takes one row of the feed: its table (`None` for a resolved
    /// timestamp), key and value.
    pub(crate) fn take(
        &mut self,
        table: Option<&[u8]>,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> crate::Result<Took> {
        self.fresh = true;
        let value = value.and_then(|v| std::str::from_utf8(v).ok()).filter(|v| json::check(v));
        let value = Json::checked(value.ok_or(bad("a changefeed value that is not JSON"))?);
        let Some(table) = table else {
            let at = value
                .get("resolved")
                .and_then(|r| r.as_str())
                .and_then(|r| Hlc::parse_bytes(r.as_bytes()))
                .ok_or(bad("a resolved timestamp that is not one"))?;
            return Ok(self.resolve(at));
        };
        let at = value
            .get("updated")
            .and_then(|r| r.as_str())
            .and_then(|r| Hlc::parse_bytes(r.as_bytes()))
            .ok_or(bad("a change without its updated timestamp"))?;
        if at <= self.resolved {
            // Handed on before the feed started again.
            return Ok(Took::Held);
        }
        let table = std::str::from_utf8(table).map_err(|_| bad("a table name that is not UTF-8"))?;
        let (ti, family) = self.table_of(table).ok_or(bad("a change to a table the feed does not watch"))?;
        let key = key.and_then(|k| std::str::from_utf8(k).ok()).filter(|k| json::check(k));
        let key = key.ok_or(bad("a changefeed key that is not JSON"))?;
        let several = self.tables.get(usize::from(ti)).is_some_and(|t| t.first_family.is_some());
        let before = value.get("before").filter(|v| !v.is_null()).map(|v| v.raw());
        let after = value.get("after").filter(|v| !v.is_null()).map(|v| v.raw());

        if self.buf.len() + family.len() + key.len() + before.map_or(0, str::len) + after.map_or(0, str::len)
            > u32::MAX as usize
        {
            return Err(bad("a changefeed holding more than 4 GiB"));
        }
        let mut push = |s: &str| {
            let start = self.buf.len() as u32;
            self.buf.push_str(s);
            start..self.buf.len() as u32
        };
        let family = push(family);
        let key = push(key);
        let before = before.map(&mut push);
        let after = after.map(&mut push);
        let seq = self.seq;
        self.seq = self.seq.wrapping_add(1);
        // The families of one row changed at one time are one change.
        let mut group = seq;
        if several {
            let k = slice(&self.buf, &key);
            if let Some(g) =
                self.held.iter().rev().find(|h| h.at == at && h.table == ti && slice(&self.buf, &h.key) == k)
            {
                group = g.group;
            }
        }
        self.held.push(Img { at, group, seq, table: ti, family, key, before, after });
        Ok(Took::Held)
    }

    fn table_of<'s>(&self, name: &'s str) -> Option<(u16, &'s str)> {
        for (i, t) in self.tables.iter().enumerate() {
            let i = u16::try_from(i).ok()?;
            if name == t.full {
                return Some((i, ""));
            }
            if let Some(f) = name.strip_prefix(t.full.as_str()).and_then(|r| r.strip_prefix('.')) {
                return Some((i, f));
            }
        }
        None
    }

    /// Moves the held changes at or before `at` to the ready ones, in commit
    /// order.
    fn resolve(&mut self, at: Hlc) -> Took {
        if at <= self.resolved {
            return Took::Held;
        }
        self.held.sort_unstable_by_key(|h| (h.at, h.group, h.seq));
        let n = self.held.partition_point(|h| h.at <= at);
        self.ready.extend(self.held.drain(..n));
        self.resolved = at;
        self.resolved_owed = Some(at);
        Took::Ready
    }
}

fn bad(what: &'static str) -> crate::Error {
    crate::Error::Protocol(what)
}

/// The operation of a change. The first family of a row is stored while
/// the row exists, so it alone tells an insert (no before) and a delete (no
/// after) from an update; a change that left it alone is an update.
fn op_of(imgs: &[Img], buf: &str, table: &TableInfo) -> Op {
    let of = |i: &Img| match (&i.before, &i.after) {
        (_, None) => Op::Delete,
        (None, Some(_)) => Op::Insert,
        _ => Op::Update,
    };
    match &table.first_family {
        None => imgs.first().map_or(Op::Update, of),
        Some(first) => imgs.iter().find(|i| slice(buf, &i.family) == first).map_or(Op::Update, of),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(families: bool) -> FeedState {
        FeedState::new(
            vec![TableInfo::new("db", "public", "t", vec!["id".into()], families.then(|| "primary".to_owned()))],
            None,
        )
    }

    fn change(s: &mut FeedState, table: &str, key: &str, value: &str) {
        assert!(matches!(s.take(Some(table.as_bytes()), Some(key.as_bytes()), Some(value.as_bytes())), Ok(Took::Held)));
    }

    fn resolved(s: &mut FeedState, at: &str) {
        let v = format!(r#"{{"resolved": "{at}"}}"#);
        s.take(None, None, Some(v.as_bytes())).unwrap();
    }

    #[test]
    fn timestamps() {
        let h: Hlc = "1700000000000000000.0000000002".parse().unwrap();
        assert_eq!(h, Hlc { wall: 1_700_000_000_000_000_000, logical: 2 });
        assert_eq!(h.to_string(), "1700000000000000000.0000000002");
        assert_eq!("17".parse::<Hlc>().unwrap(), Hlc { wall: 17, logical: 0 });
        for bad in ["", ".", "x.1", "1.x", "0.0", "1.12345678901", "-1.0", "99999999999999999999.0", "1.4294967296"] {
            assert!(bad.parse::<Hlc>().is_err(), "{bad}");
        }
        assert!(Hlc { wall: 1, logical: 9 } < Hlc { wall: 2, logical: 0 });
    }

    #[test]
    fn names_and_statements() {
        assert_eq!(quote_name("t"), "t");
        assert_eq!(quote_name("db.public.T"), "db.public.\"T\"");
        assert_eq!(quote_name("\"a.b\".c"), "\"a.b\".c");
        assert_eq!(quote_name("x\"; DROP TABLE y; --"), "\"x\"\"; DROP TABLE y; --\"");
        assert_eq!(quote_name("\"a\"b"), "\"\"\"a\"\"b\"");
        assert_eq!(
            first_family("CREATE TABLE t (\n a INT8,\n FAMILY \"f 1\" (a),\n FAMILY f2 (b)\n)").as_deref(),
            Some("f 1")
        );
        assert_eq!(first_family("CREATE TABLE t (\n FAMILY fam_0_a (a, b)\n)").as_deref(), Some("fam_0_a"));
        assert_eq!(first_family("CREATE TABLE t (a INT8)"), None);
        let mut o = ChangefeedOptions::new(&["t", "s.u"]);
        o.resolved(Duration::from_millis(250)).option("schema_change_policy = 'stop'");
        assert_eq!(
            create_sql(&o, &o.start, Some("17.0000000000")),
            "CREATE CHANGEFEED FOR t, s.u WITH updated, diff, full_table_name, split_column_families, resolved = '250ms', \
             min_checkpoint_frequency = '250ms', cursor = '17.0000000000', schema_change_policy = 'stop'"
        );
    }

    #[test]
    fn holds_changes_until_resolved_then_sorts_them() {
        let mut s = state(false);
        change(
            &mut s,
            "db.public.t",
            "[2]",
            r#"{"after": {"id": 2, "v": "b"}, "before": null, "updated": "20.0000000000"}"#,
        );
        change(
            &mut s,
            "db.public.t",
            "[1]",
            r#"{"after": {"id": 1, "v": "a"}, "before": null, "updated": "10.0000000000"}"#,
        );
        change(
            &mut s,
            "db.public.t",
            "[1]",
            r#"{"after": {"id": 1, "v": "c"}, "before": {"id": 1, "v": "a"}, "updated": "30.0000000000"}"#,
        );
        assert!(!s.has_ready());
        resolved(&mut s, "25.0000000000");
        let mut seen = Vec::new();
        while let Some(ev) = s.pop() {
            match ev {
                Event::Change(c) => {
                    assert!(c.before().is_none());
                    seen.push((
                        c.op(),
                        c.updated().wall,
                        c.after().unwrap().get("v").unwrap().as_str().unwrap().into_owned(),
                    ));
                    assert_eq!(c.table(), Table { database: "db", schema: "public", table: "t" });
                }
                Event::Resolved(at) => seen.push((Op::Ddl, at.wall, String::new())),
            }
        }
        assert_eq!(
            seen,
            [(Op::Insert, 10, "a".to_owned()), (Op::Insert, 20, "b".to_owned()), (Op::Ddl, 25, String::new())]
        );
        // The held one survives the compaction.
        change(
            &mut s,
            "db.public.t",
            "[1]",
            r#"{"after": null, "before": {"id": 1, "v": "c"}, "updated": "40.0000000000"}"#,
        );
        resolved(&mut s, "50.0000000000");
        let Some(Event::Change(c)) = s.pop() else { panic!() };
        assert_eq!((c.op(), c.updated().wall), (Op::Update, 30));
        assert_eq!(c.before().unwrap().get("v").unwrap().as_str().unwrap(), "a");
        assert_eq!(c.key_value("id").unwrap().as_i64(), Some(1));
        let Some(Event::Change(c)) = s.pop() else { panic!() };
        assert_eq!(c.op(), Op::Delete);
        assert!(c.after().is_none());
        assert!(matches!(s.pop(), Some(Event::Resolved(h)) if h.wall == 50));
        assert!(s.pop().is_none());
        // What a restarted feed sends again is not handed on twice.
        change(&mut s, "db.public.t", "[1]", r#"{"after": null, "before": {"id": 1}, "updated": "40.0000000000"}"#);
        resolved(&mut s, "45.0000000000");
        assert!(s.pop().is_none());
    }

    #[test]
    fn puts_column_families_back_together() {
        let mut s = state(true);
        // An insert writes both families; an update one; a delete both.
        change(
            &mut s,
            "db.public.t.primary",
            "[1]",
            r#"{"after": {"id": 1, "a": 1}, "before": null, "updated": "10.0000000000"}"#,
        );
        change(&mut s, "db.public.t.f2", "[1]", r#"{"after": {"b": "x"}, "before": null, "updated": "10.0000000000"}"#);
        change(&mut s, "db.public.t.f2", "[1]", r#"{"after": null, "before": {"b": "x"}, "updated": "20.0000000000"}"#);
        change(
            &mut s,
            "db.public.t.primary",
            "[1]",
            r#"{"after": null, "before": {"id": 1, "a": 1}, "updated": "30.0000000000"}"#,
        );
        resolved(&mut s, "30.0000000000");
        let Some(Event::Change(c)) = s.pop() else { panic!() };
        assert_eq!(c.op(), Op::Insert);
        let a = c.after().unwrap();
        assert_eq!((a.get("a").unwrap().as_i64(), a.get("b").unwrap().as_str().unwrap().as_ref()), (Some(1), "x"));
        assert_eq!(a.columns().count(), 3);
        let Some(Event::Change(c)) = s.pop() else { panic!() };
        // Family f2 set all NULL: an update, its columns NULL after.
        assert_eq!(c.op(), Op::Update);
        assert!(c.after().unwrap().get("b").unwrap().is_null());
        assert!(c.after().unwrap().get("a").is_none());
        assert_eq!(c.before().unwrap().get("b").unwrap().as_str().unwrap(), "x");
        let Some(Event::Change(c)) = s.pop() else { panic!() };
        assert_eq!(c.op(), Op::Delete);
        assert!(matches!(s.pop(), Some(Event::Resolved(_))));
    }

    #[test]
    fn broken_rows_are_errors() {
        let mut s = state(false);
        let ok = br#"{"after": {"id": 1}, "updated": "10.0000000000"}"#;
        for (t, k, v) in [
            (Some(&b"db.public.t"[..]), Some(&b"[1]"[..]), None),
            (Some(b"db.public.t"), Some(b"[1"), Some(&ok[..])),
            (Some(b"db.public.t"), None, Some(ok)),
            (Some(b"db.public.zz"), Some(b"[1]"), Some(ok)),
            (Some(b"\xff"), Some(b"[1]"), Some(ok)),
            (Some(b"db.public.t"), Some(b"[1]"), Some(br#"{"after": {}, "updated": "x"}"#)),
            (Some(b"db.public.t"), Some(b"[1]"), Some(br#"{"after": {}}"#)),
            (Some(b"db.public.t"), Some(b"[1]"), Some(b"{\"after\": \xff}")),
            (None, None, Some(br#"{"resolved": 5}"#)),
            (None, None, Some(b"{")),
        ] {
            assert!(s.take(t, k, v).is_err());
        }
    }
}
