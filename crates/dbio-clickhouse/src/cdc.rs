//! Change data capture from ClickHouse, by polling.
//!
//! ClickHouse keeps no log of changes, so a [`PollStream`](crate::PollStream)
//! polls: it reads the rows whose cursor columns, compared in order as a
//! tuple, are past the last row it handed on, in the cursor's order. That
//! catches every row inserted with a cursor greater than any before it,
//! such as an insertion time (`DateTime64(6) DEFAULT now64(6)`), a
//! sequence or a `ReplacingMergeTree`'s version, followed by a column that
//! tells rows of the same time apart, such as the key.
//!
//! It does not see `ALTER TABLE ... UPDATE` or `DELETE` mutations, or
//! lightweight deletes, which change rows in place. On a
//! `ReplacingMergeTree`, write a change as a new row with a greater
//! version and a delete as a row with `is_deleted = 1`, and set
//! [`PollOptions::replacing`] and [`PollOptions::deleted`]: each row is then
//! an [`Op::Replace`] of its key, or an [`Op::Delete`].
//!
//! Every change carries its position, the cursor as text: a stream resumed
//! after it with [`PollOptions::after`] reads on after that row. The
//! position's text is a JSON array of strings, as caduceus writes it.
//!
//! One poll is one query, its rows read block by block as they are asked
//! for. Once warm, a poll and its rows allocate nothing.

use crate::column::Column;
use crate::error::{Error, Result};
use crate::row::{ColumnIndex, Row};
use crate::types::{FromSql, Value};
use std::fmt::{self, Write as _};
use std::time::{Duration, Instant};

pub use dbio_core::cdc::{Op, Table};

// ---- positions ----------------------------------------------------------------

/// Where a poll stream stands: the cursor of the last row handed on, each
/// column's value as `toString` gives it. Its text is a JSON array of
/// strings.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct PollPosition {
    values: Vec<String>,
}

impl PollPosition {
    /// A position of these cursor values.
    pub fn new(values: &[&str]) -> Self {
        PollPosition { values: values.iter().map(|v| (*v).to_owned()).collect() }
    }

    /// The cursor's values.
    pub fn values(&self) -> impl Iterator<Item = &str> {
        self.values.iter().map(String::as_str)
    }
}

impl fmt::Display for PollPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_json(f, self.values.iter().map(String::as_bytes))
    }
}

/// Writes values as a JSON array of strings.
fn write_json<'a>(out: &mut impl fmt::Write, values: impl Iterator<Item = &'a [u8]>) -> fmt::Result {
    out.write_char('[')?;
    for (i, v) in values.enumerate() {
        if i > 0 {
            out.write_char(',')?;
        }
        out.write_char('"')?;
        for chunk in v.utf8_chunks() {
            for c in chunk.valid().chars() {
                match c {
                    '"' => out.write_str("\\\"")?,
                    '\\' => out.write_str("\\\\")?,
                    c if (c as u32) < 0x20 => write!(out, "\\u{:04x}", c as u32)?,
                    c => out.write_char(c)?,
                }
            }
            if !chunk.invalid().is_empty() {
                out.write_char('\u{fffd}')?;
            }
        }
        out.write_char('"')?;
    }
    out.write_char(']')
}

impl std::str::FromStr for PollPosition {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        const BAD: Error = Error::Usage("a poll position is a JSON array of strings");
        let mut values = Vec::new();
        let mut it = s.trim().chars().peekable();
        if it.next() != Some('[') {
            return Err(BAD);
        }
        let skip_ws = |it: &mut std::iter::Peekable<std::str::Chars<'_>>| {
            while it.peek().is_some_and(|c| c.is_whitespace()) {
                it.next();
            }
        };
        skip_ws(&mut it);
        if it.peek() == Some(&']') {
            it.next();
        } else {
            loop {
                skip_ws(&mut it);
                if it.next() != Some('"') {
                    return Err(BAD);
                }
                let mut v = String::new();
                loop {
                    match it.next().ok_or(BAD)? {
                        '"' => break,
                        '\\' => match it.next().ok_or(BAD)? {
                            '"' => v.push('"'),
                            '\\' => v.push('\\'),
                            '/' => v.push('/'),
                            'b' => v.push('\u{8}'),
                            'f' => v.push('\u{c}'),
                            'n' => v.push('\n'),
                            'r' => v.push('\r'),
                            't' => v.push('\t'),
                            'u' => {
                                let mut n = 0u32;
                                for _ in 0..4 {
                                    n = n * 16 + it.next().and_then(|c| c.to_digit(16)).ok_or(BAD)?;
                                }
                                v.push(char::from_u32(n).unwrap_or('\u{fffd}'));
                            }
                            _ => return Err(BAD),
                        },
                        c => v.push(c),
                    }
                }
                values.push(v);
                skip_ws(&mut it);
                match it.next() {
                    Some(',') => {}
                    Some(']') => break,
                    _ => return Err(BAD),
                }
            }
        }
        skip_ws(&mut it);
        if it.next().is_some() || values.is_empty() {
            return Err(BAD);
        }
        Ok(PollPosition { values })
    }
}

impl dbio_core::cdc::Position for PollPosition {}

// ---- options ------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum Start {
    Now,
    Beginning,
    After(PollPosition),
}

/// What a [`PollStream`](crate::PollStream) reads.
#[derive(Clone, Debug)]
pub struct PollOptions {
    table: String,
    cursor: Vec<String>,
    key: Vec<String>,
    columns: Vec<String>,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    lag: Duration,
    interval: Duration,
    batch: u32,
    settings: Vec<(String, String)>,
}

impl PollOptions {
    /// Reads the rows of `table` (`table` or `database.table`) inserted
    /// from now on, ordered by the `cursor` columns, compared in order as a
    /// tuple. Their values must grow with every row inserted.
    pub fn new(table: &str, cursor: &[&str]) -> Self {
        PollOptions {
            table: table.to_owned(),
            cursor: cursor.iter().map(|c| (*c).to_owned()).collect(),
            key: Vec::new(),
            columns: Vec::new(),
            replacing: false,
            deleted: None,
            start: Start::Now,
            lag: Duration::ZERO,
            interval: Duration::from_secs(1),
            batch: 10_000,
            settings: Vec::new(),
        }
    }

    /// The columns that identify a row, for [`Change::key`].
    pub fn key(&mut self, columns: &[&str]) -> &mut Self {
        self.key = columns.iter().map(|c| (*c).to_owned()).collect();
        self
    }

    /// The columns a change carries: all of them by default.
    pub fn columns(&mut self, columns: &[&str]) -> &mut Self {
        self.columns = columns.iter().map(|c| (*c).to_owned()).collect();
        self
    }

    /// The table is a `ReplacingMergeTree` whose rows replace those of the
    /// same key: each is an [`Op::Replace`], not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A `UInt8` or `Bool` column, a `ReplacingMergeTree`'s `is_deleted`,
    /// whose value 1 makes a row an [`Op::Delete`] of its key.
    pub fn deleted(&mut self, column: &str) -> &mut Self {
        self.deleted = Some(column.to_owned());
        self
    }

    /// Reads every row the table holds first, not only those from now.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// Resumes after a change's [`Change::position`].
    pub fn after(&mut self, position: PollPosition) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// Holds back the rows whose first cursor column, a time, is less than
    /// `lag` ago, so that an insert still running, or a clock a little
    /// behind, does not put a row behind the cursor after it moved on.
    /// None by default.
    pub fn lag(&mut self, lag: Duration) -> &mut Self {
        self.lag = lag;
        self
    }

    /// How long to wait after a poll that found nothing: a second by
    /// default, between 1 ms and an hour.
    pub fn interval(&mut self, d: Duration) -> &mut Self {
        self.interval = d.clamp(Duration::from_millis(1), Duration::from_secs(3600));
        self
    }

    /// The most rows one poll reads, 10 000 by default; rows tied on the
    /// cursor with the last are read with it.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    /// A setting every poll runs with, such as
    /// `select_sequential_consistency` for a replicated table read on a
    /// replica that may lag.
    pub fn setting(&mut self, name: &str, value: &str) -> &mut Self {
        self.settings.push((name.to_owned(), value.to_owned()));
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }

    fn check(&self) -> Result<()> {
        if self.table.is_empty() {
            return Err(Error::Usage("a poll stream needs a table"));
        }
        if self.cursor.is_empty() {
            return Err(Error::Usage("a poll stream needs at least one cursor column"));
        }
        if let Start::After(p) = &self.start {
            if p.values.len() != self.cursor.len() {
                return Err(Error::Usage("the position does not have a value for each cursor column"));
            }
        }
        for (name, _) in &self.settings {
            if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
                return Err(Error::Usage("a setting's name is letters, digits and _"));
            }
        }
        Ok(())
    }
}

// ---- SQL --------------------------------------------------------------------

/// Writes an identifier, quoted unless it already is.
fn ident(out: &mut String, s: &str) {
    if s.starts_with('`') || s.starts_with('"') {
        out.push_str(s);
        return;
    }
    out.push('`');
    for c in s.chars() {
        if c == '`' || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('`');
}

fn idents(out: &mut String, names: &[String]) {
    for (i, n) in names.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        ident(out, n);
    }
}

fn unquote(s: &str) -> &str {
    let b = s.as_bytes();
    match (b.first(), b.last()) {
        (Some(b'`'), Some(b'`')) | (Some(b'"'), Some(b'"')) if b.len() >= 2 => s.get(1..s.len() - 1).unwrap_or(s),
        _ => s,
    }
}

/// Writes a string literal: quotes and backslashes escaped, and every byte
/// outside printable ASCII as `\xHH`, so the SQL is ASCII whatever the
/// value.
fn literal(out: &mut String, v: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('\'');
    for &c in v {
        match c {
            b'\'' | b'\\' => {
                out.push('\\');
                out.push(char::from(c));
            }
            0x20..=0x7e => out.push(char::from(c)),
            _ => {
                out.push_str("\\x");
                out.push(char::from(HEX.get(usize::from(c >> 4)).copied().unwrap_or(b'0')));
                out.push(char::from(HEX.get(usize::from(c & 15)).copied().unwrap_or(b'0')));
            }
        }
    }
    out.push('\'');
}

// ---- changes ------------------------------------------------------------------

/// A row read by a poll, as a change.
#[derive(Clone, Copy)]
pub struct Change<'a> {
    op: Op,
    table: Table<'a>,
    row: Row<'a>,
    n: usize,
    key: &'a [usize],
    cursor: &'a Cursor,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change").field("op", &self.op).field("table", &self.table).finish_non_exhaustive()
    }
}

impl<'a> Change<'a> {
    /// [`Op::Insert`]; [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) table; [`Op::Delete`] for a
    /// row marked [`deleted`](PollOptions::deleted), whose values are
    /// those of the row deleted.
    pub fn op(&self) -> Op {
        self.op
    }

    /// The table.
    pub fn table(&self) -> Table<'a> {
        self.table
    }

    /// The row's columns.
    pub fn columns(&self) -> &'a [Column] {
        self.row.cols.get(..self.n).unwrap_or_default()
    }

    /// The value of a column, by position or by name, converted to `T`.
    pub fn get<T: FromSql<'a>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        T::from_value(self.value(idx)?)
    }

    /// The value of a column, to convert later or to walk.
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'a>> {
        match idx.index(self.columns()) {
            Some(i) => self.row.value(i),
            None => Err(Error::ColumnNotFound),
        }
    }

    /// Whether a column is NULL.
    pub fn is_null(&self, idx: usize) -> bool {
        idx >= self.n || self.row.is_null(idx)
    }

    /// The [`key`](PollOptions::key) columns and their values.
    pub fn key(&self) -> impl Iterator<Item = (&'a str, Value<'a>)> + 'a {
        let row = self.row;
        self.key.iter().filter_map(move |&i| Some((row.cols.get(i)?.name(), row.value(i).ok()?)))
    }

    /// What to save: [`PollOptions::after`] resumes after this row.
    pub fn position(&self) -> PollPosition {
        PollPosition { values: self.cursor.values().map(|v| String::from_utf8_lossy(v).into_owned()).collect() }
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        write_json(out, self.cursor.values())
    }
}

/// The cursor of the last row handed on, as text.
#[derive(Debug, Default)]
pub(crate) struct Cursor {
    buf: Vec<u8>,
    ends: Vec<usize>,
}

impl Cursor {
    fn values(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&e| {
            let v = self.buf.get(start..e).unwrap_or_default();
            start = e;
            v
        })
    }

    fn is_set(&self) -> bool {
        !self.ends.is_empty()
    }
}

// ---- the stream's state ---------------------------------------------------------

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    database: String,
    table: String,
    /// `SELECT columns, toString(cursor)... FROM table`.
    head: String,
    /// The columns' list, the cursor's as text, ` FROM table`, and the
    /// cursor's order backwards.
    cols: String,
    texts: String,
    from: String,
    desc: String,
    /// The lag's condition, if any.
    lag: String,
    /// ` ORDER BY cursor LIMIT n WITH TIES SETTINGS ...`.
    tail: String,
    /// The cursor columns, quoted, and their types as literals.
    cursor_cols: String,
    types: Vec<String>,
    /// The SQL of the next poll, rebuilt in place.
    pub(crate) sql: String,
    cursor: Cursor,
    /// Columns of a change, and the key's and the deleted flag's positions.
    n: usize,
    key: Vec<usize>,
    deleted: Option<usize>,
    replacing: bool,
    pub(crate) interval: Duration,
    batch: u64,
    /// A poll under way: the next row of its block and the blocks read.
    pub(crate) open: bool,
    pub(crate) row: usize,
    pub(crate) blocks: u32,
    pub(crate) got: u64,
    pub(crate) idle_until: Option<Instant>,
}

impl PollState {
    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        opts.check()?;
        let (database, table) = match opts.table.split_once('.') {
            Some((d, t)) => (unquote(d).to_owned(), unquote(t).to_owned()),
            None => (String::new(), unquote(&opts.table).to_owned()),
        };
        let mut from = String::from(" FROM ");
        if !database.is_empty() {
            ident(&mut from, &database);
            from.push('.');
        }
        ident(&mut from, &table);

        let mut cols = String::new();
        if opts.columns.is_empty() {
            cols.push('*');
        } else {
            idents(&mut cols, &opts.columns);
        }
        let (mut texts, mut desc) = (String::new(), String::new());
        for (i, c) in opts.cursor.iter().enumerate() {
            if i > 0 {
                texts.push_str(", ");
                desc.push_str(", ");
            }
            texts.push_str("toString(");
            ident(&mut texts, c);
            texts.push(')');
            ident(&mut desc, c);
            desc.push_str(" DESC");
        }
        let head = format!("SELECT {cols}, {texts}{from}");

        let mut cursor_cols = String::new();
        idents(&mut cursor_cols, &opts.cursor);
        let mut lag = String::new();
        if !opts.lag.is_zero() {
            ident(&mut lag, opts.cursor.first().map_or("", String::as_str));
            let _ = write!(lag, " <= now64(9) - toIntervalMicrosecond({})", opts.lag.as_micros());
        }
        let mut tail = format!(" ORDER BY {cursor_cols} LIMIT {} WITH TIES", opts.batch);
        for (i, (k, v)) in opts.settings.iter().enumerate() {
            tail.push_str(if i == 0 { " SETTINGS " } else { ", " });
            tail.push_str(k);
            tail.push_str(" = ");
            literal(&mut tail, v.as_bytes());
        }
        let mut cursor = Cursor::default();
        if let Start::After(p) = &opts.start {
            for v in &p.values {
                cursor.buf.extend_from_slice(v.as_bytes());
                cursor.ends.push(cursor.buf.len());
            }
        }
        Ok(PollState {
            database,
            table,
            head,
            cols,
            texts,
            from,
            desc,
            lag,
            tail,
            cursor_cols,
            types: Vec::new(),
            sql: String::new(),
            cursor,
            n: 0,
            key: Vec::new(),
            deleted: None,
            replacing: opts.replacing,
            interval: opts.interval,
            batch: u64::from(opts.batch),
            open: false,
            row: 0,
            blocks: 0,
            got: 0,
            idle_until: None,
        })
    }

    /// The query that finds the columns: theirs, then the cursor's.
    pub(crate) fn describe_sql(&self) -> String {
        format!("SELECT {}, {}{} LIMIT 0", self.cols, self.cursor_cols, self.from)
    }

    /// Takes the columns [`describe_sql`](Self::describe_sql) found.
    pub(crate) fn describe(&mut self, cols: &[Column], opts: &PollOptions) -> Result<()> {
        let k = opts.cursor.len();
        let n = cols.len().checked_sub(k).ok_or(Error::Protocol("fewer columns than the cursor has"))?;
        let mine = cols.get(..n).unwrap_or_default();
        self.n = n;
        self.types = cols.get(n..).unwrap_or_default().iter().map(|c| c.type_name().to_owned()).collect();
        self.key.clear();
        for name in &opts.key {
            let name = unquote(name);
            let i = mine
                .iter()
                .position(|c| c.name() == name)
                .ok_or(Error::Usage("a key column is not among the columns read"))?;
            self.key.push(i);
        }
        self.deleted = match &opts.deleted {
            None => None,
            Some(name) => {
                let name = unquote(name);
                let i = mine
                    .iter()
                    .position(|c| c.name() == name)
                    .ok_or(Error::Usage("the deleted column is not among the columns read"))?;
                let ty = mine.get(i).map_or("", |c| c.type_name());
                if ty != "UInt8" && ty != "Bool" {
                    return Err(Error::Usage("the deleted column is not a UInt8 or a Bool"));
                }
                Some(i)
            }
        };
        Ok(())
    }

    /// The query that finds the last row now, to start after it.
    pub(crate) fn last_sql(&self) -> String {
        let lag = if self.lag.is_empty() { String::new() } else { format!(" WHERE {}", self.lag) };
        format!("SELECT {}{}{lag} ORDER BY {} LIMIT 1", self.texts, self.from, self.desc)
    }

    /// Starts after the row [`last_sql`](Self::last_sql) found.
    pub(crate) fn start_after(&mut self, row: &Row<'_>) -> Result<()> {
        self.set_cursor(row, 0)
    }

    fn set_cursor(&mut self, row: &Row<'_>, from: usize) -> Result<()> {
        self.cursor.buf.clear();
        self.cursor.ends.clear();
        for i in 0..self.types.len() {
            let v: &[u8] = row.get(from + i)?;
            self.cursor.buf.extend_from_slice(v);
            self.cursor.ends.push(self.cursor.buf.len());
        }
        Ok(())
    }

    /// A poll sent: its rows come next.
    pub(crate) fn started(&mut self) {
        self.open = true;
        self.row = 0;
        self.blocks = 1;
        self.got = 0;
    }

    /// A poll read to its end: one that did not fill its batch has caught
    /// up, and the next waits for the interval.
    pub(crate) fn ended(&mut self) {
        self.open = false;
        if self.got < self.batch {
            self.idle_until = Some(Instant::now() + self.interval);
        }
    }

    /// Builds the next poll's SQL in place.
    pub(crate) fn build(&mut self) {
        let sql = &mut self.sql;
        sql.clear();
        sql.push_str(&self.head);
        let mut and = false;
        if self.cursor.is_set() {
            sql.push_str(" WHERE (");
            sql.push_str(&self.cursor_cols);
            sql.push_str(") > (");
            for (i, (v, ty)) in self.cursor.values().zip(&self.types).enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str("CAST(");
                literal(sql, v);
                sql.push_str(", ");
                literal(sql, ty.as_bytes());
                sql.push(')');
            }
            sql.push(')');
            and = true;
        }
        if !self.lag.is_empty() {
            sql.push_str(if and { " AND " } else { " WHERE " });
            sql.push_str(&self.lag);
        }
        sql.push_str(&self.tail);
    }

    /// Hands on a row of the poll as a change, its cursor kept.
    pub(crate) fn take<'a>(&'a mut self, row: Row<'a>) -> Result<Change<'a>> {
        self.set_cursor(&row, self.n)?;
        let mut op = if self.replacing { Op::Replace } else { Op::Insert };
        if let Some(i) = self.deleted {
            if row.get::<bool, usize>(i)? {
                op = Op::Delete;
            }
        }
        Ok(Change {
            op,
            table: Table { database: &self.database, schema: "", table: &self.table },
            row,
            n: self.n,
            key: &self.key,
            cursor: &self.cursor,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions() {
        let p = PollPosition::new(&["2026-01-02 03:04:05.123456", "a\"b\\c\n", "é"]);
        let text = p.to_string();
        assert_eq!(text, r#"["2026-01-02 03:04:05.123456","a\"b\\c\u000a","é"]"#);
        assert_eq!(text.parse::<PollPosition>().unwrap(), p);
        assert_eq!(r#" [ "1" , "x\u0041\/" ] "#.parse::<PollPosition>().unwrap(), PollPosition::new(&["1", "xA/"]));
        for bad in ["", "[]", "[1]", "[\"a\"", "[\"a\",]", "[\"a\"] x", "{\"a\"}", "[\"\\q\"]", "[\"\\u12\"]"] {
            assert!(bad.parse::<PollPosition>().is_err(), "{bad}");
        }
        let mut c = Cursor::default();
        c.buf.extend_from_slice(b"1\xffz");
        c.ends.extend([1, 3]);
        let mut s = String::new();
        write_json(&mut s, c.values()).unwrap();
        assert_eq!(s, "[\"1\",\"\u{fffd}z\"]");
    }

    #[test]
    fn sql() {
        let mut o = PollOptions::new("db.`t`", &["ts", "id"]);
        o.columns(&["id", "v", "ts"]).lag(Duration::from_millis(1500)).batch(50).setting("max_threads", "2");
        o.after(PollPosition::new(&["2026-01-01 00:00:00", "it's\\\u{1}é"]));
        let mut st = PollState::new(&o).unwrap();
        assert_eq!(st.describe_sql(), "SELECT `id`, `v`, `ts`, `ts`, `id` FROM `db`.`t` LIMIT 0");
        st.types = vec!["DateTime64(6)".into(), "String".into()];
        st.build();
        assert_eq!(
            st.sql,
            "SELECT `id`, `v`, `ts`, toString(`ts`), toString(`id`) FROM `db`.`t` \
             WHERE (`ts`, `id`) > (CAST('2026-01-01 00:00:00', 'DateTime64(6)'), CAST('it\\'s\\\\\\x01\\xc3\\xa9', 'String')) \
             AND `ts` <= now64(9) - toIntervalMicrosecond(1500000) ORDER BY `ts`, `id` LIMIT 50 WITH TIES SETTINGS max_threads = '2'"
        );
        assert_eq!(
            st.last_sql(),
            "SELECT toString(`ts`), toString(`id`) FROM `db`.`t` WHERE `ts` <= now64(9) - toIntervalMicrosecond(1500000) \
             ORDER BY `ts` DESC, `id` DESC LIMIT 1"
        );
        let st = PollState::new(&PollOptions::new("we`ird", &["n"])).unwrap();
        assert_eq!(st.describe_sql(), "SELECT *, `n` FROM `we\\`ird` LIMIT 0");
        assert_eq!(st.last_sql(), "SELECT toString(`n`) FROM `we\\`ird` ORDER BY `n` DESC LIMIT 1");
    }

    #[test]
    fn options() {
        assert!(PollState::new(&PollOptions::new("", &["a"])).is_err());
        assert!(PollState::new(&PollOptions::new("t", &[])).is_err());
        let mut o = PollOptions::new("t", &["a", "b"]);
        o.after(PollPosition::new(&["1"]));
        assert!(PollState::new(&o).is_err());
        let mut o = PollOptions::new("t", &["a"]);
        o.setting("x; DROP", "1");
        assert!(PollState::new(&o).is_err());
        let mut o = PollOptions::new("t", &["a"]);
        o.interval(Duration::ZERO).batch(0);
        assert_eq!((o.interval, o.batch), (Duration::from_millis(1), 1));
    }
}
