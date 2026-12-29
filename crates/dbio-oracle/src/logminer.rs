//! Change data capture with LogMiner, Oracle's redo log reader.
//!
//! [`LogMinerStream`](crate::LogMinerStream) reads committed changes from the
//! redo log a window of SCNs at a time: it starts a LogMiner session over
//! the window, reads `V$LOGMNR_CONTENTS`, and hands each transaction on when
//! it commits, its changes in order, then a [`Commit`] whose
//! [`position`](Commit::position) is what to save. A transaction rolled back
//! is never seen, nor a change undone by a rollback to a savepoint.
//!
//! The database must keep supplemental log data, and each table all its
//! columns:
//!
//! ```sql
//! ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;                      -- in the root
//! ALTER TABLE app.orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
//! ```
//!
//! Without the second, an update's row before and a delete's row hold only
//! the key, and an update's row after only the key and what changed. To read
//! across log switches without gaps the database should be in `ARCHIVELOG`
//! mode.
//!
//! The user needs `CREATE SESSION`, `LOGMINING`, `SELECT ANY TRANSACTION`,
//! `SELECT_CATALOG_ROLE` (or `SELECT` on `V_$DATABASE`, `V_$LOG`,
//! `V_$LOGFILE`, `V_$ARCHIVED_LOG` and `V_$LOGMNR_CONTENTS`), `EXECUTE` on
//! `DBMS_LOGMNR`, and `SELECT` on the tables' dictionary views; on a
//! pluggable database, a common user granted those in it. It also needs
//! `CREATE TABLE` (and quota) for the flush table, `DBIO_LOGMNR_FLUSH` in its
//! own schema: before each window the stream updates and commits its one
//! row, which makes the log writer write out redo still in the log buffer,
//! so a change made just before the window ends is not passed over (see
//! [`LogMinerOptions::flush_table`]).
//!
//! LogMiner gives each change as the SQL that redoes it. The values are read
//! from that SQL in place, as [`Value`]s typed on demand; the redo is kept
//! for the transaction until it commits, in one buffer reused from window to
//! window, so once warm a change allocates nothing.

use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::types::{FromSql, IntervalDs, IntervalYm, Number, Timestamp, TimestampTz, TypeInfo};
use dbio_core::cdc::{Op, Position, Table};
use std::borrow::Cow;
use std::fmt;
use std::ops::Range;
use std::str::FromStr;
use std::time::Duration;

// ---- positions ------------------------------------------------------------------

/// Where a [`LogMinerStream`](crate::LogMinerStream) resumes: the SCN to mine
/// from (the start of the oldest transaction still open at the commit) and
/// the commit's SCN, at or before which nothing is handed on again. Prints
/// as `restart:commit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct LogMinerPosition {
    /// The SCN to read the redo from.
    pub restart: u64,
    /// The last commit handed on.
    pub commit: u64,
}

impl fmt::Display for LogMinerPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.restart, self.commit)
    }
}

impl FromStr for LogMinerPosition {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        let bad = || Error::Config("not a LogMiner position (restart:commit)");
        let (r, c) = s.trim().split_once(':').ok_or_else(bad)?;
        let restart: u64 = r.parse().map_err(|_| bad())?;
        let commit: u64 = c.parse().map_err(|_| bad())?;
        if restart == 0 {
            return Err(bad());
        }
        Ok(LogMinerPosition { restart, commit })
    }
}

impl Position for LogMinerPosition {}

// ---- options --------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) enum Start {
    Now,
    Scn(u64),
    After(LogMinerPosition),
}

/// What a [`LogMinerStream`](crate::LogMinerStream) reads, and from when.
#[derive(Clone, Debug)]
pub struct LogMinerOptions {
    pub(crate) tables: Vec<String>,
    pub(crate) start: Start,
    pub(crate) poll_interval: Duration,
    pub(crate) window: u64,
    pub(crate) flush_table: Option<String>,
}

impl Default for LogMinerOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl LogMinerOptions {
    /// Every table of every schema Oracle does not maintain itself, from
    /// the current SCN.
    pub fn new() -> Self {
        LogMinerOptions {
            tables: Vec::new(),
            start: Start::Now,
            poll_interval: Duration::from_secs(1),
            window: 500_000,
            flush_table: Some("DBIO_LOGMNR_FLUSH".to_owned()),
        }
    }

    /// Reads only these tables, each `SCHEMA.TABLE`, or `SCHEMA.*` for every
    /// table of a schema. Names are matched as stored: upper case unless
    /// the table was created with a quoted name.
    pub fn tables(&mut self, tables: &[&str]) -> &mut Self {
        self.tables = tables.iter().map(|t| (*t).to_owned()).collect();
        self
    }

    /// Starts at an SCN.
    pub fn from_scn(&mut self, scn: u64) -> &mut Self {
        self.start = Start::Scn(scn.max(1));
        self
    }

    /// Resumes after a [`Commit::position`].
    pub fn after(&mut self, position: LogMinerPosition) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// How long to wait when there is nothing new: 1 second by default,
    /// between 10 ms and an hour.
    pub fn poll_interval(&mut self, d: Duration) -> &mut Self {
        self.poll_interval = d.clamp(Duration::from_millis(10), Duration::from_secs(3600));
        self
    }

    /// How many SCNs one LogMiner session reads at most: 500,000 by default.
    pub fn window(&mut self, scns: u64) -> &mut Self {
        self.window = scns.max(1);
        self
    }

    /// The table, `TABLE` in the mining user's schema or `SCHEMA.TABLE`,
    /// whose one row the stream updates and commits before it mines a
    /// window: the commit makes the log writer write out all redo up to
    /// it, so a change still in the log buffer is not passed over.
    /// `DBIO_LOGMNR_FLUSH` by default, created on open if missing (the
    /// user needs `CREATE TABLE`). `None` mines without it: a change made
    /// just before a window ends can then be missed.
    pub fn flush_table(&mut self, table: Option<&str>) -> &mut Self {
        self.flush_table = table.map(str::to_owned);
        self
    }

    /// The statements that create the flush table and flush the redo: the
    /// name quoted as written.
    pub(crate) fn flush_sql(&self) -> Result<Option<(String, String)>> {
        let Some(t) = &self.flush_table else { return Ok(None) };
        let mut q = String::new();
        for (i, part) in t.split('.').enumerate() {
            if i > 1 || part.is_empty() || part.len() > 128 || part.contains(['"', '\'', '\0']) {
                return Err(Error::Config("a LogMiner flush table is TABLE or SCHEMA.TABLE"));
            }
            if i == 1 {
                q.push('.');
            }
            q.push('"');
            q.push_str(part);
            q.push('"');
        }
        let setup = format!(
            "DECLARE n NUMBER; BEGIN \
             BEGIN EXECUTE IMMEDIATE 'CREATE TABLE {q} (N NUMBER)'; \
             EXCEPTION WHEN OTHERS THEN IF SQLCODE != -955 THEN RAISE; END IF; END; \
             EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM {q}' INTO n; \
             IF n = 0 THEN EXECUTE IMMEDIATE 'INSERT INTO {q} VALUES (0)'; COMMIT; END IF; END;"
        );
        let flush = format!("BEGIN UPDATE {q} SET N = N + 1; COMMIT; END;");
        Ok(Some((setup, flush)))
    }

    /// The condition on `V$LOGMNR_CONTENTS` the tables make, with the names
    /// as quoted literals.
    pub(crate) fn filter(&self) -> Result<String> {
        if self.tables.is_empty() {
            return Ok("SEG_OWNER IS NOT NULL".into());
        }
        let mut f = String::from("(");
        for (i, t) in self.tables.iter().enumerate() {
            let (schema, table) = t.split_once('.').ok_or(Error::Config("a table is not SCHEMA.TABLE or SCHEMA.*"))?;
            if schema.is_empty() || table.is_empty() {
                return Err(Error::Config("a table is not SCHEMA.TABLE or SCHEMA.*"));
            }
            if i > 0 {
                f.push_str(" OR ");
            }
            f.push_str("(SEG_OWNER = ");
            literal(&mut f, schema);
            if table != "*" {
                f.push_str(" AND TABLE_NAME = ");
                literal(&mut f, table);
            }
            f.push(')');
        }
        f.push(')');
        Ok(f)
    }
}

/// Writes `s` as an SQL string literal.
fn literal(out: &mut String, s: &str) {
    out.push('\'');
    for c in s.chars() {
        if c == '\'' {
            out.push('\'');
        }
        out.push(c);
    }
    out.push('\'');
}

/// The query of one window.
pub(crate) fn contents_sql(filter: &str) -> String {
    format!(
        "SELECT SCN, OPERATION_CODE, RAWTOHEX(XID), SEG_OWNER, TABLE_NAME, SQL_REDO, CSF, ROLLBACK, ROW_ID, \
         TIMESTAMP, SRC_CON_NAME FROM V$LOGMNR_CONTENTS WHERE SCN >= :1 AND SCN <= :2 \
         AND (OPERATION_CODE IN (6, 7, 36) OR (OPERATION_CODE IN (1, 2, 3, 5) AND {filter}))"
    )
}

pub(crate) const START_SQL: &str = "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, ENDSCN => :2, \
     OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.NO_ROWID_IN_STMT + DBMS_LOGMNR.NO_SQL_DELIMITER); END;";
pub(crate) const END_SQL: &str = "BEGIN DBMS_LOGMNR.END_LOGMNR; END;";
pub(crate) const LOGS_SQL: &str = "SELECT MIN(NAME), FIRST_CHANGE# FROM ( \
     SELECT F.MEMBER NAME, L.FIRST_CHANGE#, L.NEXT_CHANGE# FROM V$LOG L JOIN V$LOGFILE F ON F.GROUP# = L.GROUP# \
     WHERE L.STATUS <> 'UNUSED' AND F.TYPE = 'ONLINE' \
     UNION ALL \
     SELECT NAME, FIRST_CHANGE#, NEXT_CHANGE# FROM V$ARCHIVED_LOG \
     WHERE NAME IS NOT NULL AND DELETED = 'NO' AND STATUS = 'A' AND STANDBY_DEST = 'NO' \
     ) WHERE NEXT_CHANGE# > :1 GROUP BY FIRST_CHANGE# ORDER BY FIRST_CHANGE#";
pub(crate) const ADD_FIRST_SQL: &str =
    "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => DBMS_LOGMNR.NEW); END;";
pub(crate) const ADD_MORE_SQL: &str =
    "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => DBMS_LOGMNR.ADDFILE); END;";
pub(crate) const COLS_SQL: &str = "SELECT COLUMN_NAME, DATA_TYPE, NVL(SEGMENT_COLUMN_ID, 0), CHARACTER_SET_NAME \
     FROM ALL_TAB_COLS WHERE OWNER = :1 AND TABLE_NAME = :2 ORDER BY SEGMENT_COLUMN_ID";
pub(crate) const KEY_SQL: &str = "SELECT CC.COLUMN_NAME FROM ALL_CONSTRAINTS C \
     JOIN ALL_CONS_COLUMNS CC ON CC.OWNER = C.OWNER AND CC.CONSTRAINT_NAME = C.CONSTRAINT_NAME \
     WHERE C.OWNER = :1 AND C.TABLE_NAME = :2 AND C.CONSTRAINT_TYPE = 'P' ORDER BY CC.POSITION";
pub(crate) const SESSION_SQL: [&str; 5] = [
    "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'",
    "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'",
    "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'",
    "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
    "ALTER SESSION SET TIME_ZONE = '+00:00'",
];

// ---- table descriptions ---------------------------------------------------------

/// A column of a table, as the dictionary describes it.
#[derive(Clone, Debug)]
pub struct ColumnMeta {
    /// Its name.
    pub name: String,
    /// Its type, as `ALL_TAB_COLS` writes it: `NUMBER`, `VARCHAR2`,
    /// `TIMESTAMP(6) WITH TIME ZONE`.
    pub data_type: String,
    /// The `n` of `COL n`, as old redo names it.
    pub segment_id: u32,
    /// Whether it holds national character set text.
    pub national: bool,
}

impl ColumnMeta {
    /// The type code its stored bytes decode as.
    pub fn type_code(&self) -> u8 {
        let t = self.data_type.as_str();
        match t {
            "NUMBER" | "FLOAT" | "INTEGER" => ty::NUMBER,
            "VARCHAR2" | "NVARCHAR2" | "VARCHAR" => ty::VARCHAR,
            "CHAR" | "NCHAR" => ty::CHAR,
            "DATE" => ty::DATE,
            "RAW" => ty::RAW,
            "BINARY_FLOAT" => ty::BINARY_FLOAT,
            "BINARY_DOUBLE" => ty::BINARY_DOUBLE,
            "CLOB" | "NCLOB" => ty::CLOB,
            "BLOB" => ty::BLOB,
            "LONG" => ty::LONG,
            "LONG RAW" => ty::LONG_RAW,
            "BOOLEAN" => ty::BOOLEAN,
            "ROWID" | "UROWID" => ty::UROWID,
            _ if t.starts_with("TIMESTAMP") && t.ends_with("WITH LOCAL TIME ZONE") => ty::TIMESTAMP_LTZ,
            _ if t.starts_with("TIMESTAMP") && t.ends_with("WITH TIME ZONE") => ty::TIMESTAMP_TZ,
            _ if t.starts_with("TIMESTAMP") => ty::TIMESTAMP,
            _ if t.starts_with("INTERVAL DAY") => ty::INTERVAL_DS,
            _ if t.starts_with("INTERVAL YEAR") => ty::INTERVAL_YM,
            _ => 0,
        }
    }

    fn is_lob(&self) -> bool {
        matches!(self.type_code(), ty::CLOB | ty::BLOB)
    }
}

/// A table's columns and primary key.
#[derive(Clone, Debug, Default)]
pub struct TableMeta {
    pub(crate) owner: String,
    pub(crate) table: String,
    /// Its columns.
    pub columns: Vec<ColumnMeta>,
    /// Its primary key's columns, in order.
    pub key: Vec<String>,
}

impl TableMeta {
    pub(crate) fn new(owner: &str, table: &str) -> Self {
        TableMeta { owner: owner.into(), table: table.into(), ..Default::default() }
    }

    /// The column a redo statement names: by name, or `COL n`.
    fn column(&self, redo_name: &str) -> Option<&ColumnMeta> {
        if let Some(c) = self.columns.iter().find(|c| c.name == redo_name) {
            return Some(c);
        }
        let n: u32 = redo_name.strip_prefix("COL ")?.parse().ok()?;
        self.columns.iter().find(|c| c.segment_id == n)
    }
}

// ---- the redo SQL -----------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tok<'a> {
    End,
    /// A double-quoted name, quotes doubled inside.
    Ident(&'a str),
    /// A single-quoted string, quotes doubled inside.
    Str(&'a str),
    Word(&'a str),
    Punct(u8),
}

#[derive(Clone, Copy, Debug)]
struct Lexer<'a> {
    s: &'a str,
    pos: usize,
}

impl<'a> Lexer<'a> {
    fn new(s: &'a str, pos: usize) -> Self {
        Lexer { s, pos }
    }

    fn byte(&self, i: usize) -> Option<u8> {
        self.s.as_bytes().get(i).copied()
    }

    fn space(&mut self) {
        while matches!(self.byte(self.pos), Some(b' ' | b'\n' | b'\t' | b'\r')) {
            self.pos += 1;
        }
    }

    fn peek_byte(&mut self) -> Option<u8> {
        self.space();
        self.byte(self.pos)
    }

    fn next(&mut self) -> Option<Tok<'a>> {
        self.space();
        let Some(c) = self.byte(self.pos) else { return Some(Tok::End) };
        match c {
            b'"' | b'\'' => {
                let start = self.pos + 1;
                let mut i = start;
                loop {
                    match self.byte(i)? {
                        q if q == c => {
                            if self.byte(i + 1) == Some(c) {
                                i += 2;
                                continue;
                            }
                            break;
                        }
                        _ => i += 1,
                    }
                }
                let inner = self.s.get(start..i)?;
                self.pos = i + 1;
                Some(if c == b'"' { Tok::Ident(inner) } else { Tok::Str(inner) })
            }
            b'(' | b')' | b',' | b'=' | b'.' | b';' => {
                self.pos += 1;
                Some(Tok::Punct(c))
            }
            _ => {
                let start = self.pos;
                while let Some(b) = self.byte(self.pos) {
                    if matches!(b, b' ' | b'\n' | b'\t' | b'\r' | b'(' | b')' | b',' | b'=' | b'"' | b'\'' | b';') {
                        break;
                    }
                    self.pos += 1;
                }
                if self.pos == start {
                    return None;
                }
                Some(Tok::Word(self.s.get(start..self.pos)?))
            }
        }
    }

    fn word(&mut self, w: &str) -> Option<()> {
        match self.next()? {
            Tok::Word(t) if t.eq_ignore_ascii_case(w) => Some(()),
            _ => None,
        }
    }

    fn punct(&mut self, p: u8) -> Option<()> {
        (self.next()? == Tok::Punct(p)).then_some(())
    }

    /// `"S"."T"` or `"T"`.
    fn name(&mut self) -> Option<(&'a str, &'a str)> {
        let Tok::Ident(a) = self.next()? else { return None };
        if self.peek_byte() == Some(b'.') {
            self.pos += 1;
            let Tok::Ident(b) = self.next()? else { return None };
            return Some((a, b));
        }
        Some(("", a))
    }

    /// A literal, `NULL`, or a function of literals.
    fn value(&mut self) -> Option<Raw<'a>> {
        match self.next()? {
            Tok::Str(s) => Some(Raw::Str(s)),
            Tok::Word(w) if w.eq_ignore_ascii_case("NULL") => Some(Raw::Null),
            Tok::Word(w) => {
                if self.peek_byte() != Some(b'(') {
                    return Some(Raw::Word(w));
                }
                self.pos += 1;
                let args_start = self.pos;
                if self.peek_byte() == Some(b')') {
                    let args = self.s.get(args_start..self.pos)?;
                    self.pos += 1;
                    return Some(Raw::Func(w, args));
                }
                loop {
                    if let Raw::Func(..) = self.value()? {
                        return None;
                    }
                    match self.next()? {
                        Tok::Punct(b',') => {}
                        Tok::Punct(b')') => {
                            let args = self.s.get(args_start..self.pos - 1)?;
                            return Some(Raw::Func(w, args));
                        }
                        _ => return None,
                    }
                }
            }
            _ => None,
        }
    }
}

/// A value as the redo writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Raw<'a> {
    Null,
    /// A quoted string's inside, quotes doubled.
    Str(&'a str),
    /// A bare word or number.
    Word(&'a str),
    /// A function and the text of its arguments.
    Func(&'a str, &'a str),
}

impl<'a> Raw<'a> {
    fn func(&self) -> Option<&'a str> {
        match self {
            Raw::Func(f, _) => Some(f),
            _ => None,
        }
    }

    /// A function's first argument, a quoted string.
    fn arg(&self) -> Option<&'a str> {
        let Raw::Func(_, args) = self else { return None };
        match Lexer::new(args, 0).next()? {
            Tok::Str(s) | Tok::Word(s) => Some(s),
            _ => None,
        }
    }
}

/// What a redo statement does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verb {
    Insert,
    Update,
    Delete,
}

/// Where the parts of a redo statement start.
#[derive(Clone, Copy, Debug)]
struct Parsed {
    verb: Verb,
    /// Insert: the column list; update: the SET list.
    set: usize,
    /// Insert: the VALUES list.
    values: usize,
    /// Update and delete: the WHERE conditions, if any.
    cond: Option<usize>,
}

/// Parses a redo statement, checking the whole of it.
fn parse(sql: &str) -> Option<Parsed> {
    let mut l = Lexer::new(sql, 0);
    let Tok::Word(verb) = l.next()? else { return None };
    let p = if verb.eq_ignore_ascii_case("insert") {
        l.word("into")?;
        l.name()?;
        l.punct(b'(')?;
        let set = l.pos;
        let mut n = 0usize;
        loop {
            let Tok::Ident(_) = l.next()? else { return None };
            n += 1;
            match l.next()? {
                Tok::Punct(b',') => {}
                Tok::Punct(b')') => break,
                _ => return None,
            }
        }
        l.word("values")?;
        l.punct(b'(')?;
        let values = l.pos;
        for i in 0..n {
            l.value()?;
            let want = if i + 1 == n { b')' } else { b',' };
            l.punct(want)?;
        }
        Parsed { verb: Verb::Insert, set, values, cond: None }
    } else if verb.eq_ignore_ascii_case("update") {
        l.name()?;
        l.word("set")?;
        let set = l.pos;
        let mut cond = None;
        loop {
            let Tok::Ident(_) = l.next()? else { return None };
            l.punct(b'=')?;
            l.value()?;
            match l.next()? {
                Tok::Punct(b',') => {}
                Tok::End | Tok::Punct(b';') => break,
                Tok::Word(w) if w.eq_ignore_ascii_case("where") => {
                    cond = Some(l.pos);
                    conditions(&mut l)?;
                    break;
                }
                _ => return None,
            }
        }
        Parsed { verb: Verb::Update, set, values: 0, cond }
    } else if verb.eq_ignore_ascii_case("delete") {
        l.word("from")?;
        l.name()?;
        let cond = match l.next()? {
            Tok::Word(w) if w.eq_ignore_ascii_case("where") => {
                let at = l.pos;
                conditions(&mut l)?;
                Some(at)
            }
            Tok::End | Tok::Punct(b';') => None,
            _ => return None,
        };
        Parsed { verb: Verb::Delete, set: 0, values: 0, cond }
    } else {
        return None;
    };
    Some(p)
}

/// Checks `"C" = v and "D" IS NULL and ...` to its end.
fn conditions(l: &mut Lexer<'_>) -> Option<()> {
    let mut it = Conds { l: *l, done: false };
    for c in &mut it {
        c?;
    }
    *l = it.l;
    Some(())
}

/// The pairs of a WHERE clause; `None` items are syntax errors.
struct Conds<'a> {
    l: Lexer<'a>,
    done: bool,
}

impl<'a> Iterator for Conds<'a> {
    type Item = Option<(&'a str, Raw<'a>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        macro_rules! fail {
            () => {{
                self.done = true;
                return Some(None);
            }};
        }
        loop {
            let col = match self.l.next() {
                Some(Tok::End | Tok::Punct(b';')) => {
                    self.done = true;
                    return None;
                }
                Some(Tok::Ident(c)) => Some(c),
                // A ROWID condition, skipped.
                Some(Tok::Word(w)) if w.eq_ignore_ascii_case("ROWID") => None,
                _ => fail!(),
            };
            let pair = match (col, self.l.next()) {
                (_, Some(Tok::Punct(b'='))) => match self.l.value() {
                    Some(v) => col.map(|c| (c, v)),
                    None => fail!(),
                },
                (Some(c), Some(Tok::Word(w))) if w.eq_ignore_ascii_case("IS") => {
                    if self.l.word("NULL").is_none() {
                        fail!();
                    }
                    Some((c, Raw::Null))
                }
                _ => fail!(),
            };
            match self.l.next() {
                Some(Tok::End | Tok::Punct(b';')) => self.done = true,
                Some(Tok::Word(w)) if w.eq_ignore_ascii_case("and") => {}
                _ => fail!(),
            }
            if let Some(p) = pair {
                return Some(Some(p));
            }
            if self.done {
                return None;
            }
        }
    }
}

/// The pairs of an insert's lists or an update's SET list.
struct Sets<'a> {
    cols: Lexer<'a>,
    vals: Option<Lexer<'a>>,
    done: bool,
}

impl<'a> Iterator for Sets<'a> {
    type Item = (&'a str, Raw<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = (|| {
            let Tok::Ident(col) = self.cols.next()? else { return None };
            let v = match &mut self.vals {
                Some(vals) => {
                    let v = vals.value()?;
                    vals.next()?;
                    // The column list's separator.
                    if self.cols.next()? == Tok::Punct(b')') {
                        self.done = true;
                    }
                    v
                }
                None => {
                    self.cols.punct(b'=')?;
                    let v = self.cols.value()?;
                    match self.cols.next()? {
                        Tok::Punct(b',') => {}
                        _ => self.done = true,
                    }
                    v
                }
            };
            Some((col, v))
        })();
        if item.is_none() {
            self.done = true;
        }
        item
    }
}

/// Which pairs of a statement an image reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    /// An insert's values, or an update's new ones.
    Set,
    /// An update's or delete's old values.
    Where,
    /// An update's row after: the new values over the old.
    Merged,
}

/// The pairs of one part of a statement, without allocating.
enum PairIter<'a> {
    Sets(Sets<'a>),
    Conds(Conds<'a>),
    Empty,
}

impl<'a> Iterator for PairIter<'a> {
    type Item = (&'a str, Raw<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            PairIter::Sets(s) => s.next(),
            PairIter::Conds(c) => c.next().flatten(),
            PairIter::Empty => None,
        }
    }
}

fn part_iter<'a>(sql: &'a str, p: &Parsed, set: bool) -> PairIter<'a> {
    if set {
        match p.verb {
            Verb::Insert => PairIter::Sets(Sets {
                cols: Lexer::new(sql, p.set),
                vals: Some(Lexer::new(sql, p.values)),
                done: false,
            }),
            Verb::Update => PairIter::Sets(Sets { cols: Lexer::new(sql, p.set), vals: None, done: false }),
            Verb::Delete => PairIter::Empty,
        }
    } else {
        match p.cond {
            Some(at) => PairIter::Conds(Conds { l: Lexer::new(sql, at), done: false }),
            None => PairIter::Empty,
        }
    }
}

// ---- values -----------------------------------------------------------------------

/// The database's character sets, for values LogMiner gives as stored bytes.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Charsets {
    pub(crate) charset: u16,
    pub(crate) ncharset: u16,
}

/// One column's value in a change, read from the redo in place.
#[derive(Clone, Copy)]
pub struct Value<'a> {
    raw: Raw<'a>,
    col: Option<&'a ColumnMeta>,
    cs: Charsets,
}

impl fmt::Debug for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.raw {
            Raw::Null => f.write_str("NULL"),
            Raw::Str(s) => write!(f, "'{s}'"),
            Raw::Word(w) => f.write_str(w),
            Raw::Func(n, a) => write!(f, "{n}({a})"),
        }
    }
}

fn unquote(s: &str) -> Cow<'_, str> {
    if s.contains("''") { Cow::Owned(s.replace("''", "'")) } else { Cow::Borrowed(s) }
}

fn hex(s: &str, out: &mut Vec<u8>) -> bool {
    let b = s.as_bytes();
    if !b.len().is_multiple_of(2) {
        return false;
    }
    out.reserve(b.len() / 2);
    for p in b.chunks_exact(2) {
        let d = |c: u8| (c as char).to_digit(16);
        match (p.first().and_then(|&c| d(c)), p.get(1).and_then(|&c| d(c))) {
            (Some(h), Some(l)) => out.push((h * 16 + l) as u8),
            _ => return false,
        }
    }
    true
}

impl<'a> Value<'a> {
    /// The value as the redo SQL writes it: `'12.5'`, `NULL`,
    /// `TO_DATE('2026-01-02 03:04:05', ...)`, `HEXTORAW('cafe')`.
    pub fn redo(&self) -> String {
        format!("{self:?}")
    }

    /// Whether the value is NULL.
    pub fn is_null(&self) -> bool {
        self.raw == Raw::Null
    }

    /// Whether the redo left the value out: a LOB written apart from its
    /// row (`EMPTY_CLOB()`, a locator). Such a column is not in the image.
    pub fn is_skipped(&self) -> bool {
        match self.raw {
            Raw::Func(f, _) if f.eq_ignore_ascii_case("EMPTY_CLOB") || f.eq_ignore_ascii_case("EMPTY_BLOB") => true,
            Raw::Func(f, _) if f.eq_ignore_ascii_case("HEXTORAW") => self.col.is_some_and(ColumnMeta::is_lob),
            _ => false,
        }
    }

    fn func_is(&self, name: &str) -> bool {
        self.raw.func().is_some_and(|f| f.eq_ignore_ascii_case(name))
    }

    /// Text: a quoted literal, `UNISTR`, or stored bytes of a text column
    /// in a character set the driver reads. Borrowed in place unless it
    /// needs unescaping.
    pub fn as_str(&self) -> Option<Cow<'a, str>> {
        match self.raw {
            Raw::Str(s) => Some(unquote(s)),
            Raw::Func(..) if self.func_is("UNISTR") => unistr(&unquote(self.raw.arg()?)).map(Cow::Owned),
            Raw::Func(..) if self.func_is("HEXTORAW") => {
                let col = self.col?;
                if !matches!(col.type_code(), ty::VARCHAR | ty::CHAR | ty::LONG | ty::CLOB) {
                    return None;
                }
                let mut b = Vec::new();
                if !hex(self.raw.arg()?, &mut b) {
                    return None;
                }
                let cs = if col.national { self.cs.ncharset } else { self.cs.charset };
                if matches!(cs, crate::proto::CS_AL32UTF8 | crate::proto::CS_UTF8 | 0) {
                    return String::from_utf8(b).ok().map(Cow::Owned);
                }
                let mut out = Vec::new();
                crate::types::decode_text(&b, cs, &mut out).then_some(())?;
                String::from_utf8(out).ok().map(Cow::Owned)
            }
            _ => None,
        }
    }

    /// A number's text as the redo writes it, digits kept.
    pub fn as_number_str(&self) -> Option<&'a str> {
        match self.raw {
            Raw::Str(s) | Raw::Word(s) => Some(s),
            Raw::Func(..)
                if self.func_is("TO_NUMBER") || self.func_is("TO_BINARY_DOUBLE") || self.func_is("TO_BINARY_FLOAT") =>
            {
                self.raw.arg()
            }
            _ => None,
        }
    }

    /// A `NUMBER`.
    pub fn as_number(&self) -> Option<Number> {
        if self.func_is("HEXTORAW") {
            return self.decode::<Number>().ok();
        }
        self.as_number_str()?.trim().parse().ok()
    }

    /// A whole number.
    pub fn as_i64(&self) -> Option<i64> {
        if self.func_is("HEXTORAW") {
            return self.decode::<i64>().ok();
        }
        self.as_number_str()?.trim().parse().ok()
    }

    /// A number as `f64`.
    pub fn as_f64(&self) -> Option<f64> {
        if self.func_is("HEXTORAW") {
            return self.decode::<f64>().ok();
        }
        let s = self.as_number_str()?.trim();
        match s {
            "Inf" | "BINARY_DOUBLE_INFINITY" | "BINARY_FLOAT_INFINITY" => Some(f64::INFINITY),
            "-Inf" => Some(f64::NEG_INFINITY),
            "Nan" | "NaN" | "BINARY_DOUBLE_NAN" | "BINARY_FLOAT_NAN" => Some(f64::NAN),
            _ => s.parse().ok(),
        }
    }

    /// A `BOOLEAN`.
    pub fn as_bool(&self) -> Option<bool> {
        let s = self.as_number_str()?;
        Some(matches!(s.to_ascii_uppercase().as_str(), "1" | "TRUE" | "T" | "Y" | "YES"))
    }

    /// Bytes: `HEXTORAW`, or the hex literal of a `RAW` column, appended to
    /// `out`; false if the value is not one.
    pub fn bytes_into(&self, out: &mut Vec<u8>) -> bool {
        match self.raw {
            Raw::Func(..) if self.func_is("HEXTORAW") => self.raw.arg().is_some_and(|a| hex(a, out)),
            Raw::Str(s) if self.col.is_some_and(|c| matches!(c.type_code(), ty::RAW | ty::LONG_RAW | ty::BLOB)) => {
                hex(s, out)
            }
            _ => false,
        }
    }

    /// Bytes, as [`bytes_into`](Self::bytes_into) reads them.
    pub fn as_bytes(&self) -> Option<Vec<u8>> {
        let mut b = Vec::new();
        self.bytes_into(&mut b).then_some(b)
    }

    /// A `DATE` or `TIMESTAMP`.
    pub fn as_timestamp(&self) -> Option<Timestamp> {
        match self.raw {
            Raw::Func(..) if self.func_is("TO_DATE") || self.func_is("TO_TIMESTAMP") => {
                parse_timestamp(self.raw.arg()?)
            }
            Raw::Func(..) if self.func_is("TO_TIMESTAMP_TZ") => Some(self.as_timestamp_tz()?.to_utc()),
            Raw::Func(..) if self.func_is("HEXTORAW") => self.decode().ok(),
            Raw::Str(s) => parse_timestamp(s),
            _ => None,
        }
    }

    /// A `TIMESTAMP WITH TIME ZONE` (or `WITH LOCAL TIME ZONE`, at UTC).
    pub fn as_timestamp_tz(&self) -> Option<TimestampTz> {
        let s = match self.raw {
            Raw::Func(..) if self.func_is("TO_TIMESTAMP_TZ") => self.raw.arg()?,
            Raw::Func(..) if self.func_is("HEXTORAW") => return self.decode().ok(),
            Raw::Str(s) => s,
            _ => return None,
        };
        parse_timestamp_tz(s)
    }

    /// An `INTERVAL DAY TO SECOND`.
    pub fn as_interval_ds(&self) -> Option<IntervalDs> {
        if self.func_is("HEXTORAW") {
            return self.decode().ok();
        }
        let s = if self.func_is("TO_DSINTERVAL") { self.raw.arg()? } else { self.as_number_str()? };
        parse_interval_ds(s)
    }

    /// An `INTERVAL YEAR TO MONTH`.
    pub fn as_interval_ym(&self) -> Option<IntervalYm> {
        if self.func_is("HEXTORAW") {
            return self.decode().ok();
        }
        let s = if self.func_is("TO_YMINTERVAL") { self.raw.arg()? } else { self.as_number_str()? };
        let s = s.trim();
        let neg = s.starts_with('-');
        let (y, m) = s.trim_start_matches(['+', '-']).split_once('-')?;
        let (y, m): (i32, i8) = (y.parse().ok()?, m.parse().ok()?);
        Some(if neg { IntervalYm { years: -y, months: -m } } else { IntervalYm { years: y, months: m } })
    }

    /// Decodes stored bytes (`HEXTORAW`, as LogMiner writes values of a
    /// table whose definition changed since) as a query would read the
    /// column's type.
    pub fn decode<T: for<'x> FromSql<'x>>(&self) -> Result<T> {
        let not = || Error::Protocol("not a stored value of a known column");
        let col = self.col.ok_or_else(not)?;
        let mut b = Vec::new();
        if !self.func_is("HEXTORAW") || !self.raw.arg().is_some_and(|a| hex(a, &mut b)) {
            return Err(not());
        }
        let code = col.type_code();
        let charset = if col.national { self.cs.ncharset } else { self.cs.charset };
        let info = TypeInfo { ty: code, csfrm: if col.national { 2 } else { 1 }, charset, ..TypeInfo::default() };
        if info.needs_conversion() {
            let mut out = Vec::new();
            if !crate::types::decode_text(&b, charset, &mut out) {
                return Err(not());
            }
            b = out;
        }
        T::from_sql(&info, &b)
    }
}

/// `YYYY-MM-DD HH24:MI:SS[.FF]`.
fn parse_timestamp(s: &str) -> Option<Timestamp> {
    let s = s.trim();
    let (date, time) = s.split_once(' ').unwrap_or((s, "00:00:00"));
    let mut d = date.splitn(3, '-');
    let neg = date.starts_with('-');
    let mut d2;
    if neg {
        d2 = date.get(1..)?.splitn(3, '-');
        d = d2.clone();
        d2.next();
    }
    let year: i16 = d.next()?.parse().ok()?;
    let month: u8 = d.next()?.parse().ok()?;
    let day: u8 = d.next()?.parse().ok()?;
    let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
    let mut t = hms.splitn(3, ':');
    let hour: u8 = t.next()?.parse().ok()?;
    let minute: u8 = t.next()?.parse().ok()?;
    let second: u8 = t.next()?.parse().ok()?;
    let mut nanosecond = 0u32;
    if !frac.is_empty() {
        if frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        nanosecond = frac.parse::<u32>().ok()? * 10u32.pow(9 - frac.len() as u32);
    }
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some(Timestamp::new(if neg { -year } else { year }, month, day, hour, minute, second, nanosecond))
}

/// `YYYY-MM-DD HH24:MI:SS.FF TZH:TZM`.
fn parse_timestamp_tz(s: &str) -> Option<TimestampTz> {
    let s = s.trim();
    let (ts, tz) = s.rsplit_once(' ')?;
    let local = parse_timestamp(ts)?;
    let neg = tz.starts_with('-');
    let (h, m) = tz.trim_start_matches(['+', '-']).split_once(':')?;
    let (h, m): (i16, i16) = (h.parse().ok()?, m.parse().ok()?);
    if h > 15 || m > 59 {
        return None;
    }
    let off = h * 60 + m;
    Some(TimestampTz { local, offset_minutes: if neg { -off } else { off } })
}

/// `+DDDDDDDDD HH:MI:SS.FFFFFFFFF`.
fn parse_interval_ds(s: &str) -> Option<IntervalDs> {
    let s = s.trim();
    let neg = s.starts_with('-');
    let (days, hms) = s.trim_start_matches(['+', '-']).split_once(' ')?;
    let days: i32 = days.parse().ok()?;
    let mut t = hms.splitn(3, ':');
    let h: i8 = t.next()?.parse().ok()?;
    let m: i8 = t.next()?.parse().ok()?;
    let (sec, frac) = t.next()?.split_once('.').unwrap_or((t.clone().next().unwrap_or("0"), ""));
    let sec: i8 = sec.parse().ok()?;
    let mut ns = 0i32;
    if !frac.is_empty() {
        if frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        ns = frac.parse::<i32>().ok()? * 10i32.pow(9 - frac.len() as u32);
    }
    let k = if neg { -1 } else { 1 };
    Some(IntervalDs {
        days: days * k,
        hours: h * k as i8,
        minutes: m * k as i8,
        seconds: sec * k as i8,
        nanoseconds: ns * k,
    })
}

/// Decodes `UNISTR`'s `\XXXX` escapes of UTF-16 code units.
fn unistr(s: &str) -> Option<String> {
    let mut units: Vec<u16> = Vec::with_capacity(s.len());
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b.get(i) == Some(&b'\\') {
            if b.get(i + 1) == Some(&b'\\') {
                units.push(u16::from(b'\\'));
                i += 2;
                continue;
            }
            let h = s.get(i + 1..i + 5)?;
            units.push(u16::from_str_radix(h, 16).ok()?);
            i += 5;
            continue;
        }
        let c = s.get(i..)?.chars().next()?;
        let mut buf = [0u16; 2];
        units.extend_from_slice(c.encode_utf16(&mut buf));
        i += c.len_utf8();
    }
    char::decode_utf16(units).collect::<std::result::Result<String, _>>().ok()
}

// ---- what the stream hands on ---------------------------------------------------

/// What [`LogMinerStream::next`](crate::LogMinerStream::next) returns.
#[derive(Debug)]
pub enum Event<'a> {
    /// A row's change.
    Change(Change<'a>),
    /// DDL, or a `TRUNCATE TABLE`.
    Ddl(Ddl<'a>),
    /// The end of a transaction whose changes came before it.
    Commit(Commit),
}

/// A row's insert, update or delete.
pub struct Change<'a> {
    op: Op,
    table: Table<'a>,
    meta: Option<&'a TableMeta>,
    xid: &'a str,
    scn: u64,
    commit_scn: u64,
    row_id: &'a str,
    redo: &'a str,
    parsed: Parsed,
    lob: Option<(&'a str, Parsed)>,
    cs: Charsets,
    commit_time: Timestamp,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change")
            .field("op", &self.op)
            .field("table", &self.table)
            .field("xid", &self.xid)
            .field("scn", &self.scn)
            .field("before", &self.before())
            .field("after", &self.after())
            .finish()
    }
}

impl<'a> Change<'a> {
    /// Insert, update or delete.
    pub fn op(&self) -> Op {
        self.op
    }

    /// The table: `database` is the pluggable database's name, if any.
    pub fn table(&self) -> Table<'a> {
        self.table
    }

    /// The table's columns and primary key, as the dictionary describes it
    /// now.
    pub fn table_meta(&self) -> Option<&'a TableMeta> {
        self.meta
    }

    /// The transaction id, in hex.
    pub fn xid(&self) -> &'a str {
        self.xid
    }

    /// The SCN of the change.
    pub fn scn(&self) -> u64 {
        self.scn
    }

    /// The SCN of the transaction's commit.
    pub fn commit_scn(&self) -> u64 {
        self.commit_scn
    }

    /// The commit time, to the second, in UTC.
    pub fn commit_time(&self) -> Timestamp {
        self.commit_time
    }

    /// The row's id.
    pub fn row_id(&self) -> &'a str {
        self.row_id
    }

    /// The redo SQL LogMiner gave.
    pub fn redo(&self) -> &'a str {
        self.redo
    }

    /// The row before: `None` for an insert.
    pub fn before(&self) -> Option<Image<'a>> {
        (self.op != Op::Insert).then(|| self.image(Part::Where))
    }

    /// The row after: `None` for a delete. An update's row after is the
    /// row before with the new values over it.
    pub fn after(&self) -> Option<Image<'a>> {
        match self.op {
            Op::Delete => None,
            Op::Update => Some(self.image(Part::Merged)),
            _ => Some(self.image(Part::Set)),
        }
    }

    /// The primary key's value in column `name`.
    pub fn key(&self, name: &str) -> Option<Value<'a>> {
        self.after().or_else(|| self.before())?.get(name)
    }

    fn image(&self, part: Part) -> Image<'a> {
        Image { redo: self.redo, parsed: self.parsed, part, lob: self.lob, meta: self.meta, cs: self.cs }
    }
}

/// A row's columns before or after a change, read from the redo in place.
#[derive(Clone, Copy)]
pub struct Image<'a> {
    redo: &'a str,
    parsed: Parsed,
    part: Part,
    lob: Option<(&'a str, Parsed)>,
    meta: Option<&'a TableMeta>,
    cs: Charsets,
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
    fn value(&self, col: &'a str, raw: Raw<'a>) -> (&'a str, Value<'a>) {
        let meta = self.meta.and_then(|m| m.column(col));
        (meta.map_or(col, |c| c.name.as_str()), Value { raw, col: meta, cs: self.cs })
    }

    fn named(&self, col: &str, want: &str) -> bool {
        col == want || self.meta.and_then(|m| m.column(col)).is_some_and(|c| c.name == want)
    }

    /// Column `name`, or `None` if the image has no such column or the redo
    /// left its value out.
    pub fn get(&self, name: &str) -> Option<Value<'a>> {
        let lists: [Option<(&'a str, Parsed, bool)>; 3] = match self.part {
            Part::Set => [Some((self.redo, self.parsed, true)), self.lob.map(|(r, p)| (r, p, true)), None],
            Part::Where => [Some((self.redo, self.parsed, false)), None, None],
            Part::Merged => [Some((self.redo, self.parsed, true)), Some((self.redo, self.parsed, false)), None],
        };
        for (sql, p, set) in lists.into_iter().flatten() {
            for (col, raw) in part_iter(sql, &p, set) {
                if self.named(col, name) {
                    let (_, v) = self.value(col, raw);
                    if !v.is_skipped() {
                        return Some(v);
                    }
                }
            }
        }
        None
    }

    /// Every column the image holds, by name, values the redo left out
    /// skipped.
    pub fn columns(&self) -> impl Iterator<Item = (&'a str, Value<'a>)> + 'a {
        let me = *self;
        let first = part_iter(self.redo, &self.parsed, self.part != Part::Where);
        let (second, second_set, keep_new) = match self.part {
            Part::Merged => (part_iter(self.redo, &self.parsed, false), false, true),
            Part::Set => match self.lob {
                Some((r, p)) => (part_iter(r, &p, true), true, true),
                None => (PairIter::Empty, true, false),
            },
            Part::Where => (PairIter::Empty, false, false),
        };
        let _ = second_set;
        let a = first.map(move |(c, r)| me.value(c, r)).filter(|(_, v)| !v.is_skipped());
        let b = second
            .map(move |(c, r)| me.value(c, r))
            // A column the first list holds is the first list's.
            .filter(move |(name, v)| !v.is_skipped() && !(keep_new && me.in_first(name)));
        a.chain(b)
    }

    fn in_first(&self, name: &str) -> bool {
        part_iter(self.redo, &self.parsed, self.part != Part::Where)
            .any(|(c, r)| self.named(c, name) && !self.value(c, r).1.is_skipped())
    }
}

/// A DDL statement, or a `TRUNCATE TABLE`.
#[derive(Debug)]
pub struct Ddl<'a> {
    /// [`Op::Truncate`] or [`Op::Ddl`].
    pub op: Op,
    /// The table it names.
    pub table: Table<'a>,
    /// The statement.
    pub statement: &'a str,
    /// Its SCN.
    pub scn: u64,
    /// The transaction id, in hex.
    pub xid: &'a str,
}

/// The end of a transaction.
#[derive(Clone, Copy, Debug)]
pub struct Commit {
    /// Its SCN.
    pub scn: u64,
    /// The commit time, to the second, in UTC.
    pub commit_time: Timestamp,
    position: LogMinerPosition,
}

impl Commit {
    /// The position to save: a stream opened
    /// [`after`](LogMinerOptions::after) it reads what came later.
    pub fn position(&self) -> LogMinerPosition {
        self.position
    }
}

// ---- the stream's state -----------------------------------------------------------

const NONE: u32 = u32::MAX;
/// The row id LogMiner gives an insert.
const ZERO_ROWID: &str = "AAAAAAAAAAAAAAAAAA";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Row(Verb),
    Ddl,
    Truncate,
}

/// One change of an open transaction; ranges into the stream's buffer.
#[derive(Clone, Debug)]
struct Rec {
    scn: u64,
    kind: Kind,
    owner: Range<u32>,
    table: Range<u32>,
    con: Range<u32>,
    redo: Range<u32>,
    row_id: Range<u32>,
    next: u32,
    dead: bool,
}

#[derive(Clone, Debug)]
struct Tx {
    xid: Range<u32>,
    start: u64,
    head: u32,
    tail: u32,
}

/// The stream's state between calls.
#[derive(Debug)]
pub(crate) struct MineState {
    pub(crate) metas: Vec<TableMeta>,
    pub(crate) cs: Charsets,
    pub(crate) exclude: Vec<String>,
    /// Mined up to and including.
    pub(crate) scn: u64,
    /// Transactions committed at or before this were handed on.
    pub(crate) last_commit: u64,
    buf: String,
    spare: String,
    recs: Vec<Rec>,
    spare_recs: Vec<Rec>,
    /// Whether records of ended transactions take up room.
    dirty: bool,
    txs: Vec<Tx>,
    /// A statement continued over rows (CSF).
    cont: String,
    ready: Vec<u32>,
    pos: usize,
    commit: Option<(Commit, Range<u32>)>,
    /// Committed transactions waiting to be handed on: (xid, its records'
    /// head, the commit).
    queued: Vec<(Range<u32>, u32, Commit)>,
    qpos: usize,
}

/// A row of `V$LOGMNR_CONTENTS`.
pub(crate) struct MinedRow<'r> {
    pub(crate) scn: u64,
    pub(crate) op: i32,
    pub(crate) xid: &'r str,
    pub(crate) owner: Option<&'r str>,
    pub(crate) table: Option<&'r str>,
    pub(crate) redo: Option<&'r str>,
    pub(crate) csf: bool,
    pub(crate) rollback: bool,
    pub(crate) row_id: Option<&'r str>,
    pub(crate) time: Timestamp,
    pub(crate) con: Option<&'r str>,
}

impl MineState {
    pub(crate) fn new(exclude: Vec<String>, cs: Charsets) -> Self {
        MineState {
            metas: Vec::new(),
            cs,
            exclude,
            scn: 0,
            last_commit: 0,
            buf: String::new(),
            spare: String::new(),
            recs: Vec::new(),
            spare_recs: Vec::new(),
            dirty: false,
            txs: Vec::new(),
            cont: String::new(),
            ready: Vec::new(),
            pos: 0,
            commit: None,
            queued: Vec::new(),
            qpos: 0,
        }
    }

    fn s(&self, r: &Range<u32>) -> &str {
        self.buf.get(r.start as usize..r.end as usize).unwrap_or("")
    }

    fn push(&mut self, s: &str) -> Result<Range<u32>> {
        let start =
            u32::try_from(self.buf.len()).map_err(|_| Error::Protocol("more than 4 GiB of open transactions"))?;
        self.buf.push_str(s);
        // Compaction copies into the spare and swaps the two: grown
        // together, while warming, neither grows after.
        if self.spare.capacity() < self.buf.capacity() {
            self.spare.reserve(self.buf.capacity() - self.spare.len());
        }
        let end = u32::try_from(self.buf.len()).map_err(|_| Error::Protocol("more than 4 GiB of open transactions"))?;
        Ok(start..end)
    }

    fn tx(&self, xid: &str) -> Option<usize> {
        self.txs.iter().position(|t| self.s(&t.xid) == xid)
    }

    fn open_tx(&mut self, xid: &str, scn: u64) -> Result<usize> {
        if let Some(i) = self.tx(xid) {
            return Ok(i);
        }
        let x = self.push(xid)?;
        self.txs.push(Tx { xid: x, start: scn, head: NONE, tail: NONE });
        Ok(self.txs.len() - 1)
    }

    /// Takes one row of a window.
    pub(crate) fn take(&mut self, r: &MinedRow<'_>) -> Result<()> {
        if r.csf {
            self.cont.push_str(r.redo.unwrap_or(""));
            return Ok(());
        }
        match r.op {
            6 => {
                self.open_tx(r.xid, r.scn)?;
                self.cont.clear();
                return Ok(());
            }
            36 => {
                if let Some(i) = self.tx(r.xid) {
                    self.txs.swap_remove(i);
                    self.dirty = true;
                }
                self.cont.clear();
                return Ok(());
            }
            7 => {
                self.cont.clear();
                return self.commit(r);
            }
            _ => {}
        }
        let owner = r.owner.unwrap_or("");
        if owner.is_empty() || self.exclude.iter().any(|e| e == owner) {
            self.cont.clear();
            return Ok(());
        }
        let ti = self.open_tx(r.xid, r.scn)?;
        let table = r.table.unwrap_or("");
        let row_id = r.row_id.unwrap_or("");
        if r.rollback {
            self.cont.clear();
            self.undo(ti, r.op, owner, table, row_id);
            return Ok(());
        }
        // The statement: what earlier rows continued, then this row's.
        let start = self.buf.len();
        let cont = std::mem::take(&mut self.cont);
        let redo_r = {
            let a = self.push(&cont)?;
            let b = self.push(r.redo.unwrap_or(""))?;
            a.start..b.end
        };
        self.cont = cont;
        self.cont.clear();
        let kind = if r.op == 5 {
            let s = self.s(&redo_r).trim_start();
            let mut w = s.split_ascii_whitespace();
            let first = w.next().unwrap_or("");
            let second = w.next().unwrap_or("");
            if first.eq_ignore_ascii_case("TRUNCATE") && second.eq_ignore_ascii_case("TABLE") {
                Kind::Truncate
            } else {
                Kind::Ddl
            }
        } else {
            match parse(self.s(&redo_r)) {
                Some(p) => Kind::Row(p.verb),
                None => {
                    self.buf.truncate(start);
                    return Err(Error::Protocol("LogMiner redo SQL the stream cannot read"));
                }
            }
        };
        let owner = self.push(owner)?;
        let table = self.push(table)?;
        let con = self.push(r.con.unwrap_or(""))?;
        let row_id = self.push(row_id)?;
        let idx = u32::try_from(self.recs.len()).map_err(|_| Error::Protocol("too many open changes"))?;
        // An insert with LOB columns carries no row id; the update that
        // writes its LOBs, next in the transaction, does: the insert takes
        // it, so a rollback to a savepoint finds it by id.
        if kind == Kind::Row(Verb::Update) && self.s(&row_id) != ZERO_ROWID {
            let tail = self.txs.get(ti).map_or(NONE, |t| t.tail);
            let (buf, recs) = (&self.buf, &mut self.recs);
            let s = |r: &Range<u32>| buf.get(r.start as usize..r.end as usize).unwrap_or("");
            if let Some(t) = recs.get_mut(tail as usize) {
                if !t.dead
                    && t.kind == Kind::Row(Verb::Insert)
                    && s(&t.row_id) == ZERO_ROWID
                    && s(&t.owner) == s(&owner)
                    && s(&t.table) == s(&table)
                {
                    t.row_id = row_id.clone();
                }
            }
        }
        self.recs.push(Rec { scn: r.scn, kind, owner, table, con, redo: redo_r, row_id, next: NONE, dead: false });
        if self.spare_recs.capacity() < self.recs.capacity() {
            self.spare_recs.reserve(self.recs.capacity() - self.spare_recs.len());
        }
        let tx = self.txs.get_mut(ti).ok_or(Error::Protocol("a transaction went missing"))?;
        if tx.tail == NONE {
            tx.head = idx;
        } else if let Some(t) = self.recs.get_mut(tx.tail as usize) {
            t.next = idx;
        }
        tx.tail = idx;
        Ok(())
    }

    /// The undo of an earlier change of transaction `ti`, rolled back to a
    /// savepoint or by a failed statement: drops that change. It names the
    /// row by its id, which the redo of an insert does not carry, so an
    /// undone insert is the transaction's latest unmatched insert into the
    /// table.
    fn undo(&mut self, ti: usize, op: i32, owner: &str, table: &str, row_id: &str) {
        let Some(head) = self.txs.get(ti).map(|t| t.head) else { return };
        let mut by_id = NONE;
        let mut insert = NONE;
        let mut i = head;
        while let Some(r) = self.recs.get(i as usize) {
            if !r.dead {
                let rid = self.s(&r.row_id);
                // The undo of an insert (a delete) names the insert itself,
                // not the updates that wrote its LOBs after it.
                if row_id != ZERO_ROWID && rid == row_id && (op != 2 || r.kind == Kind::Row(Verb::Insert)) {
                    by_id = i;
                }
                if r.kind == Kind::Row(Verb::Insert)
                    && rid == ZERO_ROWID
                    && self.s(&r.owner) == owner
                    && self.s(&r.table) == table
                {
                    insert = i;
                }
            }
            i = r.next;
        }
        let victim = if by_id != NONE {
            by_id
        } else if op == 2 {
            insert
        } else {
            NONE
        };
        let Some(r) = self.recs.get_mut(victim as usize) else { return };
        r.dead = true;
        if op != 2 || row_id == ZERO_ROWID {
            return;
        }
        // An undone insert takes the updates that wrote its LOBs with it.
        let mut i = r.next;
        while let Some(r) = self.recs.get(i as usize) {
            let next = r.next;
            let same = !r.dead && r.kind == Kind::Row(Verb::Update) && self.s(&r.row_id) == row_id;
            if same {
                if let Some(r) = self.recs.get_mut(i as usize) {
                    r.dead = true;
                }
            }
            i = next;
        }
    }

    fn commit(&mut self, r: &MinedRow<'_>) -> Result<()> {
        let Some(ti) = self.tx(r.xid) else { return Ok(()) };
        let tx = self.txs.swap_remove(ti);
        self.dirty = true;
        if tx.head == NONE || r.scn <= self.last_commit {
            return Ok(());
        }
        // Nothing alive: nothing to hand on.
        let mut any = false;
        let mut i = tx.head;
        while let Some(rec) = self.recs.get(i as usize) {
            any |= !rec.dead;
            i = rec.next;
        }
        if !any {
            return Ok(());
        }
        self.last_commit = r.scn;
        let restart = self.txs.iter().map(|t| t.start).fold(r.scn, u64::min);
        let commit = Commit { scn: r.scn, commit_time: r.time, position: LogMinerPosition { restart, commit: r.scn } };
        self.queued.push((tx.xid, tx.head, commit));
        Ok(())
    }

    /// Moves the next committed transaction to the ready list.
    fn stage(&mut self) -> bool {
        if self.pos < self.ready.len() || self.commit.is_some() {
            return true;
        }
        let Some((xid, head, commit)) = self.queued.get(self.qpos).cloned() else {
            self.compact();
            return false;
        };
        self.qpos += 1;
        self.ready.clear();
        self.pos = 0;
        let mut i = head;
        while let Some(r) = self.recs.get(i as usize) {
            if !r.dead {
                self.ready.push(i);
            }
            i = r.next;
        }
        self.commit = Some((commit, xid));
        true
    }

    /// Whether an event is ready.
    pub(crate) fn has_ready(&mut self) -> bool {
        self.stage()
    }

    /// The table whose description the next event needs, if it is not
    /// loaded.
    pub(crate) fn missing_meta(&mut self) -> Option<(String, String)> {
        if !self.stage() {
            return None;
        }
        let r = self.recs.get(*self.ready.get(self.pos)? as usize)?;
        if !matches!(r.kind, Kind::Row(_)) {
            return None;
        }
        let (o, t) = (self.s(&r.owner), self.s(&r.table));
        if self.metas.iter().any(|m| m.owner == o && m.table == t) {
            return None;
        }
        Some((o.to_owned(), t.to_owned()))
    }

    /// The next event.
    pub(crate) fn pop(&mut self) -> Option<Event<'_>> {
        if !self.stage() {
            return None;
        }
        let Some(&ri) = self.ready.get(self.pos) else {
            let (c, _) = self.commit.take()?;
            return Some(Event::Commit(c));
        };
        self.pos += 1;
        let (commit, xid) = self.commit.clone()?;
        let r = self.recs.get(ri as usize)?.clone();
        match r.kind {
            Kind::Ddl | Kind::Truncate => {
                // The table's description is read again when next needed.
                let (o, t) = (self.s(&r.owner).to_owned(), self.s(&r.table).to_owned());
                self.metas.retain(|m| m.owner != o || m.table != t);
                Some(Event::Ddl(Ddl {
                    op: if r.kind == Kind::Truncate { Op::Truncate } else { Op::Ddl },
                    table: Table { database: self.s(&r.con), schema: self.s(&r.owner), table: self.s(&r.table) },
                    statement: self.s(&r.redo),
                    scn: r.scn,
                    xid: self.s(&xid),
                }))
            }
            Kind::Row(verb) => {
                // A LOB written inline right after its row's insert comes
                // as an update of that row: fold it into the insert.
                let fold = verb == Verb::Insert && self.ready.get(self.pos).is_some_and(|&ni| self.folds(&r, ni));
                let lob_rec = if fold {
                    let ni = self.ready.get(self.pos).copied();
                    self.pos += 1;
                    ni.and_then(|ni| self.recs.get(ni as usize))
                } else {
                    None
                };
                let meta = self.metas.iter().find(|m| m.owner == self.s(&r.owner) && m.table == self.s(&r.table));
                let redo = self.s(&r.redo);
                let parsed = parse(redo)?;
                let lob = lob_rec.and_then(|n| {
                    let nredo = self.s(&n.redo);
                    parse(nredo).map(|np| (nredo, np))
                });
                let op = match verb {
                    Verb::Insert => Op::Insert,
                    Verb::Update => Op::Update,
                    Verb::Delete => Op::Delete,
                };
                Some(Event::Change(Change {
                    op,
                    table: Table { database: self.s(&r.con), schema: self.s(&r.owner), table: self.s(&r.table) },
                    meta,
                    xid: self.s(&xid),
                    scn: r.scn,
                    commit_scn: commit.scn,
                    row_id: self.s(&r.row_id),
                    redo,
                    parsed,
                    lob,
                    cs: self.cs,
                    commit_time: commit.commit_time,
                }))
            }
        }
    }

    /// Whether record `ni` is a LOB update to fold into insert `r`.
    fn folds(&self, r: &Rec, ni: u32) -> bool {
        let Some(n) = self.recs.get(ni as usize) else { return false };
        if n.kind != Kind::Row(Verb::Update)
            || self.s(&n.owner) != self.s(&r.owner)
            || self.s(&n.table) != self.s(&r.table)
        {
            return false;
        }
        let Some(m) = self.metas.iter().find(|m| m.owner == self.s(&r.owner) && m.table == self.s(&r.table)) else {
            return false;
        };
        let (redo, nredo) = (self.s(&r.redo), self.s(&n.redo));
        match (parse(redo), parse(nredo)) {
            (Some(p), Some(np)) => lob_fold(m, redo, &p, nredo, &np, self.cs),
            _ => false,
        }
    }

    /// Once every committed transaction has been handed on, keeps only the
    /// open transactions' records and bytes.
    fn compact(&mut self) {
        if self.qpos < self.queued.len() || !self.dirty {
            return;
        }
        self.dirty = false;
        self.queued.clear();
        self.qpos = 0;
        self.ready.clear();
        self.pos = 0;
        if self.txs.is_empty() {
            self.recs.clear();
            self.buf.clear();
        } else {
            self.spare.clear();
            std::mem::swap(&mut self.recs, &mut self.spare_recs);
            self.recs.clear();
            let (buf, spare, old, recs) = (&self.buf, &mut self.spare, &self.spare_recs, &mut self.recs);
            let mut copy = |r: &Range<u32>| {
                let s = spare.len() as u32;
                spare.push_str(buf.get(r.start as usize..r.end as usize).unwrap_or(""));
                s..spare.len() as u32
            };
            for t in &mut self.txs {
                t.xid = copy(&t.xid);
                let (mut head, mut tail) = (NONE, NONE);
                let mut i = t.head;
                while let Some(r) = old.get(i as usize) {
                    if !r.dead {
                        let ni = recs.len() as u32;
                        recs.push(Rec {
                            scn: r.scn,
                            kind: r.kind,
                            owner: copy(&r.owner),
                            table: copy(&r.table),
                            con: copy(&r.con),
                            redo: copy(&r.redo),
                            row_id: copy(&r.row_id),
                            next: NONE,
                            dead: false,
                        });
                        match recs.get_mut(tail as usize) {
                            Some(tr) => tr.next = ni,
                            None => head = ni,
                        }
                        tail = ni;
                    }
                    i = r.next;
                }
                t.head = head;
                t.tail = tail;
            }
            self.spare_recs.clear();
            std::mem::swap(&mut self.buf, &mut self.spare);
        }
        for b in [&mut self.buf, &mut self.spare, &mut self.cont] {
            if b.capacity() > 1 << 20 && b.len() < 64 << 10 {
                b.shrink_to(64 << 10);
            }
        }
    }
}

/// Whether an update only writes LOB columns of the row an insert just
/// added (the same key).
fn lob_fold(meta: &TableMeta, ins: &str, ip: &Parsed, upd: &str, up: &Parsed, cs: Charsets) -> bool {
    let mut any = false;
    for (col, _) in part_iter(upd, up, true) {
        if !meta.column(col).is_some_and(ColumnMeta::is_lob) {
            return false;
        }
        any = true;
    }
    if !any || meta.key.is_empty() {
        return false;
    }
    let img = |sql, p, part| Image { redo: sql, parsed: p, part, lob: None, meta: Some(meta), cs };
    let a = img(ins, *ip, Part::Set);
    let b = img(upd, *up, Part::Where);
    meta.key.iter().all(|k| match (a.get(k), b.get(k)) {
        (Some(x), Some(y)) => x.raw == y.raw,
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta() -> TableMeta {
        let col = |name: &str, t: &str, seg: u32| ColumnMeta {
            name: name.into(),
            data_type: t.into(),
            segment_id: seg,
            national: false,
        };
        TableMeta {
            owner: "APP".into(),
            table: "T".into(),
            columns: vec![
                col("ID", "NUMBER", 1),
                col("NAME", "VARCHAR2", 2),
                col("D", "DATE", 3),
                col("TS", "TIMESTAMP(6)", 4),
                col("TZ", "TIMESTAMP(6) WITH TIME ZONE", 5),
                col("R", "RAW", 6),
                col("F", "BINARY_DOUBLE", 7),
                col("C", "CLOB", 8),
                col("IDS", "INTERVAL DAY(2) TO SECOND(6)", 9),
                col("IYM", "INTERVAL YEAR(2) TO MONTH", 10),
            ],
            key: vec!["ID".into()],
        }
    }

    fn cs() -> Charsets {
        Charsets { charset: crate::proto::CS_AL32UTF8, ncharset: crate::proto::CS_AL16UTF16 }
    }

    fn image<'a>(sql: &'a str, m: &'a TableMeta, part: Part) -> Image<'a> {
        Image { redo: sql, parsed: parse(sql).unwrap(), part, lob: None, meta: Some(m), cs: cs() }
    }

    #[test]
    fn reads_inserts() {
        let m = meta();
        let sql = "insert into \"APP\".\"T\"(\"ID\",\"NAME\",\"D\",\"TS\",\"TZ\",\"R\",\"F\",\"C\",\"IDS\",\"IYM\") values \
                   ('1','it''s',TO_DATE('2026-03-04 05:06:07', 'YYYY-MM-DD HH24:MI:SS'),\
                   TO_TIMESTAMP('2026-03-04 05:06:07.123456'),TO_TIMESTAMP_TZ('2026-03-04 05:06:07.000000 -07:00'),\
                   HEXTORAW('cafe'),'1.25E+000',EMPTY_CLOB(),TO_DSINTERVAL('+01 02:03:04.500000'),TO_YMINTERVAL('-02-03'))";
        let i = image(sql, &m, Part::Set);
        assert_eq!(i.get("ID").unwrap().as_i64(), Some(1));
        assert_eq!(i.get("ID").unwrap().as_number().unwrap().to_string(), "1");
        assert_eq!(i.get("NAME").unwrap().as_str().unwrap(), "it's");
        assert_eq!(i.get("D").unwrap().as_timestamp(), Some(Timestamp::new(2026, 3, 4, 5, 6, 7, 0)));
        assert_eq!(i.get("TS").unwrap().as_timestamp(), Some(Timestamp::new(2026, 3, 4, 5, 6, 7, 123_456_000)));
        let tz = i.get("TZ").unwrap().as_timestamp_tz().unwrap();
        assert_eq!((tz.local.hour, tz.offset_minutes), (5, -420));
        assert_eq!(i.get("R").unwrap().as_bytes(), Some(vec![0xca, 0xfe]));
        assert_eq!(i.get("F").unwrap().as_f64(), Some(1.25));
        assert!(i.get("C").is_none(), "a LOB left out");
        let ds = i.get("IDS").unwrap().as_interval_ds().unwrap();
        assert_eq!((ds.days, ds.hours, ds.seconds, ds.nanoseconds), (1, 2, 4, 500_000_000));
        let ym = i.get("IYM").unwrap().as_interval_ym().unwrap();
        assert_eq!((ym.years, ym.months), (-2, -3));
        let names: Vec<_> = i.columns().map(|(n, _)| n).collect();
        assert_eq!(names, ["ID", "NAME", "D", "TS", "TZ", "R", "F", "IDS", "IYM"]);
    }

    #[test]
    fn reads_updates_and_deletes() {
        let m = meta();
        let sql = "update \"APP\".\"T\" set \"NAME\" = NULL, \"F\" = '2' where \"ID\" = '1' and \"NAME\" = 'it''s' and \"F\" = '1' and ROWID = 'AAAx'";
        let before = image(sql, &m, Part::Where);
        let after = image(sql, &m, Part::Merged);
        assert_eq!(before.get("NAME").unwrap().as_str().unwrap(), "it's");
        assert!(after.get("NAME").unwrap().is_null());
        assert_eq!(after.get("F").unwrap().as_f64(), Some(2.0));
        assert_eq!(after.get("ID").unwrap().as_i64(), Some(1));
        let names: Vec<_> = after.columns().map(|(n, v)| (n, v.redo())).collect();
        assert_eq!(names, [("NAME", "NULL".to_string()), ("F", "'2'".into()), ("ID", "'1'".into())]);
        let del = "delete from \"APP\".\"T\" where \"ID\" = '2' and \"NAME\" IS NULL";
        let b = image(del, &m, Part::Where);
        assert_eq!(b.get("ID").unwrap().as_i64(), Some(2));
        assert!(b.get("NAME").unwrap().is_null());
        assert_eq!(b.columns().count(), 2);
        // Old redo: columns by number, values as stored bytes.
        let old = "insert into \"APP\".\"T\"(\"COL 1\",\"COL 2\") values (HEXTORAW('c102'),HEXTORAW('6869'))";
        let i = image(old, &m, Part::Set);
        assert_eq!(i.get("ID").unwrap().as_i64(), Some(1));
        assert_eq!(i.get("NAME").unwrap().as_str().unwrap(), "hi");
        assert_eq!(i.columns().map(|(n, _)| n).collect::<Vec<_>>(), ["ID", "NAME"]);
        assert_eq!(unistr(r"a\00e9\d83d\de00\\").as_deref(), Some("aé😀\\"));
    }

    #[test]
    fn refuses_what_it_cannot_read() {
        for sql in [
            "",
            "select 1",
            "insert into \"A\".\"T\"(\"X\") values ('1'",
            "insert into \"A\".\"T\"(\"X\",\"Y\") values ('1')",
            "update \"A\".\"T\" set \"X\" = where \"Y\" = '1'",
            "update \"A\".\"T\" set \"X\" = '1' where \"Y\" == '1'",
            "delete from \"A\".\"T\" where \"Y\" = 'unterminated",
            "delete from \"A\".\"T\" where \"Y\" IS NOT NULL",
            "insert into \"A\".\"T\"(\"X\") values (F(G('1')))",
        ] {
            assert!(parse(sql).is_none(), "{sql}");
        }
        assert!(parse("delete from \"A\".\"T\"").is_some());
        assert!("5".parse::<LogMinerPosition>().is_err());
        assert!("0:5".parse::<LogMinerPosition>().is_err());
        assert_eq!("10:12".parse::<LogMinerPosition>().unwrap(), LogMinerPosition { restart: 10, commit: 12 });
        let mut o = LogMinerOptions::new();
        o.tables(&["APP.T", "O'X.*"]);
        assert_eq!(o.filter().unwrap(), "((SEG_OWNER = 'APP' AND TABLE_NAME = 'T') OR (SEG_OWNER = 'O''X'))");
        o.tables(&["nodot"]);
        assert!(o.filter().is_err());
    }

    fn row<'a>(scn: u64, op: i32, xid: &'a str, redo: Option<&'a str>) -> MinedRow<'a> {
        MinedRow {
            scn,
            op,
            xid,
            owner: Some("APP"),
            table: Some("T"),
            redo,
            csf: false,
            rollback: false,
            row_id: Some(ZERO_ROWID),
            time: Timestamp::new(2026, 1, 1, 0, 0, 0, 0),
            con: Some("PDB1"),
        }
    }

    #[test]
    fn an_undone_insert_takes_its_lob_write() {
        let mut s = MineState::new(vec![], cs());
        s.metas.push(meta());
        let with_id = |mut r: MinedRow<'static>, id: &'static str| {
            r.row_id = Some(id);
            r
        };
        s.take(&row(10, 6, "A", None)).unwrap();
        // Kept: an insert with a LOB, then the update that writes it.
        s.take(&row(11, 1, "A", Some("insert into \"APP\".\"T\"(\"ID\",\"C\") values ('1',EMPTY_CLOB())"))).unwrap();
        s.take(&with_id(row(11, 3, "A", Some("update \"APP\".\"T\" set \"C\" = 'x' where \"ID\" = '1'")), "R1"))
            .unwrap();
        // Undone: the same, then the undo naming the row the update named.
        s.take(&row(12, 1, "A", Some("insert into \"APP\".\"T\"(\"ID\",\"C\") values ('2',EMPTY_CLOB())"))).unwrap();
        s.take(&with_id(row(12, 3, "A", Some("update \"APP\".\"T\" set \"C\" = NULL where \"ID\" = '2'")), "R2"))
            .unwrap();
        let mut undo = with_id(row(13, 2, "A", Some("delete from \"APP\".\"T\" where ROWID = 'R2'")), "R2");
        undo.rollback = true;
        s.take(&undo).unwrap();
        s.take(&row(14, 7, "A", None)).unwrap();
        let mut seen = Vec::new();
        while s.missing_meta().is_none() {
            match s.pop() {
                Some(Event::Change(c)) => seen.push(c.after().unwrap().get("ID").unwrap().as_i64().unwrap()),
                Some(Event::Commit(_)) => seen.push(-1),
                Some(Event::Ddl(_)) => panic!(),
                None => break,
            }
        }
        assert_eq!(seen, [1, -1]);
    }

    #[test]
    fn transactions_commit_in_order_and_rollbacks_vanish() {
        let mut s = MineState::new(vec![], cs());
        s.metas.push(meta());
        let ins = |id: u32| format!("insert into \"APP\".\"T\"(\"ID\") values ('{id}')");
        let (i1, i2, i3, i4) = (ins(1), ins(2), ins(3), ins(4));
        s.take(&row(10, 6, "A", None)).unwrap();
        s.take(&row(11, 1, "A", Some(&i1))).unwrap();
        s.take(&row(12, 1, "B", Some(&i2))).unwrap();
        // Rolled back to a savepoint: the undo of A's second insert.
        s.take(&row(13, 1, "A", Some(&i3))).unwrap();
        let mut undo = row(14, 2, "A", Some("delete from \"APP\".\"T\" where ROWID = 'x'"));
        undo.rollback = true;
        s.take(&undo).unwrap();
        // A statement continued over two rows.
        let mut part = row(15, 1, "A", Some("insert into \"APP\".\"T\"(\"ID\") "));
        part.csf = true;
        s.take(&part).unwrap();
        s.take(&row(15, 1, "A", Some("values ('4')"))).unwrap();
        s.take(&row(16, 36, "B", None)).unwrap();
        s.take(&row(17, 7, "A", None)).unwrap();
        let _ = i4;
        let mut seen = Vec::new();
        while s.missing_meta().is_none() {
            match s.pop() {
                Some(Event::Change(c)) => seen.push(c.after().unwrap().get("ID").unwrap().as_i64().unwrap()),
                Some(Event::Commit(c)) => {
                    assert_eq!(c.position(), LogMinerPosition { restart: 17, commit: 17 });
                    seen.push(-1);
                }
                Some(Event::Ddl(_)) => panic!(),
                None => break,
            }
        }
        assert_eq!(seen, [1, 4, -1]);
        // A commit at or before the last one handed on is not handed on.
        s.take(&row(16, 1, "C", Some(&i1))).unwrap();
        s.take(&row(17, 7, "C", None)).unwrap();
        assert!(s.pop().is_none());
    }

    #[test]
    fn broken_redo_never_panics() {
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let alphabet = "insert into update set where values delete from \"A\" 'b''c' ( ) , = . ; NULL HEXTORAW TO_DATE and IS ROWID 12";
        let words: Vec<&str> = alphabet.split(' ').collect();
        let m = meta();
        for _ in 0..20000 {
            let mut s = String::new();
            for _ in 0..(x % 16) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                s.push_str(words[(x % words.len() as u64) as usize]);
                if x & 1 == 0 {
                    s.push(' ');
                }
            }
            if let Some(p) = parse(&s) {
                for part in [Part::Set, Part::Where, Part::Merged] {
                    let i = Image { redo: &s, parsed: p, part, lob: None, meta: Some(&m), cs: cs() };
                    for (_, v) in i.columns() {
                        let _ = (v.as_str(), v.as_i64(), v.as_timestamp(), v.as_bytes());
                    }
                    let _ = i.get("ID");
                }
            }
        }
    }
}
