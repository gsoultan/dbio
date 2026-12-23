//! Change data capture by polling.
//!
//! Druid keeps no change log a client can follow, so a
//! [`PollStream`](crate::PollStream) polls: one query a poll reads the
//! rows of a table whose cursor column, one that grows with every write
//! (an insertion time, a sequence, a version), is past the last row handed
//! on, then by the [`tiebreak`](PollOptions::tiebreak) column, a batch at a
//! time, its rows fetched as they are read. A poll that finds nothing waits
//! the [`interval`](PollOptions::interval) before the next.
//!
//! It sees new rows, from streaming ingestion or batch appends, and rows
//! written again with a cursor past the last: each
//! is an [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! boolean column [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see rows dropped or replaced by `REPLACE` or
//! compaction with the cursor where it was. Without a tie-break the
//! cursor's values must be unique. `__time` is the usual cursor; a stream
//! that ingests late data wants a [`filter`](PollOptions::filter) such as
//! `__time < CURRENT_TIMESTAMP - INTERVAL '1' MINUTE` to hold back rows
//! still arriving.
//!
//! A time cursor goes back to the server as a `TIMESTAMP` parameter, and
//! its position holds it as milliseconds since the epoch. Each change
//! carries its position, the cursor and tie-break values as a JSON array:
//! [`PollOptions::after`] resumes after it. Once warm, polls and their rows
//! allocate nothing.

use crate::conn::{Core, Pause};
use crate::error::{Error, Result};
use crate::row::{Binder, Column, ColumnIndex, K_TIME, Params, Row};
use crate::value::{FromValue, Timestamp, ToSql, Value};
use dbio_core::cdc::poll::{self, Cursor, Pacer, PollPosition, Wait};
use dbio_core::connect::Connect;
use std::fmt::{self, Write as _};
use std::time::{Duration, Instant};

pub use dbio_core::cdc::{Op, Table};

#[derive(Clone, Debug, PartialEq)]
enum Start {
    Now,
    Beginning,
    After(PollPosition),
}

/// What a [`PollStream`](crate::PollStream) follows.
#[derive(Clone, Debug)]
pub struct PollOptions {
    table: String,
    cursor: String,
    tiebreak: Option<String>,
    columns: Vec<String>,
    filter: Option<String>,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the rows of the datasource `table` (or `schema.table`, or
    /// a subquery in parentheses, as written) written from now
    /// on, in the order of the column `cursor`, whose values grow with
    /// every write.
    pub fn new(table: &str, cursor: &str) -> Self {
        PollOptions {
            table: table.to_owned(),
            cursor: cursor.to_owned(),
            tiebreak: None,
            columns: Vec::new(),
            filter: None,
            replacing: false,
            deleted: None,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// The column that orders rows of the same cursor value, such as the
    /// key. Without one, the cursor's values must be unique.
    ///
    /// Druid orders a scan by `__time` alone, so a poll with a tie-break,
    /// or a cursor other than `__time`, is a `GROUP BY` of the
    /// [`columns`](PollOptions::columns) it carries, which it must name;
    /// rows equal in all of them come as one.
    pub fn tiebreak(&mut self, column: &str) -> &mut Self {
        self.tiebreak = Some(column.to_owned());
        self
    }

    /// The columns a change carries: all of them by default.
    pub fn columns(&mut self, columns: &[&str]) -> &mut Self {
        self.columns = columns.iter().map(|c| (*c).to_owned()).collect();
        self
    }

    /// Follows only the rows this SQL condition holds for, as written.
    pub fn filter(&mut self, condition: &str) -> &mut Self {
        self.filter = Some(condition.to_owned());
        self
    }

    /// Each row replaces the one of the same key before it: an
    /// [`Op::Replace`], not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A column that marks a row deleted, a `BOOLEAN`, a number other than
    /// 0 or the string `true` (Druid stores no booleans): such a row is an
    /// [`Op::Delete`].
    pub fn deleted(&mut self, column: &str) -> &mut Self {
        self.deleted = Some(column.to_owned());
        self
    }

    /// Reads every row there is first, not only those from now.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// Resumes after a change's [`Change::position`].
    pub fn after(&mut self, position: PollPosition) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// How long to wait after a poll that found nothing: a second by
    /// default, between 1 ms and an hour.
    pub fn interval(&mut self, d: Duration) -> &mut Self {
        self.interval = d;
        self
    }

    /// The most rows one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A row a poll found, as a change.
#[derive(Clone, Copy)]
pub struct Change<'a> {
    op: Op,
    table: &'a str,
    row: Row<'a>,
    cursor: &'a Cursor,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change").field("op", &self.op).field("table", &self.table).finish_non_exhaustive()
    }
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// a row marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The table, as named in the options.
    pub fn table(&self) -> Table<'a> {
        table_of(self.table)
    }

    /// The row.
    pub fn row(&self) -> Row<'a> {
        self.row
    }

    /// The row's columns.
    pub fn columns(&self) -> &'a [Column] {
        self.row.columns()
    }

    /// The value of a column, by position or by name, converted to `T`.
    pub fn get<T: FromValue<'a>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        self.row.get(idx)
    }

    /// What to save: [`PollOptions::after`] resumes after this row.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// A table's name, split at its dots.
fn table_of(name: &str) -> Table<'_> {
    let mut parts = name.rsplitn(3, '.');
    let table = parts.next().unwrap_or_default();
    let schema = parts.next().unwrap_or_default();
    let database = parts.next().unwrap_or_default();
    Table { database, schema, table }
}

/// A cursor value as a parameter, a `TIMESTAMP` if its column is a time.
struct Arg<'a>(poll::Value<'a>, bool);

impl ToSql for Arg<'_> {
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.0 {
            poll::Value::Int(millis) if self.1 => Timestamp { millis }.write_sql(out),
            poll::Value::Null => None::<bool>.write_sql(out),
            poll::Value::Bool(b) => b.write_sql(out),
            poll::Value::Int(n) => n.write_sql(out),
            poll::Value::Float(f) => f.write_sql(out),
            poll::Value::Str(s) => s.write_sql(out),
        }
    }
}

/// The parameters of a poll after the cursor: its value, again for the
/// tie, and the tie-break's; which of the two columns are times.
struct After<'a>(&'a Cursor, [bool; 2]);

impl Params for After<'_> {
    fn count(&self) -> usize {
        if self.0.len() > 1 { 3 } else { 1 }
    }

    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        let [t0, t1] = self.1;
        b.bind(&Arg(self.0.get(0), t0))?;
        if self.0.len() > 1 {
            b.bind(&Arg(self.0.get(0), t0))?;
            b.bind(&Arg(self.0.get(1), t1))?;
        }
        Ok(())
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    table: String,
    cursor_col: String,
    tiebreak: Option<String>,
    deleted: Option<String>,
    /// The queries: from the beginning, the last row, a probe for the
    /// columns' types, and after the cursor.
    first: String,
    last: String,
    probe: String,
    next: String,
    cursor: Cursor,
    replacing: bool,
    pace: Pacer,
    /// Rows of the poll in hand are left to read.
    open: bool,
    /// Whether the cursor and tie-break columns are times.
    time: [bool; 2],
    /// Where the cursor, tie-break and deleted columns are in a poll's
    /// rows, found once a poll.
    at: [usize; 3],
}

/// Writes an identifier between double quotes, unless it is quoted
/// already or is a subquery.
fn ident(out: &mut String, s: &str) {
    if s.starts_with('"') || s.starts_with('(') {
        out.push_str(s);
        return;
    }
    for (i, part) in s.split('.').enumerate() {
        if i > 0 {
            out.push('.');
        }
        out.push('"');
        out.push_str(&part.replace('"', "\"\""));
        out.push('"');
    }
}

impl PollState {
    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        let named = |s: &Option<String>| s.as_ref().is_none_or(|s| !s.is_empty());
        if opts.table.is_empty() || opts.cursor.is_empty() || !named(&opts.tiebreak) || !named(&opts.deleted) {
            return Err(Error::Usage("a poll stream needs a table and a cursor column"));
        }
        let slots = if opts.tiebreak.is_some() { 2 } else { 1 };
        let cursor = match &opts.start {
            Start::After(p) => Cursor::at(slots, p).map_err(|e| Error::Usage(e.0))?,
            _ => Cursor::new(slots),
        };
        // Druid orders a scan by `__time` alone: any other order is a
        // GROUP BY of the columns carried.
        let group = opts.tiebreak.is_some() || opts.cursor.trim_matches('"') != "__time";
        if group && opts.columns.is_empty() {
            return Err(Error::Usage("a poll not ordered by __time alone names its columns"));
        }
        let mut list = String::new();
        if opts.columns.is_empty() {
            list.push('*');
        } else {
            let wanted = [Some(&opts.cursor), opts.tiebreak.as_ref(), opts.deleted.as_ref()];
            let mut cols: Vec<&String> = opts.columns.iter().collect();
            for w in wanted.into_iter().flatten() {
                if !cols.contains(&w) {
                    cols.push(w);
                }
            }
            for (i, c) in cols.into_iter().enumerate() {
                if i > 0 {
                    list.push_str(", ");
                }
                ident(&mut list, c);
            }
        }
        let mut head = format!("SELECT {list} FROM ");
        ident(&mut head, &opts.table);
        let mut c = String::new();
        ident(&mut c, &opts.cursor);
        let mut t = String::new();
        if let Some(tb) = &opts.tiebreak {
            ident(&mut t, tb);
        }
        let order = |dir: &str| {
            let by = if group { format!(" GROUP BY {list}") } else { String::new() };
            if t.is_empty() {
                format!("{by} ORDER BY {c} {dir}")
            } else {
                format!("{by} ORDER BY {c} {dir}, {t} {dir}")
            }
        };
        let filter = opts.filter.as_deref().map(|f| format!("({f})"));
        let mut first = head.clone();
        if let Some(f) = &filter {
            let _ = write!(first, " WHERE {f}");
        }
        let mut last = first.clone();
        let probe = format!("{first} LIMIT 0");
        let after = if t.is_empty() { format!("{c} > ?") } else { format!("({c} > ? OR ({c} = ? AND {t} > ?))") };
        let mut next = head.clone();
        match &filter {
            Some(f) => {
                let _ = write!(next, " WHERE {f} AND {after}");
            }
            None => {
                let _ = write!(next, " WHERE {after}");
            }
        }
        let _ = write!(next, "{} LIMIT {}", order("ASC"), opts.batch);
        let _ = write!(first, "{} LIMIT {}", order("ASC"), opts.batch);
        let _ = write!(last, "{} LIMIT 1", order("DESC"));
        Ok(PollState {
            table: opts.table.clone(),
            cursor_col: opts.cursor.trim_matches('"').to_owned(),
            tiebreak: opts.tiebreak.as_ref().map(|t| t.trim_matches('"').to_owned()),
            deleted: opts.deleted.as_ref().map(|d| d.trim_matches('"').to_owned()),
            first,
            last,
            probe,
            next,
            cursor,
            replacing: opts.replacing,
            pace: Pacer::new(opts.interval),
            open: false,
            time: [false; 2],
            at: [0; 3],
        })
    }

    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.open = false;
    }

    /// Finds the cursor's columns in a poll's result, and whether they are
    /// times.
    fn place(&mut self, cols: &[Column]) -> Result<()> {
        const MISSING: Error = Error::Usage("a poll's rows lack the cursor, tie-break or deleted column");
        let find = |name: &str| name.index(cols).ok_or(MISSING);
        self.at[0] = find(&self.cursor_col)?;
        if let Some(t) = &self.tiebreak {
            self.at[1] = find(t)?;
        }
        if let Some(d) = &self.deleted {
            self.at[2] = find(d)?;
        }
        let time = |i: usize| cols.get(i).is_some_and(|c| c.kind == K_TIME);
        self.time = [time(self.at[0]), self.tiebreak.is_some() && time(self.at[1])];
        Ok(())
    }

    /// Moves the cursor to a row's.
    fn advance(&mut self, row: &Row<'_>) -> Result<()> {
        self.cursor.put(0, cursor_value(row.value(self.at[0])?)?);
        if self.tiebreak.is_some() {
            self.cursor.put(1, cursor_value(row.value(self.at[1])?)?);
        }
        Ok(())
    }

    fn take<'a>(&'a mut self, row: Row<'a>) -> Result<Change<'a>> {
        self.advance(&row)?;
        let gone = || -> Result<bool> {
            Ok(match row.value(self.at[2])? {
                Value::Bool(b) => b,
                Value::Int(n) => n != 0,
                Value::Str(s) => s.eq_ignore_ascii_case("true"),
                _ => false,
            })
        };
        let op = if self.deleted.is_some() && gone()? {
            Op::Delete
        } else if self.replacing {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, table: &self.table, row, cursor: &self.cursor })
    }
}

/// A row's cursor value, kept for the next poll.
fn cursor_value(v: Value<'_>) -> Result<poll::Value<'_>> {
    Ok(match v {
        Value::Null => return Err(Error::Usage("a poll's cursor is NULL")),
        Value::Bool(b) => poll::Value::Bool(b),
        Value::Int(n) => poll::Value::Int(n),
        Value::Double(f) => poll::Value::Float(f),
        Value::Str(s) => poll::Value::Str(s),
        Value::Timestamp(t) => poll::Value::Int(t.millis),
        Value::Json(_) => return Err(Error::Usage("a poll cursor is a number, a string or a time")),
    })
}

/// Opens the stream: for one that starts now, finds the last row; for one
/// that resumes, the columns' types.
pub(crate) async fn open<S: Connect + Pause>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now || st.cursor.is_set() {
        let mut rows = core.query(if now { &st.last } else { &st.probe }, &()).await?;
        st.place(rows.columns())?;
        if let Some(row) = rows.next().await? {
            st.advance(&row)?;
        }
        while rows.next().await?.is_some() {}
    }
    Ok(())
}

/// Reads the next row of the poll in hand, polling until one comes or
/// `deadline` passes.
pub(crate) async fn next<'a, S: Connect + Pause>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Change<'a>>> {
    loop {
        if st.open {
            if core.step().await? {
                break;
            }
            st.open = false;
            continue;
        }
        match st.pace.wait(deadline) {
            Wait::Go => {}
            Wait::Sleep(d) => {
                S::sleep(d).await;
                continue;
            }
            Wait::Expired => return Ok(None),
        }
        if st.cursor.is_set() {
            core.query(&st.next, &After(&st.cursor, st.time)).await?;
        } else {
            core.query(&st.first, &()).await?;
        }
        st.place(core.columns())?;
        st.open = true;
        let found = core.step().await?;
        st.pace.polled(found);
        if found {
            break;
        }
    }
    let core: &'a Core<S> = core;
    st.take(core.current()).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries() {
        let mut o = PollOptions::new("ev", "__time");
        o.filter("kind = 'a'").batch(10);
        let st = PollState::new(&o).unwrap();
        assert_eq!(st.first, r#"SELECT * FROM "ev" WHERE (kind = 'a') ORDER BY "__time" ASC LIMIT 10"#);
        assert_eq!(st.next, r#"SELECT * FROM "ev" WHERE (kind = 'a') AND "__time" > ? ORDER BY "__time" ASC LIMIT 10"#);
        assert!(PollState::new(o.tiebreak("k")).is_err());
        o.columns(&["v"]);
        let mut st = PollState::new(&o).unwrap();
        let g = r#"GROUP BY "v", "__time", "k""#;
        assert_eq!(
            st.first,
            format!(
                r#"SELECT "v", "__time", "k" FROM "ev" WHERE (kind = 'a') {g} ORDER BY "__time" ASC, "k" ASC LIMIT 10"#
            )
        );
        assert_eq!(
            st.last,
            format!(
                r#"SELECT "v", "__time", "k" FROM "ev" WHERE (kind = 'a') {g} ORDER BY "__time" DESC, "k" DESC LIMIT 1"#
            )
        );
        assert_eq!(
            st.next,
            format!(
                r#"SELECT "v", "__time", "k" FROM "ev" WHERE (kind = 'a') AND ("__time" > ? OR ("__time" = ? AND "k" > ?)) {g} ORDER BY "__time" ASC, "k" ASC LIMIT 10"#
            )
        );
        let col = |n: &str, t: &str| {
            let mut c = Column { name: n.into(), type_name: String::new(), sql_type: t.into(), kind: 0 };
            c.set_kind();
            c
        };
        st.place(&[col("k", "VARCHAR"), col("__time", "TIMESTAMP")]).unwrap();
        assert_eq!((st.at, st.time), ([1, 0, 0], [true, false]));
        let t = table_of("druid.ev");
        assert_eq!((t.database, t.schema, t.table), ("", "druid", "ev"));
        let mut o = PollOptions::new("ev", "seq");
        o.columns(&["a", "seq"]).deleted("gone");
        let mut st = PollState::new(&o).unwrap();
        assert_eq!(st.probe, r#"SELECT "a", "seq", "gone" FROM "ev" LIMIT 0"#);
        assert!(st.place(&[col("a", "BIGINT"), col("seq", "BIGINT")]).is_err());
        assert!(PollState::new(&PollOptions::new("", "seq")).is_err());
        assert!(PollState::new(&PollOptions::new("ev", "seq")).is_err());
        assert!(PollState::new(PollOptions::new("t", "__time").after("[1,2]".parse().unwrap())).is_err());
    }
}
