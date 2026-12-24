//! Change data capture by polling.
//!
//! Trino reads other systems' tables and keeps no change log of its own,
//! so a
//! [`PollStream`](crate::PollStream) polls: one query a poll reads the
//! rows of a table whose cursor column, one that grows with every write
//! (an insertion time, a sequence, a version), is past the last row handed
//! on, then by the [`tiebreak`](PollOptions::tiebreak) column, a batch at a
//! time, its rows fetched as they are read. A poll that finds nothing waits
//! the [`interval`](PollOptions::interval) before the next.
//!
//! It sees new rows, and rows written again with a cursor past the last
//! (an `UPDATE` or `MERGE` that sets the cursor, where the connector has
//! them): each
//! is an [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! boolean column [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see `DELETE`, or updates that leave the cursor
//! where it was. Without a tie-break the cursor's values must be unique.
//!
//! The cursor's value goes back to the server cast to its column's type
//! (`CAST(? AS timestamp(3))`), so a time, a decimal or a date cursor
//! compares as itself. Each change carries its position, the cursor and
//! tie-break values as a JSON array: [`PollOptions::after`] resumes after
//! it. Once warm, polls and their rows allocate nothing.

use crate::conn::{Core, Pause};
use crate::error::{Error, Result};
use crate::row::{Binder, Column, ColumnIndex, Params, Row};
use crate::value::{FromValue, ToSql, Value};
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
    /// Follows the rows of `table` (`table`, `schema.table` or
    /// `catalog.schema.table`) written from now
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

    /// A `boolean` column that marks a row deleted: such a row is an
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

/// A cursor value as a parameter.
struct Arg<'a>(poll::Value<'a>);

impl ToSql for Arg<'_> {
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.0 {
            poll::Value::Null => None::<bool>.write_sql(out),
            poll::Value::Bool(b) => b.write_sql(out),
            poll::Value::Int(n) => n.write_sql(out),
            poll::Value::Float(f) => f.write_sql(out),
            poll::Value::Str(s) => s.write_sql(out),
        }
    }
}

/// The parameters of a poll after the cursor: its value, again for the
/// tie, and the tie-break's.
struct After<'a>(&'a Cursor);

impl Params for After<'_> {
    fn count(&self) -> usize {
        if self.0.len() > 1 { 3 } else { 1 }
    }

    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        b.bind(&Arg(self.0.get(0)))?;
        if self.0.len() > 1 {
            b.bind(&Arg(self.0.get(0)))?;
            b.bind(&Arg(self.0.get(1)))?;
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
    /// The query's head, up to its `WHERE`, and its filter, as SQL.
    head: String,
    filter: Option<String>,
    order: String,
    batch: u32,
    /// The queries: from the beginning, the last row, a probe for the
    /// columns' types, and after the cursor, written once the types are
    /// known.
    first: String,
    last: String,
    probe: String,
    next: String,
    cursor: Cursor,
    replacing: bool,
    pace: Pacer,
    /// Rows of the poll in hand are left to read.
    open: bool,
    /// Where the cursor, tie-break and deleted columns are in a poll's
    /// rows, found once a poll.
    at: [usize; 3],
}

/// Writes an identifier between double quotes, unless it is quoted
/// already.
fn ident(out: &mut String, s: &str) {
    if s.starts_with('"') {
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
        let mut head = String::from("SELECT ");
        if opts.columns.is_empty() {
            head.push('*');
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
                    head.push_str(", ");
                }
                ident(&mut head, c);
            }
        }
        head.push_str(" FROM ");
        ident(&mut head, &opts.table);
        let mut c = String::new();
        ident(&mut c, &opts.cursor);
        let mut t = String::new();
        if let Some(tb) = &opts.tiebreak {
            ident(&mut t, tb);
        }
        let order = |dir: &str| {
            if t.is_empty() { format!(" ORDER BY {c} {dir}") } else { format!(" ORDER BY {c} {dir}, {t} {dir}") }
        };
        let filter = opts.filter.as_deref().map(|f| format!("({f})"));
        let mut first = head.clone();
        if let Some(f) = &filter {
            let _ = write!(first, " WHERE {f}");
        }
        let mut last = first.clone();
        let probe = format!("{first} LIMIT 0");
        let _ = write!(first, "{} LIMIT {}", order("ASC"), opts.batch);
        let _ = write!(last, "{} LIMIT 1", order("DESC"));
        Ok(PollState {
            table: opts.table.clone(),
            cursor_col: opts.cursor.trim_matches('"').to_owned(),
            tiebreak: opts.tiebreak.as_ref().map(|t| t.trim_matches('"').to_owned()),
            deleted: opts.deleted.as_ref().map(|d| d.trim_matches('"').to_owned()),
            order: order("ASC"),
            head,
            filter,
            batch: opts.batch,
            first,
            last,
            probe,
            next: String::new(),
            cursor,
            replacing: opts.replacing,
            pace: Pacer::new(opts.interval),
            open: false,
            at: [0; 3],
        })
    }

    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.open = false;
    }

    /// Finds the cursor's columns in a poll's result, and the first time
    /// writes the query after the cursor, its values cast to their
    /// columns' types.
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
        if self.next.is_empty() {
            let ty = |i: usize| cols.get(i).map_or("varchar", |c| c.type_name.as_str());
            let mut c = String::new();
            ident(&mut c, &self.cursor_col);
            let v0 = format!("CAST(? AS {})", ty(self.at[0]));
            let after = match &self.tiebreak {
                Some(tb) => {
                    let mut t = String::new();
                    ident(&mut t, tb);
                    format!("({c} > {v0} OR ({c} = {v0} AND {t} > CAST(? AS {})))", ty(self.at[1]))
                }
                None => format!("{c} > {v0}"),
            };
            let mut next = self.head.clone();
            match &self.filter {
                Some(f) => {
                    let _ = write!(next, " WHERE {f} AND {after}");
                }
                None => {
                    let _ = write!(next, " WHERE {after}");
                }
            }
            let _ = write!(next, "{} LIMIT {}", self.order, self.batch);
            self.next = next;
        }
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
        let op = if self.deleted.is_some() && matches!(row.value(self.at[2])?, Value::Bool(true)) {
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
        Value::Bytes(_) | Value::Json(_) => {
            return Err(Error::Usage("a poll cursor is a number, a string, a date or a time"));
        }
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
            if core.more().await? {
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
            core.query(&st.next, &After(&st.cursor)).await?;
        } else {
            core.query(&st.first, &()).await?;
        }
        st.place(core.columns())?;
        st.open = true;
        let found = core.more().await?;
        st.pace.polled(found);
        if found {
            break;
        }
    }
    let row = core.row()?;
    st.take(row).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries() {
        let mut o = PollOptions::new("memory.default.ev", "seq");
        o.tiebreak("k").filter("kind = 'a'").batch(10);
        let mut st = PollState::new(&o).unwrap();
        assert_eq!(
            st.first,
            r#"SELECT * FROM "memory"."default"."ev" WHERE (kind = 'a') ORDER BY "seq" ASC, "k" ASC LIMIT 10"#
        );
        assert_eq!(
            st.last,
            r#"SELECT * FROM "memory"."default"."ev" WHERE (kind = 'a') ORDER BY "seq" DESC, "k" DESC LIMIT 1"#
        );
        let col = |n: &str, t: &str| Column { name: n.into(), type_name: t.into(), kind: 0 };
        st.place(&[col("k", "varchar"), col("seq", "timestamp(3)")]).unwrap();
        assert_eq!(
            st.next,
            r#"SELECT * FROM "memory"."default"."ev" WHERE (kind = 'a') AND ("seq" > CAST(? AS timestamp(3)) OR ("seq" = CAST(? AS timestamp(3)) AND "k" > CAST(? AS varchar))) ORDER BY "seq" ASC, "k" ASC LIMIT 10"#
        );
        assert_eq!(st.at, [1, 0, 0]);
        let t = table_of("a.b.c");
        assert_eq!((t.database, t.schema, t.table), ("a", "b", "c"));
        let mut o = PollOptions::new("ev", "seq");
        o.columns(&["a", "seq"]).deleted("gone");
        let mut st = PollState::new(&o).unwrap();
        assert_eq!(st.probe, r#"SELECT "a", "seq", "gone" FROM "ev" LIMIT 0"#);
        assert!(st.place(&[col("a", "integer"), col("seq", "bigint")]).is_err());
        assert!(PollState::new(&PollOptions::new("", "seq")).is_err());
        assert!(PollState::new(PollOptions::new("t", "seq").after("[1,2]".parse().unwrap())).is_err());
    }
}
