//! Change data capture by polling.
//!
//! ArangoDB 3.12 keeps its write-ahead log to itself (the replication API
//! that read it is for the cluster's own use), so a
//! [`PollStream`](crate::PollStream) polls: one AQL query a poll reads the
//! documents whose cursor attribute, one that grows with every write (a
//! time, a sequence, a revision kept in the document), is past the last
//! one handed on, then by the [`tiebreak`](PollOptions::tiebreak)
//! (`_key` unless set), a batch at a time. A poll that finds nothing waits
//! the [`interval`](PollOptions::interval) before the next. A persistent
//! index on the cursor and the tie-break keeps each poll a short index
//! scan.
//!
//! It sees new documents, and documents written again with a cursor past
//! the last: each is an [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! boolean attribute [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see removed documents, or updates that leave the
//! cursor where it was.
//!
//! Each change carries its position, the cursor and tie-break values as a
//! JSON array: [`PollOptions::after`] resumes after it. Once warm, polls
//! and their documents allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::result::QueryOptions;
use crate::row::{BindVars, Binder, Row};
use crate::value::{ToJson, Value};
use dbio_core::cdc::poll::{self, Cursor, Pacer, PollPosition, Wait, check_field};
use dbio_core::connect::Connect;
use std::fmt;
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
    collection: String,
    cursor: String,
    tiebreak: String,
    filter: String,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the documents of `collection` written from now on, in the
    /// order of the attribute `cursor` (a path such as `meta.ts` too),
    /// whose values grow with every write.
    pub fn new(collection: &str, cursor: &str) -> Self {
        PollOptions {
            collection: collection.to_owned(),
            cursor: cursor.to_owned(),
            tiebreak: "_key".to_owned(),
            filter: String::new(),
            replacing: false,
            deleted: None,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// The attribute that orders documents of the same cursor value:
    /// `_key` by default.
    pub fn tiebreak(&mut self, attribute: &str) -> &mut Self {
        self.tiebreak = attribute.to_owned();
        self
    }

    /// Follows only the documents this AQL condition on `d`, the
    /// document, holds for, such as `d.kind == "order"`.
    pub fn filter(&mut self, condition: &str) -> &mut Self {
        self.filter = condition.to_owned();
        self
    }

    /// Each document replaces the one of the same key: an
    /// [`Op::Replace`], not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean attribute that marks a document deleted: such a document
    /// is an [`Op::Delete`].
    pub fn deleted(&mut self, attribute: &str) -> &mut Self {
        self.deleted = Some(attribute.to_owned());
        self
    }

    /// Reads every document the collection holds first, not only those
    /// from now.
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

    /// The most documents one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A document a poll found, as a change.
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    op: Op,
    collection: &'a str,
    row: Row<'a>,
    cursor: &'a Cursor,
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// a document marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The collection.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.collection }
    }

    /// The document, as JSON.
    pub fn json(&self) -> &'a str {
        match self.row.value("d") {
            Ok(Value::Json(j)) => j,
            _ => "",
        }
    }

    /// What to save: [`PollOptions::after`] resumes after this document.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// The poll's bind parameters: the collection, the cursor's values, the
/// batch.
struct Bind<'a> {
    collection: &'a str,
    cursor: &'a Cursor,
    batch: u32,
}

/// A cursor value as a bind parameter.
struct Json<'a>(poll::Value<'a>);

impl ToJson for Json<'_> {
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        struct W<'a>(&'a mut Vec<u8>);
        impl fmt::Write for W<'_> {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.0.extend_from_slice(s.as_bytes());
                Ok(())
            }
        }
        self.0.write_json(&mut W(out)).map_err(|_| Error::Usage("a cursor value that cannot be written"))
    }
}

impl BindVars for Bind<'_> {
    fn count(&self) -> usize {
        2 + if self.cursor.is_set() { self.cursor.len() } else { 0 }
    }

    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        b.bind("@c", self.collection)?;
        b.bind("n", &self.batch)?;
        if self.cursor.is_set() {
            b.bind("v0", &Json(self.cursor.get(0)))?;
            b.bind("v1", &Json(self.cursor.get(1)))?;
        }
        Ok(())
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    collection: String,
    /// The queries: from the beginning, after the cursor, the last one.
    first: String,
    next: String,
    last: String,
    cursor: Cursor,
    replacing: bool,
    deleted: bool,
    batch: u32,
    pace: Pacer,
    /// Rows of the poll in hand are left to read.
    pub(crate) open: bool,
}

impl PollState {
    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.open = false;
    }

    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        if opts.collection.is_empty() {
            return Err(Error::Usage("a poll stream needs a collection"));
        }
        for f in [Some(&opts.cursor), Some(&opts.tiebreak), opts.deleted.as_ref()].into_iter().flatten() {
            check_field(f).map_err(|e| Error::Usage(e.0))?;
        }
        let (c, t) = (&opts.cursor, &opts.tiebreak);
        let and = if opts.filter.is_empty() { String::new() } else { format!(" AND ({})", opts.filter) };
        let filter = if opts.filter.is_empty() { String::new() } else { format!(" FILTER {}", opts.filter) };
        let gone = opts.deleted.as_ref().map_or(String::new(), |f| format!(", g: d.{f} == true"));
        let tail = format!(" SORT d.{c}, d.{t} LIMIT @n RETURN {{c: d.{c}, t: d.{t}, d{gone}}}");
        let first = format!("FOR d IN @@c{filter}{tail}");
        let next = format!("FOR d IN @@c FILTER (d.{c} > @v0 OR (d.{c} == @v0 AND d.{t} > @v1)){and}{tail}");
        let last = format!("FOR d IN @@c{filter} SORT d.{c} DESC, d.{t} DESC LIMIT @n RETURN {{c: d.{c}, t: d.{t}}}");
        let cursor = match &opts.start {
            Start::After(p) => Cursor::at(2, p).map_err(|e| Error::Usage(e.0))?,
            _ => Cursor::new(2),
        };
        Ok(PollState {
            collection: opts.collection.clone(),
            first,
            next,
            last,
            cursor,
            replacing: opts.replacing,
            deleted: opts.deleted.is_some(),
            batch: opts.batch,
            pace: Pacer::new(opts.interval),
            open: false,
        })
    }

    fn bind(&self, batch: u32) -> Bind<'_> {
        Bind { collection: &self.collection, cursor: &self.cursor, batch }
    }

    fn query_options(batch: u32) -> QueryOptions {
        QueryOptions { batch_size: batch, ..QueryOptions::default() }
    }

    /// Moves the cursor to a row's values, and makes it a change.
    fn take<'a>(&'a mut self, row: Row<'a>) -> Result<Change<'a>> {
        self.cursor.put(0, cursor_value(row.value("c")?)?);
        self.cursor.put(1, cursor_value(row.value("t")?)?);
        let deleted = self.deleted && row.value("g")? == Value::Bool(true);
        let op = if deleted {
            Op::Delete
        } else if self.replacing {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, collection: &self.collection, row, cursor: &self.cursor })
    }
}

/// A row's cursor value, kept for the next poll.
fn cursor_value(v: Value<'_>) -> Result<poll::Value<'_>> {
    Ok(match v {
        Value::Null => poll::Value::Null,
        Value::Bool(b) => poll::Value::Bool(b),
        Value::Int(n) => poll::Value::Int(n),
        Value::Double(f) => poll::Value::Float(f),
        Value::Str(s) => poll::Value::Str(s),
        Value::Json(_) => return Err(Error::Usage("a poll cursor is a scalar attribute")),
    })
}

/// Opens the stream: for one that starts now, finds the last document.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        core.query_start(&st.last, &st.bind(1), &PollState::query_options(1)).await?;
        if let Some(row) = core.row().await? {
            st.cursor.put(0, cursor_value(row.value("c")?)?);
            st.cursor.put(1, cursor_value(row.value("t")?)?);
        }
        core.settle().await;
    }
    Ok(())
}

/// Reads the next row of the poll in hand, polling until one comes or
/// `deadline` passes.
pub(crate) async fn next<'a, S: Connect>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Change<'a>>> {
    loop {
        if st.open {
            if core.has_row() {
                break;
            }
            st.open = false;
            core.settle().await;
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
        let q = if st.cursor.is_set() { &st.next } else { &st.first };
        core.query_start(q, &st.bind(st.batch), &PollState::query_options(st.batch)).await?;
        st.open = true;
        let found = core.has_row();
        st.pace.polled(found);
    }
    match core.row().await? {
        Some(row) => st.take(row).map(Some),
        None => Err(Error::Protocol("a poll's row is missing")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries() {
        let mut o = PollOptions::new("orders", "meta.ts");
        o.filter("d.kind == 'x'");
        let st = PollState::new(&o).unwrap();
        assert_eq!(
            st.first,
            "FOR d IN @@c FILTER d.kind == 'x' SORT d.meta.ts, d._key LIMIT @n RETURN {c: d.meta.ts, t: d._key, d}"
        );
        assert_eq!(
            st.next,
            "FOR d IN @@c FILTER (d.meta.ts > @v0 OR (d.meta.ts == @v0 AND d._key > @v1)) AND (d.kind == 'x') SORT d.meta.ts, d._key LIMIT @n RETURN {c: d.meta.ts, t: d._key, d}"
        );
        assert!(PollState::new(&PollOptions::new("c", "a b")).is_err());
        assert!(PollState::new(&PollOptions::new("", "a")).is_err());
        assert!(PollState::new(PollOptions::new("c", "a").after("[1]".parse().unwrap())).is_err());
    }
}
