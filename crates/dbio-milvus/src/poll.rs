//! Change data capture by polling.
//!
//! Milvus keeps no change log a client can follow, so a
//! [`PollStream`](crate::PollStream) polls: one query a poll reads the
//! rows of a collection past the last primary key handed on, in key order
//! (the order of Milvus's query iterator), a batch at a time. A poll that
//! finds nothing waits the [`interval`](PollOptions::interval) before the
//! next. Milvus 2.6 orders a query by its primary key alone, so that key is
//! the cursor: an `auto_id` key, or one the writer makes grow with every
//! insert.
//!
//! Milvus answers in columns, so a poll hands on its rows as one page,
//! [`Changes`], read column by column as [`Results`] are. Each row is an
//! [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! `Bool` field [`deleted`](PollOptions::deleted) is true (a soft delete).
//! It does not see rows deleted, or rows upserted under a key already
//! passed.
//!
//! Each row's position is its key as a JSON array:
//! [`PollOptions::after`] resumes after it. Once warm, polls and their rows
//! allocate nothing.

use crate::conn::{Core, Nap, Query};
use crate::data::{Results, Row, ValueRef};
use crate::error::{Error, Result};
use crate::iter::QueryIterator;
use crate::schema::ConsistencyLevel;
use dbio_core::cdc::poll::{self, Cursor, Pacer, PollPosition, Wait};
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
    key: String,
    fields: Vec<String>,
    filter: String,
    partitions: Vec<String>,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the rows of `collection` inserted from now on, in the order
    /// of its primary key, the field `primary_key` (`Int64` or `VarChar`).
    pub fn new(collection: &str, primary_key: &str) -> Self {
        PollOptions {
            collection: collection.to_owned(),
            key: primary_key.to_owned(),
            fields: Vec::new(),
            filter: String::new(),
            partitions: Vec::new(),
            replacing: false,
            deleted: None,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// The fields the changes carry: all scalar fields (`*`) by default.
    pub fn fields(&mut self, fields: &[&str]) -> &mut Self {
        self.fields = fields.iter().map(|f| (*f).to_owned()).collect();
        self
    }

    /// Follows only the rows this boolean expression holds for, such as
    /// `tag == "x"`.
    pub fn filter(&mut self, expr: &str) -> &mut Self {
        expr.clone_into(&mut self.filter);
        self
    }

    /// Reads only these partitions.
    pub fn partitions(&mut self, partitions: &[&str]) -> &mut Self {
        self.partitions = partitions.iter().map(|p| (*p).to_owned()).collect();
        self
    }

    /// Each row replaces one before it: an [`Op::Replace`], not an
    /// [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A `Bool` field that marks a row deleted: such a row is an
    /// [`Op::Delete`].
    pub fn deleted(&mut self, field: &str) -> &mut Self {
        self.deleted = Some(field.to_owned());
        self
    }

    /// Reads every row there is first, not only those from now. A stream
    /// that starts now reads every key once to find the last.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// Resumes after a row's [`Changes::position`].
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

/// The rows one poll found, as changes, in key order.
#[derive(Debug)]
pub struct Changes<'a> {
    results: Results<'a>,
    collection: &'a str,
    key: &'a str,
    deleted: Option<&'a str>,
    replacing: bool,
}

impl<'a> Changes<'a> {
    /// How many rows there are: at least one.
    pub fn len(&self) -> usize {
        self.results.len()
    }

    /// Whether there are none: never, as a poll hands on only rows.
    pub fn is_empty(&self) -> bool {
        self.results.is_empty()
    }

    /// The collection.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.collection }
    }

    /// The rows, by column.
    pub fn results(&self) -> &Results<'a> {
        &self.results
    }

    /// Row `i`.
    pub fn row(&self, i: usize) -> Row<'a, '_> {
        self.results.row(i)
    }

    /// Row `i`'s change: [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for a
    /// row marked [`deleted`](PollOptions::deleted).
    pub fn op(&self, i: usize) -> Result<Op> {
        if let Some(f) = self.deleted {
            if matches!(self.row(i).value(f)?, ValueRef::Bool(true)) {
                return Ok(Op::Delete);
            }
        }
        Ok(if self.replacing { Op::Replace } else { Op::Insert })
    }

    /// What to save: [`PollOptions::after`] resumes after row `i`.
    pub fn position(&self, i: usize) -> Result<PollPosition> {
        Ok(PollPosition::new(&[key_value(self.row(i).value(self.key)?)?]))
    }

    /// Writes row `i`'s position, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, i: usize, out: &mut impl fmt::Write) -> Result<()> {
        let v = key_value(self.row(i).value(self.key)?)?;
        let w = |out: &mut dyn fmt::Write| -> fmt::Result {
            out.write_char('[')?;
            v.write_json(&mut Adapter(out))?;
            out.write_char(']')
        };
        w(out).map_err(|_| Error::Usage("the position could not be written"))
    }
}

/// A `dyn fmt::Write` as an `impl fmt::Write`.
struct Adapter<'w>(&'w mut dyn fmt::Write);

impl fmt::Write for Adapter<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.write_str(s)
    }
}

/// A primary key as a position's value.
fn key_value(v: ValueRef<'_>) -> Result<poll::Value<'_>> {
    match v {
        ValueRef::Long(n) => Ok(poll::Value::Int(n)),
        ValueRef::Int(n) => Ok(poll::Value::Int(i64::from(n))),
        ValueRef::Str(s) => Ok(poll::Value::Str(s)),
        _ => Err(Error::Usage("a poll's primary key is an Int64 or VarChar field")),
    }
}

/// A position's value as a primary key.
fn value_key(v: poll::Value<'_>) -> Option<ValueRef<'_>> {
    match v {
        poll::Value::Int(n) => Some(ValueRef::Long(n)),
        poll::Value::Str(s) => Some(ValueRef::Str(s)),
        _ => None,
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    collection: String,
    key: String,
    fields: Vec<String>,
    filter: String,
    partitions: Vec<String>,
    deleted: Option<String>,
    replacing: bool,
    /// Where the polls stand: past the last key of the last poll.
    it: QueryIterator,
    /// Lists of names lent to each poll, kept for the next.
    names: Vec<&'static str>,
    parts: Vec<&'static str>,
    pace: Pacer,
}

/// A list let go of, to fill with names of another lifetime: the same
/// buffer, as collecting into a vector of the same layout keeps it.
fn recycle<'b>(mut v: Vec<&str>) -> Vec<&'b str> {
    v.clear();
    // Empty: the map runs on nothing, and only changes the type.
    v.into_iter().map(|_| "").collect()
}

impl PollState {
    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        if opts.collection.is_empty() || opts.key.is_empty() || opts.deleted.as_ref().is_some_and(String::is_empty) {
            return Err(Error::Usage("a poll stream needs a collection and its primary key"));
        }
        let mut it = QueryIterator::new(&opts.key, u64::from(opts.batch));
        if let Start::After(p) = &opts.start {
            let c = Cursor::at(1, p).map_err(|e| Error::Usage(e.0))?;
            let v = value_key(c.get(0)).ok_or(Error::Usage("a position is a primary key"))?;
            it.set_last(v)?;
        }
        let mut fields = opts.fields.clone();
        for f in [Some(&opts.key), opts.deleted.as_ref()].into_iter().flatten() {
            if !fields.is_empty() && !fields.contains(f) {
                fields.push(f.clone());
            }
        }
        if fields.is_empty() {
            fields.push("*".to_owned());
        }
        Ok(PollState {
            collection: opts.collection.clone(),
            key: opts.key.clone(),
            fields,
            filter: opts.filter.clone(),
            partitions: opts.partitions.clone(),
            deleted: opts.deleted.clone(),
            replacing: opts.replacing,
            it,
            names: Vec::new(),
            parts: Vec::new(),
            pace: Pacer::new(opts.interval),
        })
    }

    /// Nothing of a poll is held between calls: a call made between polls
    /// leaves the stream where it is.
    pub(crate) fn let_go(&mut self) {}

    /// Sets the iterator to read on from its last key, on a new snapshot.
    fn rewind(&mut self) {
        self.it.ts = 0;
        self.it.seen = 0;
        self.it.done = false;
    }
}

/// Opens the stream: for one that starts now, reads every key to find the
/// last.
pub(crate) async fn open<S: Connect + Nap>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        let fields = [st.key.as_str()];
        let parts = recycle(std::mem::take(&mut st.parts));
        let mut parts = parts;
        parts.extend(st.partitions.iter().map(String::as_str));
        let q = Query { filter: &st.filter, output_fields: &fields, partitions: &parts, ..Default::default() };
        let mut it = QueryIterator::new(&st.key, 16_384);
        let r = async {
            while core.query_next(&st.collection, &q, &mut it).await?.is_some() {}
            Ok::<(), Error>(())
        }
        .await;
        st.parts = recycle(parts);
        r?;
        st.it.last = it.last;
    }
    Ok(())
}

/// Polls until a poll finds rows, or `deadline` passes.
pub(crate) async fn next<'a, S: Connect + Nap>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Changes<'a>>> {
    loop {
        match st.pace.wait(deadline) {
            Wait::Go => {}
            Wait::Sleep(d) => {
                S::sleep(d).await;
                continue;
            }
            Wait::Expired => return Ok(None),
        }
        st.rewind();
        let mut names = recycle(std::mem::take(&mut st.names));
        names.extend(st.fields.iter().map(String::as_str));
        let mut parts = recycle(std::mem::take(&mut st.parts));
        parts.extend(st.partitions.iter().map(String::as_str));
        let q = Query {
            filter: &st.filter,
            output_fields: &names,
            partitions: &parts,
            consistency: Some(ConsistencyLevel::STRONG),
            ..Default::default()
        };
        let n = match core.query_next(&st.collection, &q, &mut st.it).await {
            Ok(r) => Ok(r.map_or(0, |r| r.len())),
            Err(e) => Err(e),
        };
        st.names = recycle(names);
        st.parts = recycle(parts);
        let n = n?;
        st.pace.polled(n > 0);
        if n > 0 {
            break;
        }
    }
    let core: &'a Core<S> = core;
    let results = Results::read(core.page(), 2)?;
    Ok(Some(Changes {
        results,
        collection: &st.collection,
        key: &st.key,
        deleted: st.deleted.as_deref(),
        replacing: st.replacing,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options() {
        assert!(PollState::new(&PollOptions::new("", "id")).is_err());
        assert!(PollState::new(PollOptions::new("c", "id").after("[1.5]".parse().unwrap())).is_err());
        assert!(PollState::new(PollOptions::new("c", "id").after("[1,2]".parse().unwrap())).is_err());
        let mut o = PollOptions::new("c", "id");
        o.fields(&["a"]).deleted("gone").after("[7]".parse().unwrap());
        let mut st = PollState::new(&o).unwrap();
        assert_eq!(st.fields, ["a", "id", "gone"]);
        st.it.write_expr("x > 1");
        assert_eq!(st.it.expr, "(x > 1) and id > 7");
        assert_eq!(PollState::new(&PollOptions::new("c", "id")).unwrap().fields, ["*"]);
    }
}
