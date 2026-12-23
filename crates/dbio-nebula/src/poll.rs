//! Change data capture by polling.
//!
//! NebulaGraph has no change feed, so a [`PollStream`](crate::PollStream)
//! polls: one `MATCH` a poll reads the vertices of a tag, or the edges of a
//! type, whose cursor property, one that grows with every write (a
//! timestamp, a sequence), is past the last one handed on, then by the
//! [`tiebreak`](PollOptions::tiebreak) (the vertex id for vertices; a
//! property, for edges), a batch at a time. A poll that finds nothing
//! waits the [`interval`](PollOptions::interval) before the next.
//!
//! `MATCH` on a tag or an edge type needs an index on it: create one on
//! the cursor property (`CREATE TAG INDEX i ON t(ts)`, then
//! `REBUILD TAG INDEX i`), which also keeps each poll a short index scan.
//!
//! It sees new vertices or edges, and those written again with a cursor
//! past the last: each is an [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! boolean property [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see `DELETE`, or updates that leave the cursor
//! where it was.
//!
//! Each change carries its position, the cursor and tie-break values as a
//! JSON array: [`PollOptions::after`] resumes after it. Once warm, polls
//! and their rows allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::row::{Params, Row};
use crate::thrift::Writer;
use crate::value::{NullKind, ToValue, Value};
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
    name: String,
    edge: bool,
    cursor: String,
    tiebreak: Option<String>,
    filter: String,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the vertices of `tag` written from now on, in the order of
    /// its property `cursor`, whose values grow with every write.
    pub fn vertices(tag: &str, cursor: &str) -> Self {
        PollOptions {
            name: tag.to_owned(),
            edge: false,
            cursor: cursor.to_owned(),
            tiebreak: None,
            filter: String::new(),
            replacing: false,
            deleted: None,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// Follows the edges of type `edge` written from now on, in the order
    /// of the property `cursor`, then of the property `tiebreak`, which
    /// tells apart edges of the same cursor value.
    pub fn edges(edge: &str, cursor: &str, tiebreak: &str) -> Self {
        PollOptions { edge: true, tiebreak: Some(tiebreak.to_owned()), ..PollOptions::vertices(edge, cursor) }
    }

    /// The property that orders vertices of the same cursor value: the
    /// vertex id by default.
    pub fn tiebreak(&mut self, property: &str) -> &mut Self {
        self.tiebreak = Some(property.to_owned());
        self
    }

    /// Follows only what this nGQL condition holds for; the vertex is `v`,
    /// the edge `e` (`v.t.kind == "order"`).
    pub fn filter(&mut self, condition: &str) -> &mut Self {
        self.filter = condition.to_owned();
        self
    }

    /// Each vertex or edge replaces the one before it: an [`Op::Replace`],
    /// not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean property that marks a vertex or edge deleted: such a one
    /// is an [`Op::Delete`].
    pub fn deleted(&mut self, property: &str) -> &mut Self {
        self.deleted = Some(property.to_owned());
        self
    }

    /// Reads every vertex or edge there is first, not only those from now.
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

    /// The most vertices or edges one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A vertex or edge a poll found, as a change.
#[derive(Clone, Copy)]
pub struct Change<'a> {
    op: Op,
    name: &'a str,
    row: Row<'a>,
    cursor: &'a Cursor,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change").field("op", &self.op).field("name", &self.name).finish_non_exhaustive()
    }
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// one marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The tag or edge type.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.name }
    }

    /// The vertex or edge.
    pub fn value(&self) -> Result<Value<'a>> {
        self.row.value(2usize)
    }

    /// What to save: [`PollOptions::after`] resumes after this one.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// A cursor value as a parameter.
struct Param<'a>(poll::Value<'a>);

impl ToValue for Param<'_> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        match self.0 {
            poll::Value::Null => NullKind::Null.to_value(w),
            poll::Value::Bool(b) => b.to_value(w),
            poll::Value::Int(n) => n.to_value(w),
            poll::Value::Float(f) => f.to_value(w),
            poll::Value::Str(s) => s.to_value(w),
        }
    }
}

/// The poll's parameters: the cursor's values.
struct Bind<'a>(&'a Cursor);

impl Params for Bind<'_> {
    fn count(&self) -> usize {
        if self.0.is_set() { 2 } else { 0 }
    }

    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        (("v0", Param(self.0.get(0))), ("v1", Param(self.0.get(1)))).encode(w)
    }
}

/// Writes a name, quoted with backquotes.
fn quoted(out: &mut String, name: &str) {
    out.push('`');
    for c in name.chars() {
        if c == '`' || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('`');
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    name: String,
    first: String,
    next: String,
    last: String,
    cursor: Cursor,
    replacing: bool,
    deleted: bool,
    pace: Pacer,
    /// The next row of the poll in hand, and how many it has.
    at: usize,
    n: usize,
}

impl PollState {
    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.at = 0;
        self.n = 0;
    }

    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        if opts.name.is_empty() {
            return Err(Error::Usage("a poll stream needs a tag or an edge type"));
        }
        for f in [Some(&opts.cursor), opts.tiebreak.as_ref(), opts.deleted.as_ref()].into_iter().flatten() {
            check_field(f).map_err(|e| Error::Usage(e.0))?;
        }
        let mut q = String::new();
        quoted(&mut q, &opts.name);
        let (pattern, var) = if opts.edge {
            (format!("MATCH ()-[e:{q}]->()"), format!("e.{q}"))
        } else {
            (format!("MATCH (v:{q})"), format!("v.{q}"))
        };
        let c = format!("{var}.{}", opts.cursor);
        let t = match &opts.tiebreak {
            Some(t) => format!("{var}.{t}"),
            None => "id(v)".to_owned(),
        };
        let whole = if opts.edge { "e" } else { "v" };
        let gone = opts.deleted.as_ref().map_or(String::new(), |f| format!(", {var}.{f} == true AS g"));
        let ret = format!(" RETURN {c} AS c, {t} AS t, {whole} AS x{gone}");
        let and = if opts.filter.is_empty() { String::new() } else { format!(" AND ({})", opts.filter) };
        let first = format!("{pattern} WHERE {c} IS NOT NULL{and}{ret} ORDER BY c, t LIMIT {}", opts.batch);
        let next = format!(
            "{pattern} WHERE ({c} > $v0 OR ({c} == $v0 AND {t} > $v1)){and}{ret} ORDER BY c, t LIMIT {}",
            opts.batch
        );
        let last =
            format!("{pattern} WHERE {c} IS NOT NULL{and} RETURN {c} AS c, {t} AS t ORDER BY c DESC, t DESC LIMIT 1");
        let cursor = match &opts.start {
            Start::After(p) => Cursor::at(2, p).map_err(|e| Error::Usage(e.0))?,
            _ => Cursor::new(2),
        };
        Ok(PollState {
            name: opts.name.clone(),
            first,
            next,
            last,
            cursor,
            replacing: opts.replacing,
            deleted: opts.deleted.is_some(),
            pace: Pacer::new(opts.interval),
            at: 0,
            n: 0,
        })
    }

    /// Takes the next row of the poll in hand, moving the cursor past it.
    pub(crate) fn take<'a, S: Connect>(&'a mut self, core: &'a Core<S>) -> Result<Change<'a>> {
        let row = core.result().row(self.at).ok_or(Error::Protocol("a poll's row is missing"))?;
        self.at += 1;
        self.cursor.put(0, cursor_value(row.value(0usize)?)?);
        self.cursor.put(1, cursor_value(row.value(1usize)?)?);
        let op = if self.deleted && matches!(row.value(3usize)?, Value::Bool(true)) {
            Op::Delete
        } else if self.replacing {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, name: &self.name, row, cursor: &self.cursor })
    }
}

/// A row's cursor value, kept for the next poll.
fn cursor_value(v: Value<'_>) -> Result<poll::Value<'_>> {
    Ok(match v {
        Value::Null(_) => poll::Value::Null,
        Value::Bool(b) => poll::Value::Bool(b),
        Value::Int(n) => poll::Value::Int(n),
        Value::Float(f) => poll::Value::Float(f),
        Value::String(s) => {
            poll::Value::Str(std::str::from_utf8(s).map_err(|_| Error::Protocol("a string that is not UTF-8"))?)
        }
        _ => return Err(Error::Usage("a poll cursor is an integer, float, string or boolean property")),
    })
}

/// Opens the stream: for one that starts now, finds the last one.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        core.execute(&st.last, &()).await?;
        if let Some(row) = core.result().row(0) {
            st.cursor.put(0, cursor_value(row.value(0usize)?)?);
            st.cursor.put(1, cursor_value(row.value(1usize)?)?);
        }
    }
    Ok(())
}

/// Makes a row ready: true, or false once `deadline` passed.
pub(crate) async fn fill<S: Connect>(
    core: &mut Core<S>,
    st: &mut PollState,
    deadline: Option<Instant>,
) -> Result<bool> {
    loop {
        if st.at < st.n {
            return Ok(true);
        }
        match st.pace.wait(deadline) {
            Wait::Go => {}
            Wait::Sleep(d) => {
                S::sleep(d).await;
                continue;
            }
            Wait::Expired => return Ok(false),
        }
        st.at = 0;
        st.n = 0;
        let q = if st.cursor.is_set() { &st.next } else { &st.first };
        core.execute(q, &Bind(&st.cursor)).await?;
        st.n = core.result().len();
        st.pace.polled(st.n > 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statements() {
        let mut o = PollOptions::vertices("ev", "ts");
        o.deleted("gone").batch(10);
        let st = PollState::new(&o).unwrap();
        assert_eq!(
            st.first,
            "MATCH (v:`ev`) WHERE v.`ev`.ts IS NOT NULL RETURN v.`ev`.ts AS c, id(v) AS t, v AS x, v.`ev`.gone == true AS g ORDER BY c, t LIMIT 10"
        );
        let st = PollState::new(&PollOptions::edges("follow", "ts", "seq")).unwrap();
        assert_eq!(
            st.next,
            "MATCH ()-[e:`follow`]->() WHERE (e.`follow`.ts > $v0 OR (e.`follow`.ts == $v0 AND e.`follow`.seq > $v1)) RETURN e.`follow`.ts AS c, e.`follow`.seq AS t, e AS x ORDER BY c, t LIMIT 1000"
        );
        assert!(PollState::new(&PollOptions::vertices("", "ts")).is_err());
        assert!(PollState::new(&PollOptions::vertices("t", "a+b")).is_err());
    }
}
