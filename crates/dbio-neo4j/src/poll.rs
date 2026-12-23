//! Change data capture by polling.
//!
//! Neo4j's own change data capture is an Enterprise feature (5.13 and
//! later, read with `db.cdc.query`); on Community there is nothing to
//! follow, so a [`PollStream`](crate::PollStream) polls: one query a poll
//! reads the nodes of a label, or the relationships of a type, whose
//! cursor property, one that grows with every write (a timestamp set on
//! create and update, a sequence), is past the last one handed on, then by
//! the [`tiebreak`](PollOptions::tiebreak) (the element id unless set), a
//! batch at a time. A poll that finds nothing waits the
//! [`interval`](PollOptions::interval) before the next. A range index on
//! the cursor property keeps each poll a short index seek.
//!
//! It sees new nodes or relationships, and those written again with a
//! cursor past the last: each is an [`Op::Insert`], an [`Op::Replace`]
//! with [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when
//! the boolean property [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see `DELETE`, or updates that leave the cursor
//! where it was.
//!
//! Each change carries its position, the cursor and tie-break values as a
//! JSON array: [`PollOptions::after`] resumes after it. Once warm, polls
//! and their records allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::packstream::{Value, Writer};
use crate::row::{Params, Row};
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
    label: String,
    relationship: bool,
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
    /// Follows the nodes of `label` written from now on, in the order of
    /// the property `cursor`, whose values grow with every write.
    pub fn nodes(label: &str, cursor: &str) -> Self {
        PollOptions {
            label: label.to_owned(),
            relationship: false,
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

    /// Follows the relationships of type `rel_type` written from now on,
    /// in the order of the property `cursor`.
    pub fn relationships(rel_type: &str, cursor: &str) -> Self {
        PollOptions { relationship: true, ..PollOptions::nodes(rel_type, cursor) }
    }

    /// The property that orders entities of the same cursor value: the
    /// element id by default.
    pub fn tiebreak(&mut self, property: &str) -> &mut Self {
        self.tiebreak = Some(property.to_owned());
        self
    }

    /// Follows only the entities this Cypher condition on `n`, the node or
    /// relationship, holds for, such as `n.kind = 'order'`.
    pub fn filter(&mut self, condition: &str) -> &mut Self {
        self.filter = condition.to_owned();
        self
    }

    /// Each entity replaces the one before it: an [`Op::Replace`], not an
    /// [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean property that marks an entity deleted: such an entity is
    /// an [`Op::Delete`].
    pub fn deleted(&mut self, property: &str) -> &mut Self {
        self.deleted = Some(property.to_owned());
        self
    }

    /// Reads every entity there is first, not only those from now.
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

    /// The most entities one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A node or relationship a poll found, as a change.
pub struct Change<'a> {
    op: Op,
    label: &'a str,
    row: Row<'a>,
    cursor: &'a Cursor,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change").field("op", &self.op).field("label", &self.label).finish_non_exhaustive()
    }
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// an entity marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The label or relationship type.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.label }
    }

    /// The node or relationship, a structure to read with
    /// [`Node`](crate::Node) or [`Relationship`](crate::Relationship).
    pub fn entity(&self) -> Result<Value<'a>> {
        self.row.value(2usize)
    }

    /// The node or relationship, converted to `T`.
    pub fn get<T: crate::FromBolt<'a>>(&self) -> Result<T> {
        self.row.get(2usize)
    }

    /// What to save: [`PollOptions::after`] resumes after this entity.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// The poll's parameters: the batch and the cursor's values.
struct Bind<'a> {
    cursor: &'a Cursor,
    batch: u32,
}

fn put(w: &mut Writer<'_>, v: poll::Value<'_>) -> Result<()> {
    match v {
        poll::Value::Null => w.null(),
        poll::Value::Bool(b) => w.bool(b),
        poll::Value::Int(n) => w.int(n),
        poll::Value::Float(f) => w.float(f),
        poll::Value::Str(s) => w.string(s)?,
    }
    Ok(())
}

impl Params for Bind<'_> {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        let set = self.cursor.is_set();
        w.map(if set { 3 } else { 1 })?;
        w.key("n")?;
        w.int(i64::from(self.batch));
        if set {
            w.key("v0")?;
            put(w, self.cursor.get(0))?;
            w.key("v1")?;
            put(w, self.cursor.get(1))?;
        }
        Ok(())
    }
}

/// Writes a label or type, quoted with backquotes.
fn quoted(out: &mut String, name: &str) {
    out.push('`');
    for c in name.chars() {
        if c == '`' {
            out.push('`');
        }
        out.push(c);
    }
    out.push('`');
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    label: String,
    first: String,
    next: String,
    last: String,
    cursor: Cursor,
    replacing: bool,
    deleted: bool,
    batch: u32,
    pace: Pacer,
    /// Records of the poll in hand are left to read.
    open: bool,
}

impl PollState {
    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.open = false;
    }

    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        if opts.label.is_empty() {
            return Err(Error::Usage("a poll stream needs a label or a relationship type"));
        }
        for f in [Some(&opts.cursor), opts.tiebreak.as_ref(), opts.deleted.as_ref()].into_iter().flatten() {
            check_field(f).map_err(|e| Error::Usage(e.0))?;
        }
        let mut pattern = String::from(if opts.relationship { "MATCH ()-[n:" } else { "MATCH (n:" });
        quoted(&mut pattern, &opts.label);
        pattern.push_str(if opts.relationship { "]->()" } else { ")" });
        let c = format!("n.{}", opts.cursor);
        let t = opts.tiebreak.as_ref().map_or_else(|| "elementId(n)".to_owned(), |t| format!("n.{t}"));
        let gone = opts.deleted.as_ref().map_or(String::new(), |f| format!(", n.{f} = true AS g"));
        let ret = format!(" RETURN {c} AS c, {t} AS t, n{gone}");
        let and = if opts.filter.is_empty() { String::new() } else { format!(" AND ({})", opts.filter) };
        let filter = if opts.filter.is_empty() { String::new() } else { format!(" WHERE {}", opts.filter) };
        let first = format!("{pattern}{filter}{ret} ORDER BY c, t LIMIT $n");
        let next = format!("{pattern} WHERE ({c} > $v0 OR ({c} = $v0 AND {t} > $v1)){and}{ret} ORDER BY c, t LIMIT $n");
        let last = format!("{pattern}{filter} RETURN {c} AS c, {t} AS t ORDER BY c DESC, t DESC LIMIT 1");
        let cursor = match &opts.start {
            Start::After(p) => Cursor::at(2, p).map_err(|e| Error::Usage(e.0))?,
            _ => Cursor::new(2),
        };
        Ok(PollState {
            label: opts.label.clone(),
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

    fn take<'a>(&'a mut self, row: Row<'a>) -> Result<Change<'a>> {
        self.cursor.put(0, cursor_value(row.value(0usize)?)?);
        self.cursor.put(1, cursor_value(row.value(1usize)?)?);
        let op = if self.deleted && row.value(3usize)? == Value::Bool(true) {
            Op::Delete
        } else if self.replacing {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, label: &self.label, row, cursor: &self.cursor })
    }
}

/// A record's cursor value, kept for the next poll.
fn cursor_value(v: Value<'_>) -> Result<poll::Value<'_>> {
    Ok(match v {
        Value::Null => poll::Value::Null,
        Value::Bool(b) => poll::Value::Bool(b),
        Value::Int(n) => poll::Value::Int(n),
        Value::Float(f) => poll::Value::Float(f),
        Value::String(s) => {
            poll::Value::Str(std::str::from_utf8(s).map_err(|_| Error::Protocol("a string that is not UTF-8"))?)
        }
        _ => return Err(Error::Usage("a poll cursor is an integer, float, string or boolean property")),
    })
}

/// Opens the stream: for one that starts now, finds the last entity.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        core.query(&st.last, &Bind { cursor: &st.cursor, batch: 1 }, None).await?;
        if core.next_row().await? {
            let row = core.row();
            st.cursor.put(0, cursor_value(row.value(0usize)?)?);
            st.cursor.put(1, cursor_value(row.value(1usize)?)?);
        }
        core.finish().await?;
    }
    Ok(())
}

/// Reads the next record of the poll in hand, polling until one comes or
/// `deadline` passes.
pub(crate) async fn next<'a, S: Connect>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Change<'a>>> {
    loop {
        if st.open {
            if core.next_row().await? {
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
        let q = if st.cursor.is_set() { &st.next } else { &st.first };
        core.query(q, &Bind { cursor: &st.cursor, batch: st.batch }, None).await?;
        st.open = true;
        let found = core.next_row().await?;
        st.pace.polled(found);
        if found {
            break;
        }
        st.open = false;
    }
    st.take(core.row()).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries() {
        let mut o = PollOptions::nodes("Ev`x", "ts");
        o.deleted("gone");
        let st = PollState::new(&o).unwrap();
        assert_eq!(
            st.first,
            "MATCH (n:`Ev``x`) RETURN n.ts AS c, elementId(n) AS t, n, n.gone = true AS g ORDER BY c, t LIMIT $n"
        );
        let mut o = PollOptions::relationships("KNOWS", "ts");
        o.tiebreak("seq").filter("n.w > 1");
        let st = PollState::new(&o).unwrap();
        assert_eq!(
            st.next,
            "MATCH ()-[n:`KNOWS`]->() WHERE (n.ts > $v0 OR (n.ts = $v0 AND n.seq > $v1)) AND (n.w > 1) RETURN n.ts AS c, n.seq AS t, n ORDER BY c, t LIMIT $n"
        );
        assert!(PollState::new(&PollOptions::nodes("", "ts")).is_err());
        assert!(PollState::new(&PollOptions::nodes("L", "ts)")).is_err());
    }
}
