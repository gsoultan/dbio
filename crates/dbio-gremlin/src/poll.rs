//! Change data capture by polling.
//!
//! A TinkerPop graph keeps no change log a client can follow (Neptune's
//! streams are an HTTP API of their own), so a
//! [`PollStream`](crate::PollStream) polls: one bytecode traversal a poll
//! reads the vertices, or edges, of a label whose cursor property, one that
//! grows with every write (a timestamp, a sequence), is past the last one
//! handed on, then by the [`tiebreak`](PollOptions::tiebreak) (the element
//! id unless set), a batch at a time. A poll that finds nothing waits the
//! [`interval`](PollOptions::interval) before the next. The traversal is
//! bytecode, never a script: nothing to compile on the server, nothing to
//! inject.
//!
//! It sees new elements, and elements written again with a cursor past the
//! last: each is an [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! boolean property [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see `drop()`, or updates that leave the cursor
//! where it was.
//!
//! The cursor is a number or a string property (a time as epoch
//! milliseconds, not a `Date`). Each change carries its position, the
//! cursor and tie-break values as a JSON array: [`PollOptions::after`]
//! resumes after it. Once warm, polls and their results allocate nothing.

use crate::bytecode::{Bytecode, Enum, P};
use crate::conn::{Core, Req};
use crate::error::{Error, Result};
use crate::graphson::{ToValue, Value};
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
    label: String,
    edges: bool,
    cursor: String,
    tiebreak: Option<String>,
    filter: Option<Bytecode>,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the vertices of `label` written from now on, in the order of
    /// the property `cursor`, whose values grow with every write.
    pub fn vertices(label: &str, cursor: &str) -> Self {
        PollOptions {
            label: label.to_owned(),
            edges: false,
            cursor: cursor.to_owned(),
            tiebreak: None,
            filter: None,
            replacing: false,
            deleted: None,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// Follows the edges of `label` written from now on, in the order of
    /// the property `cursor`.
    pub fn edges(label: &str, cursor: &str) -> Self {
        PollOptions { edges: true, ..PollOptions::vertices(label, cursor) }
    }

    /// The property that orders elements of the same cursor value: the
    /// element id by default.
    pub fn tiebreak(&mut self, property: &str) -> &mut Self {
        self.tiebreak = Some(property.to_owned());
        self
    }

    /// Follows only the elements this anonymous traversal passes, as the
    /// `filter()` step: `Bytecode::new().step("has", &[&"kind", &"order"])`.
    pub fn filter(&mut self, traversal: Bytecode) -> &mut Self {
        self.filter = Some(traversal);
        self
    }

    /// Each element replaces the one before it: an [`Op::Replace`], not an
    /// [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean property that marks an element deleted: such an element
    /// is an [`Op::Delete`].
    pub fn deleted(&mut self, property: &str) -> &mut Self {
        self.deleted = Some(property.to_owned());
        self
    }

    /// Reads every element there is first, not only those from now.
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

    /// The most elements one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A vertex or edge a poll found, as a change.
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    op: Op,
    label: &'a str,
    element: Value<'a>,
    cursor: &'a Cursor,
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// an element marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The label.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.label }
    }

    /// The vertex or edge, as the server sent it.
    pub fn element(&self) -> Value<'a> {
        self.element
    }

    /// What to save: [`PollOptions::after`] resumes after this element.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// A cursor value as a traversal's argument.
struct Arg<'a>(poll::Value<'a>);

impl ToValue for Arg<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.0 {
            poll::Value::Null => ().to_value(out),
            poll::Value::Bool(b) => b.to_value(out),
            poll::Value::Int(n) => n.to_value(out),
            poll::Value::Float(f) => f.to_value(out),
            poll::Value::Str(s) => s.to_value(out),
        }
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    label: String,
    edges: bool,
    cursor_key: String,
    tiebreak: Option<String>,
    filter: Option<Bytecode>,
    deleted: Option<String>,
    batch: u32,
    /// The traversal of the next poll and its anonymous parts, rebuilt in
    /// place.
    bc: Bytecode,
    after: Bytecode,
    tied: Bytecode,
    gone: Bytecode,
    cursor: Cursor,
    replacing: bool,
    pace: Pacer,
    /// Results of the poll in hand are left to read.
    open: bool,
}

impl PollState {
    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.open = false;
    }

    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        if opts.label.is_empty() || opts.cursor.is_empty() || opts.tiebreak.as_ref().is_some_and(|t| t.is_empty()) {
            return Err(Error::Usage("a poll stream needs a label and a cursor property"));
        }
        let cursor = match &opts.start {
            Start::After(p) => Cursor::at(2, p).map_err(|e| Error::Usage(e.0))?,
            _ => Cursor::new(2),
        };
        let mut gone_value = Bytecode::new();
        let mut gone_default = Bytecode::new();
        let mut gone = Bytecode::new();
        if let Some(f) = &opts.deleted {
            gone_value.step("values", &[f]);
            gone_default.step("constant", &[&false]);
            gone.step("coalesce", &[&gone_value, &gone_default]);
        }
        Ok(PollState {
            label: opts.label.clone(),
            edges: opts.edges,
            cursor_key: opts.cursor.clone(),
            tiebreak: opts.tiebreak.clone(),
            filter: opts.filter.clone(),
            deleted: opts.deleted.clone(),
            batch: opts.batch,
            bc: Bytecode::new(),
            after: Bytecode::new(),
            tied: Bytecode::new(),
            gone,
            cursor,
            replacing: opts.replacing,
            pace: Pacer::new(opts.interval),
            open: false,
        })
    }

    /// The traversal of a poll: `last` for the newest element only, else
    /// the next batch after the cursor.
    fn build(&mut self, last: bool) {
        let PollState { bc, after, tied, cursor, cursor_key: c, .. } = self;
        let id = Enum::t("id");
        let order = Enum::order(if last { "desc" } else { "asc" });
        bc.clear();
        bc.step(if self.edges { "E" } else { "V" }, &[]).step("hasLabel", &[&self.label.as_str()]);
        if let Some(f) = &self.filter {
            bc.step("filter", &[f]);
        }
        if cursor.is_set() && !last {
            let (v0, v1) = (Arg(cursor.get(0)), Arg(cursor.get(1)));
            after.clear();
            after.step("has", &[&c.as_str(), &P::gt(&v0)]);
            tied.clear();
            tied.step("has", &[&c.as_str(), &P::eq(&v0)]);
            match &self.tiebreak {
                Some(t) => tied.step("has", &[&t.as_str(), &P::gt(&v1)]),
                None => tied.step("hasId", &[&P::gt(&v1)]),
            };
            bc.step("or", &[&*after, &*tied]);
        } else {
            bc.step("has", &[&c.as_str()]);
        }
        bc.step("order", &[]).step("by", &[&c.as_str(), &order]);
        match &self.tiebreak {
            Some(t) => bc.step("by", &[&t.as_str(), &order]),
            None => bc.step("by", &[&id, &order]),
        };
        let n = if last { 1 } else { i64::from(self.batch) };
        bc.step("limit", &[&n]);
        if self.deleted.is_some() && !last {
            bc.step("project", &[&"c", &"t", &"x", &"g"]);
        } else {
            bc.step("project", &[&"c", &"t", &"x"]);
        }
        bc.step("by", &[&c.as_str()]);
        match &self.tiebreak {
            Some(t) => bc.step("by", &[&t.as_str()]),
            None => bc.step("by", &[&id]),
        };
        bc.step("by", &[]);
        if self.deleted.is_some() && !last {
            bc.step("by", &[&self.gone]);
        }
    }

    fn take<'a>(&'a mut self, v: Value<'a>) -> Result<Change<'a>> {
        let Value::Map(m) = v else { return Err(Error::Protocol("a poll's result is not a map")) };
        let field = |k: &str| m.value(k)?.ok_or(Error::Protocol("a poll's result lacks a field"));
        self.cursor.put(0, cursor_value(field("c")?)?);
        self.cursor.put(1, cursor_value(field("t")?)?);
        let op = if self.deleted.is_some() && matches!(m.value("g")?, Some(Value::Bool(true))) {
            Op::Delete
        } else if self.replacing {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, label: &self.label, element: field("x")?, cursor: &self.cursor })
    }
}

/// A result's cursor value, kept for the next poll.
fn cursor_value(v: Value<'_>) -> Result<poll::Value<'_>> {
    Ok(match v {
        Value::Null => poll::Value::Null,
        Value::Bool(b) => poll::Value::Bool(b),
        Value::Int(n) | Value::Date(n) => poll::Value::Int(n),
        Value::Float(f) => poll::Value::Float(f),
        Value::String(s) | Value::Uuid(s) => poll::Value::Str(s.as_str()),
        _ => return Err(Error::Usage("a poll cursor is a number or a string")),
    })
}

/// Opens the stream: for one that starts now, finds the last element.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        st.build(true);
        core.submit(Req::<()>::traversal(&st.bc)).await?;
        let mut first = true;
        while let Some(at) = core.next().await? {
            if std::mem::replace(&mut first, false) {
                let Value::Map(m) = core.value(at)? else {
                    return Err(Error::Protocol("a poll's result is not a map"));
                };
                let c = m.value("c")?.ok_or(Error::Protocol("a poll's result lacks a field"))?;
                let t = m.value("t")?.ok_or(Error::Protocol("a poll's result lacks a field"))?;
                st.cursor.put(0, cursor_value(c)?);
                st.cursor.put(1, cursor_value(t)?);
            }
        }
    }
    Ok(())
}

/// Reads the next result of the poll in hand, polling until one comes or
/// `deadline` passes.
pub(crate) async fn next<'a, S: Connect>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Change<'a>>> {
    let at = loop {
        if st.open {
            if let Some(at) = core.next().await? {
                break at;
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
        st.build(false);
        core.submit(Req::<()>::traversal(&st.bc)).await?;
        st.open = true;
        let got = core.next().await?;
        st.pace.polled(got.is_some());
        match got {
            Some(at) => break at,
            None => st.open = false,
        }
    };
    st.take(core.value(at)?).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traversals() {
        let mut o = PollOptions::vertices("ev", "seq");
        o.deleted("gone").batch(10);
        let mut st = PollState::new(&o).unwrap();
        st.build(false);
        let s = format!("{:?}", st.bc).replace('\\', "");
        assert!(
            s.contains(
                r#"["V"],["hasLabel","ev"],["has","seq"],["order"],["by","seq",{"@type":"g:Order","@value":"asc"}]"#
            ),
            "{s}"
        );
        assert!(s.contains(r#"["project","c","t","x","g"]"#), "{s}");
        st.cursor.put(0, poll::Value::Int(5));
        st.cursor.put(1, poll::Value::Str("k"));
        st.build(false);
        let s = format!("{:?}", st.bc).replace('\\', "");
        assert!(s.contains(r#"["or","#), "{s}");
        assert!(s.contains(r#"["hasId",{"@type":"g:P","@value":{"predicate":"gt","value":"k"}}]"#), "{s}");
        assert!(PollState::new(&PollOptions::vertices("", "seq")).is_err());
        assert!(PollState::new(PollOptions::vertices("l", "seq").after("[1]".parse().unwrap())).is_err());
    }
}
