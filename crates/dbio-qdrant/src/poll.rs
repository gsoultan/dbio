//! Change data capture by polling.
//!
//! Qdrant keeps no change log a client can follow, so a
//! [`PollStream`](crate::PollStream) polls: one query a poll reads the
//! points of a collection in the order of a numeric payload field, the
//! cursor, that grows with every write (a time in milliseconds, a
//! sequence), from the last value handed on, a batch at a time. A poll that
//! finds nothing waits the [`interval`](PollOptions::interval) before the
//! next. The field needs a payload index of its type (`integer` or `float`)
//! for Qdrant to order by it.
//!
//! Qdrant orders points of the same value in no order a client can ask
//! for, so the stream keeps the ids of the points handed on with the last
//! value and leaves them out of the next poll: a cursor with few ties, such
//! as a time in milliseconds, keeps that list short. The value goes to the
//! server as a double: integers past 2^53 lose their last digits.
//!
//! It sees new points, and points written again with a cursor past the
//! last: each is an [`Op::Insert`], an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when the
//! boolean payload field [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see points deleted, or updates that leave the
//! cursor where it was.
//!
//! Each change carries its position, the cursor's value and the ids tied
//! on it, as a JSON array: [`PollOptions::after`] resumes after it. Once
//! warm, polls and their points allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::filter::{Condition, Filter, Range};
use crate::point::{PointId, PointRef, Points};
use crate::query::{Query, QueryKind};
use crate::value::ValueRef;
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
    cursor: String,
    /// The filter's fields as written, or why it could not be.
    filter: std::result::Result<Vec<u8>, &'static str>,
    replacing: bool,
    deleted: Option<String>,
    vectors: bool,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the points of `collection` written from now on, in the order
    /// of the numeric payload field `cursor`, whose values grow with every
    /// write.
    pub fn new(collection: &str, cursor: &str) -> Self {
        PollOptions {
            collection: collection.to_owned(),
            cursor: cursor.to_owned(),
            filter: Ok(Vec::new()),
            replacing: false,
            deleted: None,
            vectors: false,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// Follows only the points the filter selects.
    pub fn filter(&mut self, filter: &Filter<'_>) -> &mut Self {
        let mut b = Vec::new();
        self.filter = match filter.write_fields(&mut b, 0) {
            Ok(()) => Ok(b),
            Err(Error::Usage(m)) => Err(m),
            Err(_) => Err("a filter that cannot be written"),
        };
        self
    }

    /// Each point replaces the one of the same id before it: an
    /// [`Op::Replace`], not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean payload field that marks a point deleted: such a point is
    /// an [`Op::Delete`].
    pub fn deleted(&mut self, field: &str) -> &mut Self {
        self.deleted = Some(field.to_owned());
        self
    }

    /// Changes carry the points' vectors too.
    pub fn with_vectors(&mut self) -> &mut Self {
        self.vectors = true;
        self
    }

    /// Reads every point there is first, not only those from now.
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

    /// The most points one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A point a poll found, as a change.
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    op: Op,
    collection: &'a str,
    point: PointRef<'a>,
    cursor: &'a Cursor,
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// a point marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The collection.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.collection }
    }

    /// The point: its id, payload and, if asked for, vectors.
    pub fn point(&self) -> PointRef<'a> {
        self.point
    }

    /// What to save: [`PollOptions::after`] resumes after this point.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    collection: String,
    cursor_key: String,
    given: Vec<u8>,
    deleted: Option<String>,
    vectors: bool,
    batch: u32,
    /// The cursor's value, then the ids of the points handed on with it.
    cursor: Cursor,
    /// A list of ids lent to each poll, kept for the next.
    ids: Vec<PointId<'static>>,
    replacing: bool,
    pace: Pacer,
    /// How much of the last response is left to read, and how many points
    /// that is, while there are some.
    left: Option<(usize, usize)>,
}

/// A list let go of, to fill with ids of another lifetime: the same
/// buffer, as collecting into a vector of the same layout keeps it.
fn recycle<'b>(mut v: Vec<PointId<'_>>) -> Vec<PointId<'b>> {
    v.clear();
    // Empty: the map runs on nothing, and only changes the type.
    v.into_iter().map(|_| PointId::Num(0)).collect()
}

/// A point id as a cursor value.
fn id_value(id: PointId<'_>) -> Result<poll::Value<'_>> {
    match id {
        PointId::Num(n) => i64::try_from(n).map(poll::Value::Int).map_err(|_| Error::Usage("a point id past 2^63")),
        PointId::Uuid(s) => Ok(poll::Value::Str(s)),
    }
}

/// A cursor value as a point id.
fn value_id(v: poll::Value<'_>) -> Option<PointId<'_>> {
    match v {
        poll::Value::Int(n) => u64::try_from(n).ok().map(PointId::Num),
        poll::Value::Str(s) => Some(PointId::Uuid(s)),
        _ => None,
    }
}

impl PollState {
    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        if opts.collection.is_empty() || opts.cursor.is_empty() || opts.deleted.as_ref().is_some_and(String::is_empty) {
            return Err(Error::Usage("a poll stream needs a collection and a cursor field"));
        }
        let given = opts.filter.clone().map_err(Error::Usage)?;
        let cursor = match &opts.start {
            Start::After(p) => {
                let c = Cursor::at_least(1, p).map_err(|e| Error::Usage(e.0))?;
                let ok = matches!(c.get(0), poll::Value::Int(_) | poll::Value::Float(_))
                    && c.values().skip(1).all(|v| value_id(v).is_some());
                if !ok {
                    return Err(Error::Usage("a position is a number and point ids"));
                }
                c
            }
            _ => Cursor::new(1),
        };
        Ok(PollState {
            collection: opts.collection.clone(),
            cursor_key: opts.cursor.clone(),
            given,
            deleted: opts.deleted.clone(),
            vectors: opts.vectors,
            batch: opts.batch,
            cursor,
            ids: Vec::new(),
            replacing: opts.replacing,
            pace: Pacer::new(opts.interval),
            left: None,
        })
    }

    /// Lets go of the rest of the poll in hand, which a call made between
    /// polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.left = None;
    }

    /// The cursor's value, as a double.
    fn value(&self) -> f64 {
        match self.cursor.get(0) {
            poll::Value::Int(n) => n as f64,
            poll::Value::Float(f) => f,
            _ => 0.0,
        }
    }

    /// Moves the cursor to a point's.
    fn advance(&mut self, p: &PointRef<'_>) -> Result<()> {
        let v = match p.value(&self.cursor_key)? {
            Some(ValueRef::Int(n)) => poll::Value::Int(n),
            Some(ValueRef::Float(f)) => poll::Value::Float(f),
            _ => return Err(Error::Usage("a poll's cursor field is not a number")),
        };
        if !(self.cursor.is_set() && self.cursor.get(0) == v) {
            self.cursor.truncate(1);
            self.cursor.put(0, v);
        }
        self.cursor.push(id_value(p.id)?);
        Ok(())
    }

    fn take<'a>(&'a mut self, p: PointRef<'a>) -> Result<Change<'a>> {
        self.advance(&p)?;
        let gone = match &self.deleted {
            Some(f) => matches!(p.value(f)?, Some(ValueRef::Bool(true))),
            None => false,
        };
        let op = if gone {
            Op::Delete
        } else if self.replacing {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, collection: &self.collection, point: p, cursor: &self.cursor })
    }
}

/// Opens the stream: for one that starts now, finds the last value.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        let q = Query {
            query: Some(QueryKind::OrderBy { key: &st.cursor_key, descending: true }),
            limit: 1,
            with_payload: true,
            ..Default::default()
        };
        let mut points = core.query_merged(&st.collection, &q, &st.given, &Filter::default()).await?;
        if let Some(p) = points.next()? {
            match p.value(&st.cursor_key)? {
                Some(ValueRef::Int(n)) => st.cursor.put(0, poll::Value::Int(n)),
                Some(ValueRef::Float(f)) => st.cursor.put(0, poll::Value::Float(f)),
                _ => return Err(Error::Usage("a poll's cursor field is not a number")),
            }
        }
    }
    Ok(())
}

/// Reads the next point of the poll in hand, polling until one comes or
/// `deadline` passes.
pub(crate) async fn next<'a, S: Connect>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Change<'a>>> {
    loop {
        if let Some((_, n)) = st.left {
            if n > 0 {
                break;
            }
            st.left = None;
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
        let mut ids = recycle(std::mem::take(&mut st.ids));
        ids.extend(st.cursor.values().skip(1).filter_map(value_id));
        let v = st.value();
        let range = if !st.cursor.is_set() {
            None
        } else if ids.is_empty() {
            Some(Range { gt: Some(v), ..Default::default() })
        } else {
            Some(Range { gte: Some(v), ..Default::default() })
        };
        let must = range.map(|r| Condition::range(&st.cursor_key, r));
        let not = [Condition::HasId(&ids)];
        let ours =
            Filter { must: must.as_slice(), must_not: if ids.is_empty() { &[] } else { &not }, ..Default::default() };
        let q = Query {
            query: Some(QueryKind::OrderBy { key: &st.cursor_key, descending: false }),
            limit: u64::from(st.batch),
            with_payload: true,
            with_vectors: st.vectors,
            ..Default::default()
        };
        let got = core.query_merged(&st.collection, &q, &st.given, &ours).await.map(|p| p.left());
        st.ids = recycle(ids);
        let left = got?;
        let page = core.page();
        let rest = page.get(page.len().saturating_sub(left)..).unwrap_or_default();
        let n = Points::new(rest, 1, 6, 3).count()?;
        st.pace.polled(n > 0);
        if n > 0 {
            st.left = Some((left, n));
            break;
        }
    }
    let (left, n) = st.left.unwrap_or_default();
    let core: &'a Core<S> = core;
    let page = core.page();
    let mut points = Points::new(page.get(page.len().saturating_sub(left)..).unwrap_or_default(), 1, 6, 3);
    let Some(p) = points.next()? else { return Err(Error::Protocol("a poll's point is missing")) };
    st.left = Some((points.left(), n.saturating_sub(1)));
    st.take(p).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors() {
        let mut st = PollState::new(&PollOptions::new("c", "t")).unwrap();
        let ids = recycle(std::mem::take(&mut st.ids));
        assert!(ids.is_empty());
        assert!(PollState::new(&PollOptions::new("", "t")).is_err());
        assert!(PollState::new(PollOptions::new("c", "t").after(r#"["x"]"#.parse().unwrap())).is_err());
        assert!(PollState::new(PollOptions::new("c", "t").after(r#"[5,1.5]"#.parse().unwrap())).is_err());
        let st = PollState::new(PollOptions::new("c", "t").after(r#"[5,7,"a-b"]"#.parse().unwrap())).unwrap();
        assert_eq!(st.cursor.len(), 3);
        assert_eq!(value_id(st.cursor.get(2)), Some(PointId::Uuid("a-b")));
        assert_eq!(id_value(PointId::Num(u64::MAX)).ok(), None);
    }
}
