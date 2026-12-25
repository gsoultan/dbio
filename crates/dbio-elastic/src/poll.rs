//! Change data capture by polling.
//!
//! Elasticsearch and OpenSearch keep no change log a client can follow, so
//! a [`PollStream`](crate::PollStream) polls: it searches for the
//! documents whose cursor field, one that grows with every write (an
//! indexing time, a sequence, a version), sorts after the last one it
//! handed on, with `search_after`, a batch at a time. A second sort
//! field, the [`tiebreak`](PollOptions::tiebreak), tells apart documents
//! of the same cursor value, so a batch that ends in the middle of a tie
//! resumes in the right place. A poll that finds nothing waits the
//! [`interval`](PollOptions::interval) before the next.
//!
//! It sees new documents, and documents written again with a cursor past
//! the last (an update that sets the time anew): each is an
//! [`Op::Insert`], or an [`Op::Replace`] with
//! [`replacing`](PollOptions::replacing), or an [`Op::Delete`] when a
//! boolean field [`deleted`](PollOptions::deleted) is true (a soft
//! delete). It does not see deletes that remove the document, or updates
//! that leave the cursor where it was.
//!
//! A document is searchable only after a refresh, by default within a
//! second of its write: a document indexed with a cursor before the last
//! one handed on, but refreshed after it, is passed over. For a time
//! cursor, [`lag`](PollOptions::lag) holds back the documents of the last
//! moments until the refresh has surely run.
//!
//! Each change carries its position, the hit's `sort` values as a JSON
//! array: [`PollOptions::after`] resumes after it. Once warm, polls and
//! their hits allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::result::Hit;
use dbio_core::cdc::poll::{Pacer, PollPosition, Wait, check_field, write_json_str};
use dbio_core::connect::Connect;
use std::fmt::Write as _;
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
    index: String,
    cursor: String,
    tiebreak: Option<String>,
    query: String,
    replacing: bool,
    deleted: Option<String>,
    start: Start,
    lag: Duration,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the documents of `index` (an index, an alias, a data stream
    /// or a pattern) written from now on, in the order of `cursor`, a
    /// field whose values grow with every write.
    pub fn new(index: &str, cursor: &str) -> Self {
        PollOptions {
            index: index.to_owned(),
            cursor: cursor.to_owned(),
            tiebreak: None,
            query: String::new(),
            replacing: false,
            deleted: None,
            start: Start::Now,
            lag: Duration::ZERO,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// A second sort field, unique per document (a keyword copy of the
    /// id, a sequence), that orders documents of the same cursor value.
    /// Without it, documents tied with the last of a batch on the cursor
    /// can be passed over.
    pub fn tiebreak(&mut self, field: &str) -> &mut Self {
        self.tiebreak = Some(field.to_owned());
        self
    }

    /// Follows only the documents this query (JSON, as a search's `query`)
    /// matches.
    pub fn query(&mut self, query: &str) -> &mut Self {
        self.query = query.to_owned();
        self
    }

    /// Each document replaces the one of the same id: an [`Op::Replace`],
    /// not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean field that marks a document deleted: such a document is
    /// an [`Op::Delete`].
    pub fn deleted(&mut self, field: &str) -> &mut Self {
        self.deleted = Some(field.to_owned());
        self
    }

    /// Reads every document the index holds first, not only those from
    /// now.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// Resumes after a change's [`Change::position`].
    pub fn after(&mut self, position: PollPosition) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// For a date cursor: holds back the documents whose cursor is less
    /// than `lag` ago, so that one refreshed late is not passed over.
    /// None by default.
    pub fn lag(&mut self, lag: Duration) -> &mut Self {
        self.lag = lag;
        self
    }

    /// How long to wait after a poll that found nothing: a second by
    /// default, between 1 ms and an hour.
    pub fn interval(&mut self, d: Duration) -> &mut Self {
        self.interval = d;
        self
    }

    /// The most documents one poll reads, 1000 by default (at most 10 000,
    /// the index's `max_result_window` by default).
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.clamp(1, 10_000);
        self
    }

    fn check(&self) -> Result<()> {
        if self.index.is_empty() || self.index.contains(['/', '?', '#', ' ']) {
            return Err(Error::Usage("a poll stream needs an index name"));
        }
        for f in [Some(&self.cursor), self.tiebreak.as_ref(), self.deleted.as_ref()].into_iter().flatten() {
            check_field(f).map_err(|e| Error::Usage(e.0))?;
        }
        if let Start::After(p) = &self.start {
            if p.values().count() != 1 + self.tiebreak.is_some() as usize {
                return Err(Error::Usage("the position does not have a value for each sort field"));
            }
        }
        Ok(())
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// A document a poll found, as a change.
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    op: Op,
    hit: Hit<'a>,
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for a
    /// [`replacing`](PollOptions::replacing) stream, or [`Op::Delete`] for
    /// a document marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The document's index.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.hit.index }
    }

    /// The document's id.
    pub fn id(&self) -> &'a str {
        self.hit.id
    }

    /// The document's `_source`, as JSON.
    pub fn source(&self) -> &'a str {
        self.hit.source
    }

    /// The document's `_source`, to read typed values from.
    pub fn json(&self) -> crate::Json<'a> {
        self.hit.json()
    }

    /// The whole hit.
    pub fn hit(&self) -> Hit<'a> {
        self.hit
    }

    /// What to save: [`PollOptions::after`] resumes after this document.
    pub fn position(&self) -> PollPosition {
        self.hit.sort.parse().unwrap_or_else(|_| PollPosition::new(&[]))
    }

    /// The position's text, the hit's `sort` values, without allocating.
    pub fn position_json(&self) -> &'a str {
        self.hit.sort
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    index: String,
    /// The search's body up to the `search_after` values.
    head: String,
    /// The search's body, rebuilt for each poll.
    body: String,
    /// The `sort` of the last document handed on, as JSON; empty before
    /// the first.
    after: String,
    replacing: bool,
    deleted: Option<String>,
    pace: Pacer,
    /// The next hit of the last answer, and how many it has.
    pub(crate) at: usize,
    pub(crate) n: usize,
}

impl PollState {
    /// Lets go of the rest of the poll in hand, which a statement run
    /// between polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.at = 0;
        self.n = 0;
    }

    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        opts.check()?;
        let mut sort = String::from("\"sort\":[");
        let fields = std::iter::once(&opts.cursor).chain(opts.tiebreak.as_ref());
        for (i, f) in fields.enumerate() {
            if i > 0 {
                sort.push(',');
            }
            sort.push('{');
            let _ = write_json_str(&mut sort, f);
            sort.push_str(":\"ORDER\"}");
        }
        sort.push(']');
        let mut query = if opts.query.is_empty() { String::from("{\"match_all\":{}}") } else { opts.query.clone() };
        if !opts.lag.is_zero() {
            let mut q = String::from("{\"bool\":{\"filter\":[");
            q.push_str(&query);
            q.push_str(",{\"range\":{");
            let _ = write_json_str(&mut q, &opts.cursor);
            let _ = write!(q, ":{{\"lt\":\"now-{}ms\"}}}}}}]}}}}", opts.lag.as_millis());
            query = q;
        }
        let mut head = format!("{{\"size\":{},\"track_total_hits\":false,\"query\":{query},", opts.batch);
        head.push_str(&sort.replace("ORDER", "asc"));
        let mut st = PollState {
            index: opts.index.clone(),
            head,
            body: String::new(),
            after: String::new(),
            replacing: opts.replacing,
            deleted: opts.deleted.clone(),
            pace: Pacer::new(opts.interval),
            at: 0,
            n: 0,
        };
        if let Start::After(p) = &opts.start {
            st.after = p.to_string();
        }
        if opts.starts_now() {
            // The search for the last document, sorted the other way.
            st.body = format!(
                "{{\"size\":1,\"track_total_hits\":false,\"query\":{query},{}}}",
                sort.replace("ORDER", "desc")
            );
        }
        Ok(st)
    }

    fn build(&mut self) {
        self.body.clear();
        self.body.push_str(&self.head);
        if !self.after.is_empty() {
            self.body.push_str(",\"search_after\":");
            self.body.push_str(&self.after);
        }
        self.body.push('}');
    }

    /// Takes the next hit of the answer in hand, moving the cursor past it.
    pub(crate) fn take<'a, S: Connect>(&'a mut self, core: &'a Core<S>) -> Result<Change<'a>> {
        let hit = core.last_search().hit(self.at).ok_or(Error::Protocol("a poll's hit is missing"))?;
        self.at += 1;
        if hit.sort.is_empty() {
            return Err(Error::Protocol("a poll's hit has no sort values"));
        }
        self.after.clear();
        self.after.push_str(hit.sort);
        let op = match &self.deleted {
            Some(f) if hit.json().path(f).and_then(|v| v.as_bool()) == Some(true) => Op::Delete,
            _ if self.replacing => Op::Replace,
            _ => Op::Insert,
        };
        Ok(Change { op, hit })
    }
}

/// Opens the stream: for one that starts now, finds the last document.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        let r = core.search(&st.index, &st.body).await?;
        if let Some(h) = r.hit(0) {
            st.after.clear();
            st.after.push_str(h.sort);
        }
    }
    Ok(())
}

/// Makes a hit ready: true, or false once `deadline` passed.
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
        st.build();
        st.at = 0;
        st.n = 0;
        let n = core.search(&st.index, &st.body).await?.len();
        st.n = n;
        st.pace.polled(n > 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bodies() {
        let mut o = PollOptions::new("logs-*", "ts");
        o.tiebreak("seq").batch(50).lag(Duration::from_millis(1500)).query(r#"{"term":{"k":"v"}}"#);
        let mut st = PollState::new(&o).unwrap();
        assert_eq!(
            st.body,
            r#"{"size":1,"track_total_hits":false,"query":{"bool":{"filter":[{"term":{"k":"v"}},{"range":{"ts":{"lt":"now-1500ms"}}}]}},"sort":[{"ts":"desc"},{"seq":"desc"}]}"#
        );
        st.build();
        assert_eq!(
            st.body,
            r#"{"size":50,"track_total_hits":false,"query":{"bool":{"filter":[{"term":{"k":"v"}},{"range":{"ts":{"lt":"now-1500ms"}}}]}},"sort":[{"ts":"asc"},{"seq":"asc"}]}"#
        );
        st.after.push_str("[5,\"a\"]");
        st.build();
        assert!(st.body.ends_with(r#""sort":[{"ts":"asc"},{"seq":"asc"}],"search_after":[5,"a"]}"#), "{}", st.body);
    }

    #[test]
    fn options() {
        assert!(PollState::new(&PollOptions::new("", "ts")).is_err());
        assert!(PollState::new(&PollOptions::new("i", "a b")).is_err());
        let mut o = PollOptions::new("i", "ts");
        o.after("[1,2]".parse().unwrap());
        assert!(PollState::new(&o).is_err());
        o.tiebreak("id");
        let st = PollState::new(&o).unwrap();
        assert_eq!(st.after, "[1,2]");
    }
}
