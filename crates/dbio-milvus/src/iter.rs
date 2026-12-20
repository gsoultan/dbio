//! Hybrid search, and the search and query iterators.
//!
//! An iterator is plain state the caller keeps: each call to
//! `search_next` or `query_next` fetches one page on the client and moves
//! the state past it. Its buffers are kept, so once warm a page allocates
//! nothing.

use crate::conn::Search;
use crate::data::ValueRef;
use crate::error::{Error, Result};
use crate::schema::ConsistencyLevel;

/// How a hybrid search merges the hits of its searches.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Ranker<'a> {
    /// Reciprocal rank fusion with smoothing `k` (60 is usual).
    Rrf(u32),
    /// A weighted sum of the scores, one weight a search.
    Weighted(&'a [f32]),
}

impl Default for Ranker<'_> {
    fn default() -> Self {
        Ranker::Rrf(60)
    }
}

/// A search over several vector fields at once (dense and sparse, say),
/// the hits of each merged by a [`Ranker`].
#[derive(Clone, Copy, Debug, Default)]
pub struct HybridSearch<'a> {
    /// The searches: one query vector each, with its field, limit, metric,
    /// parameters and filter.
    pub requests: &'a [Search<'a>],
    /// How their hits are merged.
    pub ranker: Ranker<'a>,
    /// The hits to return.
    pub limit: u64,
    /// Hits to skip.
    pub offset: u64,
    /// The fields to return with each hit.
    pub output_fields: &'a [&'a str],
    /// The partitions to search; empty is all.
    pub partitions: &'a [&'a str],
    /// Overrides the collection's consistency level.
    pub consistency: Option<ConsistencyLevel>,
}

/// Where a search iterator is: pages through every hit of a search, best
/// first, `batch` at a time. Needs Milvus 2.5.8 or later.
#[derive(Clone, Debug)]
pub struct SearchIterator {
    pub(crate) batch: u64,
    pub(crate) limit: u64,
    pub(crate) seen: u64,
    pub(crate) token: String,
    pub(crate) bound: Option<f32>,
    pub(crate) ts: u64,
    pub(crate) done: bool,
}

impl SearchIterator {
    /// An iterator of pages of `batch` hits (at least 1).
    pub fn new(batch: u64) -> Self {
        SearchIterator { batch: batch.max(1), limit: 0, seen: 0, token: String::new(), bound: None, ts: 0, done: false }
    }

    /// Stops after `n` hits in all; 0 is no limit.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = n;
        self
    }

    /// The hits read so far.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// Whether the last page has been read.
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Starts again from the best hit, keeping the buffers.
    pub fn reset(&mut self) {
        self.seen = 0;
        self.token.clear();
        self.bound = None;
        self.ts = 0;
        self.done = false;
    }

    pub(crate) fn page(&self) -> u64 {
        match self.limit {
            0 => self.batch,
            l => self.batch.min(l.saturating_sub(self.seen)).max(1),
        }
    }

    pub(crate) fn advance(&mut self, n: u64, token: &str, bound: f32, ts: u64) {
        self.seen = self.seen.saturating_add(n);
        if self.token != token {
            self.token.clear();
            self.token.push_str(token);
        }
        self.bound = Some(bound);
        if self.ts == 0 {
            self.ts = ts;
        }
        if n == 0 || (self.limit > 0 && self.seen >= self.limit) {
            self.done = true;
        }
    }
}

/// The last primary key a query iterator read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Cursor {
    Start,
    Int(i64),
    Str(String),
}

/// Where a query iterator is: pages through the rows a query matches in
/// primary-key order, `batch` at a time, however many there are.
#[derive(Clone, Debug)]
pub struct QueryIterator {
    pub(crate) pk: String,
    pub(crate) batch: u64,
    pub(crate) limit: u64,
    pub(crate) seen: u64,
    pub(crate) last: Cursor,
    pub(crate) expr: String,
    /// The first page's snapshot, which the later pages read.
    pub(crate) ts: u64,
    pub(crate) done: bool,
}

impl QueryIterator {
    /// An iterator over a collection whose primary key is the field
    /// `primary_key`, in pages of `batch` rows (at least 1).
    pub fn new(primary_key: &str, batch: u64) -> Self {
        QueryIterator {
            pk: primary_key.to_owned(),
            batch: batch.max(1),
            limit: 0,
            seen: 0,
            last: Cursor::Start,
            expr: String::new(),
            ts: 0,
            done: false,
        }
    }

    /// Stops after `n` rows in all; 0 is no limit.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = n;
        self
    }

    /// The rows read so far.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// Whether the last page has been read.
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Starts again from the first row, keeping the buffers.
    pub fn reset(&mut self) {
        self.seen = 0;
        self.last = Cursor::Start;
        self.ts = 0;
        self.done = false;
    }

    pub(crate) fn page(&self) -> u64 {
        match self.limit {
            0 => self.batch,
            l => self.batch.min(l.saturating_sub(self.seen)).max(1),
        }
    }

    /// The page's expression: the query's filter, and past the last key.
    pub(crate) fn write_expr(&mut self, filter: &str) {
        use std::fmt::Write;
        let e = &mut self.expr;
        e.clear();
        let past = self.last != Cursor::Start;
        if !filter.is_empty() {
            if past {
                e.push('(');
            }
            e.push_str(filter);
            if past {
                e.push_str(") and ");
            }
        }
        match &self.last {
            Cursor::Start => {}
            Cursor::Int(n) => {
                let _ = write!(e, "{} > {n}", self.pk);
            }
            Cursor::Str(s) => {
                e.push_str(&self.pk);
                e.push_str(" > \"");
                for c in s.chars() {
                    if c == '"' || c == '\\' {
                        e.push('\\');
                    }
                    e.push(c);
                }
                e.push('"');
            }
        }
    }

    pub(crate) fn set_last(&mut self, v: ValueRef<'_>) -> Result<()> {
        match v {
            ValueRef::Long(n) => self.last = Cursor::Int(n),
            ValueRef::Int(n) => self.last = Cursor::Int(i64::from(n)),
            ValueRef::Str(s) => match &mut self.last {
                Cursor::Str(old) => {
                    old.clear();
                    old.push_str(s);
                }
                last => *last = Cursor::Str(s.to_owned()),
            },
            _ => return Err(Error::Usage("a query iterator's key is an Int64 or VarChar field")),
        }
        Ok(())
    }

    pub(crate) fn advance(&mut self, n: u64, page: u64) {
        self.seen = self.seen.saturating_add(n);
        if n < page || (self.limit > 0 && self.seen >= self.limit) {
            self.done = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expressions() {
        let mut it = QueryIterator::new("id", 10);
        it.write_expr("");
        assert_eq!(it.expr, "");
        it.write_expr("a > 1");
        assert_eq!(it.expr, "a > 1");
        it.set_last(ValueRef::Long(7)).unwrap();
        it.write_expr("a > 1");
        assert_eq!(it.expr, "(a > 1) and id > 7");
        it.set_last(ValueRef::Str("x\"y\\")).unwrap();
        it.write_expr("");
        assert_eq!(it.expr, "id > \"x\\\"y\\\\\"");
        assert!(it.set_last(ValueRef::Bool(true)).is_err());
        let it = QueryIterator::new("id", 10).limit(25);
        assert_eq!(it.page(), 10);
        let mut s = SearchIterator::new(10).limit(15);
        s.advance(10, "t", 0.5, 9);
        assert_eq!((s.page(), s.ts, s.done), (5, 9, false));
        s.advance(5, "t", 0.4, 10);
        assert_eq!((s.ts, s.done, s.seen()), (9, true, 15));
    }
}
