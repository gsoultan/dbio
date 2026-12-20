//! Redis Stack's search and vector queries as typed calls: [`Search`]
//! builds `FT.SEARCH` without allocating, and [`Hits`] reads its reply, or
//! that of `FT.AGGREGATE`, in RESP2 and RESP3 alike, borrowing the
//! connection's buffer.
//!
//! ```no_run
//! # fn demo(conn: &mut dbio_redis::Conn) -> dbio_redis::Result<()> {
//! use dbio_redis::search::{Search, vector_bytes};
//! let mut blob = Vec::new();
//! vector_bytes(&[0.1, 0.2], &mut blob);
//! let params = [("vec", &blob[..])];
//! let q = Search::new("idx", "*=>[KNN 3 @v $vec AS dist]")
//!     .params(&params)
//!     .sort_by("dist", false)
//!     .dialect(2);
//! let hits = conn.search(&q)?;
//! for hit in hits.iter() {
//!     let dist: Option<f64> = hit.get("dist").and_then(|d| d.as_f64());
//!     println!("{} {dist:?}", hit.id());
//! }
//! # Ok(()) }
//! ```

use crate::error::{Error, Result};
use crate::resp::{Args, Encoder, Iter, Pairs, Reply};

/// An `FT.SEARCH` query: the index, the query, and the options set. It is
/// the command's arguments ([`Args`]) and knows how to read its reply
/// ([`Search::read`]).
#[derive(Clone, Copy, Debug)]
pub struct Search<'q> {
    index: &'q str,
    query: &'q str,
    no_content: bool,
    with_scores: bool,
    verbatim: bool,
    fields: &'q [&'q str],
    nfields: usize,
    sort: Option<(&'q str, bool)>,
    limit: Option<(u64, u64)>,
    params: &'q [(&'q str, &'q [u8])],
    nparams: usize,
    timeout: Option<u64>,
    dialect: u32,
}

impl<'q> Search<'q> {
    /// `FT.SEARCH index query`, with the server's defaults: the first ten
    /// documents, with their fields and no scores.
    pub fn new(index: &'q str, query: &'q str) -> Search<'q> {
        Search {
            index,
            query,
            no_content: false,
            with_scores: false,
            verbatim: false,
            fields: &[],
            nfields: 0,
            sort: None,
            limit: None,
            params: &[],
            nparams: 0,
            timeout: None,
            dialect: 0,
        }
    }

    /// `NOCONTENT`: the documents' ids alone.
    pub fn no_content(mut self) -> Self {
        self.no_content = true;
        self
    }

    /// `WITHSCORES`: each document's score, read by [`Hit::score`].
    pub fn with_scores(mut self) -> Self {
        self.with_scores = true;
        self
    }

    /// `VERBATIM`: the query's terms not stemmed.
    pub fn verbatim(mut self) -> Self {
        self.verbatim = true;
        self
    }

    /// `RETURN n field...`: these fields alone (the vector query's score
    /// name, `dist` in `AS dist`, counts as one).
    pub fn return_fields(mut self, fields: &'q [&'q str]) -> Self {
        self.fields = fields;
        self.nfields = fields.len();
        self
    }

    /// `SORTBY field ASC|DESC`.
    pub fn sort_by(mut self, field: &'q str, descending: bool) -> Self {
        self.sort = Some((field, descending));
        self
    }

    /// `LIMIT offset count`: `count` documents from `offset`; `(0, 0)`
    /// counts them, returning none.
    pub fn limit(mut self, offset: u64, count: u64) -> Self {
        self.limit = Some((offset, count));
        self
    }

    /// `PARAMS 2n name value...`: the values a query names `$name`, such
    /// as a vector's bytes from [`vector_bytes`].
    pub fn params(mut self, params: &'q [(&'q str, &'q [u8])]) -> Self {
        self.params = params;
        self.nparams = 2 * params.len();
        self
    }

    /// `TIMEOUT ms`: the server's bound on the query.
    pub fn timeout_ms(mut self, ms: u64) -> Self {
        self.timeout = Some(ms);
        self
    }

    /// `DIALECT n`: 2 or more for vector queries and `$name` parameters.
    pub fn dialect(mut self, dialect: u32) -> Self {
        self.dialect = dialect;
        self
    }

    /// Reads the reply of this query, in either protocol.
    pub fn read<'a>(&self, r: Reply<'a>) -> Result<Hits<'a>> {
        Hits::read(r, self.with_scores, !self.no_content)
    }
}

impl Args for Search<'_> {
    fn count(&self) -> usize {
        3 + usize::from(self.no_content)
            + usize::from(self.verbatim)
            + usize::from(self.with_scores)
            + if self.nfields > 0 { 2 + self.nfields } else { 0 }
            + if self.sort.is_some() { 3 } else { 0 }
            + if self.limit.is_some() { 3 } else { 0 }
            + if self.nparams > 0 { 2 + self.nparams } else { 0 }
            + if self.timeout.is_some() { 2 } else { 0 }
            + if self.dialect > 0 { 2 } else { 0 }
    }

    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        e.arg("FT.SEARCH");
        e.arg(self.index);
        e.arg(self.query);
        if self.no_content {
            e.arg("NOCONTENT");
        }
        if self.verbatim {
            e.arg("VERBATIM");
        }
        if self.with_scores {
            e.arg("WITHSCORES");
        }
        if self.nfields > 0 {
            e.arg("RETURN");
            e.arg(&self.nfields);
            for f in self.fields {
                e.arg(*f);
            }
        }
        if let Some((field, desc)) = &self.sort {
            e.arg("SORTBY");
            e.arg(*field);
            e.arg(if *desc { "DESC" } else { "ASC" });
        }
        if let Some((offset, count)) = &self.limit {
            e.arg("LIMIT");
            e.arg(offset);
            e.arg(count);
        }
        if self.nparams > 0 {
            e.arg("PARAMS");
            e.arg(&self.nparams);
            for (name, value) in self.params {
                e.arg(*name);
                e.arg(*value);
            }
        }
        if let Some(ms) = &self.timeout {
            e.arg("TIMEOUT");
            e.arg(ms);
        }
        if self.dialect > 0 {
            e.arg("DIALECT");
            e.arg(&self.dialect);
        }
    }
}

/// Writes a vector as the bytes a `VECTOR` field of type `FLOAT32` holds:
/// each value little-endian, one after another. `out` is cleared first and
/// keeps its capacity, so a reused one allocates nothing.
pub fn vector_bytes(v: &[f32], out: &mut Vec<u8>) {
    out.clear();
    out.reserve(4 * v.len());
    for x in v {
        out.extend_from_slice(&x.to_le_bytes());
    }
}

/// The documents of an `FT.SEARCH` reply, or the rows of an
/// `FT.AGGREGATE` one, borrowed from the reply.
#[derive(Clone)]
pub struct Hits<'a> {
    total: u64,
    items: Iter<'a>,
    resp3: bool,
    scores: bool,
    content: bool,
    len: usize,
}

impl<'a> Hits<'a> {
    /// Reads an `FT.SEARCH` reply sent with `WITHSCORES` if `scores`, and
    /// without `NOCONTENT` if `content`: RESP2 says neither in the reply.
    pub fn read(r: Reply<'a>, scores: bool, content: bool) -> Result<Hits<'a>> {
        if r.marker() == b'%' {
            let total = r.field("total_results").and_then(|t| t.as_i64()).unwrap_or(0);
            let results = r.field("results").ok_or(Error::Protocol("FT reply without results"))?;
            return Ok(Hits {
                total: u64::try_from(total).unwrap_or(0),
                len: results.len(),
                items: results.iter(),
                resp3: true,
                scores,
                content,
            });
        }
        if r.marker() != b'*' {
            return Err(Error::Protocol("FT reply is not an array"));
        }
        let mut items = r.iter();
        let total = items.next().and_then(|t| t.as_i64()).ok_or(Error::Protocol("FT reply without a total"))?;
        let per = 1 + usize::from(scores) + usize::from(content);
        Ok(Hits {
            total: u64::try_from(total).unwrap_or(0),
            len: items.len() / per,
            items,
            resp3: false,
            scores,
            content,
        })
    }

    /// Reads an `FT.AGGREGATE` reply: rows of fields, with no ids. (With
    /// `WITHCURSOR`, give the reply's first element.)
    pub fn rows(r: Reply<'a>) -> Result<Hits<'a>> {
        let mut h = Hits::read(r, false, true)?;
        if !h.resp3 {
            // RESP2 aggregate rows are bare field lists, no ids.
            h.len = h.items.len();
            h.content = false;
            h.scores = false;
        }
        Ok(h)
    }

    /// How many documents matched in all: more than [`Hits::len`] when
    /// `LIMIT` cut them.
    pub fn total(&self) -> u64 {
        self.total
    }

    /// How many documents this reply holds.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The documents, in the reply's order.
    pub fn iter(&self) -> HitIter<'a> {
        HitIter {
            items: self.items.clone(),
            resp3: self.resp3,
            scores: self.scores,
            content: self.content,
            left: self.len,
        }
    }
}

impl<'a> IntoIterator for &Hits<'a> {
    type Item = Hit<'a>;
    type IntoIter = HitIter<'a>;
    fn into_iter(self) -> HitIter<'a> {
        self.iter()
    }
}

/// The documents of [`Hits`].
#[derive(Clone)]
pub struct HitIter<'a> {
    items: Iter<'a>,
    resp3: bool,
    scores: bool,
    content: bool,
    left: usize,
}

impl<'a> Iterator for HitIter<'a> {
    type Item = Hit<'a>;

    fn next(&mut self) -> Option<Hit<'a>> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        if self.resp3 {
            let m = self.items.next()?;
            return Some(Hit {
                id: m.field("id").and_then(|i| i.as_str()).unwrap_or(""),
                score: m.field("score").and_then(|s| s.as_f64()),
                fields: m.field("extra_attributes").unwrap_or(Reply::new(b"*0\r\n")),
            });
        }
        if !self.scores && !self.content {
            // Aggregate rows: the fields alone. Or NOCONTENT: the id alone.
            let r = self.items.next()?;
            return Some(if r.marker() == b'*' {
                Hit { id: "", score: None, fields: r }
            } else {
                Hit { id: r.as_str().unwrap_or(""), score: None, fields: Reply::new(b"*0\r\n") }
            });
        }
        let id = self.items.next()?.as_str().unwrap_or("");
        let score = if self.scores { self.items.next()?.as_f64() } else { None };
        let fields = if self.content { self.items.next()? } else { Reply::new(b"*0\r\n") };
        Some(Hit { id, score, fields })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl ExactSizeIterator for HitIter<'_> {}

/// One document, or one aggregate row.
#[derive(Clone, Copy)]
pub struct Hit<'a> {
    id: &'a str,
    score: Option<f64>,
    fields: Reply<'a>,
}

impl<'a> Hit<'a> {
    /// The document's key; empty for an aggregate row.
    pub fn id(&self) -> &'a str {
        self.id
    }

    /// Its score, with [`Search::with_scores`].
    pub fn score(&self) -> Option<f64> {
        self.score
    }

    /// Its fields, name and value.
    pub fn fields(&self) -> Pairs<'a> {
        self.fields.pairs()
    }

    /// The value of one field: `get("dist")` for a vector query's score.
    pub fn get(&self, name: &str) -> Option<Reply<'a>> {
        self.fields.field(name)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::resp::encode;

    fn args(q: &Search<'_>) -> Vec<String> {
        let mut buf = Vec::new();
        let mut big = [(0, &b""[..]); 1];
        encode(&mut buf, &mut big, q).unwrap();
        let r = Reply::new(&buf);
        // A command is an array of bulk strings: the same shape as a reply.
        assert_eq!(r.len(), q.count());
        r.iter().map(|a| String::from_utf8_lossy(a.as_bytes().unwrap()).into_owned()).collect()
    }

    #[test]
    fn encodes_every_option() {
        assert_eq!(args(&Search::new("i", "q")), ["FT.SEARCH", "i", "q"]);
        let blob = [1u8, 2, 3, 4];
        let params = [("vec", &blob[..]), ("n", &b"5"[..])];
        let fields = ["a", "b"];
        let q = Search::new("i", "q")
            .no_content()
            .verbatim()
            .with_scores()
            .return_fields(&fields)
            .sort_by("a", true)
            .limit(5, 10)
            .params(&params)
            .timeout_ms(100)
            .dialect(2);
        let got = args(&q);
        let want = [
            "FT.SEARCH",
            "i",
            "q",
            "NOCONTENT",
            "VERBATIM",
            "WITHSCORES",
            "RETURN",
            "2",
            "a",
            "b",
            "SORTBY",
            "a",
            "DESC",
            "LIMIT",
            "5",
            "10",
            "PARAMS",
            "4",
            "vec",
            "\u{1}\u{2}\u{3}\u{4}",
            "n",
            "5",
            "TIMEOUT",
            "100",
            "DIALECT",
            "2",
        ];
        assert_eq!(got, want);
    }

    #[test]
    fn vector_bytes_are_little_endian() {
        let mut out = vec![9u8; 3];
        vector_bytes(&[1.0, -2.5], &mut out);
        assert_eq!(out, [0, 0, 128, 63, 0, 0, 32, 192]);
    }

    #[test]
    fn reads_resp2_and_resp3() {
        let r2 = b"*5\r\n:2\r\n$1\r\na\r\n*2\r\n$1\r\nx\r\n$1\r\n1\r\n$1\r\nb\r\n*2\r\n$1\r\nx\r\n$1\r\n2\r\n";
        let h = Hits::read(Reply::new(r2), false, true).unwrap();
        assert_eq!((h.total(), h.len()), (2, 2));
        let v: Vec<_> = h.iter().map(|d| (d.id(), d.get("x").unwrap().as_i64().unwrap())).collect();
        assert_eq!(v, [("a", 1), ("b", 2)]);
        let r2s = b"*5\r\n:2\r\n$1\r\na\r\n$3\r\n0.5\r\n$1\r\nb\r\n$1\r\n1\r\n";
        let h = Hits::read(Reply::new(r2s), true, false).unwrap();
        let v: Vec<_> = h.iter().map(|d| (d.id(), d.score())).collect();
        assert_eq!(v, [("a", Some(0.5)), ("b", Some(1.0))]);
        let r3 = b"%2\r\n$13\r\ntotal_results\r\n:1\r\n$7\r\nresults\r\n*1\r\n%3\r\n$2\r\nid\r\n$1\r\na\r\n$5\r\nscore\r\n,1.5\r\n$16\r\nextra_attributes\r\n%1\r\n$1\r\nx\r\n$1\r\n7\r\n";
        let h = Hits::read(Reply::new(r3), true, true).unwrap();
        let d = h.iter().next().unwrap();
        assert_eq!((h.total(), d.id(), d.score()), (1, "a", Some(1.5)));
        assert_eq!(d.get("x").unwrap().as_i64(), Some(7));
        let agg = b"*2\r\n:1\r\n*2\r\n$1\r\nt\r\n$2\r\n60\r\n";
        let h = Hits::rows(Reply::new(agg)).unwrap();
        assert_eq!(h.iter().next().unwrap().get("t").unwrap().as_i64(), Some(60));
    }

    #[test]
    fn broken_replies_never_panic() {
        let good: &[&[u8]] = &[
            b"*5\r\n:2\r\n$1\r\na\r\n*2\r\n$1\r\nx\r\n$1\r\n1\r\n$1\r\nb\r\n*2\r\n$1\r\nx\r\n$1\r\n2\r\n",
            b"%2\r\n$13\r\ntotal_results\r\n:1\r\n$7\r\nresults\r\n*1\r\n%3\r\n$2\r\nid\r\n$1\r\na\r\n$5\r\nscore\r\n,1.5\r\n$16\r\nextra_attributes\r\n%1\r\n$1\r\nx\r\n$1\r\n7\r\n",
        ];
        for g in good {
            for cut in 0..g.len() {
                for flags in 0..4 {
                    let b = &g[..cut];
                    for h in [Hits::read(Reply::new(b), flags & 1 == 1, flags & 2 == 2), Hits::rows(Reply::new(b))]
                        .into_iter()
                        .flatten()
                    {
                        for d in h.iter() {
                            let _ = (d.id(), d.score(), d.get("x"), d.fields().count());
                        }
                    }
                }
            }
        }
        assert!(Hits::read(Reply::new(b"+OK\r\n"), false, true).is_err());
        assert!(Hits::read(Reply::new(b"*0\r\n"), false, true).is_err());
        assert!(Hits::read(Reply::new(b"%0\r\n"), false, true).is_err());
    }
}
