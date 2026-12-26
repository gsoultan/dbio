//! What the cluster answers, read where it lies: results borrow the
//! response until the client's next request, and their positions are kept
//! in buffers the client reuses, so reading one allocates nothing.

use crate::error::{Error, Result};
use crate::json;

const BAD: Error = Error::Protocol("a malformed response");

/// Where a string of the response is: in the response itself, between its
/// quotes, or unescaped into the client's scratch buffer.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Span {
    scratch: bool,
    s: u32,
    e: u32,
}

impl Span {
    /// The string at `b[s..e]`, or an empty one if the value there is not a
    /// string.
    pub(crate) fn of(b: &[u8], s: usize, e: usize, scratch: &mut Vec<u8>) -> Result<Span> {
        if b.get(s) != Some(&b'"') {
            return Ok(Span::default());
        }
        let raw = b.get(s + 1..e.checked_sub(1).ok_or(BAD)?).ok_or(BAD)?;
        if raw.contains(&b'\\') {
            let at = scratch.len();
            json::unescape(raw, scratch)?;
            return Ok(Span { scratch: true, s: at as u32, e: scratch.len() as u32 });
        }
        Ok(Span { scratch: false, s: (s + 1) as u32, e: (e - 1) as u32 })
    }

    pub(crate) fn is_empty(self) -> bool {
        self.s == self.e
    }

    pub(crate) fn get<'a>(self, b: &'a [u8], scratch: &'a [u8]) -> &'a str {
        let from = if self.scratch { scratch } else { b };
        from.get(self.s as usize..self.e as usize).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()
    }
}

/// A range of the response, as text: the response was checked to be UTF-8
/// and a range starts and ends on JSON's own characters.
fn raw(b: &[u8], (s, e): (u32, u32)) -> &str {
    b.get(s as usize..e as usize).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()
}

fn int(b: &[u8], s: usize, e: usize) -> i64 {
    b.get(s..e).and_then(json::int).unwrap_or(0)
}

fn float(b: &[u8], s: usize, e: usize) -> Option<f64> {
    b.get(s..e).and_then(json::float)
}

/// Checks a response is UTF-8 and a JSON object; returns where it starts.
pub(crate) fn start(b: &[u8]) -> Result<usize> {
    std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))?;
    let s = json::ws(b, 0);
    if b.get(s) != Some(&b'{') {
        return Err(BAD);
    }
    Ok(s)
}

// ---- documents ----------------------------------------------------------------

/// Whether a write waits for the index to be refreshed, so that searches
/// see it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Refresh {
    /// Do not wait: the write shows in searches after the next refresh,
    /// within a second by default.
    #[default]
    No,
    /// Refresh the shards written to before answering (`refresh=true`).
    Yes,
    /// Wait for the next refresh before answering (`refresh=wait_for`).
    WaitFor,
}

impl Refresh {
    pub(crate) fn query(self) -> &'static str {
        match self {
            Refresh::No => "",
            Refresh::Yes => "refresh=true",
            Refresh::WaitFor => "refresh=wait_for",
        }
    }
}

/// What the cluster says of a document written or deleted. It borrows the
/// response until the client's next request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteResult<'a> {
    /// The index written to.
    pub index: &'a str,
    /// The document's id, the cluster's own if none was given.
    pub id: &'a str,
    /// `created`, `updated`, `deleted`, `noop` or `not_found`.
    pub result: &'a str,
    /// The document's version.
    pub version: i64,
    /// Its sequence number, for optimistic concurrency.
    pub seq_no: i64,
    /// Its primary term, for optimistic concurrency.
    pub primary_term: i64,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteMeta {
    index: Span,
    id: Span,
    result: Span,
    version: i64,
    seq_no: i64,
    primary_term: i64,
}

impl WriteMeta {
    pub(crate) fn parse(b: &[u8], scratch: &mut Vec<u8>) -> Result<WriteMeta> {
        scratch.clear();
        let mut m = WriteMeta::default();
        json::object(b, start(b)?, |k, s, e| {
            match k {
                b"_index" => m.index = Span::of(b, s, e, scratch)?,
                b"_id" => m.id = Span::of(b, s, e, scratch)?,
                b"result" => m.result = Span::of(b, s, e, scratch)?,
                b"_version" => m.version = int(b, s, e),
                b"_seq_no" => m.seq_no = int(b, s, e),
                b"_primary_term" => m.primary_term = int(b, s, e),
                _ => {}
            }
            Ok(())
        })?;
        Ok(m)
    }

    pub(crate) fn get<'a>(&self, b: &'a [u8], scratch: &'a [u8]) -> WriteResult<'a> {
        WriteResult {
            index: self.index.get(b, scratch),
            id: self.id.get(b, scratch),
            result: self.result.get(b, scratch),
            version: self.version,
            seq_no: self.seq_no,
            primary_term: self.primary_term,
        }
    }
}

/// A document's `_source` in a get's answer, if it was found.
pub(crate) fn get_source(b: &[u8]) -> Result<Option<(u32, u32)>> {
    let mut found = false;
    let mut source = None;
    json::object(b, start(b)?, |k, s, e| {
        match k {
            b"found" => found = b.get(s) == Some(&b't'),
            b"_source" => source = Some((s as u32, e as u32)),
            _ => {}
        }
        Ok(())
    })?;
    Ok(if found { Some(source.unwrap_or((0, 0))) } else { None })
}

/// What `GET /` says of the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Info {
    /// The node's name.
    pub name: String,
    /// The cluster's name.
    pub cluster_name: String,
    /// The cluster's UUID.
    pub cluster_uuid: String,
    /// The version, such as `8.17.0`.
    pub version: String,
    /// `elasticsearch` or `opensearch`.
    pub distribution: String,
}

impl Info {
    /// Whether the cluster is OpenSearch.
    pub fn is_opensearch(&self) -> bool {
        self.distribution == "opensearch"
    }

    pub(crate) fn parse(b: &[u8]) -> Result<Info> {
        let mut i = Info::default();
        json::object(b, start(b)?, |k, s, e| {
            let text = b.get(s) == Some(&b'"');
            match k {
                b"name" if text => json::set_str(b, s, e, &mut i.name)?,
                b"cluster_name" if text => json::set_str(b, s, e, &mut i.cluster_name)?,
                b"cluster_uuid" if text => json::set_str(b, s, e, &mut i.cluster_uuid)?,
                b"version" if b.get(s) == Some(&b'{') => {
                    json::object(b, s, |k, s, e| {
                        if b.get(s) == Some(&b'"') {
                            match k {
                                b"number" => json::set_str(b, s, e, &mut i.version)?,
                                b"distribution" => json::set_str(b, s, e, &mut i.distribution)?,
                                _ => {}
                            }
                        }
                        Ok(())
                    })?;
                }
                _ => {}
            }
            Ok(())
        })?;
        if i.distribution.is_empty() {
            i.distribution.push_str("elasticsearch");
        }
        Ok(i)
    }
}

// ---- search -------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HitPos {
    index: Span,
    id: Span,
    score: Option<f64>,
    source: (u32, u32),
    sort: (u32, u32),
    raw: (u32, u32),
}

impl HitPos {
    /// The hit's `sort` values, as JSON.
    pub(crate) fn sort(self, b: &[u8]) -> &str {
        raw(b, self.sort)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SearchMeta {
    took: u64,
    timed_out: bool,
    total: u64,
    relation: Span,
    max_score: Option<f64>,
    aggregations: (u32, u32),
    pub(crate) scroll_id: Span,
    pub(crate) pit_id: Span,
}

impl SearchMeta {
    pub(crate) fn total(&self) -> u64 {
        self.total
    }

    /// Reads a search's answer, its hits' positions into `hits`.
    pub(crate) fn parse(b: &[u8], hits: &mut Vec<HitPos>, scratch: &mut Vec<u8>) -> Result<SearchMeta> {
        hits.clear();
        scratch.clear();
        let mut m = SearchMeta::default();
        json::object(b, start(b)?, |k, s, e| {
            match k {
                b"took" => m.took = int(b, s, e).max(0) as u64,
                b"timed_out" => m.timed_out = b.get(s) == Some(&b't'),
                b"_scroll_id" => m.scroll_id = Span::of(b, s, e, scratch)?,
                b"pit_id" => m.pit_id = Span::of(b, s, e, scratch)?,
                b"aggregations" => m.aggregations = (s as u32, e as u32),
                b"hits" if b.get(s) == Some(&b'{') => {
                    json::object(b, s, |k, s, e| {
                        match k {
                            b"total" if b.get(s) == Some(&b'{') => {
                                json::object(b, s, |k, s, e| {
                                    match k {
                                        b"value" => m.total = int(b, s, e).max(0) as u64,
                                        b"relation" => m.relation = Span::of(b, s, e, scratch)?,
                                        _ => {}
                                    }
                                    Ok(())
                                })?;
                            }
                            b"total" => m.total = int(b, s, e).max(0) as u64,
                            b"max_score" => m.max_score = float(b, s, e),
                            b"hits" => {
                                json::array(b, s, |s, e| {
                                    let mut h = HitPos { raw: (s as u32, e as u32), ..HitPos::default() };
                                    json::object(b, s, |k, s, e| {
                                        match k {
                                            b"_index" => h.index = Span::of(b, s, e, scratch)?,
                                            b"_id" => h.id = Span::of(b, s, e, scratch)?,
                                            b"_score" => h.score = float(b, s, e),
                                            b"_source" => h.source = (s as u32, e as u32),
                                            b"sort" => h.sort = (s as u32, e as u32),
                                            _ => {}
                                        }
                                        Ok(())
                                    })?;
                                    hits.push(h);
                                    Ok(())
                                })?;
                            }
                            _ => {}
                        }
                        Ok(())
                    })?;
                }
                _ => {}
            }
            Ok(())
        })?;
        Ok(m)
    }
}

/// A search's answer. It borrows the response until the client's next
/// request.
#[derive(Clone, Copy)]
pub struct SearchResult<'a> {
    pub(crate) b: &'a [u8],
    pub(crate) scratch: &'a [u8],
    pub(crate) meta: SearchMeta,
    pub(crate) hits: &'a [HitPos],
}

impl<'a> SearchResult<'a> {
    /// How long the search took, in milliseconds.
    pub fn took(&self) -> u64 {
        self.meta.took
    }

    /// Whether a shard ran out of time, leaving the hits partial.
    pub fn timed_out(&self) -> bool {
        self.meta.timed_out
    }

    /// How many documents matched: exactly, or at least this many if
    /// [`SearchResult::total_relation`] is `gte`.
    pub fn total(&self) -> u64 {
        self.meta.total
    }

    /// `eq` if [`SearchResult::total`] is exact, `gte` if it is a lower
    /// bound; empty if the cluster did not say.
    pub fn total_relation(&self) -> &'a str {
        self.meta.relation.get(self.b, self.scratch)
    }

    /// The best hit's score.
    pub fn max_score(&self) -> Option<f64> {
        self.meta.max_score
    }

    /// The aggregations, as JSON; empty if there were none.
    pub fn aggregations(&self) -> &'a str {
        raw(self.b, self.meta.aggregations)
    }

    /// The scroll's id, for a search with a `scroll`.
    pub fn scroll_id(&self) -> &'a str {
        self.meta.scroll_id.get(self.b, self.scratch)
    }

    /// The number of hits in this answer.
    pub fn len(&self) -> usize {
        self.hits.len()
    }

    /// Whether the answer has no hits.
    pub fn is_empty(&self) -> bool {
        self.hits.is_empty()
    }

    /// The `i`th hit.
    pub fn hit(&self, i: usize) -> Option<Hit<'a>> {
        self.hits.get(i).map(|h| self.make(h))
    }

    /// The hits, in order.
    pub fn hits(&self) -> impl ExactSizeIterator<Item = Hit<'a>> + '_ {
        self.hits.iter().map(|h| self.make(h))
    }

    /// The whole answer, as JSON.
    pub fn json(&self) -> &'a str {
        std::str::from_utf8(self.b).unwrap_or_default()
    }

    fn make(&self, h: &HitPos) -> Hit<'a> {
        Hit {
            index: h.index.get(self.b, self.scratch),
            id: h.id.get(self.b, self.scratch),
            score: h.score,
            source: raw(self.b, h.source),
            sort: raw(self.b, h.sort),
            raw: raw(self.b, h.raw),
        }
    }
}

impl std::fmt::Debug for SearchResult<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchResult").field("total", &self.total()).field("hits", &self.len()).finish_non_exhaustive()
    }
}

/// A document a search found.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Hit<'a> {
    /// Its index.
    pub index: &'a str,
    /// Its id.
    pub id: &'a str,
    /// Its score; `None` when the search sorts by something else.
    pub score: Option<f64>,
    /// Its `_source`, as JSON; empty if the search left it out.
    pub source: &'a str,
    /// Its `sort` values, as a JSON array, for `search_after`; empty if
    /// the search was not sorted.
    pub sort: &'a str,
    /// The whole hit, as JSON, for `sort`, `fields`, `highlight` and the
    /// rest.
    pub raw: &'a str,
}

impl<'a> Hit<'a> {
    /// Its `_source`, to read typed values from without copying.
    pub fn json(&self) -> crate::Json<'a> {
        crate::Json::new(self.source)
    }
}

/// How many documents a count matched.
pub(crate) fn count(b: &[u8]) -> Result<u64> {
    let mut n = None;
    json::object(b, start(b)?, |k, s, e| {
        if k == b"count" {
            n = b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok());
        }
        Ok(())
    })?;
    n.ok_or(Error::Protocol("no count"))
}

// ---- bulk ---------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ItemPos {
    action: Span,
    index: Span,
    id: Span,
    status: u16,
    result: Span,
    version: i64,
    error: (u32, u32),
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct BulkMeta {
    took: u64,
    errors: bool,
}

impl BulkMeta {
    pub(crate) fn parse(b: &[u8], items: &mut Vec<ItemPos>, scratch: &mut Vec<u8>) -> Result<BulkMeta> {
        items.clear();
        scratch.clear();
        let mut m = BulkMeta::default();
        json::object(b, start(b)?, |k, s, e| {
            match k {
                b"took" => m.took = int(b, s, e).max(0) as u64,
                b"errors" => m.errors = b.get(s) == Some(&b't'),
                b"items" => {
                    json::array(b, s, |s, _| {
                        let mut it = ItemPos::default();
                        json::object(b, s, |action, s, _| {
                            // The key is the action; its raw text has no
                            // escapes, being one of four words.
                            let at = scratch.len();
                            scratch.extend_from_slice(action);
                            it.action = Span { scratch: true, s: at as u32, e: scratch.len() as u32 };
                            json::object(b, s, |k, s, e| {
                                match k {
                                    b"_index" => it.index = Span::of(b, s, e, scratch)?,
                                    b"_id" => it.id = Span::of(b, s, e, scratch)?,
                                    b"result" => it.result = Span::of(b, s, e, scratch)?,
                                    b"status" => it.status = u16::try_from(int(b, s, e)).unwrap_or(0),
                                    b"_version" => it.version = int(b, s, e),
                                    b"error" => it.error = (s as u32, e as u32),
                                    _ => {}
                                }
                                Ok(())
                            })?;
                            Ok(())
                        })?;
                        items.push(it);
                        Ok(())
                    })?;
                }
                _ => {}
            }
            Ok(())
        })?;
        Ok(m)
    }
}

/// What the cluster says of a bulk request. It borrows the response until
/// the client's next request.
#[derive(Clone, Copy)]
pub struct BulkResult<'a> {
    pub(crate) b: &'a [u8],
    pub(crate) scratch: &'a [u8],
    pub(crate) meta: BulkMeta,
    pub(crate) items: &'a [ItemPos],
}

impl<'a> BulkResult<'a> {
    /// How long it took, in milliseconds.
    pub fn took(&self) -> u64 {
        self.meta.took
    }

    /// Whether any write failed: see each item's [`BulkItem::error`].
    pub fn errors(&self) -> bool {
        self.meta.errors
    }

    /// The number of writes.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether there were none.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The `i`th write's outcome.
    pub fn item(&self, i: usize) -> Option<BulkItem<'a>> {
        self.items.get(i).map(|it| self.make(it))
    }

    /// Each write's outcome, in the order they were added.
    pub fn items(&self) -> impl ExactSizeIterator<Item = BulkItem<'a>> + '_ {
        self.items.iter().map(|it| self.make(it))
    }

    fn make(&self, it: &ItemPos) -> BulkItem<'a> {
        BulkItem {
            action: it.action.get(self.b, self.scratch),
            index: it.index.get(self.b, self.scratch),
            id: it.id.get(self.b, self.scratch),
            status: it.status,
            result: it.result.get(self.b, self.scratch),
            version: it.version,
            error: raw(self.b, it.error),
        }
    }
}

impl std::fmt::Debug for BulkResult<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BulkResult").field("errors", &self.errors()).field("items", &self.len()).finish()
    }
}

/// One write's outcome.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BulkItem<'a> {
    /// `index`, `create`, `update` or `delete`.
    pub action: &'a str,
    /// The index.
    pub index: &'a str,
    /// The document's id.
    pub id: &'a str,
    /// The HTTP status of the write alone.
    pub status: u16,
    /// `created`, `updated`, `deleted`, `noop` or `not_found`.
    pub result: &'a str,
    /// The document's version.
    pub version: i64,
    /// Why the write failed, as JSON; empty if it did not.
    pub error: &'a str,
}

impl BulkItem<'_> {
    /// Whether the write failed.
    pub fn failed(&self) -> bool {
        !self.error.is_empty() || self.status >= 300
    }
}

/// Writes for one `_bulk` request, gathered as the NDJSON the cluster
/// takes. Its buffer is kept when the bulk is sent, so a `Bulk` reused for
/// batch after batch allocates only as the batches grow.
#[derive(Clone, Debug, Default)]
pub struct Bulk {
    pub(crate) buf: Vec<u8>,
    pub(crate) n: usize,
}

impl Bulk {
    /// An empty bulk.
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty bulk with room for `bytes`.
    pub fn with_capacity(bytes: usize) -> Self {
        Bulk { buf: Vec::with_capacity(bytes), n: 0 }
    }

    /// How many writes it holds.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// How many bytes they take, for sending at a size.
    pub fn size(&self) -> usize {
        self.buf.len()
    }

    /// Empties it, keeping its buffer.
    pub fn clear(&mut self) {
        self.buf.clear();
        self.n = 0;
    }

    fn meta(&mut self, action: &str, index: &str, id: &str) {
        let b = &mut self.buf;
        b.extend_from_slice(b"{\"");
        b.extend_from_slice(action.as_bytes());
        b.extend_from_slice(b"\":{\"_index\":");
        crate::value::json_string(b, index);
        if !id.is_empty() {
            b.extend_from_slice(b",\"_id\":");
            crate::value::json_string(b, id);
        }
        b.extend_from_slice(b"}}\n");
        self.n += 1;
    }

    /// Appends a document's JSON as one line. A line break can only be
    /// white space between JSON's tokens, never inside a string, so it is
    /// written as a space.
    fn doc(&mut self, prefix: &[u8], doc: &str, suffix: &[u8]) {
        let b = &mut self.buf;
        b.extend_from_slice(prefix);
        let at = b.len();
        b.extend_from_slice(doc.as_bytes());
        for c in b.get_mut(at..).unwrap_or_default() {
            if *c == b'\n' || *c == b'\r' {
                *c = b' ';
            }
        }
        b.extend_from_slice(suffix);
        b.push(b'\n');
    }

    /// Adds a write of `doc`, JSON, as the document `id` of `index`,
    /// replacing one that is there; an empty id has the cluster make one.
    pub fn index(&mut self, index: &str, id: &str, doc: &str) -> &mut Self {
        self.meta("index", index, id);
        self.doc(b"", doc, b"");
        self
    }

    /// Adds a write of `doc` as the document `id`, failing that write if
    /// one is there.
    pub fn create(&mut self, index: &str, id: &str, doc: &str) -> &mut Self {
        self.meta("create", index, id);
        self.doc(b"", doc, b"");
        self
    }

    /// Adds a merge of `partial`, JSON, into the document `id`.
    pub fn update(&mut self, index: &str, id: &str, partial: &str) -> &mut Self {
        self.meta("update", index, id);
        self.doc(b"{\"doc\":", partial, b"}");
        self
    }

    /// Adds a delete of the document `id`.
    pub fn delete(&mut self, index: &str, id: &str) -> &mut Self {
        self.meta("delete", index, id);
        self
    }

    /// The NDJSON gathered.
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }
}

// ---- many at once -----------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DocPos {
    index: Span,
    id: Span,
    found: bool,
    version: i64,
    source: (u32, u32),
    error: (u32, u32),
    raw: (u32, u32),
}

/// Reads an `_mget`'s answer, its documents' positions into `docs`.
pub(crate) fn mget_docs(b: &[u8], docs: &mut Vec<DocPos>, scratch: &mut Vec<u8>) -> Result<()> {
    docs.clear();
    scratch.clear();
    json::object(b, start(b)?, |k, s, _| {
        if k != b"docs" {
            return Ok(());
        }
        json::array(b, s, |s, e| {
            let mut d = DocPos { raw: (s as u32, e as u32), ..DocPos::default() };
            json::object(b, s, |k, s, e| {
                match k {
                    b"_index" => d.index = Span::of(b, s, e, scratch)?,
                    b"_id" => d.id = Span::of(b, s, e, scratch)?,
                    b"found" => d.found = b.get(s) == Some(&b't'),
                    b"_version" => d.version = int(b, s, e),
                    b"_source" => d.source = (s as u32, e as u32),
                    b"error" => d.error = (s as u32, e as u32),
                    _ => {}
                }
                Ok(())
            })?;
            docs.push(d);
            Ok(())
        })
        .map(drop)
    })?;
    Ok(())
}

/// The documents an `_mget` asked for. It borrows the response until the
/// client's next request.
#[derive(Clone, Copy)]
pub struct MgetResult<'a> {
    pub(crate) b: &'a [u8],
    pub(crate) scratch: &'a [u8],
    pub(crate) docs: &'a [DocPos],
}

impl<'a> MgetResult<'a> {
    /// How many documents were asked for.
    pub fn len(&self) -> usize {
        self.docs.len()
    }

    /// Whether none were.
    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    /// The `i`th document asked for.
    pub fn doc(&self, i: usize) -> Option<Doc<'a>> {
        self.docs.get(i).map(|d| self.make(d))
    }

    /// The documents, in the order asked for.
    pub fn docs(&self) -> impl ExactSizeIterator<Item = Doc<'a>> + '_ {
        self.docs.iter().map(|d| self.make(d))
    }

    /// The whole answer, as JSON.
    pub fn json(&self) -> &'a str {
        std::str::from_utf8(self.b).unwrap_or_default()
    }

    fn make(&self, d: &DocPos) -> Doc<'a> {
        Doc {
            index: d.index.get(self.b, self.scratch),
            id: d.id.get(self.b, self.scratch),
            found: d.found,
            version: d.version,
            source: raw(self.b, d.source),
            error: raw(self.b, d.error),
            raw: raw(self.b, d.raw),
        }
    }
}

impl std::fmt::Debug for MgetResult<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MgetResult").field("docs", &self.len()).finish_non_exhaustive()
    }
}

/// A document an `_mget` asked for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Doc<'a> {
    /// Its index.
    pub index: &'a str,
    /// Its id.
    pub id: &'a str,
    /// Whether it is there.
    pub found: bool,
    /// Its version, if found.
    pub version: i64,
    /// Its `_source`, as JSON; empty if not found.
    pub source: &'a str,
    /// Why it could not be read, as JSON, such as a missing index; empty if
    /// it could.
    pub error: &'a str,
    /// The whole entry, as JSON.
    pub raw: &'a str,
}

impl<'a> Doc<'a> {
    /// Its `_source`, to read typed values from without copying.
    pub fn json(&self) -> crate::Json<'a> {
        crate::Json::new(self.source)
    }
}

/// Searches for one `_msearch` request, gathered as the NDJSON the cluster
/// takes. Its buffer is kept when they are sent, so one reused allocates
/// only as the batches grow.
#[derive(Clone, Debug, Default)]
pub struct MultiSearch {
    pub(crate) buf: Vec<u8>,
    pub(crate) n: usize,
}

impl MultiSearch {
    /// No searches.
    pub fn new() -> Self {
        Self::default()
    }

    /// No searches, with room for `bytes`.
    pub fn with_capacity(bytes: usize) -> Self {
        MultiSearch { buf: Vec::with_capacity(bytes), n: 0 }
    }

    /// How many searches it holds.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// How many bytes they take.
    pub fn size(&self) -> usize {
        self.buf.len()
    }

    /// Empties it, keeping its buffer.
    pub fn clear(&mut self) {
        self.buf.clear();
        self.n = 0;
    }

    /// Adds a search of `index` (several separated by commas, or `""` for
    /// all) with `body`, the query DSL as JSON, or `""` for all documents.
    pub fn add(&mut self, index: &str, body: &str) -> &mut Self {
        let b = &mut self.buf;
        if index.is_empty() {
            b.extend_from_slice(b"{}\n");
        } else {
            b.extend_from_slice(b"{\"index\":");
            crate::value::json_string(b, index);
            b.extend_from_slice(b"}\n");
        }
        self.body(body);
        self
    }

    /// Adds a search with `header`, the JSON of its header line, such as
    /// `{"index":"books","routing":"r1"}`, and `body`.
    pub fn add_with(&mut self, header: &str, body: &str) -> &mut Self {
        self.line(if header.trim().is_empty() { "{}" } else { header });
        self.body(body);
        self
    }

    fn body(&mut self, body: &str) {
        self.line(if body.trim().is_empty() { "{}" } else { body });
        self.n += 1;
    }

    /// Appends JSON as one line: a line break can only be white space
    /// between JSON's tokens, so it is written as a space.
    fn line(&mut self, json: &str) {
        let b = &mut self.buf;
        let at = b.len();
        b.extend_from_slice(json.as_bytes());
        for c in b.get_mut(at..).unwrap_or_default() {
            if *c == b'\n' || *c == b'\r' {
                *c = b' ';
            }
        }
        b.push(b'\n');
    }

    /// The NDJSON gathered.
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }
}

/// Reads an `_msearch`'s answer: where each search's answer is; returns
/// how long it took.
pub(crate) fn msearch_ranges(b: &[u8], answers: &mut Vec<(u32, u32)>) -> Result<u64> {
    answers.clear();
    let mut took = 0;
    json::object(b, start(b)?, |k, s, e| {
        match k {
            b"took" => took = int(b, s, e).max(0) as u64,
            b"responses" => {
                json::array(b, s, |s, e| {
                    if b.get(s) != Some(&b'{') {
                        return Err(BAD);
                    }
                    answers.push((s as u32, e as u32));
                    Ok(())
                })?;
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(took)
}

/// The answers to an `_msearch`, one per search, in order. It borrows the
/// response until the client's next request.
pub struct MultiSearchResult<'a> {
    pub(crate) b: &'a [u8],
    pub(crate) took: u64,
    pub(crate) answers: &'a [(u32, u32)],
    pub(crate) hits: &'a mut Vec<HitPos>,
    pub(crate) scratch: &'a mut Vec<u8>,
}

impl MultiSearchResult<'_> {
    /// How long the searches took, in milliseconds.
    pub fn took(&self) -> u64 {
        self.took
    }

    /// How many answers there are.
    pub fn len(&self) -> usize {
        self.answers.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.answers.is_empty()
    }

    /// The `i`th search's answer, read now; it lives until the next call.
    /// A search that failed is its error.
    pub fn get(&mut self, i: usize) -> Result<SearchResult<'_>> {
        let &(s, e) = self.answers.get(i).ok_or(Error::Usage("no such search"))?;
        let b = self.b.get(s as usize..e as usize).ok_or(BAD)?;
        let mut status = 200u16;
        let mut failed = false;
        json::object(b, 0, |k, s, e| {
            match k {
                b"status" => status = u16::try_from(int(b, s, e)).unwrap_or(500),
                b"error" => failed = true,
                _ => {}
            }
            Ok(())
        })?;
        if failed || !(200..300).contains(&status) {
            return Err(crate::conn::refused(if (200..300).contains(&status) { 500 } else { status }, b));
        }
        let meta = SearchMeta::parse(b, self.hits, self.scratch)?;
        Ok(SearchResult { b, scratch: self.scratch, meta, hits: self.hits })
    }

    /// The whole answer, as JSON.
    pub fn json(&self) -> &str {
        std::str::from_utf8(self.b).unwrap_or_default()
    }
}

impl std::fmt::Debug for MultiSearchResult<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiSearchResult").field("answers", &self.len()).finish_non_exhaustive()
    }
}

/// Calls `f` with the host and port of each node `GET /_nodes/http` lists,
/// from `publish_address`: `ip:port`, `name/ip:port` or `[v6]:port`.
pub(crate) fn publish_addresses(b: &[u8], mut f: impl FnMut(&str, u16)) -> Result<()> {
    json::object(b, start(b)?, |k, s, _| {
        if k != b"nodes" || b.get(s) != Some(&b'{') {
            return Ok(());
        }
        json::object(b, s, |_, s, _| {
            if b.get(s) != Some(&b'{') {
                return Ok(());
            }
            json::object(b, s, |k, s, _| {
                if k != b"http" || b.get(s) != Some(&b'{') {
                    return Ok(());
                }
                json::object(b, s, |k, s, e| {
                    if k == b"publish_address" {
                        if let Some((host, port)) = b.get(s + 1..e.saturating_sub(1)).and_then(parse_address) {
                            f(host, port);
                        }
                    }
                    Ok(())
                })
                .map(drop)
            })
            .map(drop)
        })
        .map(drop)
    })?;
    Ok(())
}

/// The host and port of a publish address.
fn parse_address(a: &[u8]) -> Option<(&str, u16)> {
    let a = std::str::from_utf8(a).ok()?;
    if a.contains('\\') || a.contains('"') {
        return None;
    }
    let a = a.rsplit('/').next()?;
    let (host, port) = a.rsplit_once(':')?;
    let port = port.parse().ok()?;
    let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
    (!host.is_empty()).then_some((host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses() {
        assert_eq!(parse_address(b"10.0.0.1:9200"), Some(("10.0.0.1", 9200)));
        assert_eq!(parse_address(b"es1/10.0.0.1:9201"), Some(("10.0.0.1", 9201)));
        assert_eq!(parse_address(b"[::1]:9200"), Some(("::1", 9200)));
        assert_eq!(parse_address(b"h/[fe80::1]:1"), Some(("fe80::1", 1)));
        for bad in [&b""[..], b":9200", b"h", b"h:x", b"h:99999", b"a\\b:1", b"\xff:1"] {
            assert_eq!(parse_address(bad), None, "{bad:?}");
        }
        let b = br#"{"nodes":{"a":{"http":{"publish_address":"x/1.2.3.4:5"}},"b":{"http":{}},"c":5}}"#;
        let mut seen = Vec::new();
        publish_addresses(b, |h, p| seen.push((h.to_owned(), p))).unwrap();
        assert_eq!(seen, [("1.2.3.4".to_owned(), 5)]);
    }

    #[test]
    fn search() {
        let b = br#"{"took":3,"timed_out":false,"_scroll_id":"abc","hits":{"total":{"value":2,"relation":"eq"},"max_score":1.5,"hits":[{"_index":"i","_id":"a\"1","_score":1.5,"_source":{"x":1}},{"_index":"i","_id":"b","_score":null}]},"aggregations":{"n":{"value":2}}}"#;
        let (mut hits, mut scratch) = (Vec::new(), Vec::new());
        let meta = SearchMeta::parse(b, &mut hits, &mut scratch).unwrap();
        let r = SearchResult { b, scratch: &scratch, meta, hits: &hits };
        assert_eq!((r.took(), r.total(), r.total_relation(), r.max_score()), (3, 2, "eq", Some(1.5)));
        assert_eq!((r.scroll_id(), r.aggregations()), ("abc", r#"{"n":{"value":2}}"#));
        let h: Vec<_> = r.hits().collect();
        assert_eq!((h[0].id, h[0].source, h[0].score), ("a\"1", r#"{"x":1}"#, Some(1.5)));
        assert_eq!((h[1].id, h[1].source, h[1].score), ("b", "", None));
        let b = br#"{"hits":{"total":7,"hits":[]}}"#;
        assert_eq!(SearchMeta::parse(b, &mut hits, &mut scratch).unwrap().total, 7);
    }

    #[test]
    fn bulk() {
        let mut bulk = Bulk::new();
        bulk.index("i", "1", "{\"a\":\n1}").update("i", "2", "{\"b\":2}").delete("i", "3").create("i", "", "{}");
        assert_eq!(bulk.len(), 4);
        assert_eq!(
            std::str::from_utf8(bulk.as_bytes()).unwrap(),
            "{\"index\":{\"_index\":\"i\",\"_id\":\"1\"}}\n{\"a\": 1}\n{\"update\":{\"_index\":\"i\",\"_id\":\"2\"}}\n{\"doc\":{\"b\":2}}\n{\"delete\":{\"_index\":\"i\",\"_id\":\"3\"}}\n{\"create\":{\"_index\":\"i\"}}\n{}\n"
        );
        let b = br#"{"took":5,"errors":true,"items":[{"index":{"_index":"i","_id":"1","_version":1,"result":"created","status":201}},{"create":{"_index":"i","_id":"2","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}"#;
        let (mut items, mut scratch) = (Vec::new(), Vec::new());
        let meta = BulkMeta::parse(b, &mut items, &mut scratch).unwrap();
        let r = BulkResult { b, scratch: &scratch, meta, items: &items };
        assert!(r.errors());
        let a = r.item(0).unwrap();
        assert_eq!(
            (a.action, a.id, a.status, a.result, a.version, a.failed()),
            ("index", "1", 201, "created", 1, false)
        );
        let c = r.item(1).unwrap();
        assert_eq!(
            (c.action, c.status, c.error, c.failed()),
            ("create", 409, r#"{"type":"version_conflict_engine_exception"}"#, true)
        );
    }

    #[test]
    fn documents() {
        let b = br#"{"_index":"i","_id":"x","_version":2,"result":"updated","_seq_no":5,"_primary_term":1}"#;
        let mut scratch = Vec::new();
        let m = WriteMeta::parse(b, &mut scratch).unwrap();
        let w = m.get(b, &scratch);
        assert_eq!((w.index, w.id, w.result, w.version, w.seq_no, w.primary_term), ("i", "x", "updated", 2, 5, 1));
        assert_eq!(get_source(br#"{"found":true,"_source":{"a":1}}"#).unwrap(), Some((24, 31)));
        assert_eq!(get_source(br#"{"found":false}"#).unwrap(), None);
        let i = Info::parse(br#"{"name":"n","version":{"number":"2.18.0","distribution":"opensearch"}}"#).unwrap();
        assert!(i.is_opensearch());
        assert_eq!(count(br#"{"count":12,"_shards":{}}"#).unwrap(), 12);
        assert!(start(b"[1]").is_err());
    }
}
