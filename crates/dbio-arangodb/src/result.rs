//! What the server answers, read where it lies, and the options requests
//! take.

use crate::error::{Error, Result};
use crate::json;
use crate::vpack;
use std::time::Duration;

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

    pub(crate) fn get<'a>(self, b: &'a [u8], scratch: &'a [u8]) -> &'a str {
        let from = if self.scratch { scratch } else { b };
        from.get(self.s as usize..self.e as usize).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()
    }
}

/// A range of the response, as text.
pub(crate) fn raw(b: &[u8], (s, e): (u32, u32)) -> &str {
    b.get(s as usize..e as usize).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()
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

/// A document's identity after a write. It borrows the response until the
/// client's next request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meta<'a> {
    /// Its key.
    pub key: &'a str,
    /// Its id, `collection/key`.
    pub id: &'a str,
    /// Its revision.
    pub rev: &'a str,
    /// The document as written, as JSON, if [`WriteOptions::return_new`]
    /// asked for it; empty otherwise.
    pub new: &'a str,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct MetaPos {
    key: Span,
    id: Span,
    rev: Span,
    new: (u32, u32),
    /// `new` is in the scratch buffer.
    new_json: bool,
}

impl MetaPos {
    pub(crate) fn parse(b: &[u8], scratch: &mut Vec<u8>) -> Result<MetaPos> {
        scratch.clear();
        let mut m = MetaPos::default();
        json::object(b, start(b)?, |k, s, e| {
            match k {
                b"_key" => m.key = Span::of(b, s, e, scratch)?,
                b"_id" => m.id = Span::of(b, s, e, scratch)?,
                b"_rev" => m.rev = Span::of(b, s, e, scratch)?,
                b"new" => m.new = (s as u32, e as u32),
                _ => {}
            }
            Ok(())
        })?;
        Ok(m)
    }

    /// Reads a write's answer sent as VelocyPack: the strings where they
    /// lie, the document written (`new`) as JSON into `scratch`.
    pub(crate) fn parse_vpack(b: &[u8], scratch: &mut Vec<u8>) -> Result<MetaPos> {
        scratch.clear();
        let mut m = MetaPos { new_json: true, ..MetaPos::default() };
        if !vpack::is_object(b, 0) {
            return Err(BAD);
        }
        let mut it = vpack::items(b, 0)?;
        while let Some(k) = it.next() {
            let (k, _) = k?;
            let key = vpack::str_at(b, k)?;
            let (v, ve) = it.next().ok_or(BAD)??;
            let span = |b: &[u8]| -> Result<Span> {
                Ok(match vpack::scalar(b, v)? {
                    vpack::Scalar::Str(t) => Span { scratch: false, s: (ve - t.len()) as u32, e: ve as u32 },
                    _ => Span::default(),
                })
            };
            match key {
                b"_key" => m.key = span(b)?,
                b"_id" => m.id = span(b)?,
                b"_rev" => m.rev = span(b)?,
                b"new" => {
                    vpack::json(b, v, scratch)?;
                    m.new = (0, scratch.len() as u32);
                }
                _ => {}
            }
        }
        Ok(m)
    }

    pub(crate) fn get<'a>(&self, b: &'a [u8], scratch: &'a [u8]) -> Meta<'a> {
        Meta {
            key: self.key.get(b, scratch),
            id: self.id.get(b, scratch),
            rev: self.rev.get(b, scratch),
            new: raw(if self.new_json { scratch } else { b }, self.new),
        }
    }
}

/// A document read. It borrows the response until the client's next
/// request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Document<'a> {
    /// The whole document, as JSON, `_key`, `_id` and `_rev` included.
    pub json: &'a str,
    /// Its revision.
    pub rev: &'a str,
}

/// Options for a document write.
#[derive(Clone, Copy, Debug, Default)]
pub struct WriteOptions<'a> {
    /// If not empty, the write fails ([`Error::is_precondition_failed`])
    /// unless the document's revision is this one.
    pub if_match: &'a str,
    /// Waits for the write to reach the disk.
    pub wait_for_sync: bool,
    /// Returns the document as written, in [`Meta::new`].
    pub return_new: bool,
}

/// Options for a new collection.
#[derive(Clone, Copy, Debug, Default)]
pub struct CollectionOptions {
    /// An edge collection, whose documents have `_from` and `_to`.
    pub edge: bool,
    /// Every write waits for the disk.
    pub wait_for_sync: bool,
}

/// A collection.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CollectionInfo {
    /// Its name.
    pub name: String,
    /// Its id.
    pub id: String,
    /// 2 for documents, 3 for edges.
    pub kind: u8,
    /// Whether it is a system collection.
    pub is_system: bool,
}

impl CollectionInfo {
    /// Whether it is an edge collection.
    pub fn is_edge(&self) -> bool {
        self.kind == 3
    }

    pub(crate) fn parse_list(b: &[u8]) -> Result<Vec<CollectionInfo>> {
        let mut out = Vec::new();
        json::object(b, start(b)?, |k, s, _| {
            if k == b"result" {
                json::array(b, s, |s, _| {
                    let mut c = CollectionInfo::default();
                    json::object(b, s, |k, s, e| {
                        match k {
                            b"name" => json::set_str(b, s, e, &mut c.name)?,
                            b"id" => json::set_str(b, s, e, &mut c.id)?,
                            b"type" => c.kind = b.get(s..e).and_then(json::int).unwrap_or(0) as u8,
                            b"isSystem" => c.is_system = b.get(s) == Some(&b't'),
                            _ => {}
                        }
                        Ok(())
                    })?;
                    out.push(c);
                    Ok(())
                })?;
            }
            Ok(())
        })?;
        Ok(out)
    }
}

/// The strings of a response's `result` list.
pub(crate) fn string_list(b: &[u8]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    json::object(b, start(b)?, |k, s, _| {
        if k == b"result" {
            json::array(b, s, |s, e| {
                let mut v = String::new();
                json::set_str(b, s, e, &mut v)?;
                out.push(v);
                Ok(())
            })?;
        }
        Ok(())
    })?;
    Ok(out)
}

/// A named graph's edge collection and the vertex collections its edges
/// join.
#[derive(Clone, Copy, Debug, Default)]
pub struct EdgeDefinition<'a> {
    /// The edge collection.
    pub collection: &'a str,
    /// The collections its edges start from.
    pub from: &'a [&'a str],
    /// The collections its edges end at.
    pub to: &'a [&'a str],
}

// ---- queries ------------------------------------------------------------------

/// Options for a query.
#[derive(Clone, Copy, Debug, Default)]
pub struct QueryOptions {
    /// How many results a batch holds; 0 leaves the client's or the
    /// server's.
    pub batch_size: u32,
    /// Asks for the number of results, which `Cursor::count` returns.
    pub count: bool,
    /// Asks for the number of results before the last `LIMIT`, in the
    /// statistics.
    pub full_count: bool,
    /// Runs the query as a streaming cursor: results are computed as they
    /// are fetched, not all up front.
    pub stream: bool,
    /// If not zero, the server stops the query after it.
    pub max_runtime: Duration,
    /// If not zero, bounds the query's memory on the server, in bytes.
    pub memory_limit: u64,
    /// If not zero, how long the server keeps the cursor between batches.
    pub ttl: Duration,
}

/// What a batch of a query's results says.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Batch {
    pub(crate) more: bool,
    pub(crate) count: Option<u64>,
    pub(crate) extra: (u32, u32),
}

impl Batch {
    /// Reads a batch: its results' positions into `rows` and its cursor's
    /// id into `id`.
    pub(crate) fn parse(b: &[u8], rows: &mut Vec<(u32, u32)>, id: &mut String) -> Result<Batch> {
        rows.clear();
        id.clear();
        let mut m = Batch::default();
        json::object_scan(b, start(b)?, |k, s| {
            // The results are found in the pass that scans them.
            if k == b"result" && b.get(s) == Some(&b'[') {
                return json::array(b, s, |s, e| {
                    rows.push((s as u32, e as u32));
                    Ok(())
                });
            }
            let e = json::value_end(b, s)?;
            match k {
                b"result" => return Err(Error::Protocol("results that are not an array")),
                b"hasMore" => m.more = b.get(s) == Some(&b't'),
                b"id" if b.get(s) == Some(&b'"') => json::set_str(b, s, e, id)?,
                b"count" => m.count = b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok()),
                b"extra" => m.extra = (s as u32, e as u32),
                _ => {}
            }
            Ok(e)
        })?;
        if m.more && id.is_empty() {
            return Err(Error::Protocol("more results, but no cursor"));
        }
        Ok(m)
    }
}

impl Batch {
    /// Reads a batch sent as VelocyPack: its results' positions into
    /// `rows`, its cursor's id into `id`; its `extra` is where it lies, in
    /// `extra.0`, written as JSON only when asked for.
    pub(crate) fn parse_vpack(b: &[u8], rows: &mut Vec<(u32, u32)>, id: &mut String) -> Result<Batch> {
        rows.clear();
        id.clear();
        let mut m = Batch::default();
        if !vpack::is_object(b, 0) {
            return Err(BAD);
        }
        let mut it = vpack::items(b, 0)?;
        while let Some(k) = it.next() {
            let (k, _) = k?;
            let key = vpack::str_at(b, k)?;
            let (v, _) = it.next().ok_or(BAD)??;
            match key {
                b"result" => {
                    for r in vpack::items(b, v)? {
                        let (s, e) = r?;
                        rows.push((s as u32, e as u32));
                    }
                }
                b"hasMore" => m.more = b.get(v) == Some(&0x1a),
                b"id" => {
                    if let vpack::Scalar::Str(s) = vpack::scalar(b, v)? {
                        id.push_str(std::str::from_utf8(s).map_err(|_| BAD)?);
                    }
                }
                b"count" => {
                    if let vpack::Scalar::Int(n) = vpack::scalar(b, v)? {
                        m.count = u64::try_from(n).ok();
                    }
                }
                b"extra" => m.extra = (v as u32, 1),
                _ => {}
            }
        }
        if m.more && id.is_empty() {
            return Err(Error::Protocol("more results, but no cursor"));
        }
        Ok(m)
    }
}

/// The server's version, from `/_api/version`.
pub(crate) fn version(b: &[u8]) -> Result<String> {
    let mut v = String::new();
    json::object(b, start(b)?, |k, s, e| {
        if k == b"version" && b.get(s) == Some(&b'"') {
            json::set_str(b, s, e, &mut v)?;
        }
        Ok(())
    })?;
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses() {
        let b = br#"{"_id":"c/k\"1","_key":"k\"1","_rev":"_abc","new":{"a":1}}"#;
        let mut scratch = Vec::new();
        let m = MetaPos::parse(b, &mut scratch).unwrap().get(b, &scratch);
        assert_eq!((m.key, m.id, m.rev, m.new), ("k\"1", "c/k\"1", "_abc", r#"{"a":1}"#));
        let b = br#"{"result":[1,{"a":[2]},"x"],"hasMore":true,"id":"123","count":9,"extra":{"stats":{}}}"#;
        let (mut rows, mut id) = (Vec::new(), String::new());
        let batch = Batch::parse(b, &mut rows, &mut id).unwrap();
        assert_eq!((rows.len(), id.as_str(), batch.more, batch.count), (3, "123", true, Some(9)));
        assert_eq!(raw(b, batch.extra), r#"{"stats":{}}"#);
        assert!(Batch::parse(br#"{"result":[],"hasMore":true}"#, &mut rows, &mut id).is_err());
        let l = CollectionInfo::parse_list(br#"{"result":[{"name":"e","id":"1","type":3,"isSystem":false}]}"#).unwrap();
        assert!(l[0].is_edge());
        assert_eq!(string_list(br#"{"result":["_system","shop"]}"#).unwrap(), ["_system", "shop"]);
        assert_eq!(version(br#"{"server":"arango","version":"3.12.4"}"#).unwrap(), "3.12.4");
    }
}

/// The collections a transaction locks, and how it runs.
#[derive(Clone, Copy, Debug, Default)]
pub struct TransactionOptions<'a> {
    /// Collections it reads.
    pub read: &'a [&'a str],
    /// Collections it writes.
    pub write: &'a [&'a str],
    /// Collections it writes alone, no other writer at the same time.
    pub exclusive: &'a [&'a str],
    /// Its commit waits for the disk.
    pub wait_for_sync: bool,
    /// Lets it read collections not named in `read`.
    pub allow_implicit: bool,
    /// How long it waits for its locks; `None` leaves it to the server.
    pub lock_timeout: Option<Duration>,
    /// The most it may write, in bytes; 0 leaves it to the server.
    pub max_size: u64,
}

/// What a request on many documents at once answers: a JSON array with
/// one entry per document, in order, each its metadata or its error. It
/// borrows the response until the client's next request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Batched<'a> {
    /// The response's array.
    pub json: &'a str,
    /// How many documents failed: their entries have `"error":true`,
    /// `errorNum` and `errorMessage`.
    pub errors: usize,
}

impl<'a> Batched<'a> {
    pub(crate) fn parse(b: &'a [u8]) -> Result<Self> {
        let s = json::ws(b, 0);
        if b.get(s) != Some(&b'[') {
            return Err(BAD);
        }
        let mut errors = 0;
        json::array(b, s, |s, _| {
            if b.get(s) == Some(&b'{') {
                json::object(b, s, |k, s, _| {
                    if k == b"error" && b.get(s) == Some(&b't') {
                        errors += 1;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
        let json = std::str::from_utf8(b).map_err(|_| BAD)?.trim();
        Ok(Batched { json, errors })
    }
}

/// What a document that is already there does to an import.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnDuplicate {
    /// It fails that document (the default).
    #[default]
    Error,
    /// The new one replaces it.
    Replace,
    /// The new one's attributes are merged into it.
    Update,
    /// The new one is skipped.
    Ignore,
}

/// Options for [`Conn::import`](crate::Conn::import).
#[derive(Clone, Copy, Debug, Default)]
pub struct ImportOptions {
    /// What a document whose key is already there does.
    pub on_duplicate: OnDuplicate,
    /// Empties the collection first.
    pub overwrite: bool,
    /// Imports nothing if any document fails.
    pub complete: bool,
    /// Waits for the disk.
    pub wait_for_sync: bool,
}

/// How an import went.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImportStats {
    /// Documents made.
    pub created: u64,
    /// Documents that failed.
    pub errors: u64,
    /// Empty lines.
    pub empty: u64,
    /// Documents that replaced or updated one already there.
    pub updated: u64,
    /// Documents skipped as already there.
    pub ignored: u64,
}

impl ImportStats {
    pub(crate) fn parse(b: &[u8]) -> Result<Self> {
        let mut st = ImportStats::default();
        json::object(b, start(b)?, |k, s, e| {
            let n = || b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok()).unwrap_or(0);
            match k {
                b"created" => st.created = n(),
                b"errors" => st.errors = n(),
                b"empty" => st.empty = n(),
                b"updated" => st.updated = n(),
                b"ignored" => st.ignored = n(),
                _ => {}
            }
            Ok(())
        })?;
        Ok(st)
    }
}

/// A view.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ViewInfo {
    /// Its name.
    pub name: String,
    /// Its id.
    pub id: String,
    /// `arangosearch` or `search-alias`.
    pub kind: String,
}

impl ViewInfo {
    pub(crate) fn parse_list(b: &[u8]) -> Result<Vec<ViewInfo>> {
        let mut out = Vec::new();
        json::object(b, start(b)?, |k, s, _| {
            if k == b"result" && b.get(s) == Some(&b'[') {
                json::array(b, s, |s, _| {
                    let mut v = ViewInfo::default();
                    json::object(b, s, |k, s, e| {
                        match k {
                            b"name" => json::set_str(b, s, e, &mut v.name)?,
                            b"id" => json::set_str(b, s, e, &mut v.id)?,
                            b"type" => json::set_str(b, s, e, &mut v.kind)?,
                            _ => {}
                        }
                        Ok(())
                    })?;
                    out.push(v);
                    Ok(())
                })?;
            }
            Ok(())
        })?;
        Ok(out)
    }
}
