//! What the server answers, read where it lies, and the options requests
//! take.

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

/// The JSON value at `b[s..e]` as text.
fn text(b: &[u8], s: usize, e: usize) -> &str {
    b.get(s..e).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()
}

/// Checks the value at `b[s..e]` is an array of numbers.
fn numbers(b: &[u8], s: usize) -> Result<()> {
    json::array(b, s, |s, e| match b.get(s) {
        Some(b'-' | b'0'..=b'9') if json::float(b.get(s..e).unwrap_or_default()).is_some() => Ok(()),
        _ => Err(BAD),
    })
    .map(drop)
}

// ---- objects --------------------------------------------------------------------

/// An object to write: its class, id, properties and vectors. Properties
/// are a JSON object as text, so any JSON writer will do.
#[derive(Clone, Copy, Debug, Default)]
pub struct Object<'a> {
    /// The class.
    pub class: &'a str,
    /// A UUID; empty has Weaviate make one up, where it may.
    pub id: &'a str,
    /// The properties, a JSON object, or empty for none.
    pub properties: &'a str,
    /// The object's vector, if its class has one unnamed; empty for none.
    pub vector: &'a [f32],
    /// Named vectors, a JSON object such as `{"title":[0.1,0.2]}`, or
    /// empty for none.
    pub vectors: &'a str,
    /// The tenant, for a class with multi-tenancy; empty for none.
    pub tenant: &'a str,
}

impl Object<'_> {
    /// Writes the object as Weaviate's JSON.
    pub(crate) fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        crate::filter::check_name(self.class)?;
        if !self.id.is_empty() {
            crate::filter::check_uuid(self.id)?;
        }
        out.extend_from_slice(b"{\"class\":");
        crate::value::json_string(out, self.class);
        if !self.id.is_empty() {
            out.extend_from_slice(b",\"id\":");
            crate::value::json_string(out, self.id);
        }
        let props = self.properties.trim();
        if !props.is_empty() {
            if !props.starts_with('{') {
                return Err(Error::Usage("properties are a JSON object"));
            }
            out.extend_from_slice(b",\"properties\":");
            out.extend_from_slice(props.as_bytes());
        }
        if !self.vector.is_empty() {
            out.extend_from_slice(b",\"vector\":");
            floats(out, self.vector)?;
        }
        let vectors = self.vectors.trim();
        if !vectors.is_empty() {
            if !vectors.starts_with('{') {
                return Err(Error::Usage("named vectors are a JSON object"));
            }
            out.extend_from_slice(b",\"vectors\":");
            out.extend_from_slice(vectors.as_bytes());
        }
        if !self.tenant.is_empty() {
            out.extend_from_slice(b",\"tenant\":");
            crate::value::json_string(out, self.tenant);
        }
        out.push(b'}');
        Ok(())
    }
}

/// Appends a vector as a JSON array; NaN and the infinities are refused.
pub(crate) fn floats(out: &mut Vec<u8>, v: &[f32]) -> Result<()> {
    use std::io::Write;
    out.push(b'[');
    for (i, f) in v.iter().enumerate() {
        if !f.is_finite() {
            return Err(Error::Usage("a vector holds NaN or an infinity"));
        }
        if i > 0 {
            out.push(b',');
        }
        let _ = write!(out, "{f:?}");
    }
    out.push(b']');
    Ok(())
}

/// A vector as the server sent it, read as it is iterated.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Vector<'a> {
    raw: &'a str,
}

impl<'a> Vector<'a> {
    pub(crate) fn from_raw(raw: &'a str) -> Self {
        Vector { raw }
    }

    /// The vector's JSON, such as `[0.1,0.2]`; empty if there was none.
    pub fn json(&self) -> &'a str {
        self.raw
    }

    /// Whether there was none, or it is empty.
    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    /// The numbers, read as they are taken.
    pub fn iter(&self) -> impl Iterator<Item = f32> + 'a {
        let inner = self.raw.trim().strip_prefix('[').and_then(|r| r.strip_suffix(']')).unwrap_or_default();
        inner.split(',').filter(|s| !s.trim().is_empty()).map(|s| s.trim().parse().unwrap_or(f32::NAN))
    }

    /// Copies the numbers into `out`, emptied first.
    pub fn read_into(&self, out: &mut Vec<f32>) {
        out.clear();
        out.extend(self.iter());
    }
}

impl std::fmt::Debug for Vector<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.raw)
    }
}

/// An object as stored, borrowed from the response until the client's next
/// request.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stored<'a> {
    /// The class.
    pub class: &'a str,
    /// The id.
    pub id: &'a str,
    /// The properties, a JSON object; empty if there were none.
    pub properties: &'a str,
    /// The vector, if asked for and there is one.
    pub vector: Vector<'a>,
    /// The named vectors, a JSON object, if asked for; empty if none.
    pub vectors: &'a str,
    /// The tenant; empty if none.
    pub tenant: &'a str,
    /// When the object was made and last changed, in milliseconds since
    /// 1970.
    pub created: i64,
    /// When it was last changed.
    pub updated: i64,
    /// The whole object, as JSON.
    pub json: &'a str,
}

/// Reads an object the server answered with; strings with escapes go into
/// `scratch`.
pub(crate) fn stored<'a>(b: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<Stored<'a>> {
    scratch.clear();
    let at = start(b)?;
    let (mut class, mut id, mut tenant) = (Span::default(), Span::default(), Span::default());
    let mut props = (0, 0);
    let mut vector = (0, 0);
    let mut vectors = (0, 0);
    let (mut created, mut updated) = (0, 0);
    let end = json::object(b, at, |k, s, e| {
        match k {
            b"class" => class = Span::of(b, s, e, scratch)?,
            b"id" => id = Span::of(b, s, e, scratch)?,
            b"tenant" => tenant = Span::of(b, s, e, scratch)?,
            b"properties" if b.get(s) == Some(&b'{') => props = (s, e),
            b"vector" if b.get(s) == Some(&b'[') => {
                numbers(b, s)?;
                vector = (s, e);
            }
            b"vectors" if b.get(s) == Some(&b'{') => vectors = (s, e),
            b"creationTimeUnix" => created = b.get(s..e).and_then(json::int).unwrap_or(0),
            b"lastUpdateTimeUnix" => updated = b.get(s..e).and_then(json::int).unwrap_or(0),
            _ => {}
        }
        Ok(())
    })?;
    let scratch: &'a [u8] = scratch;
    Ok(Stored {
        class: class.get(b, scratch),
        id: id.get(b, scratch),
        tenant: tenant.get(b, scratch),
        properties: text(b, props.0, props.1),
        vector: Vector { raw: text(b, vector.0, vector.1) },
        vectors: text(b, vectors.0, vectors.1),
        created,
        updated,
        json: text(b, at, end),
    })
}

/// The server's version and modules.
#[derive(Clone, Copy, Debug, Default)]
pub struct Meta<'a> {
    /// Its version, such as `1.28.4`.
    pub version: &'a str,
    /// Its host name.
    pub hostname: &'a str,
    /// Its modules, a JSON object.
    pub modules: &'a str,
}

pub(crate) fn meta<'a>(b: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<Meta<'a>> {
    scratch.clear();
    let (mut version, mut hostname, mut modules) = (Span::default(), Span::default(), (0, 0));
    json::object(b, start(b)?, |k, s, e| {
        match k {
            b"version" => version = Span::of(b, s, e, scratch)?,
            b"hostname" => hostname = Span::of(b, s, e, scratch)?,
            b"modules" => modules = (s, e),
            _ => {}
        }
        Ok(())
    })?;
    let scratch: &'a [u8] = scratch;
    Ok(Meta {
        version: version.get(b, scratch),
        hostname: hostname.get(b, scratch),
        modules: text(b, modules.0, modules.1),
    })
}

// ---- batches --------------------------------------------------------------------

/// Objects to write in one request, kept as JSON in a buffer that is
/// reused: emptied by [`crate::Conn::batch_create`], its capacity kept.
#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub(crate) body: Vec<u8>,
    pub(crate) n: usize,
}

impl Batch {
    /// An empty batch.
    pub fn new() -> Self {
        Batch::default()
    }

    /// An empty batch whose buffer holds `bytes` before it grows.
    pub fn with_capacity(bytes: usize) -> Self {
        Batch { body: Vec::with_capacity(bytes), n: 0 }
    }

    /// Adds an object. A bad object is refused and leaves the batch as it
    /// was.
    pub fn add(&mut self, obj: &Object<'_>) -> Result<()> {
        let at = self.body.len();
        if self.n == 0 {
            self.body.clear();
            self.body.extend_from_slice(b"{\"objects\":[");
        } else {
            self.body.push(b',');
        }
        if let Err(e) = obj.write(&mut self.body) {
            self.body.truncate(if self.n == 0 { 0 } else { at });
            return Err(e);
        }
        self.n += 1;
        Ok(())
    }

    /// How many objects it holds.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Empties it, keeping its buffer.
    pub fn clear(&mut self) {
        self.body.clear();
        self.n = 0;
    }
}

/// Where a batch's object is in the response.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ItemPos {
    id: Span,
    /// The first error's message, if it failed.
    error: Span,
    failed: bool,
}

/// What a batch did, each object in the order it was added. It borrows the
/// response until the client's next request.
pub struct BatchResult<'a> {
    pub(crate) page: &'a [u8],
    pub(crate) scratch: &'a [u8],
    pub(crate) items: &'a [ItemPos],
}

/// One object of a batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BatchItem<'a> {
    /// Its id: as sent, or the one Weaviate made up.
    pub id: &'a str,
    /// Why it failed: the first of Weaviate's messages; empty if it did not.
    pub error: &'a str,
    /// Whether it failed.
    pub failed: bool,
}

impl<'a> BatchResult<'a> {
    /// How many objects there were.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether there were none.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// How many failed.
    pub fn failed(&self) -> usize {
        self.items.iter().filter(|i| i.failed).count()
    }

    /// The `i`th object.
    pub fn item(&self, i: usize) -> Option<BatchItem<'a>> {
        self.items.get(i).map(|p| self.read(p))
    }

    /// Each object.
    pub fn items(&self) -> impl Iterator<Item = BatchItem<'a>> + '_ {
        self.items.iter().map(|p| self.read(p))
    }

    fn read(&self, p: &ItemPos) -> BatchItem<'a> {
        BatchItem {
            id: p.id.get(self.page, self.scratch),
            error: p.error.get(self.page, self.scratch),
            failed: p.failed,
        }
    }
}

impl std::fmt::Debug for BatchResult<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.items()).finish()
    }
}

/// Reads a batch's response, an array with an entry per object.
pub(crate) fn batch_items(b: &[u8], items: &mut Vec<ItemPos>, scratch: &mut Vec<u8>, sent: usize) -> Result<()> {
    items.clear();
    scratch.clear();
    std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))?;
    json::array(b, json::ws(b, 0), |s, _| {
        let mut p = ItemPos::default();
        json::object(b, s, |k, s, e| {
            match k {
                b"id" => p.id = Span::of(b, s, e, scratch)?,
                b"result" if b.get(s) == Some(&b'{') => {
                    json::object(b, s, |k, s, e| {
                        match k {
                            b"status" => p.failed |= b.get(s..e) == Some(b"\"FAILED\""),
                            b"errors" if b.get(s) == Some(&b'{') => {
                                json::object(b, s, |k, s, _| {
                                    if k == b"error" && b.get(s) == Some(&b'[') {
                                        json::array(b, s, |s, _| {
                                            p.failed = true;
                                            if b.get(s) == Some(&b'{') && p.error.is_empty() {
                                                json::object(b, s, |k, s, e| {
                                                    if k == b"message" {
                                                        p.error = Span::of(b, s, e, scratch)?;
                                                    }
                                                    Ok(())
                                                })?;
                                            }
                                            Ok(())
                                        })?;
                                    }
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
        items.push(p);
        Ok(())
    })?;
    if items.len() != sent {
        return Err(Error::Protocol("a batch's results do not match its objects"));
    }
    Ok(())
}

/// Reads a batch delete's `results`: how many objects matched and how many
/// failed.
pub(crate) fn delete_results(b: &[u8]) -> Result<(u64, u64)> {
    let (mut matched, mut failed) = (0, 0);
    json::object(b, start(b)?, |k, s, _| {
        if k == b"results" && b.get(s) == Some(&b'{') {
            json::object(b, s, |k, s, e| {
                let n = b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok());
                match k {
                    b"matches" => matched = n.ok_or(BAD)?,
                    b"failed" => failed = n.ok_or(BAD)?,
                    _ => {}
                }
                Ok(())
            })?;
        }
        Ok(())
    })?;
    Ok((matched, failed))
}

// ---- GraphQL --------------------------------------------------------------------

/// The `data` of a GraphQL answer, or its errors as an error.
pub(crate) fn graphql_data(b: &[u8]) -> Result<(usize, usize)> {
    let mut data = None;
    let mut errors = None;
    json::object(b, start(b)?, |k, s, e| {
        match k {
            b"data" => data = Some((s, e)),
            b"errors" if b.get(s) == Some(&b'[') => errors = Some(s),
            _ => {}
        }
        Ok(())
    })?;
    if let Some(at) = errors {
        let mut msg = String::new();
        let mut any = false;
        json::array(b, at, |s, _| {
            if b.get(s) == Some(&b'{') {
                json::object(b, s, |k, s, e| {
                    if k == b"message" && b.get(s) == Some(&b'"') {
                        let mut m = String::new();
                        json::set_str(b, s, e, &mut m)?;
                        if !msg.is_empty() {
                            msg.push_str("; ");
                        }
                        msg.push_str(&m);
                    }
                    Ok(())
                })?;
            }
            any = true;
            Ok(())
        })?;
        if any {
            let message = crate::error::server_text::<4000>(msg.as_bytes());
            return Err(Error::Db(Box::new(crate::error::DbError { status: 200, message, graphql: true, code: 0 })));
        }
    }
    data.ok_or(Error::Protocol("a GraphQL answer with no data"))
}

/// Finds `{"<outer>":{"<class>":[...]}}` in a GraphQL answer's data: the
/// array's start, or `None` if it is not there.
pub(crate) fn class_array(b: &[u8], (s, _): (usize, usize), outer: &[u8], class: &[u8]) -> Result<Option<usize>> {
    if b.get(s) != Some(&b'{') {
        return Ok(None);
    }
    let mut found = None;
    json::object(b, s, |k, s, _| {
        if k == outer && b.get(s) == Some(&b'{') {
            json::object(b, s, |k, s, _| {
                if k == class && b.get(s) == Some(&b'[') {
                    found = Some(s);
                }
                Ok(())
            })?;
        }
        Ok(())
    })?;
    Ok(found)
}

/// Reads an aggregate's `meta.count`.
pub(crate) fn count(b: &[u8], data: (usize, usize), class: &[u8]) -> Result<u64> {
    let Some(at) = class_array(b, data, b"Aggregate", class)? else { return Ok(0) };
    let mut n = None;
    json::array(b, at, |s, _| {
        if n.is_none() && b.get(s) == Some(&b'{') {
            json::object(b, s, |k, s, _| {
                if k == b"meta" && b.get(s) == Some(&b'{') {
                    json::object(b, s, |k, s, e| {
                        if k == b"count" {
                            n = b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok());
                        }
                        Ok(())
                    })?;
                }
                Ok(())
            })?;
        }
        Ok(())
    })?;
    Ok(n.unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses() {
        let b = br#"{"class":"Book","creationTimeUnix":17,"id":"00000000-0000-0000-0000-000000000001","lastUpdateTimeUnix":18,"properties":{"n":3,"title":"rust \u00e9"},"vector":[0.1,-2e-3,3],"vectorWeights":null}"#;
        let mut scratch = Vec::new();
        let s = stored(b, &mut scratch).unwrap();
        assert_eq!((s.class, s.id, s.created, s.updated), ("Book", "00000000-0000-0000-0000-000000000001", 17, 18));
        assert_eq!(s.properties, r#"{"n":3,"title":"rust \u00e9"}"#);
        assert_eq!(s.vector.iter().collect::<Vec<_>>(), [0.1, -0.002, 3.0]);
        assert!(stored(br#"{"vector":[1,"x"]}"#, &mut scratch).is_err());

        let b = br#"[{"id":"a","result":{"status":"SUCCESS"}},{"id":"b\"","result":{"errors":{"error":[{"message":"bad \"n\""},{"message":"2"}]},"status":"FAILED"}}]"#;
        let (mut items, mut scratch) = (Vec::new(), Vec::new());
        batch_items(b, &mut items, &mut scratch, 2).unwrap();
        let r = BatchResult { page: b, scratch: &scratch, items: &items };
        assert_eq!(r.failed(), 1);
        assert_eq!(r.item(1).unwrap(), BatchItem { id: "b\"", error: "bad \"n\"", failed: true });
        assert!(!r.item(0).unwrap().failed);
        assert!(batch_items(b, &mut items, &mut scratch, 3).is_err());

        let b = br#"{"data":{"Aggregate":{"Book":[{"meta":{"count":2}}]}}}"#;
        assert_eq!(count(b, graphql_data(b).unwrap(), b"Book").unwrap(), 2);
        let b = br#"{"errors":[{"locations":[],"message":"Cannot query \"Nope\""},{"message":"two"}]}"#;
        let e = graphql_data(b).unwrap_err();
        assert!(e.is_graphql());
        assert_eq!(e.to_string(), "weaviate: GraphQL: Cannot query \"Nope\"; two");
        let b = br#"{"results":{"failed":1,"limit":10000,"matches":3}}"#;
        assert_eq!(delete_results(b).unwrap(), (3, 1));

        let mut out = Vec::new();
        let v = [1.5f32, 0.1];
        Object { class: "Book", id: "", properties: r#"{"a":"\""}"#, vector: &v, vectors: "", tenant: "t" }
            .write(&mut out)
            .unwrap();
        assert_eq!(out, br#"{"class":"Book","properties":{"a":"\""},"vector":[1.5,0.1],"tenant":"t"}"#);
        assert!(Object { class: "a b", ..Default::default() }.write(&mut out).is_err());
        assert!(Object { class: "A", properties: "[1]", ..Default::default() }.write(&mut out).is_err());
        assert!(Object { class: "A", vector: &[f32::NAN], ..Default::default() }.write(&mut out).is_err());
        let mut batch = Batch::new();
        batch.add(&Object { class: "A", ..Default::default() }).unwrap();
        assert!(batch.add(&Object { class: "A", id: "x", ..Default::default() }).is_err());
        batch.add(&Object { class: "B", ..Default::default() }).unwrap();
        assert_eq!((batch.len(), batch.body.as_slice()), (2, &br#"{"objects":[{"class":"A"},{"class":"B"}"#[..]));
    }
}
