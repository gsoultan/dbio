//! BSON, read in place and written straight into the request buffer.
//!
//! A [`Doc`] is a view of a document's bytes where they lie, in the
//! connection's read buffer: getting a field walks the bytes, and a string,
//! a binary or a nested document is a slice of them. Nothing is decoded
//! into a tree, and nothing allocates.
//!
//! A request is written by [`Document`]s and [`ToBson`] values straight
//! into the connection's write buffer. The [`doc!`](crate::doc) and
//! [`arr!`](crate::arr) macros build them as values on the stack:
//!
//! ```
//! use dbio_mongo::{doc, bson::DocBuf};
//!
//! let tags = ["a", "b"];
//! let d = DocBuf::from_doc(&doc! {
//!     "name": "widget",
//!     "price": 9.5,
//!     "tags": &tags[..],
//!     "dims": { "w": 10, "h": 20 },
//!     "mixed": [1, "two", { "three": 3 }],
//! })?;
//! assert_eq!(d.as_doc().get::<&str>("name")?, "widget");
//! # Ok::<(), dbio_mongo::Error>(())
//! ```

use crate::error::{Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The element types, by their tag byte.
pub mod tag {
    /// A 64-bit float.
    pub const DOUBLE: u8 = 0x01;
    /// A UTF-8 string.
    pub const STRING: u8 = 0x02;
    /// An embedded document.
    pub const DOCUMENT: u8 = 0x03;
    /// An array: a document whose keys are 0, 1, 2, ...
    pub const ARRAY: u8 = 0x04;
    /// Binary data with a subtype.
    pub const BINARY: u8 = 0x05;
    /// Undefined (deprecated).
    pub const UNDEFINED: u8 = 0x06;
    /// An ObjectId.
    pub const OBJECT_ID: u8 = 0x07;
    /// A boolean.
    pub const BOOLEAN: u8 = 0x08;
    /// Milliseconds since the Unix epoch.
    pub const DATE_TIME: u8 = 0x09;
    /// Null.
    pub const NULL: u8 = 0x0A;
    /// A regular expression: pattern and options.
    pub const REGEX: u8 = 0x0B;
    /// A DBPointer (deprecated).
    pub const DB_POINTER: u8 = 0x0C;
    /// JavaScript code.
    pub const JAVASCRIPT: u8 = 0x0D;
    /// A symbol (deprecated).
    pub const SYMBOL: u8 = 0x0E;
    /// JavaScript code with a scope (deprecated).
    pub const JAVASCRIPT_WITH_SCOPE: u8 = 0x0F;
    /// A 32-bit integer.
    pub const INT32: u8 = 0x10;
    /// A replication timestamp.
    pub const TIMESTAMP: u8 = 0x11;
    /// A 64-bit integer.
    pub const INT64: u8 = 0x12;
    /// A 128-bit decimal.
    pub const DECIMAL128: u8 = 0x13;
    /// The lowest key.
    pub const MIN_KEY: u8 = 0xFF;
    /// The highest key.
    pub const MAX_KEY: u8 = 0x7F;
}

/// The largest document the format can describe.
const MAX_DOC: usize = i32::MAX as usize;

#[inline]
fn i32_at(b: &[u8], p: usize) -> Option<i32> {
    b.get(p..p.checked_add(4)?)?.try_into().ok().map(i32::from_le_bytes)
}

#[inline]
fn u32_at(b: &[u8], p: usize) -> Option<u32> {
    b.get(p..p.checked_add(4)?)?.try_into().ok().map(u32::from_le_bytes)
}

#[inline]
fn i64_at(b: &[u8], p: usize) -> Option<i64> {
    b.get(p..p.checked_add(8)?)?.try_into().ok().map(i64::from_le_bytes)
}

/// Where the NUL that ends the C string at `p` is.
#[inline]
fn cstr_end(b: &[u8], p: usize) -> Option<usize> {
    b.get(p..)?.iter().position(|&c| c == 0).map(|i| p + i)
}

fn bad(m: &'static str) -> Error {
    Error::Bson(m)
}

/// The length of a value of type `t` at `p`, checked to end by `limit`.
#[inline]
fn value_len(t: u8, b: &[u8], p: usize, limit: usize) -> Result<usize> {
    let len = |p| i32_at(b, p).ok_or_else(|| bad("a length past the document's end"));
    let n = match t {
        tag::DOUBLE | tag::DATE_TIME | tag::TIMESTAMP | tag::INT64 => 8,
        tag::INT32 => 4,
        tag::STRING | tag::JAVASCRIPT | tag::SYMBOL => {
            let l = len(p)?;
            if l < 1 {
                return Err(bad("a string's length is below one"));
            }
            4 + l as usize
        }
        tag::DOCUMENT | tag::ARRAY => {
            let l = len(p)?;
            if l < 5 {
                return Err(bad("an embedded document's length is below five"));
            }
            l as usize
        }
        tag::BINARY => {
            let l = len(p)?;
            if l < 0 {
                return Err(bad("a binary's length is negative"));
            }
            5 + l as usize
        }
        tag::UNDEFINED | tag::NULL | tag::MIN_KEY | tag::MAX_KEY => 0,
        tag::OBJECT_ID => 12,
        tag::BOOLEAN => 1,
        tag::DECIMAL128 => 16,
        tag::REGEX => {
            let a = cstr_end(b, p).ok_or_else(|| bad("a regex pattern with no end"))?;
            let o = cstr_end(b, a + 1).ok_or_else(|| bad("regex options with no end"))?;
            o + 1 - p
        }
        tag::DB_POINTER => {
            let l = len(p)?;
            if l < 1 {
                return Err(bad("a string's length is below one"));
            }
            4 + l as usize + 12
        }
        tag::JAVASCRIPT_WITH_SCOPE => {
            let l = len(p)?;
            if l < 14 {
                return Err(bad("code with scope shorter than its parts"));
            }
            l as usize
        }
        _ => return Err(bad("an unknown element type")),
    };
    if n > limit.saturating_sub(p) {
        return Err(bad("a value past the document's end"));
    }
    Ok(n)
}

/// A string value: length, bytes, NUL.
fn string_value(v: &[u8]) -> Result<&str> {
    let n = i32_at(v, 0).ok_or_else(|| bad("a short string"))? as usize;
    match v.get(4..4 + n) {
        Some([s @ .., 0]) => std::str::from_utf8(s).map_err(|_| bad("a string that is not UTF-8")),
        _ => Err(bad("a string not ended by NUL")),
    }
}

// ---- reading ------------------------------------------------------------------

/// A BSON document, read where it lies: its bytes, length to trailing NUL.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Doc<'a> {
    data: &'a [u8],
}

/// An empty document's bytes.
const EMPTY: &[u8] = &[5, 0, 0, 0, 0];

impl Default for Doc<'_> {
    fn default() -> Self {
        Doc { data: EMPTY }
    }
}

impl<'a> Doc<'a> {
    /// Takes `data` as a document, checking that its length field matches
    /// and that it ends with NUL. The elements are checked as they are read.
    pub fn from_bytes(data: &'a [u8]) -> Result<Self> {
        match i32_at(data, 0) {
            Some(n) if n >= 5 && n as usize == data.len() && data.last() == Some(&0) => Ok(Doc { data }),
            _ => Err(bad("a document whose length or end is wrong")),
        }
    }

    /// The document's bytes.
    pub fn as_bytes(&self) -> &'a [u8] {
        self.data
    }

    /// Whether the document has no fields.
    pub fn is_empty(&self) -> bool {
        self.data.len() <= 5
    }

    /// Its fields, in order.
    pub fn iter(&self) -> Iter<'a> {
        Iter { data: self.data, pos: 4 }
    }

    /// The field named `key`, raw: its type tag and value bytes.
    #[inline]
    fn find(&self, key: &str) -> Result<Option<(u8, &'a [u8])>> {
        let b = self.data;
        let limit = b.len() - 1;
        let key = key.as_bytes();
        let mut p = 4;
        while p < limit {
            let t = b.get(p).copied().unwrap_or(0);
            if t == 0 {
                return Err(bad("a document that ends before its length"));
            }
            let k = cstr_end(b, p + 1).ok_or_else(|| bad("a key with no end"))?;
            let v = k + 1;
            let n = value_len(t, b, v, limit)?;
            if b.get(p + 1..k) == Some(key) {
                return Ok(b.get(v..v + n).map(|s| (t, s)));
            }
            p = v + n;
        }
        Ok(None)
    }

    /// The value of the field named `key`, if the document has one.
    #[inline]
    pub fn value(&self, key: &str) -> Result<Option<Bson<'a>>> {
        match self.find(key)? {
            Some((t, v)) => decode(t, v).map(Some),
            None => Ok(None),
        }
    }

    /// The field named `key`, converted: `doc.get::<i64>("n")?`. A field
    /// the document lacks is `None` for an `Option`, an error otherwise.
    #[inline]
    pub fn get<T: FromBson<'a>>(&self, key: &str) -> Result<T> {
        match self.find(key)? {
            Some((t, v)) => T::from_bson(decode(t, v)?),
            None => T::missing(),
        }
    }

    /// Whether the document has a field named `key`.
    pub fn contains(&self, key: &str) -> Result<bool> {
        Ok(self.find(key)?.is_some())
    }

    /// The first field's key, which a command's reply and a command name.
    pub fn first_key(&self) -> Result<Option<&'a str>> {
        self.iter().next().transpose().map(|e| e.map(|(k, _)| k))
    }

    /// Converts the document with [`FromDoc`].
    pub fn parse<T: FromDoc>(&self) -> Result<T> {
        T::from_doc(*self)
    }

    /// A copy that owns its bytes.
    pub fn to_doc_buf(&self) -> DocBuf {
        DocBuf { data: self.data.to_vec() }
    }
}

impl<'a> IntoIterator for Doc<'a> {
    type Item = Result<(&'a str, Bson<'a>)>;
    type IntoIter = Iter<'a>;
    fn into_iter(self) -> Iter<'a> {
        self.iter()
    }
}

/// An element's key, type and value bytes.
type RawElement<'a> = (&'a [u8], u8, &'a [u8]);

/// The fields of a [`Doc`], in order. A malformed element ends the
/// iteration with its error.
#[derive(Clone)]
pub struct Iter<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Iter<'a> {
    /// The next element raw: key bytes, type and value bytes.
    #[inline]
    fn next_raw(&mut self) -> Option<Result<RawElement<'a>>> {
        let b = self.data;
        let limit = b.len().saturating_sub(1);
        let p = self.pos;
        if p >= limit {
            return None;
        }
        let r = (|| {
            let t = b.get(p).copied().unwrap_or(0);
            if t == 0 {
                return Err(bad("a document that ends before its length"));
            }
            let k = cstr_end(b, p + 1).ok_or_else(|| bad("a key with no end"))?;
            let n = value_len(t, b, k + 1, limit)?;
            self.pos = k + 1 + n;
            Ok((b.get(p + 1..k).unwrap_or_default(), t, b.get(k + 1..k + 1 + n).unwrap_or_default()))
        })();
        if r.is_err() {
            self.pos = limit;
        }
        Some(r)
    }
}

impl<'a> Iterator for Iter<'a> {
    type Item = Result<(&'a str, Bson<'a>)>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let r = self.next_raw()?.and_then(|(k, t, v)| {
            let k = std::str::from_utf8(k).map_err(|_| bad("a key that is not UTF-8"))?;
            Ok((k, decode(t, v)?))
        });
        if r.is_err() {
            self.pos = self.data.len();
        }
        Some(r)
    }
}

/// A BSON array, read where it lies.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Array<'a> {
    doc: Doc<'a>,
}

impl<'a> Array<'a> {
    /// Takes `data` as an array's bytes.
    pub fn from_bytes(data: &'a [u8]) -> Result<Self> {
        Ok(Array { doc: Doc::from_bytes(data)? })
    }

    /// The array as the document it is stored as, keys `"0"`, `"1"`, ...
    pub fn as_doc(&self) -> Doc<'a> {
        self.doc
    }

    /// Whether the array has no elements.
    pub fn is_empty(&self) -> bool {
        self.doc.is_empty()
    }

    /// How many elements it has, found by walking them.
    pub fn len(&self) -> usize {
        let mut it = self.doc.iter();
        let mut n = 0;
        while let Some(Ok(_)) = it.next_raw() {
            n += 1;
        }
        n
    }

    /// Its elements, in order.
    pub fn iter(&self) -> ArrayIter<'a> {
        ArrayIter { it: self.doc.iter() }
    }

    /// Its elements converted to `T`, in order.
    pub fn iter_as<T: FromBson<'a>>(&self) -> impl Iterator<Item = Result<T>> + 'a {
        self.iter().map(|v| v.and_then(T::from_bson))
    }

    /// Its elements that are documents, in order; any other element is an
    /// error.
    pub fn docs(&self) -> DocIter<'a> {
        DocIter { it: self.doc.iter() }
    }
}

impl<'a> IntoIterator for Array<'a> {
    type Item = Result<Bson<'a>>;
    type IntoIter = ArrayIter<'a>;
    fn into_iter(self) -> ArrayIter<'a> {
        self.iter()
    }
}

/// The elements of an [`Array`].
#[derive(Clone)]
pub struct ArrayIter<'a> {
    it: Iter<'a>,
}

impl<'a> Iterator for ArrayIter<'a> {
    type Item = Result<Bson<'a>>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        Some(self.it.next_raw()?.and_then(|(_, t, v)| decode(t, v)))
    }
}

/// The documents of an [`Array`].
#[derive(Clone)]
pub struct DocIter<'a> {
    it: Iter<'a>,
}

impl<'a> DocIter<'a> {
    pub(crate) fn new(it: Iter<'a>) -> Self {
        DocIter { it }
    }

    /// Where the iteration stands in its document.
    pub(crate) fn pos(&self) -> usize {
        self.it.pos
    }
}

impl<'a> Iterator for DocIter<'a> {
    type Item = Result<Doc<'a>>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        Some(self.it.next_raw()?.and_then(|(_, t, v)| match t {
            tag::DOCUMENT => Doc::from_bytes(v),
            _ => Err(bad("an array element that is not a document")),
        }))
    }
}

/// Starts iterating the elements of the array or document at `pos` in
/// `data`, with `start` as where the iteration stands.
pub(crate) fn iter_at(data: &[u8], start: usize) -> Iter<'_> {
    Iter { data, pos: start }
}

/// A BSON value, read where it lies.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Bson<'a> {
    /// A 64-bit float.
    Double(f64),
    /// A string.
    String(&'a str),
    /// An embedded document.
    Document(Doc<'a>),
    /// An array.
    Array(Array<'a>),
    /// Binary data.
    Binary(Binary<'a>),
    /// Undefined (deprecated).
    Undefined,
    /// An ObjectId.
    ObjectId(ObjectId),
    /// A boolean.
    Boolean(bool),
    /// A date and time.
    DateTime(DateTime),
    /// Null.
    Null,
    /// A regular expression.
    Regex(Regex<'a>),
    /// A DBPointer (deprecated): namespace and id.
    DbPointer(&'a str, ObjectId),
    /// JavaScript code.
    JavaScript(&'a str),
    /// A symbol (deprecated).
    Symbol(&'a str),
    /// JavaScript code with a scope (deprecated).
    JavaScriptWithScope(&'a str, Doc<'a>),
    /// A 32-bit integer.
    Int32(i32),
    /// A replication timestamp.
    Timestamp(Timestamp),
    /// A 64-bit integer.
    Int64(i64),
    /// A 128-bit decimal.
    Decimal128(Decimal128),
    /// The lowest key.
    MinKey,
    /// The highest key.
    MaxKey,
}

impl Bson<'_> {
    /// The value's type tag.
    pub fn tag(&self) -> u8 {
        match self {
            Bson::Double(_) => tag::DOUBLE,
            Bson::String(_) => tag::STRING,
            Bson::Document(_) => tag::DOCUMENT,
            Bson::Array(_) => tag::ARRAY,
            Bson::Binary(_) => tag::BINARY,
            Bson::Undefined => tag::UNDEFINED,
            Bson::ObjectId(_) => tag::OBJECT_ID,
            Bson::Boolean(_) => tag::BOOLEAN,
            Bson::DateTime(_) => tag::DATE_TIME,
            Bson::Null => tag::NULL,
            Bson::Regex(_) => tag::REGEX,
            Bson::DbPointer(..) => tag::DB_POINTER,
            Bson::JavaScript(_) => tag::JAVASCRIPT,
            Bson::Symbol(_) => tag::SYMBOL,
            Bson::JavaScriptWithScope(..) => tag::JAVASCRIPT_WITH_SCOPE,
            Bson::Int32(_) => tag::INT32,
            Bson::Timestamp(_) => tag::TIMESTAMP,
            Bson::Int64(_) => tag::INT64,
            Bson::Decimal128(_) => tag::DECIMAL128,
            Bson::MinKey => tag::MIN_KEY,
            Bson::MaxKey => tag::MAX_KEY,
        }
    }

    /// The type's name, as errors give it.
    pub fn type_name(&self) -> &'static str {
        type_name(self.tag())
    }

    /// The value as a float, if it is a number.
    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            Bson::Double(v) => Some(v),
            Bson::Int32(v) => Some(v as f64),
            Bson::Int64(v) => Some(v as f64),
            _ => None,
        }
    }

    /// The value as an integer, if it is an integer or a float with no
    /// fraction that fits.
    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            Bson::Int32(v) => Some(v as i64),
            Bson::Int64(v) => Some(v),
            Bson::Double(v)
                if v.fract() == 0.0 && (-9.223_372_036_854_776e18..9.223_372_036_854_776e18).contains(&v) =>
            {
                Some(v as i64)
            }
            _ => None,
        }
    }
}

fn type_name(t: u8) -> &'static str {
    match t {
        tag::DOUBLE => "double",
        tag::STRING => "string",
        tag::DOCUMENT => "document",
        tag::ARRAY => "array",
        tag::BINARY => "binary",
        tag::UNDEFINED => "undefined",
        tag::OBJECT_ID => "objectId",
        tag::BOOLEAN => "bool",
        tag::DATE_TIME => "date",
        tag::NULL => "null",
        tag::REGEX => "regex",
        tag::DB_POINTER => "dbPointer",
        tag::JAVASCRIPT => "javascript",
        tag::SYMBOL => "symbol",
        tag::JAVASCRIPT_WITH_SCOPE => "javascriptWithScope",
        tag::INT32 => "int",
        tag::TIMESTAMP => "timestamp",
        tag::INT64 => "long",
        tag::DECIMAL128 => "decimal",
        tag::MIN_KEY => "minKey",
        tag::MAX_KEY => "maxKey",
        _ => "unknown",
    }
}

/// Decodes a value of type `t` from exactly its bytes `v`.
#[inline]
fn decode(t: u8, v: &[u8]) -> Result<Bson<'_>> {
    let fixed = |n: usize| -> Result<&[u8]> { v.get(..n).ok_or_else(|| bad("a short value")) };
    Ok(match t {
        tag::DOUBLE => Bson::Double(f64::from_le_bytes(fixed(8)?.try_into().map_err(|_| bad("a short value"))?)),
        tag::STRING => Bson::String(string_value(v)?),
        tag::DOCUMENT => Bson::Document(Doc::from_bytes(v)?),
        tag::ARRAY => Bson::Array(Array::from_bytes(v)?),
        tag::BINARY => {
            let n = i32_at(v, 0).ok_or_else(|| bad("a short binary"))? as usize;
            let subtype = v.get(4).copied().ok_or_else(|| bad("a short binary"))?;
            let bytes = v.get(5..5 + n).ok_or_else(|| bad("a short binary"))?;
            Bson::Binary(Binary { subtype, bytes })
        }
        tag::UNDEFINED => Bson::Undefined,
        tag::OBJECT_ID => Bson::ObjectId(ObjectId(fixed(12)?.try_into().map_err(|_| bad("a short value"))?)),
        tag::BOOLEAN => match fixed(1)? {
            [0] => Bson::Boolean(false),
            [1] => Bson::Boolean(true),
            _ => return Err(bad("a bool that is neither 0 nor 1")),
        },
        tag::DATE_TIME => Bson::DateTime(DateTime(i64_at(v, 0).ok_or_else(|| bad("a short value"))?)),
        tag::NULL => Bson::Null,
        tag::REGEX => {
            let a = cstr_end(v, 0).ok_or_else(|| bad("a regex with no end"))?;
            let o = cstr_end(v, a + 1).ok_or_else(|| bad("a regex with no end"))?;
            let s = |r: std::ops::Range<usize>| {
                std::str::from_utf8(v.get(r).unwrap_or_default()).map_err(|_| bad("a regex that is not UTF-8"))
            };
            Bson::Regex(Regex { pattern: s(0..a)?, options: s(a + 1..o)? })
        }
        tag::DB_POINTER => {
            let s = string_value(v)?;
            let id = v.get(v.len().saturating_sub(12)..).unwrap_or_default();
            Bson::DbPointer(s, ObjectId(id.try_into().map_err(|_| bad("a short value"))?))
        }
        tag::JAVASCRIPT => Bson::JavaScript(string_value(v)?),
        tag::SYMBOL => Bson::Symbol(string_value(v)?),
        tag::JAVASCRIPT_WITH_SCOPE => {
            let code = v.get(4..).ok_or_else(|| bad("a short value"))?;
            let s = string_value(code)?;
            let at = 4 + 4 + s.len() + 1;
            Bson::JavaScriptWithScope(s, Doc::from_bytes(v.get(at..).unwrap_or_default())?)
        }
        tag::INT32 => Bson::Int32(i32_at(v, 0).ok_or_else(|| bad("a short value"))?),
        tag::TIMESTAMP => {
            let increment = u32_at(v, 0).ok_or_else(|| bad("a short value"))?;
            let time = u32_at(v, 4).ok_or_else(|| bad("a short value"))?;
            Bson::Timestamp(Timestamp { time, increment })
        }
        tag::INT64 => Bson::Int64(i64_at(v, 0).ok_or_else(|| bad("a short value"))?),
        tag::DECIMAL128 => Bson::Decimal128(Decimal128(fixed(16)?.try_into().map_err(|_| bad("a short value"))?)),
        tag::MIN_KEY => Bson::MinKey,
        tag::MAX_KEY => Bson::MaxKey,
        _ => return Err(bad("an unknown element type")),
    })
}

/// Binary data and its subtype.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Binary<'a> {
    /// The subtype: 0 generic, 4 UUID, 5 MD5, 0x80 and up user-defined.
    pub subtype: u8,
    /// The bytes.
    pub bytes: &'a [u8],
}

impl<'a> Binary<'a> {
    /// Generic binary data, subtype 0.
    pub fn new(bytes: &'a [u8]) -> Self {
        Binary { subtype: 0, bytes }
    }
}

/// A regular expression: its pattern and its options, such as `"i"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Regex<'a> {
    /// The pattern.
    pub pattern: &'a str,
    /// The options, in alphabetical order.
    pub options: &'a str,
}

/// A replication timestamp: seconds since the epoch and an ordinal within
/// the second.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// Seconds since the Unix epoch.
    pub time: u32,
    /// The ordinal within the second.
    pub increment: u32,
}

/// A date and time: milliseconds since the Unix epoch, in UTC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime(pub i64);

impl DateTime {
    /// The current time.
    pub fn now() -> Self {
        SystemTime::now().into()
    }

    /// Milliseconds since the Unix epoch.
    pub fn millis(&self) -> i64 {
        self.0
    }
}

impl From<SystemTime> for DateTime {
    fn from(t: SystemTime) -> Self {
        match t.duration_since(UNIX_EPOCH) {
            Ok(d) => DateTime(i64::try_from(d.as_millis()).unwrap_or(i64::MAX)),
            Err(e) => {
                let d = e.duration();
                // Before the epoch, rounded down to the millisecond.
                let ms = i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
                DateTime(if d.subsec_nanos() % 1_000_000 != 0 { -ms - 1 } else { -ms })
            }
        }
    }
}

impl From<DateTime> for SystemTime {
    fn from(t: DateTime) -> Self {
        let d = Duration::from_millis(t.0.unsigned_abs());
        let r = if t.0 >= 0 { UNIX_EPOCH.checked_add(d) } else { UNIX_EPOCH.checked_sub(d) };
        r.unwrap_or(UNIX_EPOCH)
    }
}

/// A 128-bit IEEE 754 decimal, as its bytes (little-endian).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Decimal128(pub [u8; 16]);

impl Decimal128 {
    /// The value's bytes, little-endian.
    pub fn bytes(&self) -> [u8; 16] {
        self.0
    }
}

impl fmt::Display for Decimal128 {
    /// The decimal's string form, as the BSON specification gives it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bits = u128::from_le_bytes(self.0);
        let negative = bits >> 127 == 1;
        let sign = if negative { "-" } else { "" };
        let comb = (bits >> 122) & 0x1F;
        match comb {
            0x1F => return f.write_str("NaN"),
            0x1E => return f.write_str(if negative { "-Infinity" } else { "Infinity" }),
            _ => {}
        }
        let (exp, coeff) = if (bits >> 125) & 3 == 3 {
            // The large form: its coefficient exceeds 10^34 - 1, so is zero.
            (((bits >> 111) & 0x3FFF) as i32, 0u128)
        } else {
            (((bits >> 113) & 0x3FFF) as i32, bits & ((1u128 << 113) - 1))
        };
        let coeff = if coeff > 9_999_999_999_999_999_999_999_999_999_999_999 { 0 } else { coeff };
        let exp = exp - 6176;
        let mut digits = [0u8; 40];
        let mut n = 0;
        let mut c = coeff;
        loop {
            if let Some(d) = digits.get_mut(n) {
                *d = b'0' + (c % 10) as u8;
            }
            n += 1;
            c /= 10;
            if c == 0 {
                break;
            }
        }
        let digits = digits.get(..n).unwrap_or_default();
        let digit = |i: usize| digits.get(n - 1 - i).copied().map_or('0', char::from);
        let adjusted = exp + n as i32 - 1;
        f.write_str(sign)?;
        if exp > 0 || adjusted < -6 {
            // Scientific notation.
            write!(f, "{}", digit(0))?;
            if n > 1 {
                f.write_str(".")?;
                for i in 1..n {
                    write!(f, "{}", digit(i))?;
                }
            }
            write!(f, "E{}{}", if adjusted >= 0 { "+" } else { "" }, adjusted)
        } else if exp == 0 {
            for i in 0..n {
                write!(f, "{}", digit(i))?;
            }
            Ok(())
        } else {
            let point = n as i32 + exp;
            if point <= 0 {
                f.write_str("0.")?;
                for _ in point..0 {
                    f.write_str("0")?;
                }
                for i in 0..n {
                    write!(f, "{}", digit(i))?;
                }
            } else {
                for i in 0..n {
                    if i as i32 == point {
                        f.write_str(".")?;
                    }
                    write!(f, "{}", digit(i))?;
                }
            }
            Ok(())
        }
    }
}

/// An ObjectId: a timestamp, a random value of the process, and a counter.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ObjectId(pub [u8; 12]);

fn process_unique() -> &'static ([u8; 5], AtomicU32) {
    static P: OnceLock<([u8; 5], AtomicU32)> = OnceLock::new();
    P.get_or_init(|| {
        let mut r = [0u8; 9];
        if dbio_core::random::fill_random(&mut r).is_err() {
            // No random source: the clock's nanoseconds and the process id
            // still keep two processes apart.
            let t = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.subsec_nanos()).unwrap_or(0);
            let (a, b) = r.split_at_mut(4);
            a.copy_from_slice(&t.to_le_bytes());
            if let Some(b) = b.get_mut(..4) {
                b.copy_from_slice(&std::process::id().to_le_bytes());
            }
        }
        let (a, b) = r.split_at(5);
        let mut five = [0u8; 5];
        five.copy_from_slice(a);
        let mut c = [0u8; 4];
        c.copy_from_slice(b);
        (five, AtomicU32::new(u32::from_le_bytes(c)))
    })
}

impl ObjectId {
    /// A new id: now, this process's random value, and the next count.
    pub fn new() -> Self {
        let (rand, counter) = process_unique();
        let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as u32).unwrap_or(0);
        let n = counter.fetch_add(1, Ordering::Relaxed);
        let mut b = [0u8; 12];
        let (t, rest) = b.split_at_mut(4);
        t.copy_from_slice(&secs.to_be_bytes());
        let (r, c) = rest.split_at_mut(5);
        r.copy_from_slice(rand);
        c.copy_from_slice(n.to_be_bytes().get(1..).unwrap_or_default());
        ObjectId(b)
    }

    /// The id's bytes.
    pub fn bytes(&self) -> [u8; 12] {
        self.0
    }

    /// When the id was made, in seconds since the epoch.
    pub fn timestamp(&self) -> u32 {
        let mut t = [0u8; 4];
        t.copy_from_slice(self.0.get(..4).unwrap_or(&[0; 4]));
        u32::from_be_bytes(t)
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectId(\"{self}\")")
    }
}

impl std::str::FromStr for ObjectId {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let s = s.as_bytes();
        if s.len() != 24 {
            return Err(bad("an ObjectId is 24 hex digits"));
        }
        let hex = |c: u8| match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            b'A'..=b'F' => Ok(c - b'A' + 10),
            _ => Err(bad("an ObjectId is 24 hex digits")),
        };
        let mut b = [0u8; 12];
        for (o, pair) in b.iter_mut().zip(s.chunks_exact(2)) {
            if let [h, l] = pair {
                *o = hex(*h)? << 4 | hex(*l)?;
            }
        }
        Ok(ObjectId(b))
    }
}

/// Null, as a value to write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Null;

/// The lowest key, as a value to write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MinKey;

/// The highest key, as a value to write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MaxKey;

// ---- debug output -------------------------------------------------------------

fn write_json_str(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_str("\"")?;
    for c in s.chars() {
        match c {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            c if (c as u32) < 0x20 => write!(f, "\\u{:04x}", c as u32)?,
            c => write!(f, "{c}")?,
        }
    }
    f.write_str("\"")
}

/// How deep nested documents are printed: a hostile server's millions of
/// levels must not overflow the stack.
const MAX_PRINT_DEPTH: u32 = 64;

impl fmt::Display for Bson<'_> {
    /// Relaxed extended JSON, close enough to read.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_value(self, f, 0)
    }
}

fn fmt_value(v: &Bson<'_>, f: &mut fmt::Formatter<'_>, depth: u32) -> fmt::Result {
    match v {
        Bson::Double(v) if v.is_finite() => write!(f, "{v:?}"),
        Bson::Double(v) => write!(f, "{{\"$numberDouble\": \"{v}\"}}"),
        Bson::String(s) | Bson::Symbol(s) => write_json_str(f, s),
        Bson::Document(d) => fmt_doc(*d, f, depth + 1),
        Bson::Array(a) => fmt_array(*a, f, depth + 1),
        Bson::Binary(b) => {
            let mut s = String::new();
            dbio_core::base64::encode(b.bytes, &mut s);
            write!(f, "{{\"$binary\": {{\"base64\": \"{s}\", \"subType\": \"{:02x}\"}}}}", b.subtype)
        }
        Bson::Undefined => f.write_str("{\"$undefined\": true}"),
        Bson::ObjectId(o) => write!(f, "{{\"$oid\": \"{o}\"}}"),
        Bson::Boolean(b) => write!(f, "{b}"),
        Bson::DateTime(d) => write!(f, "{{\"$date\": {{\"$numberLong\": \"{}\"}}}}", d.0),
        Bson::Null => f.write_str("null"),
        Bson::Regex(r) => {
            f.write_str("{\"$regularExpression\": {\"pattern\": ")?;
            write_json_str(f, r.pattern)?;
            write!(f, ", \"options\": \"{}\"}}}}", r.options)
        }
        Bson::DbPointer(ns, id) => {
            f.write_str("{\"$dbPointer\": {\"$ref\": ")?;
            write_json_str(f, ns)?;
            write!(f, ", \"$id\": {{\"$oid\": \"{id}\"}}}}}}")
        }
        Bson::JavaScript(c) => {
            f.write_str("{\"$code\": ")?;
            write_json_str(f, c)?;
            f.write_str("}")
        }
        Bson::JavaScriptWithScope(c, s) => {
            f.write_str("{\"$code\": ")?;
            write_json_str(f, c)?;
            f.write_str(", \"$scope\": ")?;
            fmt_doc(*s, f, depth + 1)?;
            f.write_str("}")
        }
        Bson::Int32(v) => write!(f, "{v}"),
        Bson::Int64(v) => write!(f, "{v}"),
        Bson::Timestamp(t) => write!(f, "{{\"$timestamp\": {{\"t\": {}, \"i\": {}}}}}", t.time, t.increment),
        Bson::Decimal128(d) => write!(f, "{{\"$numberDecimal\": \"{d}\"}}"),
        Bson::MinKey => f.write_str("{\"$minKey\": 1}"),
        Bson::MaxKey => f.write_str("{\"$maxKey\": 1}"),
    }
}

impl fmt::Display for Doc<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_doc(*self, f, 0)
    }
}

fn fmt_doc(d: Doc<'_>, f: &mut fmt::Formatter<'_>, depth: u32) -> fmt::Result {
    if depth > MAX_PRINT_DEPTH {
        return f.write_str("{ ... }");
    }
    f.write_str("{")?;
    for (i, e) in d.iter().enumerate() {
        if i > 0 {
            f.write_str(",")?;
        }
        match e {
            Ok((k, v)) => {
                f.write_str(" ")?;
                write_json_str(f, k)?;
                f.write_str(": ")?;
                fmt_value(&v, f, depth)?;
            }
            Err(e) => write!(f, " <{e}>")?,
        }
    }
    f.write_str(if d.is_empty() { "}" } else { " }" })
}

impl fmt::Debug for Doc<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for Array<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_array(*self, f, 0)
    }
}

fn fmt_array(a: Array<'_>, f: &mut fmt::Formatter<'_>, depth: u32) -> fmt::Result {
    if depth > MAX_PRINT_DEPTH {
        return f.write_str("[ ... ]");
    }
    f.write_str("[")?;
    for (i, e) in a.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        match e {
            Ok(v) => fmt_value(&v, f, depth)?,
            Err(e) => write!(f, "<{e}>")?,
        }
    }
    f.write_str("]")
}

impl fmt::Debug for Array<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

// ---- conversions from BSON ----------------------------------------------------

/// A value that a BSON value converts to.
pub trait FromBson<'a>: Sized {
    /// Converts `v`.
    fn from_bson(v: Bson<'a>) -> Result<Self>;

    /// What a missing field converts to: an error, unless the type is an
    /// `Option`.
    fn missing() -> Result<Self> {
        Err(Error::conversion("missing", std::any::type_name::<Self>(), "the document has no such field"))
    }
}

fn mismatch<T>(v: &Bson<'_>) -> Result<T> {
    Err(Error::conversion(v.type_name(), std::any::type_name::<T>(), "the types do not match"))
}

fn out_of_range<T>(v: &Bson<'_>) -> Result<T> {
    Err(Error::conversion(v.type_name(), std::any::type_name::<T>(), "the value is out of range"))
}

impl<'a> FromBson<'a> for Bson<'a> {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromBson<'a>> FromBson<'a> for Option<T> {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Null | Bson::Undefined => Ok(None),
            v => T::from_bson(v).map(Some),
        }
    }
    fn missing() -> Result<Self> {
        Ok(None)
    }
}

/// An integer converts from an int, a long, or a double with no fraction,
/// if the value fits.
macro_rules! from_bson_int {
    ($($t:ty),*) => {$(
        impl<'a> FromBson<'a> for $t {
            #[inline]
            fn from_bson(v: Bson<'a>) -> Result<Self> {
                match v {
                    Bson::Int32(n) => <$t>::try_from(n).or_else(|_| out_of_range(&v)),
                    Bson::Int64(n) => <$t>::try_from(n).or_else(|_| out_of_range(&v)),
                    Bson::Double(_) => match v.as_i64() {
                        Some(n) => <$t>::try_from(n).or_else(|_| out_of_range(&v)),
                        None => out_of_range(&v),
                    },
                    _ => mismatch(&v),
                }
            }
        }
    )*};
}

from_bson_int!(i8, i16, i32, i64, u8, u16, u32, u64, isize, usize);

impl<'a> FromBson<'a> for f64 {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        v.as_f64().map_or_else(|| mismatch(&v), Ok)
    }
}

impl<'a> FromBson<'a> for f32 {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        v.as_f64().map_or_else(|| mismatch(&v), |f| Ok(f as f32))
    }
}

impl<'a> FromBson<'a> for bool {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Boolean(b) => Ok(b),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for &'a str {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::String(s) | Bson::Symbol(s) => Ok(s),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for String {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        <&str>::from_bson(v).map(Into::into)
    }
}

impl<'a> FromBson<'a> for Doc<'a> {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Document(d) => Ok(d),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for DocBuf {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        Doc::from_bson(v).map(|d| d.to_doc_buf())
    }
}

impl<'a> FromBson<'a> for Array<'a> {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Array(a) => Ok(a),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for Binary<'a> {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Binary(b) => Ok(b),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for &'a [u8] {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Binary(b) => Ok(b.bytes),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for ObjectId {
    #[inline]
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::ObjectId(o) => Ok(o),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for DateTime {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::DateTime(d) => Ok(d),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for SystemTime {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        DateTime::from_bson(v).map(Into::into)
    }
}

impl<'a> FromBson<'a> for Timestamp {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Timestamp(t) => Ok(t),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for Decimal128 {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Decimal128(d) => Ok(d),
            _ => mismatch(&v),
        }
    }
}

impl<'a> FromBson<'a> for Regex<'a> {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Regex(r) => Ok(r),
            _ => mismatch(&v),
        }
    }
}

impl<'a, T: FromBson<'a>> FromBson<'a> for Vec<T> {
    fn from_bson(v: Bson<'a>) -> Result<Self> {
        match v {
            Bson::Array(a) => a.iter_as().collect(),
            _ => mismatch(&v),
        }
    }
}

/// A type built from a whole document: implement it for a struct to read
/// it from query results.
///
/// ```
/// use dbio_mongo::bson::{Doc, FromDoc};
///
/// struct Item<'a> { id: i32, name: &'a str }
/// struct Owned { id: i32, name: String }
///
/// impl FromDoc for Owned {
///     fn from_doc(d: Doc<'_>) -> dbio_mongo::Result<Self> {
///         Ok(Owned { id: d.get("_id")?, name: d.get("name")? })
///     }
/// }
/// ```
pub trait FromDoc: Sized {
    /// Builds the value from `doc`.
    fn from_doc(doc: Doc<'_>) -> Result<Self>;
}

impl FromDoc for DocBuf {
    fn from_doc(doc: Doc<'_>) -> Result<Self> {
        Ok(doc.to_doc_buf())
    }
}

// ---- owned documents ----------------------------------------------------------

/// A document that owns its bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct DocBuf {
    data: Vec<u8>,
}

impl Default for DocBuf {
    fn default() -> Self {
        DocBuf { data: EMPTY.to_vec() }
    }
}

impl DocBuf {
    /// Takes `data` as a document, checking its length and end.
    pub fn from_bytes(data: Vec<u8>) -> Result<Self> {
        Doc::from_bytes(&data)?;
        Ok(DocBuf { data })
    }

    /// Writes `d` into a new buffer.
    pub fn from_doc<D: Document + ?Sized>(d: &D) -> Result<Self> {
        let mut data = Vec::new();
        let mut w = Writer::new(&mut data);
        let at = w.begin();
        d.write_fields(&mut w);
        w.end(at);
        w.result()?;
        Ok(DocBuf { data })
    }

    /// The document, to read.
    pub fn as_doc(&self) -> Doc<'_> {
        Doc { data: &self.data }
    }

    /// The document's bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.data
    }

    /// The bytes, given up.
    pub fn into_bytes(self) -> Vec<u8> {
        self.data
    }
}

impl fmt::Display for DocBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.as_doc(), f)
    }
}

impl fmt::Debug for DocBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.as_doc(), f)
    }
}

// ---- writing ------------------------------------------------------------------

/// Writes BSON into a buffer. The first misuse, such as a key holding a
/// NUL byte, is kept and fails the request before anything is sent.
pub struct Writer<'b> {
    buf: &'b mut Vec<u8>,
    err: Option<&'static str>,
}

impl<'b> Writer<'b> {
    pub(crate) fn new(buf: &'b mut Vec<u8>) -> Self {
        Writer { buf, err: None }
    }

    /// The first error the writing met.
    pub(crate) fn result(&self) -> Result<()> {
        match self.err {
            None => Ok(()),
            Some(m) => Err(Error::Usage(m)),
        }
    }

    /// Records a misuse: the request will fail with it, unsent.
    #[cold]
    pub fn fail(&mut self, reason: &'static str) {
        self.err.get_or_insert(reason);
    }

    /// Opens a document: room for its length.
    #[inline]
    pub(crate) fn begin(&mut self) -> usize {
        let at = self.buf.len();
        self.buf.extend_from_slice(&[0; 4]);
        at
    }

    /// Closes the document opened at `at`.
    #[inline]
    pub(crate) fn end(&mut self, at: usize) {
        self.buf.push(0);
        let n = self.buf.len() - at;
        if n > MAX_DOC {
            self.fail("a document larger than 2 GiB");
        }
        if let Some(l) = self.buf.get_mut(at..at + 4) {
            l.copy_from_slice(&(n as u32).to_le_bytes());
        }
    }

    #[inline]
    fn cstr(&mut self, s: &str) {
        if s.as_bytes().contains(&0) {
            self.fail("a key or a regex holds a NUL byte");
        }
        self.buf.extend_from_slice(s.as_bytes());
        self.buf.push(0);
    }

    /// An element's type and key.
    #[inline]
    pub(crate) fn head(&mut self, t: u8, key: &str) {
        self.buf.push(t);
        self.cstr(key);
    }

    fn str_body(&mut self, s: &str) {
        match i32::try_from(s.len() + 1) {
            Ok(n) => self.buf.extend_from_slice(&n.to_le_bytes()),
            Err(_) => self.fail("a string larger than 2 GiB"),
        }
        self.buf.extend_from_slice(s.as_bytes());
        self.buf.push(0);
    }

    /// A 32-bit integer.
    #[inline]
    pub fn int32(&mut self, key: &str, v: i32) {
        self.head(tag::INT32, key);
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// A 64-bit integer.
    #[inline]
    pub fn int64(&mut self, key: &str, v: i64) {
        self.head(tag::INT64, key);
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// A double.
    #[inline]
    pub fn double(&mut self, key: &str, v: f64) {
        self.head(tag::DOUBLE, key);
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// A string.
    #[inline]
    pub fn string(&mut self, key: &str, v: &str) {
        self.head(tag::STRING, key);
        self.str_body(v);
    }

    /// A boolean.
    #[inline]
    pub fn boolean(&mut self, key: &str, v: bool) {
        self.head(tag::BOOLEAN, key);
        self.buf.push(v as u8);
    }

    /// Null.
    #[inline]
    pub fn null(&mut self, key: &str) {
        self.head(tag::NULL, key);
    }

    /// Binary data.
    pub fn binary(&mut self, key: &str, subtype: u8, bytes: &[u8]) {
        self.head(tag::BINARY, key);
        match i32::try_from(bytes.len()) {
            Ok(n) => self.buf.extend_from_slice(&n.to_le_bytes()),
            Err(_) => self.fail("binary data larger than 2 GiB"),
        }
        self.buf.push(subtype);
        self.buf.extend_from_slice(bytes);
    }

    /// An embedded document.
    #[inline]
    pub fn document<D: Document + ?Sized>(&mut self, key: &str, d: &D) {
        self.head(tag::DOCUMENT, key);
        let at = self.begin();
        d.write_fields(self);
        self.end(at);
    }

    /// An array of `items`.
    pub fn array<I>(&mut self, key: &str, items: I)
    where
        I: IntoIterator,
        I::Item: ToBson,
    {
        self.head(tag::ARRAY, key);
        let at = self.begin();
        let mut k = IndexKey::new();
        for v in items {
            v.write_bson(k.as_str(), self);
            k.incr();
        }
        self.end(at);
    }

    /// Opens an embedded document named `key`: what is written next goes
    /// in it, until [`close`](Self::close).
    #[inline]
    pub fn open_document(&mut self, key: &str) -> Mark {
        self.head(tag::DOCUMENT, key);
        Mark(self.begin())
    }

    /// Opens an array named `key`: what is written next goes in it, keyed
    /// `"0"`, `"1"`, ..., until [`close`](Self::close).
    #[inline]
    pub fn open_array(&mut self, key: &str) -> Mark {
        self.head(tag::ARRAY, key);
        Mark(self.begin())
    }

    /// Closes the document or array `mark` opened.
    #[inline]
    pub fn close(&mut self, mark: Mark) {
        self.end(mark.0)
    }

    /// The raw elements of a document, copied as they are.
    #[inline]
    pub(crate) fn raw_fields(&mut self, d: Doc<'_>) {
        let b = d.as_bytes();
        self.buf.extend_from_slice(b.get(4..b.len().saturating_sub(1)).unwrap_or_default());
    }

    /// A raw value of type `t`.
    fn raw(&mut self, t: u8, key: &str, v: &[u8]) {
        self.head(t, key);
        self.buf.extend_from_slice(v);
    }
}

/// Where an embedded document or array opened, to close it.
#[must_use]
pub struct Mark(usize);

/// An array's keys, `"0"`, `"1"`, ..., counted in place as decimal text.
pub(crate) struct IndexKey {
    digits: [u8; 20],
    start: usize,
}

impl IndexKey {
    pub(crate) fn new() -> Self {
        IndexKey { digits: [b'0'; 20], start: 19 }
    }

    #[inline]
    pub(crate) fn as_str(&self) -> &str {
        std::str::from_utf8(self.digits.get(self.start..).unwrap_or_default()).unwrap_or("")
    }

    #[inline]
    pub(crate) fn incr(&mut self) {
        let mut i = self.digits.len();
        while i > 0 {
            i -= 1;
            match self.digits.get_mut(i) {
                Some(d) if *d == b'9' => *d = b'0',
                Some(d) => {
                    *d += 1;
                    break;
                }
                None => break,
            }
        }
        if i < self.start {
            self.start = i;
        }
    }
}

/// A value written as one BSON element. `key` is the element's name.
pub trait ToBson {
    /// Writes the element: type, key and value.
    fn write_bson(&self, key: &str, w: &mut Writer<'_>);
}

/// A document: a value written as fields. Implement it for a struct to
/// insert it or use it as a filter.
///
/// ```
/// use dbio_mongo::bson::{Document, Writer};
///
/// struct Item<'a> { id: i32, name: &'a str }
///
/// impl Document for Item<'_> {
///     fn write_fields(&self, w: &mut Writer<'_>) {
///         w.int32("_id", self.id);
///         w.string("name", self.name);
///     }
/// }
/// ```
pub trait Document {
    /// Writes the document's fields.
    fn write_fields(&self, w: &mut Writer<'_>);
}

impl<T: ToBson + ?Sized> ToBson for &T {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        (**self).write_bson(key, w)
    }
}

impl<T: ToBson + ?Sized> ToBson for &mut T {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        (**self).write_bson(key, w)
    }
}

impl<T: ToBson + ?Sized> ToBson for Box<T> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        (**self).write_bson(key, w)
    }
}

impl<D: Document + ?Sized> Document for &D {
    #[inline]
    fn write_fields(&self, w: &mut Writer<'_>) {
        (**self).write_fields(w)
    }
}

impl<D: Document + ?Sized> Document for &mut D {
    fn write_fields(&self, w: &mut Writer<'_>) {
        (**self).write_fields(w)
    }
}

impl<D: Document + ?Sized> Document for Box<D> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        (**self).write_fields(w)
    }
}

macro_rules! to_bson_via {
    ($($t:ty => $m:ident as $as:ty),* $(,)?) => {$(
        impl ToBson for $t {
            #[inline]
            fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
                w.$m(key, *self as $as)
            }
        }
    )*};
}

to_bson_via!(
    i8 => int32 as i32, i16 => int32 as i32, i32 => int32 as i32, u8 => int32 as i32, u16 => int32 as i32,
    i64 => int64 as i64, u32 => int64 as i64, f32 => double as f64, f64 => double as f64,
);

macro_rules! to_bson_wide {
    ($($t:ty),*) => {$(
        impl ToBson for $t {
            #[inline]
            fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
                match i64::try_from(*self) {
                    Ok(v) => w.int64(key, v),
                    Err(_) => {
                        w.int64(key, 0);
                        w.fail("an integer beyond the range of a BSON long")
                    }
                }
            }
        }
    )*};
}

to_bson_wide!(u64, isize, usize, i128, u128);

impl ToBson for bool {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.boolean(key, *self)
    }
}

impl ToBson for str {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.string(key, self)
    }
}

impl ToBson for String {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.string(key, self)
    }
}

impl ToBson for char {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        let mut b = [0u8; 4];
        w.string(key, self.encode_utf8(&mut b))
    }
}

impl<T: ToBson> ToBson for Option<T> {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        match self {
            Some(v) => v.write_bson(key, w),
            None => w.null(key),
        }
    }
}

impl<T: ToBson> ToBson for [T] {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.array(key, self)
    }
}

impl<T: ToBson, const N: usize> ToBson for [T; N] {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.array(key, self)
    }
}

impl<T: ToBson> ToBson for Vec<T> {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.array(key, self)
    }
}

impl ToBson for Null {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.null(key)
    }
}

impl ToBson for MinKey {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.head(tag::MIN_KEY, key)
    }
}

impl ToBson for MaxKey {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.head(tag::MAX_KEY, key)
    }
}

impl ToBson for ObjectId {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.raw(tag::OBJECT_ID, key, &self.0)
    }
}

impl ToBson for DateTime {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.raw(tag::DATE_TIME, key, &self.0.to_le_bytes())
    }
}

impl ToBson for SystemTime {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        DateTime::from(*self).write_bson(key, w)
    }
}

impl ToBson for Timestamp {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.head(tag::TIMESTAMP, key);
        w.buf.extend_from_slice(&self.increment.to_le_bytes());
        w.buf.extend_from_slice(&self.time.to_le_bytes());
    }
}

impl ToBson for Decimal128 {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.raw(tag::DECIMAL128, key, &self.0)
    }
}

impl ToBson for Binary<'_> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.binary(key, self.subtype, self.bytes)
    }
}

impl ToBson for Regex<'_> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.head(tag::REGEX, key);
        w.cstr(self.pattern);
        w.cstr(self.options);
    }
}

impl ToBson for Doc<'_> {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.raw(tag::DOCUMENT, key, self.data)
    }
}

impl Document for Doc<'_> {
    #[inline]
    fn write_fields(&self, w: &mut Writer<'_>) {
        w.raw_fields(*self)
    }
}

impl ToBson for DocBuf {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        self.as_doc().write_bson(key, w)
    }
}

impl Document for DocBuf {
    fn write_fields(&self, w: &mut Writer<'_>) {
        w.raw_fields(self.as_doc())
    }
}

impl ToBson for Array<'_> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.raw(tag::ARRAY, key, self.doc.data)
    }
}

impl ToBson for Bson<'_> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        match *self {
            Bson::Double(v) => w.double(key, v),
            Bson::String(s) => w.string(key, s),
            Bson::Document(d) => d.write_bson(key, w),
            Bson::Array(a) => a.write_bson(key, w),
            Bson::Binary(b) => b.write_bson(key, w),
            Bson::Undefined => w.head(tag::UNDEFINED, key),
            Bson::ObjectId(o) => o.write_bson(key, w),
            Bson::Boolean(b) => w.boolean(key, b),
            Bson::DateTime(d) => d.write_bson(key, w),
            Bson::Null => w.null(key),
            Bson::Regex(r) => r.write_bson(key, w),
            Bson::DbPointer(ns, id) => {
                w.head(tag::DB_POINTER, key);
                w.str_body(ns);
                w.buf.extend_from_slice(&id.0);
            }
            Bson::JavaScript(c) => {
                w.head(tag::JAVASCRIPT, key);
                w.str_body(c);
            }
            Bson::Symbol(s) => {
                w.head(tag::SYMBOL, key);
                w.str_body(s);
            }
            Bson::JavaScriptWithScope(c, s) => {
                w.head(tag::JAVASCRIPT_WITH_SCOPE, key);
                let at = w.buf.len();
                w.buf.extend_from_slice(&[0; 4]);
                w.str_body(c);
                w.buf.extend_from_slice(s.data);
                let n = w.buf.len() - at;
                if let Some(l) = w.buf.get_mut(at..at + 4) {
                    l.copy_from_slice(&(n as u32).to_le_bytes());
                }
            }
            Bson::Int32(v) => w.int32(key, v),
            Bson::Timestamp(t) => t.write_bson(key, w),
            Bson::Int64(v) => w.int64(key, v),
            Bson::Decimal128(d) => d.write_bson(key, w),
            Bson::MinKey => w.head(tag::MIN_KEY, key),
            Bson::MaxKey => w.head(tag::MAX_KEY, key),
        }
    }
}

/// The empty document.
impl Document for () {
    #[inline]
    fn write_fields(&self, _: &mut Writer<'_>) {}
}

impl ToBson for () {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self)
    }
}

impl<K: AsRef<str>, V: ToBson> Document for [(K, V)] {
    fn write_fields(&self, w: &mut Writer<'_>) {
        for (k, v) in self {
            v.write_bson(k.as_ref(), w);
        }
    }
}

impl<K: AsRef<str>, V: ToBson, const N: usize> Document for [(K, V); N] {
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.as_slice().write_fields(w)
    }
}

impl<K: AsRef<str>, V: ToBson> Document for Vec<(K, V)> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.as_slice().write_fields(w)
    }
}

impl<K: AsRef<str>, V: ToBson> Document for BTreeMap<K, V> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        for (k, v) in self {
            v.write_bson(k.as_ref(), w);
        }
    }
}

impl<K: AsRef<str>, V: ToBson> ToBson for BTreeMap<K, V> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self)
    }
}

impl<K: AsRef<str>, V: ToBson, H> Document for HashMap<K, V, H> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        for (k, v) in self {
            v.write_bson(k.as_ref(), w);
        }
    }
}

impl<K: AsRef<str>, V: ToBson, H> ToBson for HashMap<K, V, H> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self)
    }
}

/// A document's fields as a list on the stack: what [`doc!`](crate::doc)
/// builds. `Cons(key, value, rest)`, ended by [`Nil`].
#[derive(Clone, Copy, Debug)]
pub struct Cons<K, V, R>(pub K, pub V, pub R);

/// The end of a [`Cons`] list, and of an [`ArrCons`] list.
#[derive(Clone, Copy, Debug, Default)]
pub struct Nil;

impl Document for Nil {
    #[inline(always)]
    fn write_fields(&self, _: &mut Writer<'_>) {}
}

impl ToBson for Nil {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self)
    }
}

impl<K: AsRef<str>, V: ToBson, R: Document> Document for Cons<K, V, R> {
    #[inline(always)]
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.1.write_bson(self.0.as_ref(), w);
        self.2.write_fields(w);
    }
}

impl<K: AsRef<str>, V: ToBson, R: Document> ToBson for Cons<K, V, R> {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self)
    }
}

/// An array's elements as a list on the stack, of any mix of types, in
/// an [`Arr`]. Ended by [`Nil`].
#[derive(Clone, Copy, Debug)]
pub struct ArrCons<V, R>(pub V, pub R);

/// Elements written with their index keys.
pub trait ArrayItems {
    /// Writes the elements, keys counting on from `k`.
    #[doc(hidden)]
    fn write_items(&self, k: &mut IndexKeyRef<'_>, w: &mut Writer<'_>);
}

/// The running index key of an array being written.
#[doc(hidden)]
pub struct IndexKeyRef<'k>(&'k mut IndexKey);

impl ArrayItems for Nil {
    #[inline(always)]
    fn write_items(&self, _: &mut IndexKeyRef<'_>, _: &mut Writer<'_>) {}
}

impl<V: ToBson, R: ArrayItems> ArrayItems for ArrCons<V, R> {
    #[inline(always)]
    fn write_items(&self, k: &mut IndexKeyRef<'_>, w: &mut Writer<'_>) {
        self.0.write_bson(k.0.as_str(), w);
        k.0.incr();
        self.1.write_items(k, w);
    }
}

/// An array of the elements of an [`ArrCons`] list: what
/// [`arr!`](crate::arr) builds.
#[derive(Clone, Copy, Debug)]
pub struct Arr<T>(pub T);

impl<T: ArrayItems> ToBson for Arr<T> {
    #[inline]
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.head(tag::ARRAY, key);
        let at = w.begin();
        let mut k = IndexKey::new();
        self.0.write_items(&mut IndexKeyRef(&mut k), w);
        w.end(at);
    }
}

/// Builds a [`Document`] on the stack, in a JSON-like syntax: keys are
/// string literals or a variable in parentheses, values any expression,
/// `{ ... }` for an embedded document and `[ ... ]` for an array of any mix
/// of values. Nothing is allocated; the values are written straight into
/// the request.
///
/// ```
/// use dbio_mongo::doc;
/// let min = 18;
/// let filter = doc! { "age": { "$gte": min }, "tags": ["a", 1, { "b": true }] };
/// # let _ = filter;
/// ```
#[macro_export]
macro_rules! doc {
    () => { $crate::bson::Nil };
    ($k:tt : { $($inner:tt)* } $(, $($rest:tt)*)?) => {
        $crate::bson::Cons($k, $crate::doc!{ $($inner)* }, $crate::doc!{ $($($rest)*)? })
    };
    ($k:tt : [ $($inner:tt)* ] $(, $($rest:tt)*)?) => {
        $crate::bson::Cons($k, $crate::arr![ $($inner)* ], $crate::doc!{ $($($rest)*)? })
    };
    ($k:tt : $v:expr $(, $($rest:tt)*)?) => {
        $crate::bson::Cons($k, $v, $crate::doc!{ $($($rest)*)? })
    };
}

/// Builds an array of any mix of values on the stack, written as BSON: the
/// array counterpart of [`doc!`](crate::doc).
#[macro_export]
macro_rules! arr {
    ($($t:tt)*) => { $crate::bson::Arr($crate::__arr_items!($($t)*)) };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __arr_items {
    () => { $crate::bson::Nil };
    ({ $($inner:tt)* } $(, $($rest:tt)*)?) => {
        $crate::bson::ArrCons($crate::doc!{ $($inner)* }, $crate::__arr_items!($($($rest)*)?))
    };
    ([ $($inner:tt)* ] $(, $($rest:tt)*)?) => {
        $crate::bson::ArrCons($crate::arr![ $($inner)* ], $crate::__arr_items!($($($rest)*)?))
    };
    ($v:expr $(, $($rest:tt)*)?) => {
        $crate::bson::ArrCons($v, $crate::__arr_items!($($($rest)*)?))
    };
}

/// An array written from an iterator, once: for an array built from data
/// without collecting it first.
pub struct ArrayOf<I>(std::cell::Cell<Option<I>>);

impl<I> ArrayOf<I> {
    /// The array of what `items` yields.
    pub fn new(items: I) -> Self {
        ArrayOf(std::cell::Cell::new(Some(items)))
    }
}

impl<I> ToBson for ArrayOf<I>
where
    I: IntoIterator,
    I::Item: ToBson,
{
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        match self.0.take() {
            Some(items) => w.array(key, items),
            None => {
                w.array(key, std::iter::empty::<()>());
                w.fail("an ArrayOf written twice");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build<D: Document + ?Sized>(d: &D) -> DocBuf {
        DocBuf::from_doc(d).unwrap()
    }

    #[test]
    fn round_trip() {
        let id = ObjectId::new();
        let t = DateTime(1_700_000_000_123);
        let d = build(&crate::doc! {
            "i": 1, "l": 2i64, "f": 1.5, "s": "héllo", "b": true, "n": Null, "o": Some(3), "none": None::<i32>,
            "id": id, "t": t, "bin": Binary { subtype: 4, bytes: &[1, 2, 3] },
            "nested": { "x": [1, "two", { "three": 3.0 }, [4]] },
            "list": vec![1u8, 2, 3], "re": Regex { pattern: "^a", options: "i" },
            "ts": Timestamp { time: 7, increment: 9 }, "big": u64::MAX >> 1, "min": MinKey, "max": MaxKey,
        });
        let d = d.as_doc();
        assert_eq!(d.get::<i32>("i").unwrap(), 1);
        assert_eq!(d.get::<i64>("i").unwrap(), 1);
        assert_eq!(d.get::<i64>("l").unwrap(), 2);
        assert_eq!(d.get::<f64>("f").unwrap(), 1.5);
        assert_eq!(d.get::<&str>("s").unwrap(), "héllo");
        assert!(d.get::<bool>("b").unwrap());
        assert_eq!(d.get::<Option<i32>>("n").unwrap(), None);
        assert_eq!(d.get::<Option<i32>>("o").unwrap(), Some(3));
        assert_eq!(d.get::<Option<i32>>("none").unwrap(), None);
        assert_eq!(d.get::<Option<i32>>("absent").unwrap(), None);
        assert!(d.get::<i32>("absent").is_err());
        assert!(d.get::<i32>("s").is_err());
        assert_eq!(d.get::<ObjectId>("id").unwrap(), id);
        assert_eq!(d.get::<DateTime>("t").unwrap(), t);
        assert_eq!(d.get::<Binary>("bin").unwrap(), Binary { subtype: 4, bytes: &[1, 2, 3] });
        let x: Array = d.get::<Doc>("nested").unwrap().get("x").unwrap();
        assert_eq!(x.len(), 4);
        let mut it = x.iter();
        assert_eq!(it.next().unwrap().unwrap(), Bson::Int32(1));
        assert_eq!(it.next().unwrap().unwrap(), Bson::String("two"));
        match it.next().unwrap().unwrap() {
            Bson::Document(d) => assert_eq!(d.get::<f64>("three").unwrap(), 3.0),
            v => panic!("{v:?}"),
        }
        assert_eq!(d.get::<Vec<u8>>("list").unwrap(), vec![1, 2, 3]);
        assert_eq!(d.get::<Regex>("re").unwrap(), Regex { pattern: "^a", options: "i" });
        assert_eq!(d.get::<Timestamp>("ts").unwrap(), Timestamp { time: 7, increment: 9 });
        assert_eq!(d.get::<u64>("big").unwrap(), u64::MAX >> 1);
        assert_eq!(d.value("min").unwrap(), Some(Bson::MinKey));
        assert_eq!(d.iter().count(), 18);
        let text = d.to_string();
        assert!(text.starts_with("{ \"i\": 1, \"l\": 2, \"f\": 1.5, \"s\": \"héllo\""), "{text}");
    }

    #[test]
    fn writer_refusals() {
        assert!(DocBuf::from_doc(&crate::doc! { "a\0b": 1 }).is_err());
        assert!(DocBuf::from_doc(&crate::doc! { "a": u64::MAX }).is_err());
        assert!(DocBuf::from_doc(&crate::doc! { "a": "nul\0inside is fine" }).is_ok());
    }

    #[test]
    fn index_keys() {
        let mut k = IndexKey::new();
        let mut s = String::new();
        for i in 0..1200 {
            assert_eq!(k.as_str(), i.to_string());
            k.incr();
        }
        s.push_str(k.as_str());
        assert_eq!(s, "1200");
    }

    #[test]
    fn object_ids() {
        let a = ObjectId::new();
        let b = ObjectId::new();
        assert_ne!(a, b);
        assert_eq!(a.to_string().parse::<ObjectId>().unwrap(), a);
        assert!("zz".parse::<ObjectId>().is_err());
        assert!(a.timestamp() > 1_700_000_000);
    }

    #[test]
    fn decimals() {
        let d = |hi: u64, lo: u64| {
            let mut b = [0u8; 16];
            b[..8].copy_from_slice(&lo.to_le_bytes());
            b[8..].copy_from_slice(&hi.to_le_bytes());
            Decimal128(b).to_string()
        };
        assert_eq!(d(0x3040000000000000, 0), "0");
        assert_eq!(d(0x3040000000000000, 1), "1");
        assert_eq!(d(0xB040000000000000, 1), "-1");
        assert_eq!(d(0x303C000000000000, 12345), "123.45");
        assert_eq!(d(0x3034000000000000, 1), "0.000001");
        assert_eq!(d(0x3032000000000000, 1), "1E-7");
        assert_eq!(d(0x3042000000000000, 1), "1E+1");
        assert_eq!(d(0x7C00000000000000, 0), "NaN");
        assert_eq!(d(0x7800000000000000, 0), "Infinity");
        assert_eq!(d(0xF800000000000000, 0), "-Infinity");
    }

    #[test]
    fn dates() {
        let t = SystemTime::from(DateTime(-1));
        assert_eq!(DateTime::from(t), DateTime(-1));
        assert_eq!(DateTime::from(UNIX_EPOCH - Duration::from_micros(500)), DateTime(-1));
        assert_eq!(DateTime::from(UNIX_EPOCH + Duration::from_millis(5)), DateTime(5));
    }

    #[test]
    fn broken_documents_are_errors() {
        assert!(Doc::from_bytes(&[4, 0, 0, 0]).is_err());
        assert!(Doc::from_bytes(&[5, 0, 0, 0, 1]).is_err());
        // A string whose length runs past the end.
        let d = Doc::from_bytes(&[13, 0, 0, 0, 2, b'a', 0, 100, 0, 0, 0, 0, 0]).unwrap();
        assert!(d.get::<&str>("a").is_err());
        assert!(d.iter().next().unwrap().is_err());
        // An unknown type.
        let d = Doc::from_bytes(&[8, 0, 0, 0, 0x55, b'a', 0, 0]).unwrap();
        assert!(d.value("a").is_err());
    }
}
