//! GraphSON 3.0 values, read in place from a reply, and written from Rust
//! values for bindings.
//!
//! A [`Value`] is a view of the reply's JSON: a string is lent from it (or
//! from the unescaped copy the connection made when the reply came), and a
//! list, a map, a vertex or a path is read item by item as it is walked.

use crate::error::{Error, Result};
use crate::graphbinary::Bin;
use crate::json::{Doc, Raw, Str, write_float, write_int, write_str};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A value, read in place. See the module's description.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Value<'a> {
    /// `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer: `g:Int32`, `g:Int64`, `gx:Int16`, `gx:Byte`, or a
    /// plain JSON one.
    Int(i64),
    /// A float: `g:Double`, `g:Float`, or a plain JSON one.
    Float(f64),
    /// A `gx:BigInteger`, as its digits.
    BigInteger(&'a str),
    /// A `gx:BigDecimal`, as its digits.
    BigDecimal(&'a str),
    /// A string (`gx:Char` and `g:Class` too).
    String(Str<'a>),
    /// A `g:UUID`.
    Uuid(Str<'a>),
    /// A `g:Date` or `g:Timestamp`: milliseconds since the Unix epoch.
    Date(i64),
    /// A `gx:ByteBuffer`, as its base64.
    Bytes(Str<'a>),
    /// A `g:T` token, such as `id` or `label`.
    T(Str<'a>),
    /// A `g:Direction`: `OUT`, `IN` or `BOTH`.
    Direction(Str<'a>),
    /// A `g:List`, or a plain JSON array.
    List(List<'a>),
    /// A `g:Set`.
    Set(List<'a>),
    /// A `g:Map`.
    Map(Map<'a>),
    /// A `g:BulkSet`: items with their counts.
    BulkSet(BulkSet<'a>),
    /// A plain JSON object.
    Object(Object<'a>),
    /// A vertex.
    Vertex(Vertex<'a>),
    /// An edge.
    Edge(Edge<'a>),
    /// A vertex's property.
    VertexProperty(VertexProperty<'a>),
    /// An edge's or a meta-property.
    Property(Property<'a>),
    /// A path.
    Path(Path<'a>),
    /// A traverser: a value and how many times it stands.
    Traverser(Traverser<'a>),
    /// A JanusGraph edge id.
    RelationId(Str<'a>),
    /// Any other typed value.
    Typed(Typed<'a>),
}

impl<'a> Value<'a> {
    /// The value's GraphSON type, for errors.
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Int(_) => "integer",
            Value::Float(_) => "float",
            Value::BigInteger(_) => "gx:BigInteger",
            Value::BigDecimal(_) => "gx:BigDecimal",
            Value::String(_) => "string",
            Value::Uuid(_) => "g:UUID",
            Value::Date(_) => "g:Date",
            Value::Bytes(_) => "gx:ByteBuffer",
            Value::T(_) => "g:T",
            Value::Direction(_) => "g:Direction",
            Value::List(_) => "g:List",
            Value::Set(_) => "g:Set",
            Value::Map(_) => "g:Map",
            Value::BulkSet(_) => "g:BulkSet",
            Value::Object(_) => "object",
            Value::Vertex(_) => "g:Vertex",
            Value::Edge(_) => "g:Edge",
            Value::VertexProperty(_) => "g:VertexProperty",
            Value::Property(_) => "g:Property",
            Value::Path(_) => "g:Path",
            Value::Traverser(_) => "g:Traverser",
            Value::RelationId(_) => "janusgraph:RelationIdentifier",
            Value::Typed(_) => "typed",
        }
    }

    /// Whether it is `null`.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Converts the value to `T`.
    #[inline]
    pub fn get<T: FromValue<'a>>(self) -> Result<T> {
        T::from_value(self)
    }
}

/// The JSON of a value, as it came: to send a value back as a binding.
#[derive(Clone, Copy)]
pub struct RawJson<'a>(pub(crate) &'a [u8]);

impl<'a> RawJson<'a> {
    /// JSON to send as it is, such as an id kept from an earlier reply;
    /// checked to be one JSON value.
    pub fn new(json: &'a str) -> Result<Self> {
        crate::json::check(json.as_bytes(), &mut crate::json::Parsed::default())?;
        Ok(RawJson(json.as_bytes()))
    }

    /// The JSON text.
    pub fn as_str(&self) -> &'a str {
        std::str::from_utf8(self.0).unwrap_or_default()
    }
}

impl fmt::Debug for RawJson<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The most items a bulk set expands to.
const MAX_ITEMS: usize = 1 << 20;

const BADV: Error = Error::Protocol("a malformed GraphSON value");

fn int(raw: Raw<'_>, bits: u32) -> Result<i64> {
    let s = std::str::from_utf8(raw.bytes()).map_err(|_| BADV)?;
    let n: i64 = s.parse().map_err(|_| BADV)?;
    if bits < 64 && (n < -(1i64 << (bits - 1)) || n >= 1i64 << (bits - 1)) {
        return Err(BADV);
    }
    Ok(n)
}

fn float(raw: Raw<'_>) -> Result<f64> {
    if let Some(s) = raw.str() {
        return match s.as_bytes() {
            b"NaN" => Ok(f64::NAN),
            b"Infinity" => Ok(f64::INFINITY),
            b"-Infinity" => Ok(f64::NEG_INFINITY),
            _ => Err(BADV),
        };
    }
    std::str::from_utf8(raw.bytes()).map_err(|_| BADV)?.parse().map_err(|_| BADV)
}

fn number_str<'a>(raw: Raw<'a>) -> Result<&'a str> {
    match raw.first() {
        b'-' | b'0'..=b'9' => std::str::from_utf8(raw.bytes()).map_err(|_| BADV),
        // Some servers quote big numbers.
        b'"' => raw.str().map(|s| s.as_str()).ok_or(BADV),
        _ => Err(BADV),
    }
}

/// Reads the value at `raw`.
pub(crate) fn decode(raw: Raw<'_>) -> Result<Value<'_>> {
    Ok(match raw.first() {
        b'n' => Value::Null,
        b't' => Value::Bool(true),
        b'f' => Value::Bool(false),
        b'"' => Value::String(raw.str().ok_or(BADV)?),
        b'[' => Value::List(List { n: Node::J(raw) }),
        b'-' | b'0'..=b'9' => {
            let b = raw.bytes();
            if b.iter().any(|c| matches!(c, b'.' | b'e' | b'E')) {
                Value::Float(float(raw)?)
            } else {
                match int(raw, 64) {
                    Ok(n) => Value::Int(n),
                    Err(_) => Value::BigInteger(number_str(raw)?),
                }
            }
        }
        b'{' => {
            if let Some((t, v)) = raw.typed() {
                return typed(t, Some(v), raw);
            }
            let (mut ty, mut val, mut n) = (None, None, 0);
            for (k, v) in raw.object().ok_or(BADV)? {
                n += 1;
                match k.as_bytes() {
                    b"@type" => ty = v.str(),
                    b"@value" => val = Some(v),
                    _ => {}
                }
            }
            match ty {
                Some(t) if n <= 2 => typed(t, val, raw)?,
                _ => Value::Object(Object { raw }),
            }
        }
        _ => return Err(BADV),
    })
}

fn typed<'a>(t: Str<'a>, v: Option<Raw<'a>>, whole: Raw<'a>) -> Result<Value<'a>> {
    let Some(v) = v else {
        return Ok(Value::Typed(Typed { type_name: t.as_str(), n: Node::J(whole), value: None }));
    };
    let s = || v.str().ok_or(BADV);
    let arr = |l: fn(List<'a>) -> Value<'a>| if v.first() == b'[' { Ok(l(List { n: Node::J(v) })) } else { Err(BADV) };
    let obj = || if v.first() == b'{' { Ok(v) } else { Err(BADV) };
    Ok(match t.as_bytes() {
        b"g:Int64" => Value::Int(int(v, 64)?),
        b"g:Int32" => Value::Int(int(v, 32)?),
        b"gx:Int16" => Value::Int(int(v, 16)?),
        b"gx:Byte" => Value::Int(int(v, 8)?),
        b"g:Double" | b"g:Float" => Value::Float(float(v)?),
        b"gx:BigInteger" => Value::BigInteger(number_str(v)?),
        b"gx:BigDecimal" => Value::BigDecimal(number_str(v)?),
        b"g:Date" | b"g:Timestamp" => Value::Date(int(v, 64)?),
        b"g:UUID" => Value::Uuid(s()?),
        b"g:Class" | b"gx:Char" => Value::String(s()?),
        b"gx:ByteBuffer" => Value::Bytes(s()?),
        b"g:T" => Value::T(s()?),
        b"g:Direction" => Value::Direction(s()?),
        b"g:List" => arr(Value::List)?,
        b"g:Set" => arr(Value::Set)?,
        b"g:Map" => arr(|l| Value::Map(Map { n: l.n }))?,
        b"g:BulkSet" => arr(|l| Value::BulkSet(BulkSet { n: l.n }))?,
        b"g:Vertex" => Value::Vertex(Vertex { n: Node::J(obj()?) }),
        b"g:Edge" => Value::Edge(Edge { n: Node::J(obj()?) }),
        b"g:VertexProperty" => Value::VertexProperty(VertexProperty { n: Node::J(obj()?) }),
        b"g:Property" => Value::Property(Property { n: Node::J(obj()?) }),
        b"g:Path" => Value::Path(Path { n: Node::J(obj()?) }),
        b"g:Traverser" => Value::Traverser(Traverser { n: Node::J(obj()?) }),
        b"janusgraph:RelationIdentifier" => {
            Value::RelationId(obj()?.member("relationId").and_then(|r| r.str()).ok_or(BADV)?)
        }
        _ => Value::Typed(Typed { type_name: t.as_str(), n: Node::J(whole), value: Some(Node::J(v)) }),
    })
}

/// The value of member `key`, `null` if there is none.
fn member<'a>(raw: Raw<'a>, key: &str) -> Result<Value<'a>> {
    match raw.member(key) {
        Some(v) => decode(v),
        None => Ok(Value::Null),
    }
}

fn member_str<'a>(raw: Raw<'a>, key: &str) -> &'a str {
    raw.member(key).and_then(|v| v.str()).map_or("", |s| s.as_str())
}

/// Where a list, a map, a vertex or another compound value lies: in a
/// GraphSON reply or a GraphBinary one.
#[derive(Clone, Copy)]
pub(crate) enum Node<'a> {
    J(Raw<'a>),
    B(Bin<'a>),
    /// Nothing: an empty list.
    Empty,
}

/// A list's or a set's items.
#[derive(Clone, Copy)]
pub struct List<'a> {
    pub(crate) n: Node<'a>,
}

/// The values of the items a list's iterator gives, in either format.
enum Either<A, B> {
    A(A),
    B(B),
    None,
}

impl<T, A: Iterator<Item = T>, B: Iterator<Item = T>> Iterator for Either<A, B> {
    type Item = T;

    #[inline]
    fn next(&mut self) -> Option<T> {
        match self {
            Either::A(a) => a.next(),
            Either::B(b) => b.next(),
            Either::None => None,
        }
    }
}

impl<'a> List<'a> {
    /// The items.
    pub fn iter(&self) -> impl Iterator<Item = Result<Value<'a>>> + use<'a> {
        match self.n {
            Node::J(raw) => Either::A(raw.array().into_iter().flatten().map(decode)),
            Node::B(b) => Either::B(b.items(1).map(move |i| i.and_then(|i| b.value(i)))),
            Node::Empty => Either::None,
        }
    }

    /// The items, converted to `T`.
    pub fn iter_as<T: FromValue<'a>>(&self) -> impl Iterator<Item = Result<T>> + use<'a, T> {
        self.iter().map(|v| v.and_then(T::from_value))
    }

    /// The number of items.
    pub fn len(&self) -> usize {
        match self.n {
            Node::J(raw) => raw.array().map_or(0, Iterator::count),
            Node::B(b) => b.count(),
            Node::Empty => 0,
        }
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        match self.n {
            Node::J(raw) => raw.array().and_then(|mut i| i.next()).is_none(),
            _ => self.len() == 0,
        }
    }

    /// Item `i`.
    pub fn get(&self, i: usize) -> Result<Option<Value<'a>>> {
        self.iter().nth(i).transpose()
    }
}

/// A `g:Map`'s entries, keys of any type.
#[derive(Clone, Copy)]
pub struct Map<'a> {
    pub(crate) n: Node<'a>,
}

/// The values a list of alternating keys and values gives, paired.
fn pairs<'a>(
    mut items: impl Iterator<Item = Result<Value<'a>>> + 'a,
    odd: &'static str,
) -> impl Iterator<Item = Result<(Value<'a>, Value<'a>)>> + 'a {
    std::iter::from_fn(move || {
        let k = items.next()?;
        Some(match items.next() {
            Some(v) => k.and_then(|k| Ok((k, v?))),
            None => Err(Error::Protocol(odd)),
        })
    })
}

impl<'a> Map<'a> {
    /// The entries.
    pub fn iter(&self) -> impl Iterator<Item = Result<(Value<'a>, Value<'a>)>> + use<'a> {
        let items = match self.n {
            Node::J(raw) => Either::A(raw.array().into_iter().flatten().map(decode)),
            Node::B(b) => Either::B(b.items(2).map(move |i| i.and_then(|i| b.value(i)))),
            Node::Empty => Either::None,
        };
        pairs(items, "a map with an odd number of entries")
    }

    /// The number of entries.
    pub fn len(&self) -> usize {
        match self.n {
            Node::J(raw) => raw.array().map_or(0, Iterator::count) / 2,
            Node::B(b) => b.count(),
            Node::Empty => 0,
        }
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        match self.n {
            Node::J(raw) => raw.array().and_then(|mut i| i.next()).is_none(),
            _ => self.len() == 0,
        }
    }

    /// The value of the string key `key`, if there is one.
    #[inline]
    pub fn value(&self, key: &str) -> Result<Option<Value<'a>>> {
        match self.n {
            Node::J(raw) => map_value(raw, key),
            Node::B(b) => map_value_bin(b, key),
            Node::Empty => Ok(None),
        }
    }

    /// The value of `key` converted to `T`; a missing one converts as null.
    pub fn get<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        T::from_value(self.value(key)?.unwrap_or(Value::Null))
    }
}

/// The value of the string key `key` of a GraphSON map.
#[inline]
fn map_value<'a>(raw: Raw<'a>, key: &str) -> Result<Option<Value<'a>>> {
    let mut items = raw.array().into_iter().flatten();
    while let (Some(k), Some(v)) = (items.next(), items.next()) {
        if let Some(s) = k.str() {
            if s.eq_str(key) {
                return decode(v).map(Some);
            }
        } else if k.first() == b'{' {
            // A key such as a `g:T`: compared by its name.
            if let Ok(Value::T(s) | Value::String(s)) = decode(k) {
                if s.eq_str(key) {
                    return decode(v).map(Some);
                }
            }
        }
    }
    Ok(None)
}

/// The value of the string key `key` of a GraphBinary map.
#[inline(never)]
fn map_value_bin<'a>(b: Bin<'a>, key: &str) -> Result<Option<Value<'a>>> {
    let mut items = b.items(2);
    while let (Some(k), Some(v)) = (items.next(), items.next()) {
        if let Value::T(s) | Value::String(s) = b.value(k?)? {
            if s.eq_str(key) {
                return b.value(v?).map(Some);
            }
        }
    }
    Ok(None)
}

/// A plain JSON object's members.
#[derive(Clone, Copy)]
pub struct Object<'a> {
    pub(crate) raw: Raw<'a>,
}

impl<'a> Object<'a> {
    /// The members.
    pub fn iter(&self) -> impl Iterator<Item = Result<(&'a str, Value<'a>)>> + 'a {
        self.raw.object().into_iter().flatten().map(|(k, v)| Ok((k.as_str(), decode(v)?)))
    }

    /// The value of `key`, if there is one.
    pub fn value(&self, key: &str) -> Result<Option<Value<'a>>> {
        self.raw.member(key).map(decode).transpose()
    }

    /// The value of `key` converted to `T`; a missing one converts as null.
    pub fn get<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        T::from_value(self.value(key)?.unwrap_or(Value::Null))
    }
}

/// A `g:BulkSet`: items, each with how many times it stands.
#[derive(Clone, Copy)]
pub struct BulkSet<'a> {
    pub(crate) n: Node<'a>,
}

impl<'a> BulkSet<'a> {
    /// The items and their counts.
    pub fn iter(&self) -> impl Iterator<Item = Result<(Value<'a>, i64)>> + use<'a> {
        match self.n {
            Node::J(raw) => {
                let mut items = raw.array().into_iter().flatten();
                Either::A(std::iter::from_fn(move || {
                    let k = items.next()?;
                    Some(match items.next() {
                        Some(n) => decode(k).and_then(|k| Ok((k, i64::from_value(decode(n)?)?))),
                        None => Err(Error::Protocol("a bulk set with an odd number of entries")),
                    })
                }))
            }
            Node::B(b) => Either::B(b.bulk_items()),
            Node::Empty => Either::None,
        }
    }
}

const NOT_ELEMENT: Error = Error::Protocol("a malformed element");

/// The fields of an element read from GraphBinary: where each lies.
#[inline]
fn bin_fields<const N: usize>(n: Node<'_>, strs: [bool; N]) -> Result<(Bin<'_>, [usize; N])> {
    match n {
        Node::B(b) => Ok((b, b.fields(strs)?)),
        _ => Err(NOT_ELEMENT),
    }
}

/// A bare string field, "" if it cannot be read.
#[inline]
fn bin_str<'a>(b: Bin<'a>, i: usize) -> &'a str {
    b.str(i).map_or("", |s| s.as_str())
}

/// The id of an element, as GraphSON.
fn id_json<'a>(n: Node<'a>) -> RawJson<'a> {
    match n {
        Node::J(raw) => RawJson(raw.member("id").map_or(&b"null"[..], |r| r.bytes())),
        Node::B(b) => RawJson(match b.id_json(b.at) {
            [] => b"null",
            j => j,
        }),
        Node::Empty => RawJson(b"null"),
    }
}

/// A vertex.
#[derive(Clone, Copy)]
pub struct Vertex<'a> {
    pub(crate) n: Node<'a>,
}

/// A vertex in GraphBinary: id, label, properties.
const VERTEX: [bool; 3] = [false, true, false];

impl<'a> Vertex<'a> {
    /// The id, whatever type the graph gives it.
    pub fn id(&self) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, "id"),
            Node::B(b) => b.value(b.at),
            Node::Empty => Err(NOT_ELEMENT),
        }
    }

    /// The id's GraphSON, to send back as a binding. For a reply read as
    /// GraphBinary it is made from the id when the reply comes, for an id
    /// that is a number, a string or a UUID; `null` for any other.
    pub fn id_json(&self) -> RawJson<'a> {
        id_json(self.n)
    }

    /// The label.
    pub fn label(&self) -> &'a str {
        match self.n {
            Node::J(raw) => member_str(raw, "label"),
            _ => bin_fields(self.n, VERTEX).map_or("", |(b, f)| bin_str(b, f[1])),
        }
    }

    /// Every property, key by key; a key with more than one value (a
    /// multi-property) gives each.
    pub fn properties(&self) -> impl Iterator<Item = Result<VertexProperty<'a>>> + 'a {
        match self.n {
            Node::J(raw) => {
                let props = raw.member("properties").and_then(|p| p.object());
                Either::A(
                    props
                        .into_iter()
                        .flatten()
                        .flat_map(|(_, list)| list.array().into_iter().flatten())
                        .map(vertex_property),
                )
            }
            _ => Either::B(bin_props(self.n, VERTEX, 2).map(|v| match v? {
                Value::VertexProperty(p) => Ok(p),
                _ => Err(Error::Protocol("a vertex property that is not one")),
            })),
        }
    }

    /// The first property named `key`, if it has one.
    pub fn property(&self, key: &str) -> Result<Option<VertexProperty<'a>>> {
        match self.n {
            Node::J(raw) => {
                let Some(list) = raw.member("properties").and_then(|p| p.member(key)) else { return Ok(None) };
                list.array().and_then(|mut i| i.next()).map(vertex_property).transpose()
            }
            _ => {
                for p in self.properties() {
                    let p = p?;
                    if p.label() == key {
                        return Ok(Some(p));
                    }
                }
                Ok(None)
            }
        }
    }

    /// The value of the first property named `key`, converted to `T`; a
    /// missing one converts as null.
    pub fn value<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        match self.property(key)? {
            Some(p) => T::from_value(p.value()?),
            None => T::from_value(Value::Null),
        }
    }
}

/// The items of the list field `field` of a GraphBinary element: none if
/// it is null.
fn bin_props<'a, const N: usize>(
    n: Node<'a>,
    strs: [bool; N],
    field: usize,
) -> impl Iterator<Item = Result<Value<'a>>> + 'a {
    let list = bin_fields(n, strs).and_then(|(b, f)| b.value(f.get(field).copied().ok_or(NOT_ELEMENT)?));
    let (err, list) = match list {
        Ok(Value::List(l) | Value::Set(l)) => (None, Some(l)),
        Ok(Value::Null) => (None, None),
        Ok(_) => (Some(Error::Protocol("an element whose properties are not a list")), None),
        Err(e) => (Some(e), None),
    };
    err.map(Err).into_iter().chain(list.into_iter().flat_map(|l| l.iter()))
}

fn vertex_property(raw: Raw<'_>) -> Result<VertexProperty<'_>> {
    match decode(raw)? {
        Value::VertexProperty(p) => Ok(p),
        _ => Err(Error::Protocol("a vertex property that is not one")),
    }
}

/// The value of an edge's or a vertex property's property `key`: a
/// `g:Property` holds it.
fn prop_value<'a>(raw: Raw<'a>, key: &str) -> Result<Value<'a>> {
    match raw.member("properties").and_then(|p| p.member(key)) {
        Some(p) => match decode(p)? {
            Value::Property(p) => p.value(),
            v => Ok(v),
        },
        None => Ok(Value::Null),
    }
}

/// The properties of an edge or a vertex property, as key and value.
fn props<'a, const N: usize>(
    n: Node<'a>,
    strs: [bool; N],
    field: usize,
) -> impl Iterator<Item = Result<(&'a str, Value<'a>)>> + 'a {
    match n {
        Node::J(raw) => {
            let props = raw.member("properties").and_then(|p| p.object());
            Either::A(props.into_iter().flatten().map(|(k, v)| {
                Ok((
                    k.as_str(),
                    match decode(v)? {
                        Value::Property(p) => p.value()?,
                        v => v,
                    },
                ))
            }))
        }
        _ => Either::B(bin_props(n, strs, field).map(|v| match v? {
            Value::Property(p) => Ok((p.key(), p.value()?)),
            _ => Err(Error::Protocol("a property that is not one")),
        })),
    }
}

/// The property `key` of an edge or a vertex property.
fn prop<'a, const N: usize>(n: Node<'a>, strs: [bool; N], field: usize, key: &str) -> Result<Value<'a>> {
    match n {
        Node::J(raw) => prop_value(raw, key),
        _ => {
            for p in props(n, strs, field) {
                let (k, v) = p?;
                if k == key {
                    return Ok(v);
                }
            }
            Ok(Value::Null)
        }
    }
}

/// An edge.
#[derive(Clone, Copy)]
pub struct Edge<'a> {
    pub(crate) n: Node<'a>,
}

/// An edge in GraphBinary: id, label, in-vertex id and label, out-vertex
/// id and label, parent, properties.
const EDGE: [bool; 8] = [false, true, false, true, false, true, false, false];

impl<'a> Edge<'a> {
    fn field(&self, json: &str, i: usize) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, json),
            _ => {
                let (b, f) = bin_fields(self.n, EDGE)?;
                b.value(f.get(i).copied().ok_or(NOT_ELEMENT)?)
            }
        }
    }

    fn str_field(&self, json: &str, i: usize) -> &'a str {
        match self.n {
            Node::J(raw) => member_str(raw, json),
            _ => bin_fields(self.n, EDGE).map_or("", |(b, f)| f.get(i).map_or("", |&i| bin_str(b, i))),
        }
    }

    /// The id.
    pub fn id(&self) -> Result<Value<'a>> {
        self.field("id", 0)
    }

    /// The id's GraphSON, to send back as a binding; see
    /// [`Vertex::id_json`].
    pub fn id_json(&self) -> RawJson<'a> {
        id_json(self.n)
    }

    /// The label.
    pub fn label(&self) -> &'a str {
        self.str_field("label", 1)
    }

    /// The id of the vertex it goes out of.
    pub fn out_v(&self) -> Result<Value<'a>> {
        self.field("outV", 4)
    }

    /// The label of the vertex it goes out of.
    pub fn out_v_label(&self) -> &'a str {
        self.str_field("outVLabel", 5)
    }

    /// The id of the vertex it goes into.
    pub fn in_v(&self) -> Result<Value<'a>> {
        self.field("inV", 2)
    }

    /// The label of the vertex it goes into.
    pub fn in_v_label(&self) -> &'a str {
        self.str_field("inVLabel", 3)
    }

    /// The properties.
    pub fn properties(&self) -> impl Iterator<Item = Result<(&'a str, Value<'a>)>> + 'a {
        props(self.n, EDGE, 7)
    }

    /// The property `key` converted to `T`; a missing one converts as null.
    pub fn value<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        T::from_value(prop(self.n, EDGE, 7, key)?)
    }
}

/// A vertex's property, with its meta-properties.
#[derive(Clone, Copy)]
pub struct VertexProperty<'a> {
    pub(crate) n: Node<'a>,
}

/// A vertex property in GraphBinary: id, label, value, parent,
/// properties.
const VERTEX_PROPERTY: [bool; 5] = [false, true, false, false, false];

impl<'a> VertexProperty<'a> {
    /// The id.
    pub fn id(&self) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, "id"),
            Node::B(b) => b.value(b.at),
            Node::Empty => Err(NOT_ELEMENT),
        }
    }

    /// The key.
    pub fn label(&self) -> &'a str {
        match self.n {
            Node::J(raw) => member_str(raw, "label"),
            _ => bin_fields(self.n, VERTEX_PROPERTY).map_or("", |(b, f)| bin_str(b, f[1])),
        }
    }

    /// The value.
    pub fn value(&self) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, "value"),
            _ => {
                let (b, f) = bin_fields(self.n, VERTEX_PROPERTY)?;
                b.value(f[2])
            }
        }
    }

    /// The meta-properties.
    pub fn properties(&self) -> impl Iterator<Item = Result<(&'a str, Value<'a>)>> + 'a {
        props(self.n, VERTEX_PROPERTY, 4)
    }

    /// The meta-property `key` converted to `T`; a missing one converts as
    /// null.
    pub fn meta<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        T::from_value(prop(self.n, VERTEX_PROPERTY, 4, key)?)
    }
}

/// An edge's property, or a meta-property.
#[derive(Clone, Copy)]
pub struct Property<'a> {
    pub(crate) n: Node<'a>,
}

/// A property in GraphBinary: key, value, parent.
const PROPERTY: [bool; 3] = [true, false, false];

impl<'a> Property<'a> {
    /// The key.
    pub fn key(&self) -> &'a str {
        match self.n {
            Node::J(raw) => member_str(raw, "key"),
            Node::B(b) => bin_str(b, b.at),
            Node::Empty => "",
        }
    }

    /// The value.
    pub fn value(&self) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, "value"),
            _ => {
                let (b, f) = bin_fields(self.n, PROPERTY)?;
                b.value(f[1])
            }
        }
    }
}

/// A path: the objects it went through, and the labels each had.
#[derive(Clone, Copy)]
pub struct Path<'a> {
    pub(crate) n: Node<'a>,
}

impl<'a> Path<'a> {
    fn field(&self, json: &str, i: usize) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, json),
            _ => {
                let (b, f) = bin_fields(self.n, [false, false])?;
                b.value(f.get(i).copied().ok_or(NOT_ELEMENT)?)
            }
        }
    }

    /// The objects.
    pub fn objects(&self) -> Result<List<'a>> {
        match self.field("objects", 1)? {
            Value::List(l) => Ok(l),
            _ => Err(Error::Protocol("a path without its objects")),
        }
    }

    /// The labels, a set per object.
    pub fn labels(&self) -> Result<List<'a>> {
        match self.field("labels", 0)? {
            Value::List(l) => Ok(l),
            Value::Null => Ok(List { n: Node::Empty }),
            _ => Err(Error::Protocol("a path whose labels are not a list")),
        }
    }
}

/// A traverser: a value, standing `bulk` times.
#[derive(Clone, Copy)]
pub struct Traverser<'a> {
    pub(crate) n: Node<'a>,
}

impl<'a> Traverser<'a> {
    /// How many times the value stands.
    pub fn bulk(&self) -> Result<i64> {
        match self.n {
            Node::J(raw) => i64::from_value(member(raw, "bulk")?),
            Node::B(b) => b.i64(b.at),
            Node::Empty => Err(NOT_ELEMENT),
        }
    }

    /// The value.
    pub fn value(&self) -> Result<Value<'a>> {
        match self.n {
            Node::J(raw) => member(raw, "value"),
            Node::B(b) => b.value(b.at + 8),
            Node::Empty => Err(NOT_ELEMENT),
        }
    }
}

/// A typed value of a type this driver does not know.
#[derive(Clone, Copy)]
pub struct Typed<'a> {
    pub(crate) type_name: &'a str,
    pub(crate) n: Node<'a>,
    pub(crate) value: Option<Node<'a>>,
}

impl<'a> Typed<'a> {
    /// Its `@type`: for a GraphBinary value, the name GraphSON gives its
    /// type.
    pub fn type_name(&self) -> &'a str {
        self.type_name
    }

    /// Its `@value`, `null` if it has none. A GraphBinary enum (such as a
    /// `g:Order`) gives its name; other GraphBinary types give `null`.
    pub fn value(&self) -> Result<Value<'a>> {
        match self.value {
            Some(Node::J(raw)) => decode(raw),
            Some(Node::B(b)) => b.value(b.at),
            _ => Ok(Value::Null),
        }
    }

    /// The whole value's GraphSON; empty for a GraphBinary one.
    pub fn json(&self) -> RawJson<'a> {
        match self.n {
            Node::J(raw) => RawJson(raw.bytes()),
            _ => RawJson(b""),
        }
    }
}

// ---- Debug ----

fn list_debug<'a>(f: &mut fmt::Formatter<'_>, it: impl Iterator<Item = Result<Value<'a>>>) -> fmt::Result {
    let mut l = f.debug_list();
    for v in it {
        match v {
            Ok(v) => l.entry(&v),
            Err(e) => l.entry(&e),
        };
    }
    l.finish()
}

impl fmt::Debug for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("Null"),
            Value::Bool(b) => write!(f, "Bool({b})"),
            Value::Int(n) => write!(f, "Int({n})"),
            Value::Float(x) => write!(f, "Float({x:?})"),
            Value::BigInteger(s) => write!(f, "BigInteger({s})"),
            Value::BigDecimal(s) => write!(f, "BigDecimal({s})"),
            Value::String(s) => write!(f, "String({s:?})"),
            Value::Uuid(s) => write!(f, "Uuid({s})"),
            Value::Date(ms) => write!(f, "Date({ms})"),
            Value::Bytes(s) => write!(f, "Bytes({s})"),
            Value::T(s) => write!(f, "T({s})"),
            Value::Direction(s) => write!(f, "Direction({s})"),
            Value::List(l) => {
                f.write_str("List")?;
                list_debug(f, l.iter())
            }
            Value::Set(l) => {
                f.write_str("Set")?;
                list_debug(f, l.iter())
            }
            Value::Map(m) => fmt::Debug::fmt(m, f),
            Value::BulkSet(b) => {
                let mut l = f.debug_list();
                for e in b.iter() {
                    match e {
                        Ok(e) => l.entry(&e),
                        Err(e) => l.entry(&e),
                    };
                }
                l.finish()
            }
            Value::Object(o) => {
                let mut m = f.debug_map();
                for e in o.iter() {
                    match e {
                        Ok((k, v)) => m.entry(&k, &v),
                        Err(e) => m.entry(&"?", &e),
                    };
                }
                m.finish()
            }
            Value::Vertex(v) => fmt::Debug::fmt(v, f),
            Value::Edge(e) => fmt::Debug::fmt(e, f),
            Value::VertexProperty(p) => {
                write!(f, "VertexProperty({} = {:?})", p.label(), p.value().unwrap_or(Value::Null))
            }
            Value::Property(p) => write!(f, "Property({} = {:?})", p.key(), p.value().unwrap_or(Value::Null)),
            Value::Path(p) => {
                f.write_str("Path")?;
                match p.objects() {
                    Ok(l) => list_debug(f, l.iter()),
                    Err(e) => write!(f, "({e})"),
                }
            }
            Value::Traverser(t) => {
                write!(f, "Traverser({:?} x{})", t.value().unwrap_or(Value::Null), t.bulk().unwrap_or(0))
            }
            Value::RelationId(s) => write!(f, "RelationId({s})"),
            Value::Typed(t) => write!(f, "Typed({}: {:?})", t.type_name(), t.json()),
        }
    }
}

impl fmt::Debug for Map<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut m = f.debug_map();
        for e in self.iter() {
            match e {
                Ok((k, v)) => m.entry(&k, &v),
                Err(e) => m.entry(&"?", &e),
            };
        }
        m.finish()
    }
}

impl fmt::Debug for List<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        list_debug(f, self.iter())
    }
}

impl fmt::Debug for Vertex<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Vertex");
        s.field("id", &self.id().unwrap_or(Value::Null)).field("label", &self.label());
        for p in self.properties().flatten() {
            s.field(p.label(), &p.value().unwrap_or(Value::Null));
        }
        s.finish()
    }
}

impl fmt::Debug for Edge<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Edge");
        s.field("id", &self.id().unwrap_or(Value::Null))
            .field("label", &self.label())
            .field("out_v", &self.out_v().unwrap_or(Value::Null))
            .field("in_v", &self.in_v().unwrap_or(Value::Null));
        for (k, v) in self.properties().flatten() {
            s.field(k, &v);
        }
        s.finish()
    }
}

macro_rules! debug_via_value {
    ($($t:ident => $v:ident),*) => {$(
        impl fmt::Debug for $t<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(&Value::$v(*self), f)
            }
        }
    )*};
}
debug_via_value!(VertexProperty => VertexProperty, Property => Property, Path => Path, Traverser => Traverser,
    BulkSet => BulkSet, Object => Object, Typed => Typed);

// ---- Conversions out ----

/// A type a value converts to.
pub trait FromValue<'a>: Sized {
    /// Converts the value.
    fn from_value(v: Value<'a>) -> Result<Self>;
}

fn wrong(v: &Value<'_>, rust: &'static str) -> Error {
    Error::conversion(v.type_name(), rust, "another type")
}

impl<'a> FromValue<'a> for Value<'a> {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

impl FromValue<'_> for bool {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Bool(b) => Ok(b),
            v => Err(wrong(&v, "bool")),
        }
    }
}

macro_rules! int_from_value {
    ($($t:ty),*) => {$(
        impl FromValue<'_> for $t {
            #[inline]
            fn from_value(v: Value<'_>) -> Result<Self> {
                match v {
                    Value::Int(n) => <$t>::try_from(n)
                        .map_err(|_| Error::conversion("integer", stringify!($t), "out of range")),
                    Value::BigInteger(s) => s.parse()
                        .map_err(|_| Error::conversion("gx:BigInteger", stringify!($t), "out of range")),
                    v => Err(wrong(&v, stringify!($t))),
                }
            }
        }
    )*};
}
int_from_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, i128, u128);

impl FromValue<'_> for f64 {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Float(f) => Ok(f),
            Value::Int(n) if n.unsigned_abs() <= 1 << 53 => Ok(n as f64),
            Value::BigDecimal(s) => s.parse().map_err(|_| Error::conversion("gx:BigDecimal", "f64", "not a number")),
            v => Err(wrong(&v, "f64")),
        }
    }
}

impl FromValue<'_> for f32 {
    fn from_value(v: Value<'_>) -> Result<Self> {
        let f = f64::from_value(v)?;
        if f.is_finite() && f.abs() > f32::MAX as f64 {
            return Err(Error::conversion("float", "f32", "out of range"));
        }
        Ok(f as f32)
    }
}

impl<'a> FromValue<'a> for &'a str {
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::String(s)
            | Value::Uuid(s)
            | Value::T(s)
            | Value::Direction(s)
            | Value::RelationId(s)
            | Value::Bytes(s) => Ok(s.as_str()),
            Value::BigInteger(s) | Value::BigDecimal(s) => Ok(s),
            v => Err(wrong(&v, "&str")),
        }
    }
}

impl FromValue<'_> for String {
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&str>::from_value(v).map(str::to_owned)
    }
}

impl<'a> FromValue<'a> for Str<'a> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::String(s) | Value::Uuid(s) | Value::T(s) | Value::Direction(s) | Value::RelationId(s) => Ok(s),
            v => Err(wrong(&v, "Str")),
        }
    }
}

/// The bytes of a `gx:ByteBuffer`, decoded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bytes(pub Vec<u8>);

impl FromValue<'_> for Bytes {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Bytes(s) => dbio_core::base64::decode(s.as_bytes())
                .map(Bytes)
                .ok_or_else(|| Error::conversion("gx:ByteBuffer", "Bytes", "not base64")),
            v => Err(wrong(&v, "Bytes")),
        }
    }
}

impl FromValue<'_> for SystemTime {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Date(ms) => {
                let d = Duration::from_millis(ms.unsigned_abs());
                let t = if ms >= 0 { UNIX_EPOCH.checked_add(d) } else { UNIX_EPOCH.checked_sub(d) };
                t.ok_or_else(|| Error::conversion("g:Date", "SystemTime", "out of range"))
            }
            v => Err(wrong(&v, "SystemTime")),
        }
    }
}

macro_rules! view_from_value {
    ($($t:ident => $variant:ident),*) => {$(
        impl<'a> FromValue<'a> for $t<'a> {
            #[inline]
            fn from_value(v: Value<'a>) -> Result<Self> {
                match v {
                    Value::$variant(x) => Ok(x),
                    v => Err(wrong(&v, stringify!($t))),
                }
            }
        }
    )*};
}
view_from_value!(Vertex => Vertex, Edge => Edge, VertexProperty => VertexProperty, Property => Property,
    Path => Path, Map => Map, Object => Object, BulkSet => BulkSet, Traverser => Traverser, Typed => Typed);

impl<'a> FromValue<'a> for List<'a> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::List(l) | Value::Set(l) => Ok(l),
            v => Err(wrong(&v, "List")),
        }
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Vec<T> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        if let Value::BulkSet(b) = v {
            let mut out = Vec::new();
            for e in b.iter() {
                let (item, n) = e?;
                let n = usize::try_from(n).map_err(|_| Error::conversion("g:BulkSet", "Vec", "a negative count"))?;
                if n > MAX_ITEMS.saturating_sub(out.len()) {
                    return Err(Error::conversion("g:BulkSet", "Vec", "more items than the limit"));
                }
                for _ in 0..n {
                    out.push(T::from_value(item)?);
                }
            }
            return Ok(out);
        }
        List::from_value(v)?.iter_as().collect()
    }
}

fn string_map<'a, T: FromValue<'a>, M: FromIterator<(String, T)>>(v: Value<'a>, rust: &'static str) -> Result<M> {
    match v {
        Value::Map(m) => {
            m.iter().map(|e| e.and_then(|(k, v)| Ok((<&str>::from_value(k)?.to_owned(), T::from_value(v)?)))).collect()
        }
        Value::Object(o) => o.iter().map(|e| e.and_then(|(k, v)| Ok((k.to_owned(), T::from_value(v)?)))).collect(),
        v => Err(wrong(&v, rust)),
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for HashMap<String, T> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        string_map(v, "HashMap")
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for BTreeMap<String, T> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        string_map(v, "BTreeMap")
    }
}

// ---- Conversions in ----

/// A type that is written as GraphSON, for bindings.
pub trait ToValue {
    /// Appends the value's GraphSON.
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()>;
}

#[inline]
fn typed_int(out: &mut Vec<u8>, ty: &str, n: i128) {
    out.extend_from_slice(b"{\"@type\":\"");
    out.extend_from_slice(ty.as_bytes());
    out.extend_from_slice(b"\",\"@value\":");
    write_int(out, n);
    out.push(b'}');
}

impl<T: ToValue + ?Sized> ToValue for &T {
    #[inline]
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        (**self).to_value(out)
    }
}

impl<T: ToValue + ?Sized> ToValue for Box<T> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        (**self).to_value(out)
    }
}

impl<T: ToValue> ToValue for Option<T> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Some(v) => v.to_value(out),
            None => {
                out.extend_from_slice(b"null");
                Ok(())
            }
        }
    }
}

impl ToValue for () {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"null");
        Ok(())
    }
}

impl ToValue for bool {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(if *self { b"true" } else { b"false" });
        Ok(())
    }
}

macro_rules! int_to_value {
    ($($t:ty => $ty:literal),*) => {$(
        impl ToValue for $t {
            #[inline]
            fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
                typed_int(out, $ty, *self as i128);
                Ok(())
            }
        }
    )*};
}
int_to_value!(i8 => "gx:Byte", i16 => "gx:Int16", i32 => "g:Int32", i64 => "g:Int64", isize => "g:Int64",
    u8 => "g:Int32", u16 => "g:Int32", u32 => "g:Int64");

macro_rules! wide_to_value {
    ($($t:ty),*) => {$(
        impl ToValue for $t {
            #[inline]
            fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
                let n = *self as i128;
                typed_int(out, if i64::try_from(n).is_ok() { "g:Int64" } else { "gx:BigInteger" }, n);
                Ok(())
            }
        }
    )*};
}
wide_to_value!(u64, usize);

impl ToValue for i128 {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        typed_int(out, if i64::try_from(*self).is_ok() { "g:Int64" } else { "gx:BigInteger" }, *self);
        Ok(())
    }
}

impl ToValue for f64 {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"{\"@type\":\"g:Double\",\"@value\":");
        write_float(out, *self);
        out.push(b'}');
        Ok(())
    }
}

impl ToValue for f32 {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"{\"@type\":\"g:Float\",\"@value\":");
        write_float(out, *self as f64);
        out.push(b'}');
        Ok(())
    }
}

impl ToValue for str {
    #[inline]
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_str(out, self);
        Ok(())
    }
}

impl ToValue for String {
    #[inline]
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_str(out, self);
        Ok(())
    }
}

impl ToValue for SystemTime {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        let ms = match self.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i128,
            Err(e) => -(e.duration().as_millis() as i128),
        };
        typed_int(out, "g:Date", ms);
        Ok(())
    }
}

/// A UUID, sent as a `g:UUID`.
#[derive(Clone, Copy, Debug)]
pub struct Uuid<'a>(pub &'a str);

impl ToValue for Uuid<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"{\"@type\":\"g:UUID\",\"@value\":");
        write_str(out, self.0);
        out.push(b'}');
        Ok(())
    }
}

/// Bytes, sent as a `gx:ByteBuffer`.
#[derive(Clone, Copy, Debug)]
pub struct ByteBuffer<'a>(pub &'a [u8]);

impl ToValue for ByteBuffer<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"{\"@type\":\"gx:ByteBuffer\",\"@value\":\"");
        base64(out, self.0.iter().copied());
        out.extend_from_slice(b"\"}");
        Ok(())
    }
}

/// Appends the bytes `data` gives, in base64.
pub(crate) fn base64(out: &mut Vec<u8>, mut data: impl Iterator<Item = u8>) {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let sym = |v: u32| A.get(v as usize & 63).copied().unwrap_or(b'=');
    while let Some(a) = data.next() {
        let (b, c) = (data.next(), data.next());
        let n = (a as u32) << 16 | (b.unwrap_or(0) as u32) << 8 | c.unwrap_or(0) as u32;
        out.push(sym(n >> 18));
        out.push(sym(n >> 12));
        out.push(if b.is_some() { sym(n >> 6) } else { b'=' });
        out.push(if c.is_some() { sym(n) } else { b'=' });
        if c.is_none() {
            break;
        }
    }
}

impl ToValue for RawJson<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(self.0);
        Ok(())
    }
}

impl ToValue for Value<'_> {
    /// A value read from a reply goes back as it came: a scalar, or a list
    /// or a typed value of a GraphSON reply.
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        let typed_str = |out: &mut Vec<u8>, t: &[u8], s: &str| {
            out.extend_from_slice(b"{\"@type\":\"");
            out.extend_from_slice(t);
            out.extend_from_slice(b"\",\"@value\":");
            write_str(out, s);
            out.push(b'}');
        };
        match self {
            Value::Null => out.extend_from_slice(b"null"),
            Value::Bool(b) => return b.to_value(out),
            Value::Int(n) => typed_int(out, "g:Int64", *n as i128),
            Value::Float(f) => return f.to_value(out),
            Value::Date(ms) => typed_int(out, "g:Date", *ms as i128),
            Value::String(s) => write_str(out, s.as_str()),
            Value::Uuid(s) => typed_str(out, b"g:UUID", s.as_str()),
            Value::BigInteger(s) => typed_str(out, b"gx:BigInteger", s),
            Value::BigDecimal(s) => typed_str(out, b"gx:BigDecimal", s),
            Value::Bytes(s) => typed_str(out, b"gx:ByteBuffer", s.as_str()),
            Value::T(s) => typed_str(out, b"g:T", s.as_str()),
            Value::Direction(s) => typed_str(out, b"g:Direction", s.as_str()),
            Value::List(List { n: Node::J(raw) }) | Value::Set(List { n: Node::J(raw) }) => {
                out.extend_from_slice(b"{\"@type\":\"g:List\",\"@value\":");
                out.extend_from_slice(raw.bytes());
                out.push(b'}');
            }
            Value::List(l) | Value::Set(l) => {
                out.extend_from_slice(b"{\"@type\":\"g:List\",\"@value\":[");
                for (i, v) in l.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    v?.to_value(out)?;
                }
                out.extend_from_slice(b"]}");
            }
            Value::Typed(Typed { n: Node::J(raw), .. }) => out.extend_from_slice(raw.bytes()),
            _ => return Err(Error::Usage("this value cannot be sent back as a binding; send its id")),
        }
        Ok(())
    }
}

fn write_list<T: ToValue>(out: &mut Vec<u8>, items: &[T]) -> Result<()> {
    out.extend_from_slice(b"{\"@type\":\"g:List\",\"@value\":[");
    for (i, v) in items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        v.to_value(out)?;
    }
    out.extend_from_slice(b"]}");
    Ok(())
}

impl<T: ToValue> ToValue for [T] {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_list(out, self)
    }
}

impl<T: ToValue> ToValue for Vec<T> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_list(out, self)
    }
}

impl<T: ToValue, const N: usize> ToValue for [T; N] {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_list(out, self)
    }
}

fn write_map<'k, V: ToValue + 'k>(out: &mut Vec<u8>, entries: impl Iterator<Item = (&'k str, V)>) -> Result<()> {
    out.extend_from_slice(b"{\"@type\":\"g:Map\",\"@value\":[");
    for (i, (k, v)) in entries.enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_str(out, k);
        out.push(b',');
        v.to_value(out)?;
    }
    out.extend_from_slice(b"]}");
    Ok(())
}

impl<K: AsRef<str>, V: ToValue, S> ToValue for HashMap<K, V, S> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_map(out, self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

impl<K: AsRef<str>, V: ToValue> ToValue for BTreeMap<K, V> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_map(out, self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

/// Named values, as a `g:Map` or as a script's bindings:
/// `Props(&[("name", &"Ada"), ("age", &36)])`.
#[derive(Clone, Copy)]
pub struct Props<'a>(pub &'a [(&'a str, &'a dyn ToValue)]);

impl ToValue for Props<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        write_map(out, self.0.iter().map(|(k, v)| (*k, *v)))
    }
}

/// A script's bindings: values for the names it uses. `&()` for none, a
/// tuple of pairs (`&(("name", "Ada"), ("age", 36))`), a slice of
/// `(&str, &dyn ToValue)`, [`Props`], or a map.
pub trait Bindings {
    /// How many there are.
    fn count(&self) -> usize;
    /// Writes them as a JSON object.
    fn encode(&self, out: &mut Vec<u8>) -> Result<()>;
}

fn write_kvs<'k, V: ToValue + 'k>(out: &mut Vec<u8>, entries: impl Iterator<Item = (&'k str, V)>) -> Result<()> {
    out.push(b'{');
    for (i, (k, v)) in entries.enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_str(out, k);
        out.push(b':');
        v.to_value(out)?;
    }
    out.push(b'}');
    Ok(())
}

impl Bindings for () {
    #[inline]
    fn count(&self) -> usize {
        0
    }
    #[inline]
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"{}");
        Ok(())
    }
}

impl<B: Bindings + ?Sized> Bindings for &B {
    #[inline]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline]
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        (**self).encode(out)
    }
}

macro_rules! tuple_bindings {
    ($n:expr; $($k:ident $v:ident),+) => {
        impl<$($k: AsRef<str>, $v: ToValue),+> Bindings for ($(($k, $v),)+) {
            #[inline]
            fn count(&self) -> usize {
                $n
            }
            #[inline]
            #[allow(non_snake_case)]
            fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
                let ($(($k, $v),)+) = self;
                out.push(b'{');
                let mut _first = true;
                $(
                    if !_first {
                        out.push(b',');
                    }
                    _first = false;
                    write_str(out, $k.as_ref());
                    out.push(b':');
                    $v.to_value(out)?;
                )+
                out.push(b'}');
                Ok(())
            }
        }
    };
}
tuple_bindings!(1; K1 V1);
tuple_bindings!(2; K1 V1, K2 V2);
tuple_bindings!(3; K1 V1, K2 V2, K3 V3);
tuple_bindings!(4; K1 V1, K2 V2, K3 V3, K4 V4);
tuple_bindings!(5; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5);
tuple_bindings!(6; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6);
tuple_bindings!(7; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7);
tuple_bindings!(8; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8);
tuple_bindings!(9; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9);
tuple_bindings!(10; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9, K10 V10);
tuple_bindings!(11; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9, K10 V10, K11 V11);
tuple_bindings!(12; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9, K10 V10, K11 V11, K12 V12);

impl Bindings for [(&str, &dyn ToValue)] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        write_kvs(out, self.iter().map(|(k, v)| (*k, *v)))
    }
}

impl<const N: usize> Bindings for [(&str, &dyn ToValue); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(out)
    }
}

impl Bindings for Vec<(&str, &dyn ToValue)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(out)
    }
}

impl Bindings for Props<'_> {
    fn count(&self) -> usize {
        self.0.len()
    }
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        self.0.encode(out)
    }
}

impl<K: AsRef<str>, V: ToValue, S> Bindings for HashMap<K, V, S> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        write_kvs(out, self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

impl<K: AsRef<str>, V: ToValue> Bindings for BTreeMap<K, V> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        write_kvs(out, self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

/// The value at `at..end` of a checked message.
#[inline]
pub(crate) fn value_at(doc: Doc<'_>, at: usize) -> Result<Value<'_>> {
    decode(Raw::at(doc, at))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::{Parsed, check};

    fn with<R>(json: &str, f: impl FnOnce(Value<'_>) -> R) -> R {
        let mut p = Parsed::default();
        check(json.as_bytes(), &mut p).unwrap();
        f(value_at(Doc { json: json.as_bytes(), parsed: &p }, 0).unwrap())
    }

    #[test]
    fn values() {
        with(r#"{"@type":"g:Int32","@value":29}"#, |v| assert_eq!(v.get::<i32>().unwrap(), 29));
        let mut p = Parsed::default();
        let big = br#"{"@type":"g:Int32","@value":4294967296}"#;
        check(big, &mut p).unwrap();
        assert!(value_at(Doc { json: big, parsed: &p }, 0).is_err());
        with(r#"{"@type":"g:Double","@value":"NaN"}"#, |v| assert!(v.get::<f64>().unwrap().is_nan()));
        with(r#"{"@type":"gx:BigDecimal","@value":0.4}"#, |v| assert_eq!(v.get::<f64>().unwrap(), 0.4));
        with(r#"{"@type":"g:Date","@value":-1500}"#, |v| {
            assert_eq!(v.get::<SystemTime>().unwrap(), UNIX_EPOCH - Duration::from_millis(1500))
        });
        with(r#""a\"b""#, |v| assert_eq!(v.get::<&str>().unwrap(), "a\"b"));
        with(r#"{"@type":"g:List","@value":[1,2,{"@type":"g:Int64","@value":3}]}"#, |v| {
            assert_eq!(v.get::<Vec<i64>>().unwrap(), [1, 2, 3])
        });
        with(
            r#"{"@type":"g:Map","@value":["a",{"@type":"g:Int32","@value":1},{"@type":"g:T","@value":"id"},2]}"#,
            |v| {
                let m: Map = v.get().unwrap();
                assert_eq!(m.get::<i64>("a").unwrap(), 1);
                assert_eq!(m.get::<i64>("id").unwrap(), 2);
                assert_eq!(m.len(), 2);
            },
        );
        with(r#"{"@type":"g:BulkSet","@value":["x",{"@type":"g:Int64","@value":2}]}"#, |v| {
            assert_eq!(v.get::<Vec<String>>().unwrap(), ["x", "x"])
        });
        with(r#"{"a": 1, "@type": "x", "b": 2}"#, |v| assert!(matches!(v, Value::Object(_))));
        with(r#"{"@type":"x:Unknown","@value":{"k":1}}"#, |v| match v {
            Value::Typed(t) => {
                assert_eq!(t.type_name(), "x:Unknown");
                assert!(matches!(t.value().unwrap(), Value::Object(_)));
            }
            v => panic!("{v:?}"),
        });
        with("12345678901234567890123", |v| assert!(matches!(v, Value::BigInteger("12345678901234567890123"))));
        with(r#"{"@type":"gx:ByteBuffer","@value":"AAH/"}"#, |v| assert_eq!(v.get::<Bytes>().unwrap().0, [0, 1, 255]));
    }

    #[test]
    fn writing() {
        let mut out = Vec::new();
        Props(&[("a", &1i32), ("b", &"x"), ("c", &[1.5f64]), ("d", &None::<i64>), ("e", &ByteBuffer(&[0, 1, 255]))])
            .to_value(&mut out)
            .unwrap();
        assert_eq!(
            std::str::from_utf8(&out).unwrap(),
            r#"{"@type":"g:Map","@value":["a",{"@type":"g:Int32","@value":1},"b","x","c",{"@type":"g:List","@value":[{"@type":"g:Double","@value":1.5}]},"d",null,"e",{"@type":"gx:ByteBuffer","@value":"AAH/"}]}"#
        );
        out.clear();
        u64::MAX.to_value(&mut out).unwrap();
        assert_eq!(std::str::from_utf8(&out).unwrap(), r#"{"@type":"gx:BigInteger","@value":18446744073709551615}"#);
    }
}
