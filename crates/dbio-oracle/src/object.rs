//! Object and collection types: `CREATE TYPE ... AS OBJECT`, `VARRAY` and
//! nested tables, fetched as [`Object`] values.
//!
//! A column of such a type comes as the value's pickled image. Its type is
//! described once per connection from the data dictionary (`ALL_TYPE_ATTRS`
//! and `ALL_COLL_TYPES`), types nested in it too, and kept; the image is
//! unpacked when [`Row::object`](crate::Row::object) asks for it.

use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::types::{IntervalDs, IntervalYm, Number, Timestamp, TimestampTz, TypeInfo};
use std::fmt;
use std::sync::Arc;

/// The deepest objects nest, inside one another and in collections.
const MAX_DEPTH: usize = 64;
const LONG_LENGTH: u8 = 254;
const NULL_LENGTH: u8 = 255;
const ATOMIC_NULL: u8 = 253;
const IS_DEGENERATE: u8 = 0x10;
const NO_PREFIX_SEG: u8 = 0x04;

/// What a collection is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollectionKind {
    /// `VARRAY`.
    Varray,
    /// A nested table, `TABLE OF`.
    Table,
    /// A PL/SQL associative array, `INDEX BY`.
    IndexBy,
}

/// An object type or a collection type, as the data dictionary describes it.
#[derive(Debug)]
pub struct ObjectType {
    pub(crate) schema: String,
    pub(crate) name: String,
    pub(crate) collection: Option<CollectionKind>,
    /// An object's attributes in order, or a collection's one element.
    pub(crate) attrs: Vec<Attribute>,
}

/// An attribute of an object type, or the element of a collection type.
#[derive(Debug)]
pub struct Attribute {
    pub(crate) name: String,
    pub(crate) type_name: String,
    pub(crate) kind: AttrKind,
}

#[derive(Debug)]
pub(crate) enum AttrKind {
    Number,
    Integer,
    Float,
    Double,
    Bool,
    /// Text in the given character set.
    Text(u16),
    Raw,
    Date,
    Timestamp,
    TimestampTz,
    IntervalDs,
    IntervalYm,
    Lob,
    Ref,
    Xml,
    Object(Arc<ObjectType>),
    /// A type this driver does not read: its bytes are kept.
    Other,
}

impl ObjectType {
    /// The owner of the type.
    pub fn schema(&self) -> &str {
        &self.schema
    }
    /// The type's name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// What kind of collection it is; `None` for an object type.
    pub fn collection(&self) -> Option<CollectionKind> {
        self.collection
    }
    /// An object type's attributes, in order; for a collection, its one
    /// element, unnamed.
    pub fn attributes(&self) -> &[Attribute] {
        &self.attrs
    }
}

impl Attribute {
    /// The attribute's name; empty for a collection's element.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The attribute's type, as the data dictionary names it.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }
    /// The attribute's type when it is an object or collection type.
    pub fn object_type(&self) -> Option<&Arc<ObjectType>> {
        match &self.kind {
            AttrKind::Object(t) => Some(t),
            _ => None,
        }
    }
}

/// One value inside an object or a collection.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// NULL.
    Null,
    /// `NUMBER`, `INTEGER`, `FLOAT` and PL/SQL integers.
    Number(Number),
    /// `BINARY_FLOAT`.
    Float(f32),
    /// `BINARY_DOUBLE`.
    Double(f64),
    /// `BOOLEAN`.
    Bool(bool),
    /// `VARCHAR2`, `CHAR`, `NVARCHAR2`, `NCHAR`.
    Text(String),
    /// `RAW`, and types this driver does not read, as their bytes.
    Raw(Vec<u8>),
    /// `DATE`, `TIMESTAMP`, `TIMESTAMP WITH LOCAL TIME ZONE`.
    Timestamp(Timestamp),
    /// `TIMESTAMP WITH TIME ZONE`.
    TimestampTz(TimestampTz),
    /// `INTERVAL DAY TO SECOND`.
    IntervalDs(IntervalDs),
    /// `INTERVAL YEAR TO MONTH`.
    IntervalYm(IntervalYm),
    /// A LOB's locator; select the attribute itself to read the LOB.
    Lob(Vec<u8>),
    /// A `REF`: the object's reference, as the server packs it.
    Ref(Vec<u8>),
    /// An `XMLTYPE`, as text when the server sent it so.
    Xml(String),
    /// An object or a collection inside this one.
    Object(Object),
}

/// An instance of an object type, or a collection.
#[derive(Clone, Debug)]
pub struct Object {
    ty: Arc<ObjectType>,
    values: Vec<Value>,
    /// An associative array's indexes, one per element.
    indexes: Vec<i32>,
}

impl PartialEq for Object {
    fn eq(&self, o: &Self) -> bool {
        (Arc::ptr_eq(&self.ty, &o.ty) || (self.ty.schema == o.ty.schema && self.ty.name == o.ty.name))
            && self.values == o.values
            && self.indexes == o.indexes
    }
}

impl Object {
    /// The object's type.
    pub fn object_type(&self) -> &Arc<ObjectType> {
        &self.ty
    }
    /// The type's name.
    pub fn type_name(&self) -> &str {
        &self.ty.name
    }
    /// Whether it is a collection rather than an object.
    pub fn is_collection(&self) -> bool {
        self.ty.collection.is_some()
    }
    /// An object's attribute values in order, or a collection's elements.
    pub fn values(&self) -> &[Value] {
        &self.values
    }
    /// A collection's elements; empty for an object.
    pub fn elements(&self) -> &[Value] {
        if self.is_collection() { &self.values } else { &[] }
    }
    /// An associative array's indexes, in the order of its elements.
    pub fn indexes(&self) -> &[i32] {
        &self.indexes
    }
    /// An object's attributes with their names; nothing for a collection.
    pub fn attributes(&self) -> impl Iterator<Item = (&str, &Value)> {
        let n = if self.is_collection() { 0 } else { self.values.len() };
        self.ty.attrs.iter().map(|a| a.name.as_str()).zip(self.values.iter()).take(n)
    }
    /// An object's attribute by name, case ignored.
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.attributes().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v)
    }
}

/// Unpacks a column's pickled image.
pub(crate) fn unpack(ty: &Arc<ObjectType>, image: &[u8]) -> Result<Object> {
    let mut r = Pickle { b: image, at: 0 };
    r.object_image(ty, 0)
}

struct Pickle<'a> {
    b: &'a [u8],
    at: usize,
}

fn malformed() -> Error {
    Error::Protocol("a malformed object image")
}

impl<'a> Pickle<'a> {
    fn u8(&mut self) -> Result<u8> {
        let v = *self.b.get(self.at).ok_or_else(malformed)?;
        self.at += 1;
        Ok(v)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.at.checked_add(n).ok_or_else(malformed)?;
        let v = self.b.get(self.at..end).ok_or_else(malformed)?;
        self.at = end;
        Ok(v)
    }
    fn u32be(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes(b.try_into().map_err(|_| malformed())?))
    }
    fn length(&mut self) -> Result<usize> {
        let n = self.u8()?;
        Ok(if n == LONG_LENGTH { self.u32be()? as usize } else { n as usize })
    }
    /// A length-prefixed value; `None` for NULL.
    fn bytes(&mut self) -> Result<Option<&'a [u8]>> {
        let n = self.u8()?;
        if n == 0 || n == NULL_LENGTH {
            return Ok(None);
        }
        let n = if n == LONG_LENGTH { self.u32be()? as usize } else { n as usize };
        self.take(n).map(Some)
    }

    /// An image with its header: an object, or a collection.
    fn object_image(&mut self, ty: &Arc<ObjectType>, depth: usize) -> Result<Object> {
        if depth > MAX_DEPTH {
            return Err(Error::Protocol("objects nested too deep"));
        }
        let flags = self.u8()?;
        self.u8()?; // version
        self.length()?; // the image's length
        if flags & IS_DEGENERATE != 0 {
            return Err(Error::Unsupported("an object stored in a LOB"));
        }
        if flags & NO_PREFIX_SEG == 0 {
            let n = self.length()?;
            self.take(n)?;
        }
        self.body(ty, depth)
    }

    fn body(&mut self, ty: &Arc<ObjectType>, depth: usize) -> Result<Object> {
        let mut values = Vec::new();
        let mut indexes = Vec::new();
        match ty.collection {
            Some(kind) => {
                self.u8()?; // the collection's flags
                let n = self.length()?;
                let elem = ty.attrs.first().ok_or(Error::Protocol("a collection type with no element"))?;
                // Each element takes a byte at least.
                values.reserve(n.min(self.b.len().saturating_sub(self.at)));
                for _ in 0..n {
                    if kind == CollectionKind::IndexBy {
                        indexes.push(self.u32be()? as i32);
                    }
                    values.push(self.value(elem, true, depth)?);
                }
            }
            None => {
                values.reserve(ty.attrs.len());
                for a in &ty.attrs {
                    values.push(self.value(a, false, depth)?);
                }
            }
        }
        Ok(Object { ty: ty.clone(), values, indexes })
    }

    fn value(&mut self, a: &Attribute, in_collection: bool, depth: usize) -> Result<Value> {
        if let AttrKind::Object(t) = &a.kind {
            let first = *self.b.get(self.at).ok_or_else(malformed)?;
            let nested = t.collection.is_some() || in_collection;
            if first == ATOMIC_NULL || (nested && first == NULL_LENGTH) {
                self.at += 1;
                return Ok(Value::Null);
            }
            if nested {
                let Some(image) = self.bytes()? else { return Ok(Value::Null) };
                let mut r = Pickle { b: image, at: 0 };
                return r.object_image(t, depth + 1).map(Value::Object);
            }
            if depth >= MAX_DEPTH {
                return Err(Error::Protocol("objects nested too deep"));
            }
            return self.body(t, depth + 1).map(Value::Object);
        }
        let Some(raw) = self.bytes()? else { return Ok(Value::Null) };
        let info = |t: u8| TypeInfo { ty: t, ..TypeInfo::default() };
        let conv = |e: Error| e;
        Ok(match &a.kind {
            AttrKind::Number => Value::Number(Number::from_bytes(raw).ok_or_else(malformed)?),
            AttrKind::Integer => {
                // A big-endian two's-complement integer of up to 8 bytes.
                if raw.len() > 8 {
                    return Err(malformed());
                }
                let neg = raw.first().is_some_and(|&b| b & 0x80 != 0);
                let mut v: i64 = if neg { -1 } else { 0 };
                for &b in raw {
                    v = v << 8 | b as i64;
                }
                Value::Number(Number::from_i128(v as i128))
            }
            AttrKind::Float => Value::Float(crate::types::binary_float(raw).ok_or_else(malformed)?),
            AttrKind::Double => Value::Double(crate::types::binary_double(raw).ok_or_else(malformed)?),
            // A 32-bit integer, 0 or 1, in either byte order.
            AttrKind::Bool => Value::Bool(raw.iter().any(|&b| b != 0)),
            AttrKind::Text(cs) => {
                let mut out = Vec::new();
                if crate::types::decode_text(raw, *cs, &mut out) {
                    Value::Text(String::from_utf8(out).map_err(|_| malformed())?)
                } else {
                    Value::Text(String::from_utf8_lossy(raw).into_owned())
                }
            }
            AttrKind::Raw | AttrKind::Other => Value::Raw(raw.to_vec()),
            AttrKind::Date | AttrKind::Timestamp => Value::Timestamp(Timestamp::decode(raw).ok_or_else(malformed)?),
            AttrKind::TimestampTz => {
                Value::TimestampTz(crate::types::FromSql::from_sql(&info(ty::TIMESTAMP_TZ), raw).map_err(conv)?)
            }
            AttrKind::IntervalDs => {
                Value::IntervalDs(crate::types::FromSql::from_sql(&info(ty::INTERVAL_DS), raw).map_err(conv)?)
            }
            AttrKind::IntervalYm => {
                Value::IntervalYm(crate::types::FromSql::from_sql(&info(ty::INTERVAL_YM), raw).map_err(conv)?)
            }
            AttrKind::Lob => Value::Lob(raw.to_vec()),
            AttrKind::Ref => Value::Ref(raw.to_vec()),
            AttrKind::Xml => xml(raw)?,
            AttrKind::Object(_) => return Err(malformed()),
        })
    }
}

/// An `XMLTYPE` inside an object: its own image, holding the text.
fn xml(image: &[u8]) -> Result<Value> {
    const XML_STRING: u32 = 0x1;
    const XML_SKIP_NEXT_4: u32 = 0x10_0000;
    let mut r = Pickle { b: image, at: 0 };
    let flags = r.u8()?;
    r.u8()?;
    r.length()?;
    if flags & NO_PREFIX_SEG == 0 {
        let n = r.length()?;
        r.take(n)?;
    }
    r.u8()?; // XML version
    let f = r.u32be()?;
    if f & XML_SKIP_NEXT_4 != 0 {
        r.take(4)?;
    }
    let rest = r.b.get(r.at..).unwrap_or_default();
    if f & XML_STRING != 0 {
        Ok(Value::Xml(String::from_utf8_lossy(rest).into_owned()))
    } else {
        Ok(Value::Raw(rest.to_vec()))
    }
}

/// How the data dictionary names an attribute's type, read into a kind.
/// `None` for an object or collection type, which is looked up.
pub(crate) fn builtin(
    owner: Option<&str>,
    name: &str,
    modifier: Option<&str>,
    charset: u16,
    ncharset: u16,
) -> Option<AttrKind> {
    if modifier.is_some_and(|m| m.eq_ignore_ascii_case("REF")) {
        return Some(AttrKind::Ref);
    }
    if owner.is_some() {
        return (owner == Some("SYS") && name == "XMLTYPE").then_some(AttrKind::Xml);
    }
    let k = match name {
        "NUMBER" | "INTEGER" | "FLOAT" | "DECIMAL" | "SMALLINT" | "REAL" | "DOUBLE PRECISION" => AttrKind::Number,
        "BINARY_INTEGER" | "PLS_INTEGER" => AttrKind::Integer,
        "BINARY_FLOAT" => AttrKind::Float,
        "BINARY_DOUBLE" => AttrKind::Double,
        "BOOLEAN" => AttrKind::Bool,
        "VARCHAR2" | "VARCHAR" | "CHAR" => AttrKind::Text(charset),
        "NVARCHAR2" | "NCHAR" => AttrKind::Text(ncharset),
        "RAW" => AttrKind::Raw,
        "DATE" => AttrKind::Date,
        "CLOB" | "NCLOB" | "BLOB" | "BFILE" => AttrKind::Lob,
        // `TIMESTAMP WITH LOCAL TZ` and `TIMESTAMP WITH TZ`, as the
        // dictionary spells them.
        n if n.starts_with("TIMESTAMP") && n.contains("LOCAL") => AttrKind::Timestamp,
        n if n.starts_with("TIMESTAMP") && (n.ends_with(" TZ") || n.ends_with("TIME ZONE")) => AttrKind::TimestampTz,
        n if n.starts_with("TIMESTAMP") => AttrKind::Timestamp,
        n if n.starts_with("INTERVAL DAY") => AttrKind::IntervalDs,
        n if n.starts_with("INTERVAL YEAR") => AttrKind::IntervalYm,
        _ => AttrKind::Other,
    };
    Some(k)
}

// ---- text ------------------------------------------------------------------------

/// JSON: an object as an object of its attributes, a collection as an
/// array, dates and LOB locators as strings.
impl fmt::Display for Object {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_collection() {
            f.write_str("[")?;
            for (i, v) in self.values.iter().enumerate() {
                if i > 0 {
                    f.write_str(",")?;
                }
                write!(f, "{v}")?;
            }
            f.write_str("]")
        } else {
            f.write_str("{")?;
            for (i, (n, v)) in self.attributes().enumerate() {
                if i > 0 {
                    f.write_str(",")?;
                }
                json_str(f, n)?;
                write!(f, ":{v}")?;
            }
            f.write_str("}")
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("null"),
            Value::Number(n) => write!(f, "{n}"),
            Value::Float(v) if v.is_finite() => write!(f, "{v}"),
            Value::Double(v) if v.is_finite() => write!(f, "{v}"),
            Value::Float(v) => json_str(f, &v.to_string()),
            Value::Double(v) => json_str(f, &v.to_string()),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Text(s) | Value::Xml(s) => json_str(f, s),
            Value::Raw(b) | Value::Lob(b) | Value::Ref(b) => {
                f.write_str("\"")?;
                for x in b {
                    write!(f, "{x:02X}")?;
                }
                f.write_str("\"")
            }
            Value::Timestamp(t) => write!(f, "\"{t}\""),
            Value::TimestampTz(t) => write!(f, "\"{t}\""),
            Value::IntervalDs(t) => write!(f, "\"{t}\""),
            Value::IntervalYm(t) => write!(f, "\"{t}\""),
            Value::Object(o) => write!(f, "{o}"),
        }
    }
}

fn json_str(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn point() -> Arc<ObjectType> {
        Arc::new(ObjectType {
            schema: "S".into(),
            name: "POINT".into(),
            collection: None,
            attrs: vec![
                Attribute { name: "X".into(), type_name: "NUMBER".into(), kind: AttrKind::Number },
                Attribute { name: "LABEL".into(), type_name: "VARCHAR2".into(), kind: AttrKind::Text(873) },
            ],
        })
    }

    #[test]
    fn unpacks_and_refuses_garbage() {
        let p = point();
        // flags (no prefix), version, length, then X = 5 and LABEL = "ab".
        let img = [0x84, 1, 9, 2, 0xc1, 6, 2, b'a', b'b'];
        let o = unpack(&p, &img).unwrap();
        assert_eq!(o.get("x"), Some(&Value::Number(Number::from_i128(5))));
        assert_eq!(o.to_string(), r#"{"X":5,"LABEL":"ab"}"#);
        for cut in 0..img.len() {
            assert!(unpack(&p, img.get(..cut).unwrap()).is_err());
        }
        let list = Arc::new(ObjectType {
            schema: "S".into(),
            name: "POINTS".into(),
            collection: Some(CollectionKind::Varray),
            attrs: vec![Attribute {
                name: String::new(),
                type_name: "POINT".into(),
                kind: AttrKind::Object(p.clone()),
            }],
        });
        // A collection of two: one point, one NULL.
        let mut img = vec![0x88, 1, 0, 1, 1, 0, 2, 9];
        img.extend_from_slice(&[0x84, 1, 9, 2, 0xc1, 6, 2, b'a', b'b']);
        img.push(NULL_LENGTH);
        let o = unpack(&list, &img).unwrap();
        assert_eq!(o.elements().len(), 2);
        assert_eq!(o.to_string(), r#"[{"X":5,"LABEL":"ab"},null]"#);
        // Bytes at random, from a small generator: an error or a value,
        // never a panic.
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        for _ in 0..20_000 {
            let mut img = [0u8; 24];
            for b in &mut img {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *b = x as u8;
            }
            let _ = unpack(&list, &img);
            let _ = unpack(&p, &img);
        }
        // A count far past the image.
        assert!(unpack(&list, &[0x88, 1, 0, 1, 1, 0, 0xfe, 0xff, 0xff, 0xff, 0xff]).is_err());
    }
}
