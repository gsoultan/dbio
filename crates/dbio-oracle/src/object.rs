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
    /// The type's OID and version, which a bind of it names.
    pub(crate) oid: Vec<u8>,
    pub(crate) version: u32,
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
    /// A new object of type `ty` with these attribute values, in the
    /// order of [`ObjectType::attributes`], to bind as a parameter. Each
    /// value must suit its attribute's type, which the bind checks.
    pub fn new(ty: &Arc<ObjectType>, values: Vec<Value>) -> Result<Object> {
        if ty.collection.is_some() {
            return Err(Error::Config("a collection type takes Object::collection"));
        }
        if values.len() != ty.attrs.len() {
            return Err(Error::Config("an object takes one value per attribute"));
        }
        Ok(Object { ty: ty.clone(), values, indexes: Vec::new() })
    }

    /// A new `VARRAY` or nested table of type `ty` holding `elements`, to
    /// bind as a parameter.
    pub fn collection(ty: &Arc<ObjectType>, elements: Vec<Value>) -> Result<Object> {
        match ty.collection {
            Some(CollectionKind::Varray | CollectionKind::Table) => {
                Ok(Object { ty: ty.clone(), values: elements, indexes: Vec::new() })
            }
            Some(CollectionKind::IndexBy) => Err(Error::Config("an associative array takes Object::index_by")),
            None => Err(Error::Config("an object type takes Object::new")),
        }
    }

    /// A new PL/SQL associative array (`INDEX BY PLS_INTEGER`) of type
    /// `ty`, from its index and value pairs, to bind as a parameter.
    pub fn index_by(ty: &Arc<ObjectType>, mut entries: Vec<(i32, Value)>) -> Result<Object> {
        if ty.collection != Some(CollectionKind::IndexBy) {
            return Err(Error::Config("Object::index_by takes an associative array type"));
        }
        // The server keeps the keys in order.
        entries.sort_by_key(|(k, _)| *k);
        if entries.windows(2).any(|w| matches!(w, [a, b] if a.0 == b.0)) {
            return Err(Error::Config("an associative array with a key twice"));
        }
        let (indexes, values) = entries.into_iter().unzip();
        Ok(Object { ty: ty.clone(), values, indexes })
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

// ---- packing, for binds ------------------------------------------------------------

const IS_VERSION_81: u8 = 0x80;
const IS_COLLECTION: u8 = 0x08;
const IMAGE_VERSION: u8 = 1;
const MAX_SHORT_LENGTH: usize = 245;
const HAS_INDEXES: u8 = 0x10;
/// A new object's extent OID, after its type's OID in the TOID it is sent
/// with.
const EXTENT_OID: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1];

/// What a value is packed with: the connection's character set.
#[derive(Clone, Copy)]
pub(crate) struct PackCtx {
    pub(crate) charset: u16,
}

fn too_large() -> Error {
    Error::Config("an object too large to bind")
}

fn put_length(out: &mut Vec<u8>, n: usize) -> Result<()> {
    if n <= MAX_SHORT_LENGTH {
        out.push(n as u8);
    } else {
        out.push(LONG_LENGTH);
        out.extend_from_slice(&u32::try_from(n).map_err(|_| too_large())?.to_be_bytes());
    }
    Ok(())
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) -> Result<()> {
    put_length(out, b.len())?;
    out.extend_from_slice(b);
    Ok(())
}

fn mismatch(a: &Attribute) -> Error {
    Error::Config(match a.kind {
        AttrKind::Number | AttrKind::Integer => "a NUMBER attribute takes Value::Number",
        AttrKind::Float | AttrKind::Double => "a BINARY_FLOAT or BINARY_DOUBLE attribute takes a number",
        AttrKind::Bool => "a BOOLEAN attribute takes Value::Bool",
        AttrKind::Text(_) => "a text attribute takes Value::Text",
        AttrKind::Raw | AttrKind::Other => "a RAW attribute takes Value::Raw",
        AttrKind::Date | AttrKind::Timestamp => "a DATE or TIMESTAMP attribute takes a valid Value::Timestamp",
        AttrKind::TimestampTz => "a TIMESTAMP WITH TIME ZONE attribute takes Value::TimestampTz",
        AttrKind::IntervalDs | AttrKind::IntervalYm => "an INTERVAL attribute cannot be bound inside an object",
        AttrKind::Lob => "a LOB attribute takes Value::Lob, a locator",
        AttrKind::Ref => "a REF attribute takes Value::Ref",
        AttrKind::Xml => "an XMLTYPE attribute cannot be bound inside an object",
        AttrKind::Object(_) => "an object attribute takes an Object of its type",
    })
}

/// Writes a length-prefixed field whose length is known only once it is
/// written: `f` writes it after a long length, patched in afterwards.
fn put_sized(out: &mut Vec<u8>, f: impl FnOnce(&mut Vec<u8>) -> Result<()>) -> Result<()> {
    let at = out.len();
    out.extend_from_slice(&[LONG_LENGTH, 0, 0, 0, 0]);
    f(out)?;
    let n = u32::try_from(out.len() - at - 5).map_err(|_| too_large())?;
    if let Some(h) = out.get_mut(at + 1..at + 5) {
        h.copy_from_slice(&n.to_be_bytes());
    }
    Ok(())
}

impl Object {
    /// Packs the object's image, header and all, onto `out`.
    pub(crate) fn pack(&self, ctx: PackCtx, out: &mut Vec<u8>) -> Result<()> {
        self.pack_image(ctx, out, 0)
    }

    fn pack_image(&self, ctx: PackCtx, out: &mut Vec<u8>, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Config("objects nested too deep"));
        }
        let start = out.len();
        let collection = self.ty.collection.is_some();
        out.push(IS_VERSION_81 | if collection { IS_COLLECTION } else { NO_PREFIX_SEG });
        out.push(IMAGE_VERSION);
        out.extend_from_slice(&[LONG_LENGTH, 0, 0, 0, 0]);
        if collection {
            out.extend_from_slice(&[1, 1]); // the prefix segment
        }
        self.pack_body(ctx, out, depth)?;
        let len = u32::try_from(out.len() - start).map_err(|_| too_large())?;
        if let Some(l) = out.get_mut(start + 3..start + 7) {
            l.copy_from_slice(&len.to_be_bytes());
        }
        Ok(())
    }

    fn pack_body(&self, ctx: PackCtx, out: &mut Vec<u8>, depth: usize) -> Result<()> {
        match self.ty.collection {
            Some(kind) => {
                let elem = self.ty.attrs.first().ok_or(Error::Protocol("a collection type with no element"))?;
                let indexed = kind == CollectionKind::IndexBy;
                if indexed && self.indexes.len() != self.values.len() {
                    return Err(Error::Config("an associative array takes an index per element"));
                }
                out.push(if indexed { HAS_INDEXES } else { 0 });
                put_length(out, self.values.len())?;
                for (i, v) in self.values.iter().enumerate() {
                    if indexed {
                        let k = self.indexes.get(i).copied().unwrap_or_default();
                        out.extend_from_slice(&(k as u32).to_be_bytes());
                    }
                    pack_value(elem, v, true, ctx, out, depth)?;
                }
            }
            None => {
                if self.values.len() != self.ty.attrs.len() {
                    return Err(Error::Config("an object takes one value per attribute"));
                }
                for (a, v) in self.ty.attrs.iter().zip(&self.values) {
                    pack_value(a, v, false, ctx, out, depth)?;
                }
            }
        }
        Ok(())
    }
}

fn pack_value(
    a: &Attribute,
    v: &Value,
    in_collection: bool,
    ctx: PackCtx,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<()> {
    use crate::types::{encode_binary_double, encode_binary_float};
    if let Value::Null = v {
        let atomic = matches!(&a.kind, AttrKind::Object(t) if t.collection.is_none()) && !in_collection;
        out.push(if atomic { ATOMIC_NULL } else { NULL_LENGTH });
        return Ok(());
    }
    match (&a.kind, v) {
        (AttrKind::Number, Value::Number(n)) => put_bytes(out, n.as_bytes()),
        (AttrKind::Number, Value::Double(d)) => {
            put_bytes(out, Number::from_f64(*d).ok_or_else(|| mismatch(a))?.as_bytes())
        }
        (AttrKind::Integer, Value::Number(n)) => {
            let i = n.to_i64().and_then(|i| i32::try_from(i).ok()).ok_or_else(|| mismatch(a))?;
            put_bytes(out, &(i as u32).to_be_bytes())
        }
        (AttrKind::Double, Value::Double(d)) => put_bytes(out, &encode_binary_double(*d)),
        (AttrKind::Double, Value::Number(n)) => put_bytes(out, &encode_binary_double(n.to_f64())),
        (AttrKind::Float, Value::Float(f)) => put_bytes(out, &encode_binary_float(*f)),
        (AttrKind::Float, Value::Double(d)) => put_bytes(out, &encode_binary_float(*d as f32)),
        (AttrKind::Float, Value::Number(n)) => put_bytes(out, &encode_binary_float(n.to_f64() as f32)),
        (AttrKind::Bool, Value::Bool(b)) => put_bytes(out, &u32::from(*b).to_be_bytes()),
        (AttrKind::Text(cs), Value::Text(s)) => {
            let cs = if *cs == 0 { ctx.charset } else { *cs };
            if matches!(cs, crate::proto::CS_AL32UTF8 | crate::proto::CS_UTF8) {
                put_bytes(out, s.as_bytes())
            } else {
                put_sized(out, |o| {
                    crate::types::encode_text(s, cs, o);
                    Ok(())
                })
            }
        }
        (AttrKind::Raw | AttrKind::Other, Value::Raw(b)) => put_bytes(out, b),
        (AttrKind::Date | AttrKind::Timestamp, Value::Timestamp(t)) => {
            let b = t.encoded().ok_or_else(|| mismatch(a))?;
            // A DATE, or a timestamp with no fraction, is seven bytes.
            let date = matches!(a.kind, AttrKind::Date) || b.get(7..).is_some_and(|f| f.iter().all(|&x| x == 0));
            put_bytes(out, b.get(..if date { 7 } else { 11 }).unwrap_or_default())
        }
        // In an image the fields are UTC whatever the server's time zone
        // file: the flag a bind uses for local fields is not read here.
        (AttrKind::TimestampTz, Value::TimestampTz(t)) => put_bytes(out, &t.encode_tz(false)?),
        (AttrKind::Lob, Value::Lob(l)) => put_bytes(out, l),
        (AttrKind::Ref, Value::Ref(r)) => put_bytes(out, r),
        (AttrKind::Object(t), Value::Object(o)) => {
            if !Arc::ptr_eq(t, &o.ty) && (t.schema != o.ty.schema || t.name != o.ty.name) {
                return Err(mismatch(a));
            }
            if depth >= MAX_DEPTH {
                return Err(Error::Config("objects nested too deep"));
            }
            if in_collection || o.ty.collection.is_some() {
                // A whole image of its own, after its length.
                put_sized(out, |out| o.pack_image(ctx, out, depth + 1))
            } else {
                o.pack_body(ctx, out, depth + 1)
            }
        }
        _ => Err(mismatch(a)),
    }
}

/// The TOID a new object of `ty` is sent with.
pub(crate) fn put_toid(ty: &ObjectType, out: &mut Vec<u8>) {
    out.extend_from_slice(&[0, 0x22, 0x02, 0x08]);
    out.extend_from_slice(&ty.oid);
    out.extend_from_slice(&EXTENT_OID);
}

impl crate::types::ToSql for Object {
    /// As the object type's instance: its type must come from
    /// [`Conn::object_type`](crate::Conn::object_type) or a fetched
    /// column, which name its OID.
    fn to_sql(&self, p: &mut crate::types::Param<'_>) -> Result<()> {
        p.object(&self.ty, Some(self))
    }
    fn to_null(_: &mut crate::types::Param<'_>) -> Result<()> {
        Err(Error::Config("NULL of an object type needs its type: bind ObjectType::null"))
    }
}

/// NULL of an object or collection type, as a parameter: from
/// [`ObjectType::null`].
#[derive(Clone, Copy, Debug)]
pub struct NullObject<'a>(&'a ObjectType);

impl ObjectType {
    /// NULL of this type, to bind as a parameter.
    pub fn null(&self) -> NullObject<'_> {
        NullObject(self)
    }
}

impl crate::types::ToSql for NullObject<'_> {
    fn to_sql(&self, p: &mut crate::types::Param<'_>) -> Result<()> {
        p.object(self.0, None)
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
            oid: vec![1; 16],
            version: 1,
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
            oid: Vec::new(),
            version: 0,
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

    /// What is packed for a bind unpacks to the same values: objects inside
    /// objects and collections, NULLs, long counts and long text.
    #[test]
    fn packs_what_unpacks() {
        let p = point();
        let list = Arc::new(ObjectType {
            schema: "S".into(),
            name: "POINTS".into(),
            collection: Some(CollectionKind::Table),
            attrs: vec![Attribute {
                name: String::new(),
                type_name: "POINT".into(),
                kind: AttrKind::Object(p.clone()),
            }],
            oid: vec![2; 16],
            version: 1,
        });
        let shape = Arc::new(ObjectType {
            schema: "S".into(),
            name: "SHAPE".into(),
            collection: None,
            attrs: vec![
                Attribute { name: "CENTRE".into(), type_name: "POINT".into(), kind: AttrKind::Object(p.clone()) },
                Attribute { name: "PTS".into(), type_name: "POINTS".into(), kind: AttrKind::Object(list.clone()) },
                Attribute { name: "OK".into(), type_name: "BOOLEAN".into(), kind: AttrKind::Bool },
                Attribute { name: "D".into(), type_name: "BINARY_DOUBLE".into(), kind: AttrKind::Double },
                Attribute { name: "F".into(), type_name: "BINARY_FLOAT".into(), kind: AttrKind::Float },
                Attribute { name: "I".into(), type_name: "PLS_INTEGER".into(), kind: AttrKind::Integer },
            ],
            oid: vec![3; 16],
            version: 1,
        });
        let pt = |x: i128, l: &str| {
            Value::Object(Object::new(&p, vec![Value::Number(Number::from_i128(x)), Value::Text(l.into())]).unwrap())
        };
        let long = "y".repeat(400);
        let pts =
            Object::collection(&list, (0..300).map(|i| if i == 7 { Value::Null } else { pt(i, &long) }).collect())
                .unwrap();
        for centre in [pt(1, "c"), Value::Null] {
            let s = Object::new(
                &shape,
                vec![
                    centre,
                    Value::Object(pts.clone()),
                    Value::Bool(true),
                    Value::Double(-0.5),
                    Value::Float(2.5),
                    Value::Number(Number::from_i128(-7)),
                ],
            )
            .unwrap();
            let mut img = Vec::new();
            s.pack(PackCtx { charset: crate::proto::CS_AL32UTF8 }, &mut img).unwrap();
            assert_eq!(unpack(&shape, &img).unwrap(), s);
        }
        // A value that does not suit its attribute is refused.
        let bad = Object::new(&p, vec![Value::Text("x".into()), Value::Null]).unwrap();
        assert!(bad.pack(PackCtx { charset: crate::proto::CS_AL32UTF8 }, &mut Vec::new()).is_err());
        let wrong_type = Object::new(
            &shape,
            vec![Value::Object(pts.clone()), Value::Null, Value::Null, Value::Null, Value::Null, Value::Null],
        )
        .unwrap();
        assert!(wrong_type.pack(PackCtx { charset: crate::proto::CS_AL32UTF8 }, &mut Vec::new()).is_err());
    }
}
