//! Types and column metadata, kept as the bytes the server sent and read
//! through views, so a result's metadata is copied, never parsed into
//! allocations.

use crate::error::{Error, Result};
use crate::proto::{MALFORMED, META_CHANGED, META_GLOBAL, META_MORE_PAGES, META_NO_METADATA, Notation};
use dbio_core::buf::Reader;

/// The CQL type ids.
#[allow(missing_docs)]
pub mod type_id {
    pub const CUSTOM: u16 = 0x0000;
    pub const ASCII: u16 = 0x0001;
    pub const BIGINT: u16 = 0x0002;
    pub const BLOB: u16 = 0x0003;
    pub const BOOLEAN: u16 = 0x0004;
    pub const COUNTER: u16 = 0x0005;
    pub const DECIMAL: u16 = 0x0006;
    pub const DOUBLE: u16 = 0x0007;
    pub const FLOAT: u16 = 0x0008;
    pub const INT: u16 = 0x0009;
    pub const TIMESTAMP: u16 = 0x000b;
    pub const UUID: u16 = 0x000c;
    pub const VARCHAR: u16 = 0x000d;
    pub const VARINT: u16 = 0x000e;
    pub const TIMEUUID: u16 = 0x000f;
    pub const INET: u16 = 0x0010;
    pub const DATE: u16 = 0x0011;
    pub const TIME: u16 = 0x0012;
    pub const SMALLINT: u16 = 0x0013;
    pub const TINYINT: u16 = 0x0014;
    pub const DURATION: u16 = 0x0015;
    pub const LIST: u16 = 0x0020;
    pub const MAP: u16 = 0x0021;
    pub const SET: u16 = 0x0022;
    pub const UDT: u16 = 0x0030;
    pub const TUPLE: u16 = 0x0031;
    /// Not an id of the protocol: a `vector<T, n>`, which version 4 sends
    /// as a custom type.
    pub const VECTOR: u16 = 0xff00;
}
use type_id as t;

const MARSHAL: &str = "org.apache.cassandra.db.marshal.";
const DURATION_CLASS: &str = "org.apache.cassandra.db.marshal.DurationType";
const VECTOR_CLASS: &str = "org.apache.cassandra.db.marshal.VectorType(";

/// Nesting deeper than this is refused: no real schema comes near it, and
/// it bounds the recursion a hostile server could ask for.
const MAX_DEPTH: u32 = 32;

/// A column's or a bind marker's CQL type: a view of the type's encoding in
/// the metadata the server sent.
#[derive(Clone, Copy)]
pub struct Type<'a> {
    b: &'a [u8],
}

/// The encodings of the types a vector's element can be, for vectors,
/// whose element the protocol names by its class.
pub(crate) static PRIMITIVES: [(&str, [u8; 2]); 20] = [
    ("AsciiType", [0, 0x01]),
    ("LongType", [0, 0x02]),
    ("BytesType", [0, 0x03]),
    ("BooleanType", [0, 0x04]),
    ("CounterColumnType", [0, 0x05]),
    ("DecimalType", [0, 0x06]),
    ("DoubleType", [0, 0x07]),
    ("FloatType", [0, 0x08]),
    ("Int32Type", [0, 0x09]),
    ("TimestampType", [0, 0x0b]),
    ("UUIDType", [0, 0x0c]),
    ("UTF8Type", [0, 0x0d]),
    ("IntegerType", [0, 0x0e]),
    ("TimeUUIDType", [0, 0x0f]),
    ("InetAddressType", [0, 0x10]),
    ("SimpleDateType", [0, 0x11]),
    ("TimeType", [0, 0x12]),
    ("ShortType", [0, 0x13]),
    ("ByteType", [0, 0x14]),
    ("DurationType", [0, 0x15]),
];
static OPAQUE: [u8; 2] = [0, 0x03];

impl<'a> Type<'a> {
    #[cfg(test)]
    pub(crate) fn at(b: &'a [u8]) -> Self {
        Type { b }
    }

    /// The type encoded in `b`, as the protocol writes it.
    pub(crate) fn of(b: &'a [u8]) -> Self {
        Type { b }
    }

    /// The type's encoding.
    pub(crate) fn bytes(self) -> &'a [u8] {
        self.b
    }

    #[inline(always)]
    fn raw_id(self) -> u16 {
        match self.b {
            [a, b, ..] => u16::from_be_bytes([*a, *b]),
            _ => t::CUSTOM,
        }
    }

    /// The type's id, from [`type_id`]: a custom type the protocol has no
    /// id for in version 4, such as `duration` and `vector`, gets its own.
    #[inline]
    pub fn id(self) -> u16 {
        let id = self.raw_id();
        if id != t::CUSTOM {
            return id;
        }
        match self.custom() {
            Some(DURATION_CLASS) => t::DURATION,
            Some(c) if c.starts_with(VECTOR_CLASS) => t::VECTOR,
            _ => t::CUSTOM,
        }
    }

    /// The type's name as CQL writes it, without its parameters.
    pub fn name(self) -> &'static str {
        match self.id() {
            t::ASCII => "ascii",
            t::BIGINT => "bigint",
            t::BLOB => "blob",
            t::BOOLEAN => "boolean",
            t::COUNTER => "counter",
            t::DECIMAL => "decimal",
            t::DOUBLE => "double",
            t::FLOAT => "float",
            t::INT => "int",
            t::TIMESTAMP => "timestamp",
            t::UUID => "uuid",
            t::VARCHAR => "text",
            t::VARINT => "varint",
            t::TIMEUUID => "timeuuid",
            t::INET => "inet",
            t::DATE => "date",
            t::TIME => "time",
            t::SMALLINT => "smallint",
            t::TINYINT => "tinyint",
            t::DURATION => "duration",
            t::LIST => "list",
            t::MAP => "map",
            t::SET => "set",
            t::UDT => "udt",
            t::TUPLE => "tuple",
            t::VECTOR => "vector",
            _ => "custom",
        }
    }

    fn params(self) -> Reader<'a> {
        Reader::new(self.b.get(2..).unwrap_or_default())
    }

    /// A custom type's Java class, with its parameters.
    pub fn custom(self) -> Option<&'a str> {
        if self.raw_id() != t::CUSTOM {
            return None;
        }
        self.params().string().and_then(|s| std::str::from_utf8(s).ok())
    }

    /// A list's or set's element type.
    pub fn elem(self) -> Option<Type<'a>> {
        matches!(self.raw_id(), t::LIST | t::SET).then(|| Type { b: self.params().rest() })
    }

    /// A map's key and value types.
    pub fn key_value(self) -> Option<(Type<'a>, Type<'a>)> {
        if self.raw_id() != t::MAP {
            return None;
        }
        let mut r = self.params();
        let k = r.rest();
        skip(&mut r, 0)?;
        Some((Type { b: k }, Type { b: r.rest() }))
    }

    /// A user-defined type's keyspace and name.
    pub fn udt_name(self) -> Option<(&'a str, &'a str)> {
        if self.raw_id() != t::UDT {
            return None;
        }
        let mut r = self.params();
        let ks = std::str::from_utf8(r.string()?).ok()?;
        let name = std::str::from_utf8(r.string()?).ok()?;
        Some((ks, name))
    }

    /// A user-defined type's fields, in order: each name and type.
    pub fn fields(self) -> Fields<'a> {
        let mut r = self.params();
        let n = if self.raw_id() == t::UDT {
            (|| {
                r.string()?;
                r.string()?;
                r.short()
            })()
            .unwrap_or(0)
        } else {
            0
        };
        Fields { r, left: n }
    }

    /// A tuple's element types, in order.
    pub fn tuple_elems(self) -> Fields<'a> {
        let mut r = self.params();
        let n = if self.raw_id() == t::TUPLE { r.short().unwrap_or(0) } else { 0 };
        // Elements have no names: Fields yields "" for each.
        Fields { r, left: n | TUPLE_BIT }
    }

    /// A vector's element type and dimension. An element whose class is
    /// not one of CQL's types is reported as `blob`.
    pub fn vector(self) -> Option<(Type<'static>, usize)> {
        let inner = self.custom()?.strip_prefix(VECTOR_CLASS)?.strip_suffix(')')?;
        let (elem, dim) = inner.rsplit_once(',')?;
        let dim: usize = dim.trim().parse().ok()?;
        let elem = elem.trim();
        let class = elem.strip_prefix(MARSHAL).unwrap_or(elem);
        let ty = PRIMITIVES.iter().find(|(c, _)| *c == class).map_or(&OPAQUE, |(_, b)| b);
        Some((Type { b: ty }, dim))
    }

    /// The encoded size of a value of this type when it is a vector's
    /// element of fixed width, or `None` for one that carries its length.
    pub(crate) fn fixed_size(self) -> Option<usize> {
        match self.id() {
            t::BOOLEAN | t::TINYINT => Some(1),
            t::SMALLINT => Some(2),
            t::INT | t::FLOAT | t::DATE => Some(4),
            t::BIGINT | t::COUNTER | t::DOUBLE | t::TIMESTAMP | t::TIME => Some(8),
            t::UUID | t::TIMEUUID => Some(16),
            _ => None,
        }
    }
}

impl std::fmt::Debug for Type<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::fmt::Display for Type<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.write(f, 0)
    }
}

impl Type<'_> {
    fn write(self, f: &mut std::fmt::Formatter<'_>, depth: u32) -> std::fmt::Result {
        if depth > MAX_DEPTH {
            return f.write_str("...");
        }
        match self.id() {
            t::LIST | t::SET => {
                write!(f, "{}<", self.name())?;
                if let Some(e) = self.elem() {
                    e.write(f, depth + 1)?;
                }
                f.write_str(">")
            }
            t::MAP => {
                f.write_str("map<")?;
                if let Some((k, v)) = self.key_value() {
                    k.write(f, depth + 1)?;
                    f.write_str(", ")?;
                    v.write(f, depth + 1)?;
                }
                f.write_str(">")
            }
            t::TUPLE => {
                f.write_str("tuple<")?;
                for (i, (_, e)) in self.tuple_elems().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    e.write(f, depth + 1)?;
                }
                f.write_str(">")
            }
            t::UDT => match self.udt_name() {
                Some((ks, name)) => write!(f, "{ks}.{name}"),
                None => f.write_str("udt"),
            },
            t::VECTOR => match self.vector() {
                Some((e, n)) => write!(f, "vector<{}, {n}>", e.name()),
                None => f.write_str("vector"),
            },
            t::CUSTOM => write!(f, "'{}'", self.custom().unwrap_or("")),
            _ => f.write_str(self.name()),
        }
    }
}

const TUPLE_BIT: u16 = 0x8000;

/// The fields of a user-defined type, or the elements of a tuple.
#[derive(Clone)]
pub struct Fields<'a> {
    r: Reader<'a>,
    left: u16,
}

impl<'a> Iterator for Fields<'a> {
    type Item = (&'a str, Type<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let tuple = self.left & TUPLE_BIT != 0;
        if self.left & !TUPLE_BIT == 0 {
            return None;
        }
        self.left -= 1;
        let name = if tuple { "" } else { std::str::from_utf8(self.r.string()?).unwrap_or("") };
        let ty = self.r.rest();
        skip(&mut self.r, 0)?;
        Some((name, Type { b: ty }))
    }
}

/// Reads past a type's encoding, checking it: `None` if it is cut short or
/// nested too deep.
fn skip(r: &mut Reader<'_>, depth: u32) -> Option<()> {
    if depth > MAX_DEPTH {
        return None;
    }
    match r.short()? {
        t::CUSTOM => {
            r.string()?;
        }
        t::LIST | t::SET => skip(r, depth + 1)?,
        t::MAP => {
            skip(r, depth + 1)?;
            skip(r, depth + 1)?;
        }
        t::UDT => {
            r.string()?;
            r.string()?;
            for _ in 0..r.short()? {
                r.string()?;
                skip(r, depth + 1)?;
            }
        }
        t::TUPLE => {
            for _ in 0..r.short()? {
                skip(r, depth + 1)?;
            }
        }
        _ => {}
    }
    Some(())
}

/// Where a column's parts sit in [`Meta::buf`].
#[derive(Clone, Copy, Debug)]
struct ColRef {
    keyspace: (u32, u32),
    table: (u32, u32),
    name: (u32, u32),
    ty: u32,
}

/// A result's or a prepared statement's column metadata: the bytes the
/// server sent, and where each column's parts are in them. Read again into
/// the same buffers, it allocates nothing once they are large enough.
#[derive(Default, Debug)]
#[doc(hidden)]
pub struct Meta {
    buf: Vec<u8>,
    cols: Vec<ColRef>,
    /// A prepared statement's bind markers that make up the partition key.
    pub(crate) pk: Vec<u16>,
}

/// What a result's metadata says beyond its columns.
pub(crate) struct RowsHeader<'a> {
    pub(crate) columns: usize,
    pub(crate) paging_state: Option<&'a [u8]>,
    pub(crate) no_metadata: bool,
    /// v5: the result's columns changed; their new id.
    pub(crate) new_metadata_id: Option<&'a [u8]>,
}

impl Meta {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.cols.len()
    }

    #[inline]
    pub(crate) fn column(&self, i: usize) -> Option<Column<'_>> {
        let c = self.cols.get(i)?;
        Some(Column { meta: self, c: *c })
    }

    #[inline]
    pub(crate) fn ty(&self, i: usize) -> Type<'_> {
        let at = self.cols.get(i).map_or(usize::MAX, |c| c.ty as usize);
        Type { b: self.buf.get(at..).unwrap_or_default() }
    }

    /// Becomes a copy of `o`, into the buffers it has.
    pub(crate) fn copy_from(&mut self, o: &Meta) {
        self.buf.clear();
        self.buf.extend_from_slice(&o.buf);
        self.cols.clear();
        self.cols.extend_from_slice(&o.cols);
        self.pk.clear();
        self.pk.extend_from_slice(&o.pk);
    }

    /// Whether `o` describes the same columns.
    pub(crate) fn same(&self, o: &Meta) -> bool {
        self.cols.len() == o.cols.len() && self.buf == o.buf
    }

    /// The name of column `i`.
    pub(crate) fn name(&self, i: usize) -> &str {
        self.cols.get(i).map_or("", |c| self.str(c.name))
    }

    pub(crate) fn position(&self, name: &str) -> Option<usize> {
        self.cols.iter().position(|c| self.str(c.name) == name)
    }

    #[inline]
    fn str(&self, (a, b): (u32, u32)) -> &str {
        self.buf.get(a as usize..b as usize).and_then(|s| std::str::from_utf8(s).ok()).unwrap_or("")
    }

    /// Reads a result's metadata. With `no_metadata` set by the server the
    /// columns are left as they were, for the caller to check the count
    /// against the prepared statement's.
    pub(crate) fn read_rows<'b>(&mut self, r: &mut Reader<'b>) -> Result<RowsHeader<'b>> {
        let flags = r.i32().ok_or(MALFORMED)?;
        let n = r.i32().ok_or(MALFORMED)?;
        let columns = usize::try_from(n).map_err(|_| MALFORMED)?;
        let paging_state = if flags & META_MORE_PAGES != 0 { r.value().ok_or(MALFORMED)? } else { None };
        let new_metadata_id = if flags & META_CHANGED != 0 { Some(r.short_bytes().ok_or(MALFORMED)?) } else { None };
        let no_metadata = flags & META_NO_METADATA != 0;
        if !no_metadata {
            self.read_columns(r, flags, columns)?;
        }
        Ok(RowsHeader { columns, paging_state, no_metadata, new_metadata_id })
    }

    /// Reads a prepared statement's bind marker metadata.
    pub(crate) fn read_prepared(&mut self, r: &mut Reader<'_>) -> Result<()> {
        let flags = r.i32().ok_or(MALFORMED)?;
        let n = usize::try_from(r.i32().ok_or(MALFORMED)?).map_err(|_| MALFORMED)?;
        let pk = usize::try_from(r.i32().ok_or(MALFORMED)?).map_err(|_| MALFORMED)?;
        if pk > r.rest().len() / 2 {
            return Err(MALFORMED);
        }
        self.pk.clear();
        for _ in 0..pk {
            self.pk.push(r.short().ok_or(MALFORMED)?);
        }
        self.read_columns(r, flags, n)
    }

    fn read_columns(&mut self, r: &mut Reader<'_>, flags: i32, n: usize) -> Result<()> {
        // Each column takes at least a name and a type: a count the body
        // cannot hold is false, and would size an allocation for nothing.
        if n > r.rest().len() / 4 {
            return Err(MALFORMED);
        }
        let start = r.rest();
        let pos = |r: &Reader<'_>| (start.len() - r.rest().len()) as u32;
        let span = |r: &mut Reader<'_>| -> Option<(u32, u32)> {
            let s = r.string()?;
            let end = start.len() - r.rest().len();
            Some(((end - s.len()) as u32, end as u32))
        };
        self.cols.clear();
        let mut global = ((0, 0), (0, 0));
        if flags & META_GLOBAL != 0 {
            global = (span(r).ok_or(MALFORMED)?, span(r).ok_or(MALFORMED)?);
        }
        for _ in 0..n {
            let (keyspace, table) =
                if flags & META_GLOBAL != 0 { global } else { (span(r).ok_or(MALFORMED)?, span(r).ok_or(MALFORMED)?) };
            let name = span(r).ok_or(MALFORMED)?;
            let ty = pos(r);
            skip(r, 0).ok_or(MALFORMED)?;
            self.cols.push(ColRef { keyspace, table, name, ty });
        }
        let used = start.len() - r.rest().len();
        self.buf.clear();
        self.buf.extend_from_slice(start.get(..used).ok_or(MALFORMED)?);
        Ok(())
    }
}

/// A result column or a bind marker.
#[derive(Clone, Copy)]
pub struct Column<'a> {
    meta: &'a Meta,
    c: ColRef,
}

impl<'a> Column<'a> {
    /// The column's name.
    pub fn name(&self) -> &'a str {
        self.meta.str(self.c.name)
    }
    /// The keyspace of its table.
    pub fn keyspace(&self) -> &'a str {
        self.meta.str(self.c.keyspace)
    }
    /// Its table.
    pub fn table(&self) -> &'a str {
        self.meta.str(self.c.table)
    }
    /// Its type.
    pub fn ty(&self) -> Type<'a> {
        Type { b: self.meta.buf.get(self.c.ty as usize..).unwrap_or_default() }
    }
}

impl std::fmt::Debug for Column<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.name(), self.ty())
    }
}

/// The columns of a result or the markers of a statement.
#[derive(Clone, Copy)]
pub struct Columns<'a> {
    pub(crate) meta: &'a Meta,
}

impl<'a> Columns<'a> {
    /// How many there are.
    pub fn len(&self) -> usize {
        self.meta.len()
    }
    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.meta.len() == 0
    }
    /// The column at `i`.
    pub fn get(&self, i: usize) -> Option<Column<'a>> {
        self.meta.column(i)
    }
    /// Each column, in order.
    pub fn iter(&self) -> impl Iterator<Item = Column<'a>> + 'a {
        let meta = self.meta;
        (0..meta.len()).filter_map(move |i| meta.column(i))
    }
}

impl std::fmt::Debug for Columns<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

#[cold]
pub(crate) fn wrong<T: ?Sized>(ty: Type<'_>) -> Error {
    Error::conversion(ty.name(), std::any::type_name::<T>(), "incompatible types")
}

#[cold]
pub(crate) fn bad<T: ?Sized>(ty: Type<'_>, reason: &'static str) -> Error {
    Error::conversion(ty.name(), std::any::type_name::<T>(), reason)
}
