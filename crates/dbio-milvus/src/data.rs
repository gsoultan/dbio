//! Data, column by column as Milvus moves it: columns written from
//! borrowed slices, and results read where they lie.

use crate::error::{Error, Result};
use crate::json;
use crate::proto::{self, Fields, Floats, Kind, Repeated, RepeatedIter};
use crate::schema::DataType;
use std::cell::Cell;
use std::fmt;

const MALFORMED: Error = Error::Protocol("a malformed column");

/// The largest vector dimension taken from a server.
const MAX_DIM: u64 = 1 << 20;

// ---- writing ----------------------------------------------------------------------

/// A sparse float vector: the indices of its nonzero values, and the
/// values, in any order.
#[derive(Clone, Copy, Debug, Default)]
pub struct SparseVector<'a> {
    /// The indices, each below `u32::MAX`, none twice.
    pub indices: &'a [u32],
    /// The values, one for each index.
    pub values: &'a [f32],
}

/// The values of a [`Column`].
#[derive(Clone, Copy, Debug)]
pub enum Data<'a> {
    /// `Bool`.
    Bool(&'a [bool]),
    /// `Int8`, `Int16` or `Int32`.
    Int(&'a [i32]),
    /// `Int64`.
    Long(&'a [i64]),
    /// `Float`.
    Float(&'a [f32]),
    /// `Double`.
    Double(&'a [f64]),
    /// `VarChar`.
    Str(&'a [&'a str]),
    /// `JSON`: each row a JSON document.
    Json(&'a [&'a [u8]]),
    /// `Array`: each row the elements, of one scalar kind.
    Array(&'a [Data<'a>]),
    /// `FloatVector`: the rows' vectors one after the other, `dim` floats
    /// each.
    FloatVector(&'a [f32]),
    /// `BinaryVector` (`dim / 8` bytes a row), `Float16Vector` or
    /// `BFloat16Vector` (`2 * dim` bytes a row): the rows one after the
    /// other.
    Bytes(&'a [u8]),
    /// `SparseFloatVector`.
    Sparse(&'a [SparseVector<'a>]),
}

/// The values of one field for a run of rows, which is how Milvus takes
/// data.
#[derive(Clone, Copy, Debug)]
pub struct Column<'a> {
    /// The field's name.
    pub name: &'a str,
    /// The field's type, which `data` must suit.
    pub data_type: DataType,
    /// A vector column's dimension.
    pub dim: u32,
    /// The values.
    pub data: Data<'a>,
    /// For a nullable field, which rows are not NULL; empty means all.
    /// `data` still has a value for each row, that of a NULL row unused.
    pub valid: &'a [bool],
    /// Marks the `$meta` column of dynamic fields.
    pub dynamic: bool,
    /// An `Array` column's element type; `NONE` takes it from the data.
    pub element_type: DataType,
}

impl<'a> Column<'a> {
    /// A column of `data_type` holding `data`.
    pub fn new(name: &'a str, data_type: DataType, data: Data<'a>) -> Self {
        Column { name, data_type, dim: 0, data, valid: &[], dynamic: false, element_type: DataType::NONE }
    }

    /// A `Bool` column.
    pub fn bool(name: &'a str, v: &'a [bool]) -> Self {
        Self::new(name, DataType::BOOL, Data::Bool(v))
    }

    /// An `Int32` column.
    pub fn int32(name: &'a str, v: &'a [i32]) -> Self {
        Self::new(name, DataType::INT32, Data::Int(v))
    }

    /// An `Int64` column.
    pub fn int64(name: &'a str, v: &'a [i64]) -> Self {
        Self::new(name, DataType::INT64, Data::Long(v))
    }

    /// A `Float` column.
    pub fn float(name: &'a str, v: &'a [f32]) -> Self {
        Self::new(name, DataType::FLOAT, Data::Float(v))
    }

    /// A `Double` column.
    pub fn double(name: &'a str, v: &'a [f64]) -> Self {
        Self::new(name, DataType::DOUBLE, Data::Double(v))
    }

    /// A `VarChar` column.
    pub fn varchar(name: &'a str, v: &'a [&'a str]) -> Self {
        Self::new(name, DataType::VARCHAR, Data::Str(v))
    }

    /// A `JSON` column of encoded documents.
    pub fn json(name: &'a str, v: &'a [&'a [u8]]) -> Self {
        Self::new(name, DataType::JSON, Data::Json(v))
    }

    /// An `Array` column of `element_type`, a row's elements each.
    pub fn array(name: &'a str, element_type: DataType, rows: &'a [Data<'a>]) -> Self {
        Column { element_type, ..Self::new(name, DataType::ARRAY, Data::Array(rows)) }
    }

    /// A `FloatVector` column: `dim` floats a row, the rows one after the
    /// other.
    pub fn float_vector(name: &'a str, dim: u32, flat: &'a [f32]) -> Self {
        Column { dim, ..Self::new(name, DataType::FLOAT_VECTOR, Data::FloatVector(flat)) }
    }

    /// A `BinaryVector`, `Float16Vector`, `BFloat16Vector` or `Int8Vector`
    /// column, the rows' bytes one after the other (for `Int8Vector`, each
    /// byte an `i8`, as [`int8_bytes`] gives them).
    pub fn byte_vector(name: &'a str, data_type: DataType, dim: u32, flat: &'a [u8]) -> Self {
        Column { dim, ..Self::new(name, data_type, Data::Bytes(flat)) }
    }

    /// A `SparseFloatVector` column.
    pub fn sparse(name: &'a str, v: &'a [SparseVector<'a>]) -> Self {
        Self::new(name, DataType::SPARSE_FLOAT_VECTOR, Data::Sparse(v))
    }

    /// The `$meta` column of a collection with dynamic fields: a JSON
    /// object a row.
    pub fn dynamic(rows: &'a [&'a [u8]]) -> Self {
        Column { dynamic: true, ..Self::new("$meta", DataType::JSON, Data::Json(rows)) }
    }

    /// The same column, with `valid` saying which rows are not NULL.
    pub fn with_valid(self, valid: &'a [bool]) -> Self {
        Column { valid, ..self }
    }

    /// The bytes a row of a byte vector takes.
    fn row_bytes(&self) -> Result<usize> {
        let d = self.dim as usize;
        let n = match self.data_type {
            DataType::BINARY_VECTOR => d.div_ceil(8),
            DataType::FLOAT16_VECTOR | DataType::BFLOAT16_VECTOR => 2 * d,
            DataType::INT8_VECTOR => d,
            _ => 0,
        };
        if n == 0 {
            return Err(Error::Usage("a vector column needs its dim"));
        }
        Ok(n)
    }

    /// The number of rows.
    pub fn rows(&self) -> Result<usize> {
        Ok(match self.data {
            Data::FloatVector(v) => {
                if self.dim == 0 || v.len() % self.dim as usize != 0 {
                    return Err(Error::Usage("a FloatVector column holds dim floats a row"));
                }
                v.len() / self.dim as usize
            }
            Data::Bytes(v) => {
                let n = self.row_bytes()?;
                if v.len() % n != 0 {
                    return Err(Error::Usage("a byte vector column holds whole rows"));
                }
                v.len() / n
            }
            d => d.len(),
        })
    }

    pub(crate) fn write(&self, b: &mut Vec<u8>, field: u32, scratch: &mut Vec<(u32, f32)>) -> Result<()> {
        let fits = matches!(
            (self.data_type, &self.data),
            (DataType::BOOL, Data::Bool(_))
                | (DataType::INT8 | DataType::INT16 | DataType::INT32, Data::Int(_))
                | (DataType::INT64, Data::Long(_))
                | (DataType::FLOAT, Data::Float(_))
                | (DataType::DOUBLE, Data::Double(_))
                | (DataType::VARCHAR, Data::Str(_))
                | (DataType::JSON, Data::Json(_))
                | (DataType::ARRAY, Data::Array(_))
                | (DataType::FLOAT_VECTOR, Data::FloatVector(_))
                | (
                    DataType::BINARY_VECTOR
                        | DataType::FLOAT16_VECTOR
                        | DataType::BFLOAT16_VECTOR
                        | DataType::INT8_VECTOR,
                    Data::Bytes(_),
                )
                | (DataType::SPARSE_FLOAT_VECTOR, Data::Sparse(_))
        );
        if !fits {
            return Err(Error::Usage("a column's data does not suit its type"));
        }
        let rows = self.rows()?;
        if !self.valid.is_empty() && self.valid.len() != rows {
            return Err(Error::Usage("a column's valid flags are not one a row"));
        }
        if !self.valid.is_empty() && self.data_type.is_vector() {
            return Err(Error::Usage("a vector column cannot be nullable"));
        }
        proto::message(b, field, |m| {
            proto::int(m, 1, i64::from(self.data_type.0));
            proto::bytes(m, 2, self.name.as_bytes());
            match self.data {
                Data::FloatVector(v) => proto::message(m, 4, |m| {
                    proto::uint(m, 1, u64::from(self.dim));
                    proto::message(m, 2, |m| {
                        proto::floats(m, 1, v);
                        Ok(())
                    })
                })?,
                Data::Bytes(v) => proto::message(m, 4, |m| {
                    proto::uint(m, 1, u64::from(self.dim));
                    let f = match self.data_type {
                        DataType::BINARY_VECTOR => 3,
                        DataType::FLOAT16_VECTOR => 4,
                        DataType::INT8_VECTOR => 7,
                        _ => 5,
                    };
                    proto::bytes(m, f, v);
                    Ok(())
                })?,
                Data::Sparse(v) => {
                    let mut dim = 0u64;
                    for s in v {
                        if s.indices.len() != s.values.len() {
                            return Err(Error::Usage("a sparse vector needs a value for each index"));
                        }
                        if let Some(&max) = s.indices.iter().max() {
                            dim = dim.max(u64::from(max) + 1);
                        }
                    }
                    proto::message(m, 4, |m| {
                        proto::uint(m, 1, dim);
                        proto::message(m, 6, |m| {
                            for s in v {
                                write_sparse(m, 1, s, scratch)?;
                            }
                            proto::int(m, 2, dim as i64);
                            Ok(())
                        })
                    })?
                }
                Data::Array(rows) => {
                    let mut elem = self.element_type;
                    if elem == DataType::NONE {
                        elem = rows.first().map_or(DataType::NONE, Data::scalar_type);
                    }
                    if elem == DataType::NONE {
                        return Err(Error::Usage("an Array column needs its element type"));
                    }
                    let valid = self.valid;
                    proto::message(m, 3, |m| {
                        proto::message(m, 8, |m| {
                            for (_, r) in rows.iter().enumerate().filter(|(i, _)| valid.get(*i).is_none_or(|&v| v)) {
                                if matches!(r, Data::Array(_)) || !r.is_scalar() {
                                    return Err(Error::Usage("an Array's elements are scalars"));
                                }
                                proto::message(m, 1, |m| r.write_scalars(m, &[]))?;
                            }
                            proto::int(m, 2, i64::from(elem.0));
                            Ok(())
                        })
                    })?
                }
                d => proto::message(m, 3, |m| d.write_scalars(m, self.valid))?,
            }
            proto::boolean(m, 6, self.dynamic);
            if !self.valid.is_empty() {
                proto::varints(m, 7, self.valid.iter().map(|&v| u64::from(v)));
            }
            Ok(())
        })
    }
}

impl Data<'_> {
    fn len(&self) -> usize {
        match self {
            Data::Bool(v) => v.len(),
            Data::Int(v) => v.len(),
            Data::Long(v) => v.len(),
            Data::Float(v) => v.len(),
            Data::Double(v) => v.len(),
            Data::Str(v) => v.len(),
            Data::Json(v) => v.len(),
            Data::Array(v) => v.len(),
            Data::FloatVector(v) => v.len(),
            Data::Bytes(v) => v.len(),
            Data::Sparse(v) => v.len(),
        }
    }

    fn is_scalar(&self) -> bool {
        !matches!(self, Data::FloatVector(_) | Data::Bytes(_) | Data::Sparse(_))
    }

    fn scalar_type(&self) -> DataType {
        match self {
            Data::Bool(_) => DataType::BOOL,
            Data::Int(_) => DataType::INT32,
            Data::Long(_) => DataType::INT64,
            Data::Float(_) => DataType::FLOAT,
            Data::Double(_) => DataType::DOUBLE,
            Data::Str(_) => DataType::VARCHAR,
            _ => DataType::NONE,
        }
    }

    /// A `ScalarField`'s body: the values of the rows `valid` keeps, all
    /// if it is empty, since Milvus takes no value for a NULL.
    fn write_scalars(&self, m: &mut Vec<u8>, valid: &[bool]) -> Result<()> {
        if !valid.is_empty() && valid.iter().any(|v| !v) {
            let keep = |i: &usize| valid.get(*i).is_none_or(|&v| v);
            return match *self {
                Data::Bool(v) => proto::message(m, 1, |m| {
                    proto::varints(m, 1, (0..v.len()).filter(keep).filter_map(|i| v.get(i)).map(|&x| u64::from(x)));
                    Ok(())
                }),
                Data::Int(v) => proto::message(m, 2, |m| {
                    proto::varints(
                        m,
                        1,
                        (0..v.len()).filter(keep).filter_map(|i| v.get(i)).map(|&x| i64::from(x) as u64),
                    );
                    Ok(())
                }),
                Data::Long(v) => proto::message(m, 3, |m| {
                    proto::varints(m, 1, (0..v.len()).filter(keep).filter_map(|i| v.get(i)).map(|&x| x as u64));
                    Ok(())
                }),
                Data::Float(v) => proto::message(m, 4, |m| {
                    proto::message(m, 1, |m| {
                        for x in (0..v.len()).filter(keep).filter_map(|i| v.get(i)) {
                            m.extend_from_slice(&x.to_le_bytes());
                        }
                        Ok(())
                    })
                }),
                Data::Double(v) => proto::message(m, 5, |m| {
                    proto::message(m, 1, |m| {
                        for x in (0..v.len()).filter(keep).filter_map(|i| v.get(i)) {
                            m.extend_from_slice(&x.to_le_bytes());
                        }
                        Ok(())
                    })
                }),
                Data::Str(v) => proto::message(m, 6, |m| {
                    for s in (0..v.len()).filter(keep).filter_map(|i| v.get(i)) {
                        proto::bytes(m, 1, s.as_bytes());
                    }
                    Ok(())
                }),
                Data::Json(v) => proto::message(m, 9, |m| {
                    for d in (0..v.len()).filter(keep).filter_map(|i| v.get(i)) {
                        if !json::valid(d) {
                            return Err(Error::Usage("a JSON value that is not valid JSON"));
                        }
                        proto::bytes(m, 1, d);
                    }
                    Ok(())
                }),
                _ => Err(Error::Usage("a column's data does not suit its type")),
            };
        }
        match *self {
            Data::Bool(v) => proto::message(m, 1, |m| {
                proto::varints(m, 1, v.iter().map(|&x| u64::from(x)));
                Ok(())
            }),
            Data::Int(v) => proto::message(m, 2, |m| {
                proto::varints(m, 1, v.iter().map(|&x| i64::from(x) as u64));
                Ok(())
            }),
            Data::Long(v) => proto::message(m, 3, |m| {
                proto::varints(m, 1, v.iter().map(|&x| x as u64));
                Ok(())
            }),
            Data::Float(v) => proto::message(m, 4, |m| {
                proto::floats(m, 1, v);
                Ok(())
            }),
            Data::Double(v) => proto::message(m, 5, |m| {
                proto::doubles(m, 1, v);
                Ok(())
            }),
            Data::Str(v) => proto::message(m, 6, |m| {
                for s in v {
                    proto::bytes(m, 1, s.as_bytes());
                }
                Ok(())
            }),
            Data::Json(v) => proto::message(m, 9, |m| {
                for d in v {
                    if !json::valid(d) {
                        return Err(Error::Usage("a JSON value that is not valid JSON"));
                    }
                    proto::bytes(m, 1, d);
                }
                Ok(())
            }),
            _ => Err(Error::Usage("a column's data does not suit its type")),
        }
    }
}

/// A sparse vector as Milvus has it: index and value pairs, each a
/// little-endian `u32` and `f32`, in index order.
pub(crate) fn write_sparse(
    b: &mut Vec<u8>,
    field: u32,
    s: &SparseVector<'_>,
    scratch: &mut Vec<(u32, f32)>,
) -> Result<()> {
    if s.indices.len() != s.values.len() {
        return Err(Error::Usage("a sparse vector needs a value for each index"));
    }
    scratch.clear();
    scratch.extend(s.indices.iter().copied().zip(s.values.iter().copied()));
    if !scratch.is_sorted_by_key(|p| p.0) {
        scratch.sort_unstable_by_key(|p| p.0);
    }
    let mut last = None;
    for &(i, _) in scratch.iter() {
        if i == u32::MAX {
            return Err(Error::Usage("a sparse index of u32::MAX"));
        }
        if last == Some(i) {
            return Err(Error::Usage("a sparse index given twice"));
        }
        last = Some(i);
    }
    proto::message(b, field, |b| {
        b.reserve(scratch.len() * 8);
        for &(i, v) in scratch.iter() {
            b.extend_from_slice(&i.to_le_bytes());
            b.extend_from_slice(&v.to_le_bytes());
        }
        Ok(())
    })
}

// ---- reading ----------------------------------------------------------------------

/// A primary key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Id<'a> {
    /// An `Int64` key.
    Int(i64),
    /// A `VarChar` key.
    Str(&'a str),
}

impl fmt::Display for Id<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Id::Int(n) => write!(f, "{n}"),
            Id::Str(s) => f.write_str(s),
        }
    }
}

/// Primary keys, read where they lie.
#[derive(Clone, Copy, Debug)]
pub struct Ids<'a> {
    ints: Repeated<'a>,
    strs: &'a [u8],
    len: usize,
}

impl<'a> Ids<'a> {
    pub(crate) const EMPTY: Ids<'static> = Ids { ints: Repeated::EMPTY, strs: &[], len: 0 };

    /// An `IDs` message.
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut ids = Ids { ints: Repeated::EMPTY, strs: &[], len: 0 };
        let (mut int, mut str) = (false, false);
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => {
                    ids.ints = Repeated::new(v.bytes()?, 1, Kind::Varint)?;
                    int = true;
                }
                2 => {
                    ids.strs = v.bytes()?;
                    str = true;
                }
                _ => {}
            }
        }
        if int && str {
            return Err(MALFORMED);
        }
        ids.len = if str { strings(ids.strs)? } else { ids.ints.len() };
        Ok(ids)
    }

    /// How many there are.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Key `i`.
    pub fn get(&self, i: usize) -> Option<Id<'a>> {
        self.iter().nth(i)
    }

    /// The keys.
    pub fn iter(&self) -> IdsIter<'a> {
        IdsIter { ints: self.ints.iter(), strs: Fields::new(self.strs), str: !self.strs.is_empty() }
    }
}

/// The keys of [`Ids`].
#[derive(Clone, Debug)]
pub struct IdsIter<'a> {
    ints: RepeatedIter<'a>,
    strs: Fields<'a>,
    str: bool,
}

impl<'a> Iterator for IdsIter<'a> {
    type Item = Id<'a>;

    fn next(&mut self) -> Option<Id<'a>> {
        if self.str { next_str(&mut self.strs).map(Id::Str) } else { self.ints.next().map(|v| Id::Int(v as i64)) }
    }
}

/// The next string of a `StringArray`, checked when it was counted.
fn next_str<'a>(f: &mut Fields<'a>) -> Option<&'a str> {
    loop {
        let (n, v) = f.next().ok()??;
        if n == 1 {
            return v.str().ok();
        }
    }
}

/// The next bytes of a `BytesArray` or `JSONArray`.
fn next_bytes<'a>(f: &mut Fields<'a>) -> Option<&'a [u8]> {
    loop {
        let (n, v) = f.next().ok()??;
        if n == 1 {
            return v.bytes().ok();
        }
    }
}

/// Counts and checks the strings of a `StringArray`.
fn strings(b: &[u8]) -> Result<usize> {
    let mut n = 0;
    let mut f = Fields::new(b);
    while let Some((k, v)) = f.next()? {
        if k == 1 {
            v.str()?;
            n += 1;
        }
    }
    Ok(n)
}

/// Counts the byte strings of a `BytesArray` or `JSONArray`.
fn byte_strings(b: &[u8]) -> Result<usize> {
    let mut n = 0;
    let mut f = Fields::new(b);
    while let Some((k, v)) = f.next()? {
        if k == 1 {
            v.bytes()?;
            n += 1;
        }
    }
    Ok(n)
}

/// A sparse vector Milvus returned, read where it lies.
#[derive(Clone, Copy, Debug, Default)]
pub struct SparseRef<'a> {
    b: &'a [u8],
}

impl<'a> SparseRef<'a> {
    fn new(b: &'a [u8]) -> Result<Self> {
        if !b.len().is_multiple_of(8) {
            return Err(MALFORMED);
        }
        Ok(SparseRef { b })
    }

    /// The number of nonzero values.
    pub fn len(&self) -> usize {
        self.b.len() / 8
    }

    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.b.is_empty()
    }

    /// The indices and values, in index order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (u32, f32)> + 'a {
        self.b.chunks_exact(8).map(|c| {
            let (i, v) = c.split_at(4);
            let i = i.first_chunk::<4>().map_or(0, |x| u32::from_le_bytes(*x));
            let v = v.first_chunk::<4>().map_or(0.0, |x| f32::from_le_bytes(*x));
            (i, v)
        })
    }
}

/// A value in a result.
#[derive(Clone, Copy, Debug)]
pub enum ValueRef<'a> {
    /// NULL.
    Null,
    /// `Bool`.
    Bool(bool),
    /// `Int8`, `Int16` or `Int32`.
    Int(i32),
    /// `Int64`.
    Long(i64),
    /// `Float`.
    Float(f32),
    /// `Double`.
    Double(f64),
    /// `VarChar`.
    Str(&'a str),
    /// `JSON`: the document's text.
    Json(&'a [u8]),
    /// Bytes.
    Bytes(&'a [u8]),
    /// `FloatVector`.
    FloatVector(Floats<'a>),
    /// `BinaryVector`, `Float16Vector`, `BFloat16Vector` or `Int8Vector`
    /// (each byte an `i8`): the row's bytes.
    ByteVector(&'a [u8]),
    /// `SparseFloatVector`.
    Sparse(SparseRef<'a>),
    /// `Array`: the elements.
    Array(Values<'a>),
}

impl ValueRef<'_> {
    /// The value's kind, such as `Int64`.
    pub fn kind(&self) -> &'static str {
        match self {
            ValueRef::Null => "NULL",
            ValueRef::Bool(_) => "Bool",
            ValueRef::Int(_) => "Int32",
            ValueRef::Long(_) => "Int64",
            ValueRef::Float(_) => "Float",
            ValueRef::Double(_) => "Double",
            ValueRef::Str(_) => "VarChar",
            ValueRef::Json(_) => "JSON",
            ValueRef::Bytes(_) => "Bytes",
            ValueRef::FloatVector(_) => "FloatVector",
            ValueRef::ByteVector(_) => "ByteVector",
            ValueRef::Sparse(_) => "SparseFloatVector",
            ValueRef::Array(_) => "Array",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Raw<'a> {
    None,
    Bool(Repeated<'a>),
    Int(Repeated<'a>),
    Long(Repeated<'a>),
    Float(Repeated<'a>),
    Double(Repeated<'a>),
    Str(&'a [u8]),
    Json(&'a [u8]),
    Bytes(&'a [u8]),
    Array(&'a [u8]),
    FloatVector(&'a [u8], usize),
    ByteVector(&'a [u8], usize),
    Sparse(&'a [u8]),
}

/// A run of values: a column's, or an array's elements, read where they
/// lie.
#[derive(Clone, Copy, Debug)]
pub struct Values<'a> {
    raw: Raw<'a>,
    len: usize,
    elem: DataType,
}

impl<'a> Values<'a> {
    const NONE: Values<'static> = Values { raw: Raw::None, len: 0, elem: DataType::NONE };

    /// A `ScalarField`; an array's elements are ones too, which may not
    /// nest further.
    fn scalars(b: &'a [u8], nested: bool) -> Result<Self> {
        let mut out = Values::NONE;
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            let m = match v.bytes() {
                Ok(m) => m,
                Err(_) => continue,
            };
            out = match n {
                1 => Self::rep(Raw::Bool, Repeated::new(m, 1, Kind::Varint)?),
                2 => Self::rep(Raw::Int, Repeated::new(m, 1, Kind::Varint)?),
                3 => Self::rep(Raw::Long, Repeated::new(m, 1, Kind::Varint)?),
                4 => Self::rep(Raw::Float, Repeated::new(m, 1, Kind::Fixed32)?),
                5 => Self::rep(Raw::Double, Repeated::new(m, 1, Kind::Fixed64)?),
                6 => Values { raw: Raw::Str(m), len: strings(m)?, elem: DataType::NONE },
                7 => Values { raw: Raw::Bytes(m), len: byte_strings(m)?, elem: DataType::NONE },
                9 => Values { raw: Raw::Json(m), len: byte_strings(m)?, elem: DataType::NONE },
                8 => {
                    if nested {
                        return Err(MALFORMED);
                    }
                    let mut len = 0;
                    let mut elem = DataType::NONE;
                    let mut g = Fields::new(m);
                    while let Some((k, x)) = g.next()? {
                        match k {
                            1 => {
                                Values::scalars(x.bytes()?, true)?;
                                len += 1;
                            }
                            2 => elem = DataType(x.i64()? as i32),
                            _ => {}
                        }
                    }
                    Values { raw: Raw::Array(m), len, elem }
                }
                _ => continue,
            };
        }
        Ok(out)
    }

    fn rep(kind: fn(Repeated<'a>) -> Raw<'a>, r: Repeated<'a>) -> Self {
        Values { raw: kind(r), len: r.len(), elem: DataType::NONE }
    }

    /// A `VectorField`, and its dimension.
    fn vectors(b: &'a [u8], data_type: DataType) -> Result<(Self, u32)> {
        let mut dim = 0u64;
        let mut out = Values::NONE;
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => {
                    dim = v.u64()?;
                    if dim > MAX_DIM {
                        return Err(MALFORMED);
                    }
                }
                2 => {
                    let r = Repeated::new(v.bytes()?, 1, Kind::Fixed32)?;
                    let flat = r.flat().ok_or(Error::Protocol("a float vector that is not packed"))?;
                    out = Values { raw: Raw::FloatVector(flat, 0), len: 0, elem: DataType::NONE };
                }
                3..=5 | 7 => out = Values { raw: Raw::ByteVector(v.bytes()?, 0), len: 0, elem: DataType::NONE },
                6 => {
                    let m = v.bytes()?;
                    let mut len = 0;
                    let mut g = Fields::new(m);
                    while let Some((k, x)) = g.next()? {
                        if k == 1 {
                            SparseRef::new(x.bytes()?)?;
                            len += 1;
                        }
                    }
                    out = Values { raw: Raw::Sparse(m), len, elem: DataType::NONE };
                }
                _ => {}
            }
        }
        let d = dim as usize;
        match &mut out.raw {
            Raw::FloatVector(b, size) => {
                *size = 4 * d;
                if (d == 0 && !b.is_empty()) || (d > 0 && b.len() % *size != 0) {
                    return Err(MALFORMED);
                }
                out.len = b.len().checked_div(*size).unwrap_or(0);
            }
            Raw::ByteVector(b, size) => {
                *size = match data_type {
                    DataType::BINARY_VECTOR => d.div_ceil(8),
                    DataType::INT8_VECTOR => d,
                    _ => 2 * d,
                };
                if (*size == 0 && !b.is_empty()) || (*size > 0 && b.len() % *size != 0) {
                    return Err(MALFORMED);
                }
                out.len = b.len().checked_div(*size).unwrap_or(0);
            }
            _ => {}
        }
        Ok((out, dim as u32))
    }

    /// How many values there are.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// An array's element type.
    pub fn element_type(&self) -> DataType {
        self.elem
    }

    /// Value `i`. Floats, doubles and vectors are found at once; numbers
    /// packed as varints, and strings, by walking to them.
    pub fn get(&self, i: usize) -> Option<ValueRef<'a>> {
        if i >= self.len {
            return None;
        }
        match self.raw {
            Raw::Float(r) => r.get(i).map(|v| ValueRef::Float(f32::from_bits(v as u32))),
            Raw::Double(r) => r.get(i).map(|v| ValueRef::Double(f64::from_bits(v))),
            Raw::FloatVector(b, size) => {
                b.get(i * size..(i + 1) * size).and_then(|s| Floats::new(s).ok()).map(ValueRef::FloatVector)
            }
            Raw::ByteVector(b, size) => b.get(i * size..(i + 1) * size).map(ValueRef::ByteVector),
            _ => self.iter().nth(i),
        }
    }

    /// The values, in order.
    pub fn iter(&self) -> ValuesIter<'a> {
        let (rep, fields) = match self.raw {
            Raw::Bool(r) | Raw::Int(r) | Raw::Long(r) | Raw::Float(r) | Raw::Double(r) => (r.iter(), Fields::new(&[])),
            Raw::Str(m) | Raw::Json(m) | Raw::Bytes(m) | Raw::Array(m) | Raw::Sparse(m) => {
                (Repeated::EMPTY.iter(), Fields::new(m))
            }
            _ => (Repeated::EMPTY.iter(), Fields::new(&[])),
        };
        ValuesIter { raw: self.raw, rep, fields, at: 0, len: self.len }
    }
}

/// The values of [`Values`].
#[derive(Clone, Copy, Debug)]
pub struct ValuesIter<'a> {
    raw: Raw<'a>,
    rep: RepeatedIter<'a>,
    fields: Fields<'a>,
    at: usize,
    len: usize,
}

impl<'a> Iterator for ValuesIter<'a> {
    type Item = ValueRef<'a>;

    fn next(&mut self) -> Option<ValueRef<'a>> {
        if self.at >= self.len {
            return None;
        }
        let i = self.at;
        self.at += 1;
        Some(match self.raw {
            Raw::None => return None,
            Raw::Bool(_) => ValueRef::Bool(self.rep.next()? != 0),
            Raw::Int(_) => ValueRef::Int(self.rep.next()? as i32),
            Raw::Long(_) => ValueRef::Long(self.rep.next()? as i64),
            Raw::Float(_) => ValueRef::Float(f32::from_bits(self.rep.next()? as u32)),
            Raw::Double(_) => ValueRef::Double(f64::from_bits(self.rep.next()?)),
            Raw::Str(_) => ValueRef::Str(next_str(&mut self.fields)?),
            Raw::Json(_) => ValueRef::Json(next_bytes(&mut self.fields)?),
            Raw::Bytes(_) => ValueRef::Bytes(next_bytes(&mut self.fields)?),
            Raw::Sparse(_) => ValueRef::Sparse(SparseRef::new(next_bytes(&mut self.fields)?).ok()?),
            Raw::Array(_) => ValueRef::Array(Values::scalars(next_bytes(&mut self.fields)?, true).ok()?),
            Raw::FloatVector(b, size) => ValueRef::FloatVector(Floats::new(b.get(i * size..(i + 1) * size)?).ok()?),
            Raw::ByteVector(b, size) => ValueRef::ByteVector(b.get(i * size..(i + 1) * size)?),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.len - self.at;
        (0, Some(n))
    }
}

/// A column of a result, read where it lies.
#[derive(Clone, Debug)]
pub struct ColumnRef<'a> {
    /// The field's name.
    pub name: &'a str,
    /// The field's type.
    pub data_type: DataType,
    /// A vector column's dimension.
    pub dim: u32,
    /// Whether this is the `$meta` column of dynamic fields.
    pub dynamic: bool,
    values: Values<'a>,
    valid: Repeated<'a>,
    /// Where the last value walked to was found, so that reading row
    /// after row walks the column once.
    cursor: Cell<ValuesIter<'a>>,
}

impl<'a> ColumnRef<'a> {
    /// A `FieldData` message.
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut c = ColumnRef {
            name: "",
            data_type: DataType::NONE,
            dim: 0,
            dynamic: false,
            values: Values::NONE,
            valid: Repeated::EMPTY,
            cursor: Cell::new(Values::NONE.iter()),
        };
        let mut vectors = None;
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => c.data_type = DataType(v.i64()? as i32),
                2 => c.name = v.str()?,
                3 => c.values = Values::scalars(v.bytes()?, false)?,
                4 => vectors = Some(v.bytes()?),
                6 => c.dynamic = v.boolean()?,
                7 => c.valid = Repeated::new(b, 7, Kind::Varint)?,
                _ => {}
            }
        }
        if let Some(m) = vectors {
            (c.values, c.dim) = Values::vectors(m, c.data_type)?;
        }
        if c.valid.len() != 0 && c.valid.len() < c.values.len() {
            return Err(MALFORMED);
        }
        c.cursor.set(c.values.iter());
        Ok(c)
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        self.values.len().max(self.valid.len())
    }

    /// Whether it has no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether row `i` is NULL.
    pub fn is_null(&self, i: usize) -> bool {
        self.valid.len() > i && self.valid.get(i) == Some(0)
    }

    /// The values, without regard to NULLs.
    pub fn values(&self) -> Values<'a> {
        self.values
    }

    /// Row `i`'s value.
    pub fn value(&self, i: usize) -> Result<ValueRef<'a>> {
        if self.is_null(i) {
            return Ok(ValueRef::Null);
        }
        if self.valid.len() > self.values.len() {
            // Only the valid rows' values are sent: find this one's.
            let mut at = 0;
            for v in self.valid.iter().take(i) {
                at += usize::from(v != 0);
            }
            return self.nth(at).ok_or(MALFORMED);
        }
        self.nth(i).ok_or(Error::Usage("no such row"))
    }

    /// Value `i`, walked to from where the last one was found when it is
    /// further on.
    fn nth(&self, i: usize) -> Option<ValueRef<'a>> {
        if i >= self.values.len {
            return None;
        }
        if matches!(self.values.raw, Raw::Float(_) | Raw::Double(_) | Raw::FloatVector(..) | Raw::ByteVector(..)) {
            return self.values.get(i);
        }
        let mut it = self.cursor.get();
        if it.at > i {
            it = self.values.iter();
        }
        let mut v = None;
        while it.at <= i {
            v = it.next();
            if v.is_none() {
                break;
            }
        }
        self.cursor.set(it);
        v
    }

    /// Row `i`'s value, converted.
    pub fn get<T: FromValue<'a>>(&self, i: usize) -> Result<T> {
        T::from_value(self.value(i)?)
    }

    /// The rows' values, in order, NULLs among them.
    pub fn iter(&self) -> impl Iterator<Item = ValueRef<'a>> + 'a {
        let mut vals = self.values.iter();
        let mut valid = self.valid.iter();
        let sparse = self.valid.len() > self.values.len();
        let n = self.len();
        (0..n).map_while(move |_| match valid.next() {
            Some(0) => {
                if !sparse {
                    vals.next();
                }
                Some(ValueRef::Null)
            }
            _ => vals.next(),
        })
    }
}

/// How many columns a result keeps at hand, found by name without reading
/// them again.
const HELD: usize = 16;

/// Rows Milvus returned, column by column, read where they lie.
#[derive(Clone, Debug)]
pub struct Results<'a> {
    msg: &'a [u8],
    field: u32,
    rows: usize,
    count: usize,
    held: [Option<ColumnRef<'a>>; HELD],
}

impl<'a> Results<'a> {
    pub(crate) fn read(msg: &'a [u8], field: u32) -> Result<Self> {
        let mut r = Results { msg, field, rows: 0, count: 0, held: [const { None }; HELD] };
        let mut f = Fields::new(msg);
        while let Some((n, v)) = f.next()? {
            if n == field {
                let c = ColumnRef::read(v.bytes()?)?;
                r.rows = r.rows.max(c.len());
                if let Some(slot) = r.held.get_mut(r.count) {
                    *slot = Some(c);
                }
                r.count += 1;
            }
        }
        Ok(r)
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The number of columns.
    pub fn column_count(&self) -> usize {
        self.count
    }

    /// The columns.
    pub fn columns(&self) -> impl Iterator<Item = ColumnRef<'a>> + 'a {
        let mut f = Fields::new(self.msg);
        let field = self.field;
        std::iter::from_fn(move || {
            while let Ok(Some((n, v))) = f.next() {
                if n == field {
                    // Read once already.
                    return v.bytes().and_then(ColumnRef::read).ok();
                }
            }
            None
        })
    }

    /// The column of the field `name`.
    pub fn column(&self, name: &str) -> Result<ColumnRef<'a>> {
        self.with_column(name, ColumnRef::clone)
    }

    /// `f` of the column of the field `name`: one held, with its cursor,
    /// or one read again past the first sixteen.
    fn with_column<R>(&self, name: &str, f: impl FnOnce(&ColumnRef<'a>) -> R) -> Result<R> {
        for c in self.held.iter().flatten() {
            if c.name == name {
                return Ok(f(c));
            }
        }
        if self.count > HELD {
            if let Some(c) = self.columns().skip(HELD).find(|c| c.name == name) {
                return Ok(f(&c));
            }
        }
        Err(Error::FieldNotFound)
    }

    /// Row `i`.
    pub fn row(&self, i: usize) -> Row<'a, '_> {
        Row { results: self, i }
    }
}

/// A row of [`Results`].
#[derive(Clone, Copy, Debug)]
pub struct Row<'a, 'r> {
    results: &'r Results<'a>,
    i: usize,
}

impl<'a> Row<'a, '_> {
    /// The field `name`'s value.
    pub fn value(&self, name: &str) -> Result<ValueRef<'a>> {
        self.results.with_column(name, |c| c.value(self.i))?
    }

    /// The field `name`'s value, converted.
    pub fn get<T: FromValue<'a>>(&self, name: &str) -> Result<T> {
        T::from_value(self.value(name)?)
    }

    /// The JSON text of the dynamic field `key`, kept in `$meta`; `None`
    /// if the row does not have it.
    pub fn dynamic(&self, key: &str) -> Result<Option<&'a [u8]>> {
        let meta = self.results.held.iter().flatten().find(|c| c.dynamic).map_or_else(
            || self.results.columns().find(|c| c.dynamic).map(|c| c.value(self.i)),
            |c| Some(c.value(self.i)),
        );
        let Some(meta) = meta else { return Ok(None) };
        match meta? {
            ValueRef::Json(b) | ValueRef::Bytes(b) => {
                json::get(b, key).map_err(|()| Error::Protocol("a $meta value that is not a JSON object"))
            }
            _ => Ok(None),
        }
    }
}

/// What an insert, upsert or delete did.
#[derive(Clone, Copy, Debug)]
pub struct Mutation<'a> {
    /// The primary keys written: Milvus's own, with `auto_id`.
    pub ids: Ids<'a>,
    /// The rows inserted, upserted or deleted.
    pub count: i64,
    /// The write's hybrid timestamp.
    pub timestamp: u64,
}

impl<'a> Mutation<'a> {
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut m = Mutation { ids: Ids::EMPTY, count: 0, timestamp: 0 };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                2 => m.ids = Ids::read(v.bytes()?)?,
                6..=8 => {
                    let c = v.i64()?;
                    if c > 0 {
                        m.count = c;
                    }
                }
                9 => m.timestamp = v.u64()?,
                _ => {}
            }
        }
        Ok(m)
    }
}

/// A search result.
#[derive(Clone, Copy, Debug)]
pub struct Hit<'a, 'r> {
    /// Which query vector it answers, from 0.
    pub query: usize,
    /// The row's primary key.
    pub id: Id<'a>,
    /// Its score.
    pub score: f32,
    /// Its output fields.
    pub fields: Row<'a, 'r>,
}

/// The hits of a search: for each query vector, best first. Read where
/// they lie.
#[derive(Debug)]
pub struct Hits<'a> {
    results: Results<'a>,
    queries: usize,
    total: usize,
    topks: RepeatedIter<'a>,
    scores: RepeatedIter<'a>,
    ids: IdsIter<'a>,
    at: usize,
    query: usize,
    left: u64,
    /// A search iterator's token and last bound.
    iterator: Option<(&'a str, f32)>,
}

impl<'a> Hits<'a> {
    pub(crate) fn empty() -> Self {
        Hits {
            results: Results { msg: &[], field: 3, rows: 0, count: 0, held: [const { None }; HELD] },
            queries: 0,
            total: 0,
            topks: Repeated::EMPTY.iter(),
            scores: Repeated::EMPTY.iter(),
            ids: Ids::EMPTY.iter(),
            at: 0,
            query: 0,
            left: 0,
            iterator: None,
        }
    }

    /// A `SearchResultData`.
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut scores = Repeated::EMPTY;
        let mut topks = Repeated::EMPTY;
        let mut ids = Ids::EMPTY;
        let mut iterator = None;
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                11 => {
                    let (mut token, mut bound) = ("", 0.0);
                    let mut f = Fields::new(v.bytes()?);
                    while let Some((n, v)) = f.next()? {
                        match n {
                            1 => token = v.str()?,
                            2 => bound = v.f32()?,
                            _ => {}
                        }
                    }
                    iterator = Some((token, bound));
                }
                4 => scores = Repeated::new(b, 4, Kind::Fixed32)?,
                5 => ids = Ids::read(v.bytes()?)?,
                6 => topks = Repeated::new(b, 6, Kind::Varint)?,
                _ => {}
            }
        }
        let results = Results::read(b, 3)?;
        let total = scores.len();
        if ids.len() != total {
            return Err(Error::Protocol("a search result whose ids and scores differ in number"));
        }
        if results.rows != 0 && results.rows != total {
            return Err(Error::Protocol("a search result whose fields and hits differ in number"));
        }
        let mut sum = 0u64;
        for k in topks.iter() {
            sum = sum.saturating_add(k);
        }
        if sum != total as u64 {
            return Err(Error::Protocol("a search result whose counts do not add up"));
        }
        Ok(Hits {
            results,
            queries: topks.len(),
            total,
            topks: topks.iter(),
            scores: scores.iter(),
            ids: ids.iter(),
            at: 0,
            query: 0,
            left: 0,
            iterator,
        })
    }

    /// A search iterator's token and the last hit's score.
    pub(crate) fn iterator(&self) -> Option<(&'a str, f32)> {
        self.iterator
    }

    /// The number of query vectors answered.
    pub fn queries(&self) -> usize {
        self.queries
    }

    /// The number of hits, over all the query vectors.
    pub fn len(&self) -> usize {
        self.total
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// The hits' output fields, column by column.
    pub fn results(&self) -> &Results<'a> {
        &self.results
    }

    /// The next hit.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<Hit<'a, '_>> {
        while self.left == 0 {
            self.left = self.topks.next()?;
            if self.left == 0 {
                self.query += 1;
            }
        }
        let score = f32::from_bits(self.scores.next()? as u32);
        let id = self.ids.next()?;
        let row = self.at;
        let query = self.query;
        self.at += 1;
        self.left -= 1;
        if self.left == 0 {
            self.query += 1;
        }
        Some(Hit { query, id, score, fields: self.results.row(row) })
    }
}

/// A type a value converts to.
pub trait FromValue<'a>: Sized {
    /// Converts `v`.
    fn from_value(v: ValueRef<'a>) -> Result<Self>;
}

fn wrong<T>(v: &ValueRef<'_>, rust: &'static str) -> Result<T> {
    Err(Error::conversion(v.kind(), rust, "the value is not of this type"))
}

impl<'a> FromValue<'a> for ValueRef<'a> {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        match v {
            ValueRef::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

impl FromValue<'_> for bool {
    fn from_value(v: ValueRef<'_>) -> Result<Self> {
        match v {
            ValueRef::Bool(b) => Ok(b),
            v => wrong(&v, "bool"),
        }
    }
}

impl FromValue<'_> for i64 {
    fn from_value(v: ValueRef<'_>) -> Result<Self> {
        match v {
            ValueRef::Int(n) => Ok(i64::from(n)),
            ValueRef::Long(n) => Ok(n),
            v => wrong(&v, "i64"),
        }
    }
}

impl FromValue<'_> for i32 {
    fn from_value(v: ValueRef<'_>) -> Result<Self> {
        match v {
            ValueRef::Int(n) => Ok(n),
            ValueRef::Long(n) => {
                i32::try_from(n).map_err(|_| Error::conversion("Int64", "i32", "the number does not fit"))
            }
            v => wrong(&v, "i32"),
        }
    }
}

impl FromValue<'_> for f64 {
    fn from_value(v: ValueRef<'_>) -> Result<Self> {
        match v {
            ValueRef::Double(x) => Ok(x),
            ValueRef::Float(x) => Ok(f64::from(x)),
            v => wrong(&v, "f64"),
        }
    }
}

impl FromValue<'_> for f32 {
    fn from_value(v: ValueRef<'_>) -> Result<Self> {
        match v {
            ValueRef::Float(x) => Ok(x),
            v => wrong(&v, "f32"),
        }
    }
}

impl<'a> FromValue<'a> for &'a str {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        match v {
            ValueRef::Str(s) => Ok(s),
            v => wrong(&v, "&str"),
        }
    }
}

impl<'a> FromValue<'a> for &'a [u8] {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        match v {
            ValueRef::Json(b) | ValueRef::Bytes(b) | ValueRef::ByteVector(b) => Ok(b),
            ValueRef::Str(s) => Ok(s.as_bytes()),
            v => wrong(&v, "&[u8]"),
        }
    }
}

impl<'a> FromValue<'a> for Floats<'a> {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        match v {
            ValueRef::FloatVector(f) => Ok(f),
            v => wrong(&v, "Floats"),
        }
    }
}

impl<'a> FromValue<'a> for SparseRef<'a> {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        match v {
            ValueRef::Sparse(s) => Ok(s),
            v => wrong(&v, "SparseRef"),
        }
    }
}

impl<'a> FromValue<'a> for Values<'a> {
    fn from_value(v: ValueRef<'a>) -> Result<Self> {
        match v {
            ValueRef::Array(a) => Ok(a),
            v => wrong(&v, "Values"),
        }
    }
}

/// Appends `v`'s values as the bytes an `Int8Vector` column or query takes.
pub fn int8_bytes(v: &[i8], out: &mut Vec<u8>) {
    out.extend(v.iter().map(|&x| x as u8));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn columns_round_trip() {
        let mut scratch = Vec::new();
        let mut b = Vec::new();
        let arr = [Data::Long(&[1, 2]), Data::Long(&[])];
        let sp = [SparseVector { indices: &[9, 2], values: &[0.5, 1.5] }];
        let cols = [
            Column::int64("id", &[7, -8]),
            Column::int32("n", &[-1, 300]).with_valid(&[true, false]),
            Column::varchar("s", &["a", "bé"]),
            Column::json("j", &[b"{\"x\":1}", b"[]"]),
            Column::float_vector("v", 2, &[1.0, 2.0, 3.0, 4.0]),
            Column::double("d", &[0.5, -0.25]),
            Column::bool("b", &[true, false]),
            Column::array("a", DataType::INT64, &arr),
            Column::byte_vector("bv", DataType::BINARY_VECTOR, 16, &[1, 2, 3, 4]),
            Column::float("f", &[1.5, 2.5]),
        ];
        for c in &cols {
            c.write(&mut b, 2, &mut scratch).unwrap();
        }
        Column::sparse("sp", &sp).write(&mut b, 2, &mut scratch).unwrap();
        let r = Results::read(&b, 2).unwrap();
        assert_eq!((r.len(), r.column_count()), (2, 11));
        let row = r.row(1);
        assert_eq!(row.get::<i64>("id").unwrap(), -8);
        assert_eq!(row.get::<Option<i32>>("n").unwrap(), None);
        assert_eq!(r.row(0).get::<i32>("n").unwrap(), -1);
        assert_eq!(row.get::<&str>("s").unwrap(), "bé");
        assert_eq!(r.row(0).get::<&[u8]>("j").unwrap(), b"{\"x\":1}");
        let v: Floats = row.get("v").unwrap();
        assert_eq!(v.iter().collect::<Vec<_>>(), [3.0, 4.0]);
        assert_eq!(row.get::<f64>("d").unwrap(), -0.25);
        assert!(!row.get::<bool>("b").unwrap());
        let a: Values = r.row(0).get("a").unwrap();
        assert_eq!(a.iter().map(|v| i64::from_value(v).unwrap()).collect::<Vec<_>>(), [1, 2]);
        assert!(row.get::<Values>("a").unwrap().is_empty());
        assert_eq!(row.get::<&[u8]>("bv").unwrap(), &[3, 4]);
        assert_eq!(row.get::<f32>("f").unwrap(), 2.5);
        let s: SparseRef = r.row(0).get("sp").unwrap();
        assert_eq!(s.iter().collect::<Vec<_>>(), [(2, 1.5), (9, 0.5)]);
        let n = r.column("n").unwrap();
        assert_eq!(n.iter().map(|v| v.kind()).collect::<Vec<_>>(), ["Int32", "NULL"]);
        assert!(matches!(r.column("zz"), Err(Error::FieldNotFound)));
        assert!(row.get::<i64>("s").is_err());
        // Bad columns are refused before anything is written.
        for bad in [
            Column::new("x", DataType::INT64, Data::Int(&[1])),
            Column::float_vector("v", 3, &[1.0, 2.0]),
            Column::json("j", &[b"{"]),
            Column::int64("i", &[1, 2]).with_valid(&[true]),
            Column::sparse("s", &[SparseVector { indices: &[1, 1], values: &[1.0, 2.0] }]),
        ] {
            assert!(bad.write(&mut Vec::new(), 2, &mut scratch).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn hits() {
        let mut b = Vec::new();
        proto::int(&mut b, 1, 2);
        proto::floats(&mut b, 4, &[0.9, 0.8, 0.7]);
        proto::message(&mut b, 5, |m| {
            proto::message(m, 1, |m| {
                proto::varints(m, 1, [10u64, 11, 12].into_iter());
                Ok(())
            })
        })
        .unwrap();
        proto::varints(&mut b, 6, [2u64, 1].into_iter());
        Column::varchar("t", &["a", "b", "c"]).write(&mut b, 3, &mut Vec::new()).unwrap();
        let mut h = Hits::read(&b).unwrap();
        assert_eq!((h.queries(), h.len()), (2, 3));
        let mut got = Vec::new();
        while let Some(hit) = h.next() {
            got.push((hit.query, hit.id, hit.score, hit.fields.get::<&str>("t").unwrap()));
        }
        assert_eq!(got, [(0, Id::Int(10), 0.9, "a"), (0, Id::Int(11), 0.8, "b"), (1, Id::Int(12), 0.7, "c")]);
        // Counts that do not add up.
        let mut bad = b.clone();
        proto::varints(&mut bad, 6, [1u64].into_iter());
        assert!(Hits::read(&bad).is_err());
    }
}
