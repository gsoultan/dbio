//! Collections, their schemas and indexes: written from borrowed parts,
//! and read where they lie.

use crate::error::{Error, Result};
use crate::proto::{self, Fields, decimal};
use std::fmt;

/// A field's type.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct DataType(pub i32);

impl DataType {
    /// No type.
    pub const NONE: DataType = DataType(0);
    /// `Bool`.
    pub const BOOL: DataType = DataType(1);
    /// `Int8`.
    pub const INT8: DataType = DataType(2);
    /// `Int16`.
    pub const INT16: DataType = DataType(3);
    /// `Int32`.
    pub const INT32: DataType = DataType(4);
    /// `Int64`.
    pub const INT64: DataType = DataType(5);
    /// `Float`.
    pub const FLOAT: DataType = DataType(10);
    /// `Double`.
    pub const DOUBLE: DataType = DataType(11);
    /// `VarChar`.
    pub const VARCHAR: DataType = DataType(21);
    /// `Array`.
    pub const ARRAY: DataType = DataType(22);
    /// `JSON`.
    pub const JSON: DataType = DataType(23);
    /// `BinaryVector`.
    pub const BINARY_VECTOR: DataType = DataType(100);
    /// `FloatVector`.
    pub const FLOAT_VECTOR: DataType = DataType(101);
    /// `Float16Vector`.
    pub const FLOAT16_VECTOR: DataType = DataType(102);
    /// `BFloat16Vector`.
    pub const BFLOAT16_VECTOR: DataType = DataType(103);
    /// `SparseFloatVector`.
    pub const SPARSE_FLOAT_VECTOR: DataType = DataType(104);
    /// `Int8Vector`: a signed byte a dimension (Milvus 2.6).
    pub const INT8_VECTOR: DataType = DataType(105);

    /// The type's name, such as `FloatVector`.
    pub fn name(self) -> &'static str {
        match self.0 {
            0 => "None",
            1 => "Bool",
            2 => "Int8",
            3 => "Int16",
            4 => "Int32",
            5 => "Int64",
            10 => "Float",
            11 => "Double",
            21 => "VarChar",
            22 => "Array",
            23 => "JSON",
            100 => "BinaryVector",
            101 => "FloatVector",
            102 => "Float16Vector",
            103 => "BFloat16Vector",
            104 => "SparseFloatVector",
            105 => "Int8Vector",
            _ => "Unknown",
        }
    }

    /// Whether this is a vector type.
    pub fn is_vector(self) -> bool {
        (100..=105).contains(&self.0)
    }
}

impl fmt::Debug for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            "Unknown" => write!(f, "DataType({})", self.0),
            n => f.write_str(n),
        }
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// How fresh a read must be.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConsistencyLevel(pub i32);

impl ConsistencyLevel {
    /// Every write before the read.
    pub const STRONG: ConsistencyLevel = ConsistencyLevel(0);
    /// The client's own writes.
    pub const SESSION: ConsistencyLevel = ConsistencyLevel(1);
    /// Writes older than a bound: Milvus's default.
    pub const BOUNDED: ConsistencyLevel = ConsistencyLevel(2);
    /// Whatever the server has.
    pub const EVENTUALLY: ConsistencyLevel = ConsistencyLevel(3);
}

impl Default for ConsistencyLevel {
    fn default() -> Self {
        ConsistencyLevel::BOUNDED
    }
}

/// A field of a collection's schema.
#[derive(Clone, Copy, Debug, Default)]
pub struct Field<'a> {
    /// The field's name.
    pub name: &'a str,
    /// A description.
    pub description: &'a str,
    /// The field's type.
    pub data_type: DataType,
    /// The primary key, an `Int64` or a `VarChar`.
    pub primary_key: bool,
    /// Milvus assigns the primary key.
    pub auto_id: bool,
    /// A vector's dimension; sparse vectors have none.
    pub dim: u32,
    /// A `VarChar`'s limit in bytes, which Milvus requires.
    pub max_length: u32,
    /// An `Array`'s element type.
    pub element_type: DataType,
    /// An `Array`'s limit on elements.
    pub max_capacity: u32,
    /// Partitions the collection by this field.
    pub partition_key: bool,
    /// Lets the field be NULL.
    pub nullable: bool,
}

/// A collection's schema.
#[derive(Clone, Copy, Debug, Default)]
pub struct Schema<'a> {
    /// The collection's name.
    pub name: &'a str,
    /// A description.
    pub description: &'a str,
    /// The fields.
    pub fields: &'a [Field<'a>],
    /// Keeps fields not in the schema, in the hidden JSON field `$meta`.
    pub enable_dynamic_field: bool,
}

/// The options of [`create_collection`](crate::Conn::create_collection).
#[derive(Clone, Copy, Debug, Default)]
pub struct CollectionOptions<'a> {
    /// The number of shards; zero is Milvus's default.
    pub shards: u32,
    /// The collection's default consistency level.
    pub consistency: ConsistencyLevel,
    /// Collection properties, such as `collection.ttl.seconds`.
    pub properties: &'a [(&'a str, &'a str)],
}

fn kv_num(b: &mut Vec<u8>, field: u32, key: &str, n: u32) -> Result<()> {
    let mut d = [0; 20];
    proto::kv(b, field, key, decimal(&mut d, u64::from(n)))
}

impl Schema<'_> {
    pub(crate) fn write(&self, b: &mut Vec<u8>) -> Result<()> {
        if self.name.is_empty() {
            return Err(Error::Usage("the schema needs a name"));
        }
        proto::bytes(b, 1, self.name.as_bytes());
        if !self.description.is_empty() {
            proto::bytes(b, 2, self.description.as_bytes());
        }
        for f in self.fields {
            if f.name.is_empty() || f.data_type == DataType::NONE {
                return Err(Error::Usage("a field needs a name and a type"));
            }
            proto::message(b, 4, |m| {
                proto::bytes(m, 2, f.name.as_bytes());
                proto::boolean(m, 3, f.primary_key);
                if !f.description.is_empty() {
                    proto::bytes(m, 4, f.description.as_bytes());
                }
                proto::int(m, 5, i64::from(f.data_type.0));
                if f.dim > 0 {
                    kv_num(m, 6, "dim", f.dim)?;
                }
                if f.max_length > 0 {
                    kv_num(m, 6, "max_length", f.max_length)?;
                }
                if f.max_capacity > 0 {
                    kv_num(m, 6, "max_capacity", f.max_capacity)?;
                }
                proto::boolean(m, 8, f.auto_id);
                if f.element_type != DataType::NONE {
                    proto::int(m, 10, i64::from(f.element_type.0));
                }
                proto::boolean(m, 13, f.partition_key);
                proto::boolean(m, 15, f.nullable);
                Ok(())
            })?;
        }
        proto::boolean(b, 5, self.enable_dynamic_field);
        Ok(())
    }
}

/// The key and value pairs of a repeated `KeyValuePair` field, read where
/// they lie.
#[derive(Clone, Copy, Debug)]
pub struct Pairs<'a> {
    fields: Fields<'a>,
    field: u32,
}

impl<'a> Pairs<'a> {
    pub(crate) fn new(msg: &'a [u8], field: u32) -> Self {
        Pairs { fields: Fields::new(msg), field }
    }

    /// The next pair.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&'a str, &'a str)>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == self.field {
                return read_kv(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }

    /// The value of `key`, if there is one.
    pub fn get(mut self, key: &str) -> Result<Option<&'a str>> {
        let mut found = None;
        while let Some((k, v)) = self.next()? {
            if k == key {
                found = Some(v);
            }
        }
        Ok(found)
    }
}

pub(crate) fn read_kv(b: &[u8]) -> Result<(&str, &str)> {
    let (mut k, mut v) = ("", "");
    let mut f = Fields::new(b);
    while let Some((n, x)) = f.next()? {
        match n {
            1 => k = x.str()?,
            2 => v = x.str()?,
            _ => {}
        }
    }
    Ok((k, v))
}

fn num(v: &str) -> u32 {
    v.parse().unwrap_or(0)
}

/// A field of a schema Milvus described.
#[derive(Clone, Copy, Debug, Default)]
pub struct FieldInfo<'a> {
    /// The field's id.
    pub id: i64,
    /// The field's name.
    pub name: &'a str,
    /// Its description.
    pub description: &'a str,
    /// Its type.
    pub data_type: DataType,
    /// Whether it is the primary key.
    pub primary_key: bool,
    /// Whether Milvus assigns it.
    pub auto_id: bool,
    /// A vector's dimension.
    pub dim: u32,
    /// A `VarChar`'s limit.
    pub max_length: u32,
    /// An `Array`'s element type.
    pub element_type: DataType,
    /// An `Array`'s limit on elements.
    pub max_capacity: u32,
    /// Whether it is the partition key.
    pub partition_key: bool,
    /// Whether it may be NULL.
    pub nullable: bool,
    dynamic: bool,
}

impl<'a> FieldInfo<'a> {
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut fi = FieldInfo::default();
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => fi.id = v.i64()?,
                2 => fi.name = v.str()?,
                3 => fi.primary_key = v.boolean()?,
                4 => fi.description = v.str()?,
                5 => fi.data_type = DataType(v.i64()? as i32),
                6 => {
                    let (k, x) = read_kv(v.bytes()?)?;
                    match k {
                        "dim" => fi.dim = num(x),
                        "max_length" => fi.max_length = num(x),
                        "max_capacity" => fi.max_capacity = num(x),
                        _ => {}
                    }
                }
                8 => fi.auto_id = v.boolean()?,
                10 => fi.element_type = DataType(v.i64()? as i32),
                12 => fi.dynamic = v.boolean()?,
                13 => fi.partition_key = v.boolean()?,
                15 => fi.nullable = v.boolean()?,
                _ => {}
            }
        }
        Ok(fi)
    }
}

/// A schema Milvus described, read where it lies.
#[derive(Clone, Copy, Debug, Default)]
pub struct SchemaInfo<'a> {
    /// The collection's name.
    pub name: &'a str,
    /// Its description.
    pub description: &'a str,
    /// Whether it keeps dynamic fields.
    pub enable_dynamic_field: bool,
    msg: &'a [u8],
}

impl<'a> SchemaInfo<'a> {
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut s = SchemaInfo { msg: b, ..Default::default() };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => s.name = v.str()?,
                2 => s.description = v.str()?,
                4 => {
                    FieldInfo::read(v.bytes()?)?;
                }
                5 => s.enable_dynamic_field = v.boolean()?,
                _ => {}
            }
        }
        Ok(s)
    }

    /// The fields, but for the hidden `$meta` of dynamic fields.
    pub fn fields(&self) -> impl Iterator<Item = FieldInfo<'a>> + 'a {
        let mut f = Fields::new(self.msg);
        std::iter::from_fn(move || {
            while let Ok(Some((n, v))) = f.next() {
                if n == 4 {
                    // Checked when the schema was read.
                    if let Ok(fi) = v.bytes().and_then(FieldInfo::read) {
                        if !fi.dynamic {
                            return Some(fi);
                        }
                    }
                }
            }
            None
        })
    }

    /// The field named `name`.
    pub fn field(&self, name: &str) -> Option<FieldInfo<'a>> {
        self.fields().find(|f| f.name == name)
    }
}

/// What Milvus says of a collection, read where it lies.
#[derive(Clone, Copy, Debug)]
pub struct CollectionInfo<'a> {
    /// The collection's id.
    pub id: i64,
    /// Its schema.
    pub schema: SchemaInfo<'a>,
    /// Its shards.
    pub shards: u32,
    /// Its default consistency level.
    pub consistency: ConsistencyLevel,
    /// When it was made, in milliseconds since 1970.
    pub created_ms: u64,
    /// Its properties.
    pub properties: Pairs<'a>,
}

impl<'a> CollectionInfo<'a> {
    pub(crate) fn read(b: &'a [u8], name: &'a str) -> Result<Self> {
        let mut c = CollectionInfo {
            id: 0,
            schema: SchemaInfo { name, ..Default::default() },
            shards: 0,
            // Absent, as proto3 has it, is 0.
            consistency: ConsistencyLevel::STRONG,
            created_ms: 0,
            properties: Pairs::new(b, 13),
        };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                2 => c.schema = SchemaInfo::read(v.bytes()?)?,
                3 => c.id = v.i64()?,
                7 => c.created_ms = v.u64()?,
                8 => c.shards = v.u64()? as u32,
                11 => c.consistency = ConsistencyLevel(v.i64()? as i32),
                13 => {
                    read_kv(v.bytes()?)?;
                }
                _ => {}
            }
        }
        Ok(c)
    }
}

/// A vector or scalar index.
#[derive(Clone, Copy, Debug, Default)]
pub struct Index<'a> {
    /// The index's name; empty means Milvus names it after the field.
    pub name: &'a str,
    /// The index type, such as `AUTOINDEX`, `HNSW`, `IVF_FLAT`, `FLAT`,
    /// `SPARSE_INVERTED_INDEX` or `INVERTED`.
    pub index_type: &'a str,
    /// A vector index's metric: `COSINE`, `L2`, `IP`, `HAMMING`, `JACCARD`
    /// or `BM25`.
    pub metric: &'a str,
    /// The index type's parameters as a JSON object, such as
    /// `{"M": 16, "efConstruction": 200}`; empty is `{}`.
    pub params: &'a str,
}

/// An index Milvus described.
#[derive(Clone, Copy, Debug, Default)]
pub struct IndexInfo<'a> {
    /// The index's name.
    pub name: &'a str,
    /// The field it indexes.
    pub field: &'a str,
    /// The rows indexed so far.
    pub indexed_rows: i64,
    /// The rows to index.
    pub total_rows: i64,
    /// The rows waiting.
    pub pending_rows: i64,
    /// The state: 0 `None`, 1 `Unissued`, 2 `InProgress`, 3 `Finished`, 4
    /// `Failed`, 5 `Retry`.
    pub state: i32,
    /// Why it failed.
    pub fail_reason: &'a str,
    params: &'a [u8],
}

impl<'a> IndexInfo<'a> {
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut i = IndexInfo { params: b, ..Default::default() };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => i.name = v.str()?,
                3 => {
                    read_kv(v.bytes()?)?;
                }
                4 => i.field = v.str()?,
                5 => i.indexed_rows = v.i64()?,
                6 => i.total_rows = v.i64()?,
                7 => i.state = v.i64()? as i32,
                8 => i.fail_reason = v.str()?,
                9 => i.pending_rows = v.i64()?,
                _ => {}
            }
        }
        Ok(i)
    }

    /// The state's name, such as `Finished`.
    pub fn state_name(&self) -> &'static str {
        ["None", "Unissued", "InProgress", "Finished", "Failed", "Retry"]
            .get(self.state as usize)
            .copied()
            .unwrap_or("Unknown")
    }

    /// The index's parameters: `index_type`, `metric_type`, `params` and
    /// the type's own.
    pub fn params(&self) -> Pairs<'a> {
        Pairs::new(self.params, 3)
    }
}

/// The indexes Milvus described, read where they lie.
#[derive(Debug)]
pub struct Indexes<'a> {
    pub(crate) fields: Fields<'a>,
}

impl<'a> Indexes<'a> {
    /// The next index.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<IndexInfo<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 2 {
                return IndexInfo::read(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }
}

/// Names: of collections, or of databases, read where they lie.
#[derive(Debug)]
pub struct Names<'a> {
    pub(crate) fields: Fields<'a>,
    /// The field the names are at.
    pub(crate) field: u32,
}

impl<'a> Names<'a> {
    /// The next name.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&'a str>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == self.field {
                return v.str().map(Some);
            }
        }
        Ok(None)
    }
}

/// Whether a collection is loaded for search and query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadState {
    /// The collection does not exist.
    NotExist,
    /// It is not loaded.
    NotLoaded,
    /// It is loading.
    Loading,
    /// It is loaded.
    Loaded,
}

impl LoadState {
    pub(crate) fn from_i64(v: i64) -> Result<Self> {
        Ok(match v {
            0 => LoadState::NotExist,
            1 => LoadState::NotLoaded,
            2 => LoadState::Loading,
            3 => LoadState::Loaded,
            _ => return Err(Error::Protocol("an unknown load state")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schemas() {
        let fields = [
            Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
            Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 300, ..Default::default() },
        ];
        let s = Schema { name: "c", fields: &fields, enable_dynamic_field: true, ..Default::default() };
        let mut b = Vec::new();
        s.write(&mut b).unwrap();
        // A $meta field, as Milvus describes one.
        proto::message(&mut b, 4, |m| {
            proto::bytes(m, 2, b"$meta");
            proto::boolean(m, 12, true);
            Ok(())
        })
        .unwrap();
        let info = SchemaInfo::read(&b).unwrap();
        assert_eq!((info.name, info.enable_dynamic_field), ("c", true));
        let got: Vec<_> = info.fields().map(|f| (f.name, f.data_type, f.dim, f.primary_key)).collect();
        assert_eq!(got, [("id", DataType::INT64, 0, true), ("v", DataType::FLOAT_VECTOR, 300, false)]);
        assert!(Schema::default().write(&mut b).is_err());
        assert_eq!(format!("{}", DataType(7)), "DataType(7)");
    }
}
