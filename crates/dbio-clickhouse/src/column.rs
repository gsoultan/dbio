//! Column types, parsed into a flat tree of nodes, and the reading of a
//! column's data from a block.
//!
//! A type such as `Array(Nullable(String))` becomes the nodes `Array`,
//! `Nullable`, `String` in pre-order, which is the order their streams
//! come in: an array's offsets, then the null map of its elements, then
//! their strings. A block is read whole before its rows are served, so a
//! node notes only where its values lie, as offsets from the block's
//! start, and a value is decoded when it is asked for.
//!
//! Reading resumes where it stopped: when the bytes run out part-way
//! through a column, the caller reads more from the socket and calls again,
//! and nothing already read is looked at twice.

use crate::error::{Error, Result};
use crate::proto::uvarint;

/// A node's type: the leaves, which hold values, and the wrappers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ty {
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    Int256,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    UInt256,
    Float32,
    Float64,
    BFloat16,
    Bool,
    String,
    /// JSON: its text, as the driver asks for it by default; or, in the
    /// flattened serialization, an [`Ty::Object`] the block makes of it.
    Json,
    /// A JSON object read natively: one child a path, the typed paths of
    /// its type first in order of name, then the block's other paths, each
    /// a `Dynamic` (NULL where a row lacks it). Each child's name is its
    /// path.
    Object,
    FixedString,
    Date,
    Date32,
    DateTime,
    DateTime64,
    Time,
    Time64,
    Decimal32,
    Decimal64,
    Decimal128,
    Decimal256,
    Uuid,
    Ipv4,
    Ipv6,
    Enum8,
    Enum16,
    /// The type of a bare NULL: one byte a row, always NULL.
    Nothing,
    Nullable,
    Array,
    Map,
    Tuple,
    /// A dictionary of distinct values (the next node) and each row's
    /// index in it (the subtree's last node, `LcIdx`).
    LowCard,
    LcIdx,
    /// One of several types per row: a discriminator per row (255 for
    /// NULL), then each type's values for the rows of that type.
    Variant,
    /// Any type per row: like a `Variant` whose types each block names in
    /// its prefix (the flattened serialization), its discriminators as
    /// wide as their count needs, the last value NULL.
    Dynamic,
    /// An aggregate function's state, one per row, each read into the
    /// value it finalizes to: the next node, of that value's type.
    AggState,
}

/// The aggregate functions whose states the driver reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Agg {
    /// A row count, a variable-length integer.
    Count,
    /// `uniqExact`: the count of a set, then its keys, each this wide.
    Uniq(u8),
    /// The sum, as the value's type.
    Sum,
    /// `avg`: the sum, of this type and scale, then a variable-length
    /// count; the value is their quotient, a `Float64`.
    Avg(Ty, u8),
    /// `min`, `max`, `any`, `anyLast`: whether a value, then the value. A
    /// string's is its length and one, as an `Int32` (-1 for none), then
    /// its bytes and a zero.
    Single,
}

impl Ty {
    /// The type's name, for errors.
    pub(crate) fn name(self) -> &'static str {
        use Ty::*;
        match self {
            Int8 => "Int8",
            Int16 => "Int16",
            Int32 => "Int32",
            Int64 => "Int64",
            Int128 => "Int128",
            Int256 => "Int256",
            UInt8 => "UInt8",
            UInt16 => "UInt16",
            UInt32 => "UInt32",
            UInt64 => "UInt64",
            UInt128 => "UInt128",
            UInt256 => "UInt256",
            Float32 => "Float32",
            Float64 => "Float64",
            BFloat16 => "BFloat16",
            Bool => "Bool",
            String => "String",
            Json | Object => "JSON",
            FixedString => "FixedString",
            Date => "Date",
            Date32 => "Date32",
            DateTime => "DateTime",
            DateTime64 => "DateTime64",
            Time => "Time",
            Time64 => "Time64",
            Decimal32 => "Decimal32",
            Decimal64 => "Decimal64",
            Decimal128 => "Decimal128",
            Decimal256 => "Decimal256",
            Uuid => "UUID",
            Ipv4 => "IPv4",
            Ipv6 => "IPv6",
            Enum8 => "Enum8",
            Enum16 => "Enum16",
            Nothing => "Nothing",
            Nullable => "Nullable",
            Array => "Array",
            Map => "Map",
            Tuple => "Tuple",
            LowCard => "LowCardinality",
            LcIdx => "LowCardinality",
            Variant => "Variant",
            Dynamic => "Dynamic",
            AggState => "AggregateFunction",
        }
    }

    /// The bytes of one value of a fixed-size type, or 0.
    fn width(self) -> usize {
        use Ty::*;
        match self {
            Int8 | UInt8 | Bool | Enum8 | Nothing => 1,
            Int16 | UInt16 | Date | Enum16 | BFloat16 => 2,
            Int32 | UInt32 | Float32 | Date32 | DateTime | Time | Decimal32 | Ipv4 => 4,
            Int64 | UInt64 | Float64 | DateTime64 | Time64 | Decimal64 => 8,
            Int128 | UInt128 | Decimal128 | Uuid | Ipv6 => 16,
            Int256 | UInt256 | Decimal256 => 32,
            _ => 0,
        }
    }
}

/// One node of a column's type, and where its data lies in the block
/// being read.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Node {
    pub(crate) ty: Ty,
    /// A fixed-size value's bytes; for `LcIdx`, an index's, set by each
    /// block.
    pub(crate) width: usize,
    /// A decimal's scale, or a `DateTime64`'s or `Time64`'s precision.
    pub(crate) scale: u8,
    /// A `LowCardinality` of a `Nullable`: index 0 is NULL.
    pub(crate) nullable: bool,
    pub(crate) parent: usize,
    /// One past the subtree's last node.
    pub(crate) end: usize,
    /// An enum's values, a range of [`Column::enums`].
    pub(crate) enums: (usize, usize),
    // What the block being read holds.
    /// How many values.
    pub(crate) count: usize,
    /// Where the node's stream starts, from the block's start; for strings,
    /// the first of the column's string spans.
    pub(crate) off: usize,
    /// An array's or a map's elements in all; a `LowCardinality`'s keys.
    pub(crate) aux: usize,
    /// Strings read so far.
    pub(crate) done: usize,
    /// A `Dynamic`'s types in this block.
    pub(crate) types: usize,
    /// For a type of a `Dynamic`, its name in [`Column::dyn_names`].
    pub(crate) name: (u32, u32),
    /// Whether this block sends the node sparse: its rows that hold the
    /// type's default left out. Each row's place among the values sent,
    /// or `u32::MAX` for the default, starts at `smap` in
    /// [`Column::vidx`]; `mapped` once that map is read.
    pub(crate) sparse: bool,
    mapped: bool,
    smap: usize,
    /// The values the sparse map has named so far.
    vals: usize,
    /// For `AggState`, the function.
    pub(crate) agg: Option<Agg>,
    /// For `Json`, its typed paths in [`Column::json_defs`].
    defs: (u32, u32),
}

impl Node {
    pub(crate) fn new(ty: Ty, parent: usize) -> Self {
        Node {
            ty,
            width: ty.width(),
            scale: 0,
            nullable: false,
            parent,
            end: 0,
            enums: (0, 0),
            count: 0,
            off: 0,
            aux: 0,
            done: 0,
            types: 0,
            name: (0, 0),
            sparse: false,
            mapped: false,
            smap: 0,
            vals: 0,
            agg: None,
            defs: (0, 0),
        }
    }
}

/// Rows from here on lie in the column's own bytes ([`Column::own`]), at
/// the offset past it: the values of aggregate states. A sparse node's
/// default stands at the first, which starts zeros, and its string reads
/// empty.
pub(crate) const OWN_ROW: usize = 1 << 63;
pub(crate) const DEFAULT_ROW: usize = OWN_ROW;

/// A sparse map's group that ends the column: the defaults after its last
/// value.
const END_OF_GRANULE: u64 = 1 << 62;

/// How deep a type may nest, and how many nodes it may have: a hostile
/// server cannot make the parser recurse without end.
const MAX_DEPTH: u32 = 32;
const MAX_NODES: usize = 1024;

/// A result column, as the server described it.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) type_name: String,
    pub(crate) nodes: Vec<Node>,
    /// Where each string value lies, from the block's start, and its length.
    pub(crate) strs: Vec<(u32, u32)>,
    /// An enum's values and where their names lie in `enum_names`.
    pub(crate) enums: Vec<(i16, u32, u32)>,
    pub(crate) enum_names: String,
    /// For each row of each `Variant` node, its place among the rows of
    /// its type; a node's start here is its `aux`.
    vidx: Vec<u32>,
    /// The next node to read, and whether its prefix has been read.
    cur: usize,
    prefixed: bool,
    /// For a type with `Dynamic` in it, whose nodes each block extends:
    /// the nodes as the type alone gives them, and how many enums.
    base: Vec<Node>,
    base_enums: (usize, usize),
    dynamic: bool,
    /// The names of the types `Dynamic` nodes hold in this block, and of
    /// the paths of JSON objects.
    pub(crate) dyn_names: String,
    /// Each `JSON` node's typed paths, sorted, each path and its type
    /// ended by a line break; those of the type alone come first.
    json_defs: String,
    base_defs: usize,
    /// Scratch: typed paths being sorted.
    sort: Vec<(usize, usize, usize, usize)>,
    /// Scratch: the nodes after a `Dynamic` being extended, and the rows
    /// of each of its types.
    tail: Vec<Node>,
    counts: Vec<u32>,
    /// Whether a node of this block is sparse.
    any_sparse: bool,
    /// Values the column holds itself rather than in the block: first the
    /// zero bytes a sparse node's default reads as, `zeros` of them, then
    /// the values of this block's aggregate states.
    own: Vec<u8>,
    zeros: usize,
}

impl Column {
    /// The column's name, or its alias.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The column's type, as the server names it: `Int64`,
    /// `Nullable(String)`, `DateTime64(6, 'UTC')` and so on.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }
    /// Whether the column may hold NULL.
    pub fn nullable(&self) -> bool {
        match self.nodes.first() {
            Some(n) => n.ty == Ty::Nullable || n.ty == Ty::Nothing || (n.ty == Ty::LowCard && n.nullable),
            None => false,
        }
    }

    /// Sets the column's type, parsing it into nodes. For an insert,
    /// `LowCardinality` is left out: its values are sent as the type inside,
    /// which the server converts.
    pub(crate) fn set_type(&mut self, text: &str, insert: bool) -> Result<()> {
        self.nodes.clear();
        self.enums.clear();
        self.enum_names.clear();
        self.json_defs.clear();
        self.type_name.clear();
        self.type_name.push_str(text);
        let r = Parser { col: self, insert }.push(text, usize::MAX, 0);
        if r.is_err() {
            // A half-built tree must not be taken for the type next time.
            self.nodes.clear();
            self.type_name.clear();
        }
        self.dynamic = self.nodes.iter().any(|n| matches!(n.ty, Ty::Dynamic | Ty::Json));
        self.base_defs = self.json_defs.len();
        if self.dynamic {
            self.base.clear();
            self.base.extend_from_slice(&self.nodes);
            self.base_enums = (self.enums.len(), self.enum_names.len());
        }
        r
    }

    /// Readies the column for a new block.
    pub(crate) fn begin(&mut self) {
        if self.dynamic {
            // Each block names its own types.
            self.nodes.clear();
            self.nodes.extend_from_slice(&self.base);
            self.enums.truncate(self.base_enums.0);
            self.enum_names.truncate(self.base_enums.1);
            self.json_defs.truncate(self.base_defs);
            self.dyn_names.clear();
        }
        if self.any_sparse {
            for n in &mut self.nodes {
                n.sparse = false;
            }
            self.any_sparse = false;
        }
        self.strs.clear();
        self.vidx.clear();
        self.own.truncate(self.zeros);
        self.cur = 0;
        self.prefixed = false;
        if let Some(n) = self.nodes.first_mut() {
            n.done = 0;
        }
    }

    /// Takes the serialization kind the block gives node `k` (0 as usual,
    /// 1 sparse), the kinds coming one per node in pre-order with a
    /// `Tuple`'s elements each having their own. Returns the node whose
    /// kind comes next: past the end, the column has them all.
    pub(crate) fn kind(&mut self, k: usize, kind: u8) -> Result<usize> {
        let Some(n) = self.nodes.get_mut(k) else { return Ok(usize::MAX) };
        match (n.ty, kind) {
            // A tuple's own kind says nothing: its elements' do.
            (Ty::Tuple, 0 | 1) => return Ok(k + 1),
            (_, 0) => {}
            (
                Ty::Nullable
                | Ty::Array
                | Ty::Map
                | Ty::LowCard
                | Ty::LcIdx
                | Ty::Variant
                | Ty::Dynamic
                | Ty::Json
                | Ty::Object
                | Ty::Nothing
                | Ty::AggState,
                1,
            ) => return Err(Error::Protocol("a sparse column of a type that cannot be")),
            (_, 1) => {
                n.sparse = true;
                let width = n.width;
                self.any_sparse = true;
                if self.zeros < width {
                    // Before any value of the block: begin left only zeros.
                    self.own.truncate(self.zeros);
                    self.own.resize(width, 0);
                    self.zeros = width;
                }
            }
            _ => return Err(Error::Unsupported("a column in a serialization the driver does not read")),
        }
        Ok(self.nodes.get(k).map_or(usize::MAX, |n| n.end))
    }

    /// Reads the column's prefix and data for a block of `rows` rows from
    /// `data[*pos..]`, `data` being the block's bytes so far. Returns 0
    /// when the column is read, or how many more bytes it needs at the
    /// least, having read all it could.
    pub(crate) fn read(&mut self, data: &[u8], pos: &mut usize, rows: usize, max: usize) -> Result<usize> {
        if rows == 0 {
            return Ok(0);
        }
        if !self.prefixed {
            // Every LowCardinality and JSON node's serialization version,
            // and every Variant's discriminators mode.
            while let Some(n) = self.nodes.get(self.cur) {
                if n.ty == Ty::Dynamic {
                    match dynamic_prefix(data.get(*pos..).unwrap_or_default(), max)? {
                        Err(need) => return Ok(*pos + need - data.len()),
                        Ok((len, n_types, names_at)) => {
                            let names = data.get(*pos + names_at..*pos + len).unwrap_or_default();
                            self.expand(self.cur, n_types, names)?;
                            *pos += len;
                        }
                    }
                    self.cur += 1;
                    continue;
                }
                if n.ty == Ty::Json {
                    // Its text, or its paths, flattened.
                    let Some(b) = data.get(*pos..*pos + 8) else {
                        return Ok(*pos + 8 - data.len());
                    };
                    match u64_le(b) {
                        1 => *pos += 8,
                        3 => match named_list(data.get(*pos..).unwrap_or_default(), 8, max)? {
                            Err(need) => return Ok(*pos + need - data.len()),
                            Ok((len, n_paths, names_at)) => {
                                let names = data.get(*pos + names_at..*pos + len).unwrap_or_default();
                                self.expand_json(self.cur, n_paths, names)?;
                                *pos += len;
                            }
                        },
                        _ => return Err(Error::Protocol("a JSON column in a serialization the driver does not read")),
                    }
                    self.cur += 1;
                    continue;
                }
                if matches!(n.ty, Ty::LowCard | Ty::Variant) {
                    let Some(b) = data.get(*pos..*pos + 8) else {
                        return Ok(*pos + 8 - data.len());
                    };
                    let want = if n.ty == Ty::Variant { 0 } else { 1 };
                    if u64_le(b) != want {
                        return Err(Error::Protocol(
                            "a LowCardinality or Variant column in a serialization the driver does not read",
                        ));
                    }
                    *pos += 8;
                }
                self.cur += 1;
            }
            self.prefixed = true;
            self.cur = 0;
            self.start_node(rows)?;
        }
        while self.cur < self.nodes.len() {
            let need = self.read_node(data, pos, max)?;
            if need > 0 {
                return Ok(need);
            }
            // An aggregate state's value node is filled by the state.
            self.cur = match self.nodes.get(self.cur) {
                Some(n) if n.ty == Ty::AggState => n.end,
                _ => self.cur + 1,
            };
            if self.cur < self.nodes.len() {
                self.start_node(rows)?;
            }
        }
        Ok(0)
    }

    /// Sets the count of the node about to be read from its parent's.
    fn start_node(&mut self, rows: usize) -> Result<()> {
        let k = self.cur;
        let Some(n) = self.nodes.get(k) else { return Ok(()) };
        let count = match self.nodes.get(n.parent) {
            None => rows,
            Some(p) => match p.ty {
                Ty::Nullable | Ty::Tuple | Ty::Object => p.count,
                Ty::Array | Ty::Map => p.aux,
                Ty::LowCard if n.ty == Ty::LcIdx => p.count,
                Ty::LowCard => p.aux,
                // Set as the discriminators were read.
                Ty::Variant | Ty::Dynamic => n.count,
                _ => return Err(Error::Protocol("a malformed column type")),
            },
        };
        if let Some(n) = self.nodes.get_mut(k) {
            n.count = count;
            n.done = 0;
            n.off = 0;
            n.mapped = false;
        }
        Ok(())
    }

    /// Reads node `cur`'s stream: 0 when done, or the bytes still needed.
    fn read_node(&mut self, data: &[u8], pos: &mut usize, max: usize) -> Result<usize> {
        let k = self.cur;
        let Some(&n) = self.nodes.get(k) else { return Ok(0) };
        if n.sparse && !n.mapped {
            return self.read_sparse_map(k, data, pos, max);
        }
        let fixed = |pos: &mut usize, w: usize| -> Result<std::result::Result<usize, usize>> {
            let len =
                n.count.checked_mul(w).filter(|&l| l <= max).ok_or_else(|| Error::Protocol("a block too large"))?;
            if data.len() < *pos + len {
                return Ok(Err(*pos + len - data.len()));
            }
            let off = *pos;
            *pos += len;
            Ok(Ok(off))
        };
        match n.ty {
            Ty::Tuple | Ty::Object => {}
            Ty::String | Ty::Json => {
                if n.done == 0 {
                    let off = self.strs.len();
                    if let Some(m) = self.nodes.get_mut(k) {
                        m.off = off;
                    }
                }
                let mut done = n.done;
                let mut need = 0;
                while done < n.count {
                    let Some(b) = data.get(*pos..) else { break };
                    match uvarint(b) {
                        None => {
                            need = 1;
                            break;
                        }
                        Some(Err(())) => return Err(Error::Protocol("a malformed string length")),
                        Some(Ok((len, w))) => {
                            if len > max as u64 {
                                return Err(Error::Protocol("a string longer than the largest block"));
                            }
                            let start = *pos + w;
                            let end = start + len as usize;
                            if end > data.len() {
                                need = end - data.len();
                                break;
                            }
                            if self.strs.len() == self.strs.capacity() {
                                // Room to spare, so that blocks whose rows vary
                                // a little, as profile events do, do not grow
                                // it again and again.
                                self.strs.reserve((self.strs.len() + n.count).max(256));
                            }
                            self.strs.push((start as u32, len as u32));
                            *pos = end;
                            done += 1;
                        }
                    }
                }
                if let Some(m) = self.nodes.get_mut(k) {
                    m.done = done;
                }
                return Ok(need);
            }
            Ty::Nullable => match fixed(pos, 1)? {
                Ok(off) => self.set_off(k, off),
                Err(need) => return Ok(need),
            },
            Ty::Array | Ty::Map => {
                let off = match fixed(pos, 8)? {
                    Ok(off) => off,
                    Err(need) => return Ok(need),
                };
                let mut last = 0u64;
                let mut p = off;
                for _ in 0..n.count {
                    let v = u64_le(data.get(p..p + 8).unwrap_or_default());
                    if v < last {
                        return Err(Error::Protocol("array offsets that go back"));
                    }
                    last = v;
                    p += 8;
                }
                if last > max as u64 {
                    return Err(Error::Protocol("more array elements than the largest block"));
                }
                if let Some(m) = self.nodes.get_mut(k) {
                    m.off = off;
                    m.aux = last as usize;
                }
            }
            Ty::LowCard => {
                // No rows, as in an empty array: the server writes no
                // dictionary and no indexes at all.
                if n.count == 0 {
                    if let Some(m) = self.nodes.get_mut(k) {
                        m.aux = 0;
                    }
                    return Ok(0);
                }
                let Some(b) = data.get(*pos..*pos + 16) else {
                    return Ok(*pos + 16 - data.len());
                };
                let flags = u64_le(b.get(..8).unwrap_or_default());
                let keys = u64_le(b.get(8..).unwrap_or_default());
                // Its own dictionary, in this block, and no global one.
                if flags & (1 << 8) != 0 || flags & (1 << 9) == 0 || flags & 0xff > 3 {
                    return Err(Error::Protocol("a LowCardinality column without its own dictionary"));
                }
                if keys > max as u64 || (n.nullable && keys == 0 && n.count > 0) {
                    return Err(Error::Protocol("a malformed LowCardinality dictionary"));
                }
                *pos += 16;
                let width = 1usize << (flags & 0xff);
                if let Some(m) = self.nodes.get_mut(k) {
                    m.aux = keys as usize;
                }
                if let Some(idx) = n.end.checked_sub(1).and_then(|i| self.nodes.get_mut(i)) {
                    idx.width = width;
                }
            }
            Ty::Variant => {
                let off = match fixed(pos, 1)? {
                    Ok(off) => off,
                    Err(need) => return Ok(need),
                };
                // The rows of each type, and each row's place among them.
                let mut counts = [0u32; 255];
                let types = self.children(k);
                let start = self.vidx.len();
                self.vidx.reserve(n.count);
                for &d in data.get(off..off + n.count).unwrap_or_default() {
                    let at = match counts.get_mut(d as usize) {
                        Some(c) if (d as usize) < types => {
                            *c += 1;
                            *c - 1
                        }
                        _ if d == 255 => 0,
                        _ => return Err(Error::Protocol("a Variant discriminator outside its types")),
                    };
                    self.vidx.push(at);
                }
                if let Some(m) = self.nodes.get_mut(k) {
                    m.off = off;
                    m.aux = start;
                }
                let mut c = k + 1;
                for &count in counts.iter().take(types) {
                    let Some(child) = self.nodes.get_mut(c) else { break };
                    child.count = count as usize;
                    c = child.end;
                }
            }
            Ty::Dynamic => {
                let off = match fixed(pos, n.width)? {
                    Ok(off) => off,
                    Err(need) => return Ok(need),
                };
                // As a Variant's: the rows of each type, and each row's
                // place among them; the last index is NULL.
                self.counts.clear();
                self.counts.resize(n.types, 0);
                let start = self.vidx.len();
                self.vidx.reserve(n.count);
                for i in 0..n.count {
                    let d = index_at(data, off, n.width, i);
                    let at = match self.counts.get_mut(d) {
                        Some(c) => {
                            *c += 1;
                            *c - 1
                        }
                        None if d == n.types => 0,
                        None => return Err(Error::Protocol("a Dynamic index outside its types")),
                    };
                    self.vidx.push(at);
                }
                if let Some(m) = self.nodes.get_mut(k) {
                    m.off = off;
                    m.aux = start;
                }
                let mut c = k + 1;
                for i in 0..n.types {
                    let count = self.counts.get(i).copied().unwrap_or(0);
                    let Some(child) = self.nodes.get_mut(c) else { break };
                    child.count = count as usize;
                    c = child.end;
                }
            }
            Ty::AggState => return self.read_states(k, data, pos, max),
            Ty::LcIdx => {
                if n.count == 0 {
                    self.set_off(k, *pos);
                    return Ok(0);
                }
                let Some(b) = data.get(*pos..*pos + 8) else {
                    return Ok(*pos + 8 - data.len());
                };
                if u64_le(b) != n.count as u64 {
                    return Err(Error::Protocol("a LowCardinality column of another row count than its block"));
                }
                let start = *pos + 8;
                let mut p = start;
                let off = match fixed(&mut p, n.width)? {
                    Ok(off) => off,
                    Err(need) => return Ok(need),
                };
                *pos = p;
                // Every index must name a key, which checking now spares
                // every read.
                let keys = self.nodes.get(n.parent).map_or(0, |p| p.aux);
                for i in 0..n.count {
                    if index_at(data, off, n.width, i) >= keys {
                        return Err(Error::Protocol("a LowCardinality index outside its dictionary"));
                    }
                }
                self.set_off(k, off);
            }
            _ => match fixed(pos, n.width)? {
                Ok(off) => self.set_off(k, off),
                Err(need) => return Ok(need),
            },
        }
        Ok(0)
    }

    /// Reads `AggState` node `k`'s states, one a row, each into its value:
    /// a number into the column's own bytes, a string as a span of the
    /// block. Each row's place in [`vidx`](Self::vidx), from the node's
    /// `aux`, is its value's offset in `own` or its string's index in
    /// `strs`, or `u32::MAX` for none.
    fn read_states(&mut self, k: usize, data: &[u8], pos: &mut usize, max: usize) -> Result<usize> {
        const BAD: Error = Error::Protocol("a malformed aggregate function state");
        let Some(&n) = self.nodes.get(k) else { return Ok(0) };
        let (Some(agg), Some(&v)) = (n.agg, self.nodes.get(k + 1)) else { return Err(BAD) };
        if n.done == 0 {
            let at = self.vidx.len();
            self.vidx.reserve(n.count);
            if let Some(m) = self.nodes.get_mut(k) {
                m.aux = at;
            }
        }
        let mut done = n.done;
        let mut need = 0;
        while done < n.count {
            let b = data.get(*pos..).unwrap_or_default();
            let at = self.own.len();
            if at >= u32::MAX as usize - 64 {
                return Err(Error::Protocol("a block too large"));
            }
            let short = |want: usize| -> Result<usize> {
                if want > max {
                    return Err(BAD);
                }
                Ok(want - b.len())
            };
            let varint = |b: &[u8]| -> Result<std::result::Result<(u64, usize), usize>> {
                match uvarint(b) {
                    None => Ok(Err(1)),
                    Some(Err(())) => Err(BAD),
                    Some(Ok(x)) => Ok(Ok(x)),
                }
            };
            // The state's length, and its value: in `own`, a string's span
            // in the block, or none.
            let (len, slot) = match agg {
                Agg::Count => match varint(b)? {
                    Err(m) => {
                        need = m;
                        break;
                    }
                    Ok((c, w)) => {
                        self.own.extend_from_slice(&c.to_le_bytes());
                        (w, at as u32)
                    }
                },
                Agg::Uniq(key) => match varint(b)? {
                    Err(m) => {
                        need = m;
                        break;
                    }
                    Ok((c, w)) => {
                        let len = (c as usize).checked_mul(key as usize).and_then(|l| l.checked_add(w));
                        let len = len.filter(|&l| l <= max).ok_or(BAD)?;
                        if b.len() < len {
                            need = short(len)?;
                            break;
                        }
                        self.own.extend_from_slice(&c.to_le_bytes());
                        (len, at as u32)
                    }
                },
                Agg::Sum => {
                    let Some(x) = b.get(..v.width) else {
                        need = short(v.width)?;
                        break;
                    };
                    self.own.extend_from_slice(x);
                    (v.width, at as u32)
                }
                Agg::Avg(ty, scale) => {
                    let w = ty.width();
                    let Some(x) = b.get(..w) else {
                        need = short(w + 1)?;
                        break;
                    };
                    let (c, cw) = match varint(b.get(w..).unwrap_or_default())? {
                        Err(m) => {
                            need = m;
                            break;
                        }
                        Ok(c) => c,
                    };
                    let sum = match ty {
                        Ty::UInt64 => u64_le(x) as f64,
                        Ty::Int64 => u64_le(x) as i64 as f64,
                        Ty::Float64 => f64::from_bits(u64_le(x)),
                        Ty::UInt128 => u128_le(x) as f64,
                        Ty::Int128 => u128_le(x) as i128 as f64,
                        _ => u128_le(x) as i128 as f64 / 10f64.powi(scale as i32),
                    };
                    // As the server finalizes it: nothing over nothing is NaN.
                    self.own.extend_from_slice(&(sum / c as f64).to_le_bytes());
                    (w + cw, at as u32)
                }
                Agg::Single if v.ty == Ty::String => {
                    let Some(&[a, b1, c, d]) = b.get(..4) else {
                        need = short(4)?;
                        break;
                    };
                    let size = i32::from_le_bytes([a, b1, c, d]);
                    if size <= 0 {
                        // -1: no value; 0, written by some old servers: empty.
                        let slot = if size < 0 { u32::MAX } else { self.push_str(*pos + 4, 0) };
                        (4, slot)
                    } else {
                        let len = 4 + size as usize;
                        if b.len() < len {
                            need = short(len)?;
                            break;
                        }
                        (len, self.push_str(*pos + 4, size as usize - 1))
                    }
                }
                Agg::Single => {
                    let Some(&has) = b.first() else {
                        need = 1;
                        break;
                    };
                    match has {
                        0 => (1, u32::MAX),
                        1 => {
                            let Some(x) = b.get(1..1 + v.width) else {
                                need = short(1 + v.width)?;
                                break;
                            };
                            self.own.extend_from_slice(x);
                            (1 + v.width, at as u32)
                        }
                        _ => return Err(BAD),
                    }
                }
            };
            self.vidx.push(slot);
            *pos += len;
            done += 1;
        }
        if let Some(m) = self.nodes.get_mut(k) {
            m.done = done;
        }
        Ok(need)
    }

    /// Notes a string's span, returning its index.
    fn push_str(&mut self, start: usize, len: usize) -> u32 {
        let i = self.strs.len() as u32;
        self.strs.push((start as u32, len as u32));
        i
    }

    /// Reads sparse node `k`'s map, in groups: each group's count of
    /// defaults before a value, the last flagged as the defaults that end
    /// the column. Then reads the values, one per non-default row.
    fn read_sparse_map(&mut self, k: usize, data: &[u8], pos: &mut usize, max: usize) -> Result<usize> {
        const BAD: Error = Error::Protocol("a malformed sparse column");
        let Some(&n) = self.nodes.get(k) else { return Ok(0) };
        let (rows, mut done, mut vals) = (n.count, n.done, n.vals);
        if done == 0 {
            if rows >= u32::MAX as usize || rows > max {
                return Err(BAD);
            }
            let smap = self.vidx.len();
            self.vidx.reserve(rows);
            vals = 0;
            if let Some(m) = self.nodes.get_mut(k) {
                m.smap = smap;
            }
        }
        let mut ended = false;
        let mut need = 0;
        while !ended {
            let Some(b) = data.get(*pos..) else { break };
            let (g, w) = match uvarint(b) {
                None => {
                    need = 1;
                    break;
                }
                Some(Err(())) => return Err(BAD),
                Some(Ok(v)) => v,
            };
            ended = g & END_OF_GRANULE != 0;
            let g = g & !END_OF_GRANULE;
            let left = (rows - done) as u64;
            // The last group's defaults are all the rows left; any other's
            // leave room for its value.
            if (ended && g != left) || (!ended && g >= left) {
                return Err(BAD);
            }
            self.vidx.extend(std::iter::repeat_n(u32::MAX, g as usize));
            done += g as usize;
            if !ended {
                self.vidx.push(vals as u32);
                vals += 1;
                done += 1;
            }
            *pos += w;
        }
        if let Some(m) = self.nodes.get_mut(k) {
            if !ended {
                m.done = done;
                m.vals = vals;
                return Ok(need);
            }
            m.mapped = true;
            m.count = vals;
            m.done = 0;
            m.off = 0;
        }
        self.read_node(data, pos, max)
    }

    /// Gives `Dynamic` node `k` the types this block names, `names` being
    /// their `n` names one after another, each after its length: their
    /// nodes go after it, and every node past it moves along.
    fn expand(&mut self, k: usize, n: usize, names: &[u8]) -> Result<()> {
        const BAD: Error = Error::Protocol("a malformed Dynamic prefix");
        let depth = self.depth(k);
        self.tail.clear();
        let from = (k + 1).min(self.nodes.len());
        self.tail.extend(self.nodes.drain(from..));
        let mut rest = names;
        for _ in 0..n {
            let (len, used) = match uvarint(rest) {
                Some(Ok(v)) => v,
                _ => return Err(BAD),
            };
            let name = rest.get(used..used + len as usize).ok_or(BAD)?;
            rest = rest.get(used + len as usize..).unwrap_or_default();
            let name = std::str::from_utf8(name).map_err(|_| BAD)?;
            let first = self.nodes.len();
            let at = self.dyn_names.len() as u32;
            self.dyn_names.push_str(name);
            Parser { col: self, insert: false }.push(name, k, depth + 1)?;
            if let Some(c) = self.nodes.get_mut(first) {
                c.name = (at, name.len() as u32);
            }
            if self.nodes.len() + self.tail.len() > MAX_NODES {
                return Err(Error::Unsupported("a column type with too many parts"));
            }
        }
        self.splice(k, from);
        if let Some(d) = self.nodes.get_mut(k) {
            d.types = n;
            // The smallest unsigned type that holds n + 1 indexes.
            d.width = if n < 256 {
                1
            } else if n < 65536 {
                2
            } else {
                4
            };
        }
        Ok(())
    }

    /// The depth of node `k`: how many nodes are above it.
    fn depth(&self, k: usize) -> u32 {
        let mut d = 0;
        let mut p = self.nodes.get(k).map_or(usize::MAX, |n| n.parent);
        while let Some(x) = self.nodes.get(p) {
            d += 1;
            p = x.parent;
        }
        d
    }

    /// Puts back the nodes after node `k`, set aside in `tail` when its
    /// new children began at `from`, moving their links along.
    fn splice(&mut self, k: usize, from: usize) {
        let added = self.nodes.len() - from;
        for t in &mut self.tail {
            if t.parent != usize::MAX && t.parent > k {
                t.parent += added;
            }
            if t.end > k {
                t.end += added;
            }
        }
        for (i, x) in self.nodes.iter_mut().enumerate() {
            if i <= k && x.end > k {
                x.end += added;
            }
        }
        self.nodes.extend_from_slice(&self.tail);
    }

    /// Adds the typed paths of `defs` as children of node `k`.
    fn typed_paths(&mut self, k: usize, depth: u32, defs: &str) -> Result<()> {
        let mut lines = defs.split_terminator('\n');
        while let (Some(path), Some(ty)) = (lines.next(), lines.next()) {
            let first = self.nodes.len();
            let name = (self.dyn_names.len() as u32, path.len() as u32);
            self.dyn_names.push_str(path);
            Parser { col: self, insert: false }.push(ty, k, depth + 1)?;
            if let Some(c) = self.nodes.get_mut(first) {
                c.name = name;
            }
        }
        Ok(())
    }

    /// Makes `JSON` node `k` an object of this block's paths: its type's
    /// typed paths, then the `n` paths of `names`, each after its length,
    /// as `Dynamic`s.
    fn expand_json(&mut self, k: usize, n: usize, names: &[u8]) -> Result<()> {
        const BAD: Error = Error::Protocol("a malformed JSON prefix");
        let depth = self.depth(k);
        let (ds, dl) = self.nodes.get(k).map_or((0, 0), |n| n.defs);
        self.tail.clear();
        let from = (k + 1).min(self.nodes.len());
        self.tail.extend(self.nodes.drain(from..));
        // The typed paths, each line a path then a line its type: lent to
        // the parser, which a typed path's type cannot add to.
        let defs = std::mem::take(&mut self.json_defs);
        let r = self.typed_paths(k, depth, defs.get(ds as usize..(ds + dl) as usize).unwrap_or_default());
        let nested = !self.json_defs.is_empty();
        self.json_defs = defs;
        r?;
        if nested {
            return Err(Error::Unsupported("a JSON typed path of type JSON"));
        }
        let mut rest = names;
        for _ in 0..n {
            let (len, used) = match uvarint(rest) {
                Some(Ok(v)) => v,
                _ => return Err(BAD),
            };
            let name = rest.get(used..used + len as usize).ok_or(BAD)?;
            rest = rest.get(used + len as usize..).unwrap_or_default();
            let name = std::str::from_utf8(name).map_err(|_| BAD)?;
            if self.nodes.len() + self.tail.len() >= MAX_NODES {
                return Err(Error::Unsupported("a column type with too many parts"));
            }
            let c = self.nodes.len();
            let mut d = Node::new(Ty::Dynamic, k);
            d.end = c + 1;
            d.name = (self.dyn_names.len() as u32, name.len() as u32);
            self.dyn_names.push_str(name);
            self.nodes.push(d);
        }
        if self.nodes.len() + self.tail.len() > MAX_NODES {
            return Err(Error::Unsupported("a column type with too many parts"));
        }
        self.splice(k, from);
        if let Some(o) = self.nodes.get_mut(k) {
            o.ty = Ty::Object;
        }
        Ok(())
    }

    fn set_off(&mut self, k: usize, off: usize) {
        if let Some(m) = self.nodes.get_mut(k) {
            m.off = off;
        }
    }

    // ---- reading values ---------------------------------------------------

    #[inline(always)]
    pub(crate) fn node(&self, k: usize) -> Option<&Node> {
        self.nodes.get(k)
    }

    /// Whether value `row` of node `k` is NULL.
    #[inline]
    pub(crate) fn is_null(&self, data: &[u8], k: usize, row: usize) -> bool {
        match self.nodes.get(k) {
            Some(n) => match n.ty {
                Ty::Nullable => data.get(n.off + row).is_none_or(|&b| b != 0),
                Ty::LowCard => n.nullable && self.lc_index(data, n, row) == 0,
                Ty::Nothing => true,
                Ty::Variant => data.get(n.off + row).is_none_or(|&d| d == 255),
                Ty::Dynamic => index_at(data, n.off, n.width, row) >= n.types,
                Ty::AggState => self.vidx.get(n.aux.saturating_add(row)).is_none_or(|&v| v == u32::MAX),
                _ => false,
            },
            None => true,
        }
    }

    /// Follows `Nullable` and `LowCardinality` from node `k` to the value
    /// they wrap: its node and row, or `None` for NULL.
    ///
    /// Small enough to inline into every read of a value: a plain column,
    /// `Nullable` or not, ends here, and the rest go on to
    /// [`leaf_wrapped`](Self::leaf_wrapped).
    #[inline]
    pub(crate) fn leaf(&self, data: &[u8], mut k: usize, row: usize) -> Option<(usize, usize)> {
        let mut n = self.nodes.get(k)?;
        if n.ty == Ty::Nullable {
            if data.get(n.off + row).is_none_or(|&b| b != 0) {
                return None;
            }
            k += 1;
            n = self.nodes.get(k)?;
        }
        let wrapped =
            matches!(n.ty, Ty::Nullable | Ty::LowCard | Ty::Nothing | Ty::Variant | Ty::Dynamic | Ty::AggState);
        if wrapped || n.sparse { self.leaf_wrapped(data, k, row) } else { Some((k, row)) }
    }

    /// [`leaf`](Self::leaf) for every type that wraps another, and for a
    /// sparse column.
    fn leaf_wrapped(&self, data: &[u8], mut k: usize, mut row: usize) -> Option<(usize, usize)> {
        loop {
            let n = self.nodes.get(k)?;
            match n.ty {
                Ty::Nullable => {
                    if data.get(n.off + row).is_none_or(|&b| b != 0) {
                        return None;
                    }
                    k += 1;
                }
                Ty::LowCard => {
                    let i = self.lc_index(data, n, row);
                    if n.nullable && i == 0 {
                        return None;
                    }
                    k += 1;
                    row = i;
                }
                Ty::Nothing => return None,
                Ty::Variant | Ty::Dynamic => {
                    let (_, child, at) = self.variant(data, k, row)?;
                    k = child;
                    row = at;
                }
                Ty::AggState => {
                    let at = *self.vidx.get(n.aux.saturating_add(row))?;
                    if at == u32::MAX {
                        return None;
                    }
                    k += 1;
                    let v = self.nodes.get(k)?;
                    row = if v.ty == Ty::String { at as usize } else { OWN_ROW + at as usize };
                    return Some((k, row));
                }
                _ if n.sparse => {
                    let at = self.vidx.get(n.smap.saturating_add(row)).copied().unwrap_or(u32::MAX);
                    return Some((k, if at == u32::MAX { DEFAULT_ROW } else { at as usize }));
                }
                _ => return Some((k, row)),
            }
        }
    }

    /// Value `row` of `Variant` node `k`: which of its types it is, that
    /// type's node, and its row there; `None` for NULL.
    pub(crate) fn variant(&self, data: &[u8], k: usize, row: usize) -> Option<(usize, usize, usize)> {
        let n = self.nodes.get(k)?;
        let d = match n.ty {
            Ty::Dynamic => index_at(data, n.off, n.width, row),
            _ => *data.get(n.off + row)? as usize,
        };
        if (n.ty == Ty::Variant && d == 255) || (n.ty == Ty::Dynamic && d >= n.types) {
            return None;
        }
        let mut c = k + 1;
        for _ in 0..d {
            c = self.nodes.get(c)?.end;
        }
        (c < n.end).then_some(())?;
        Some((d, c, *self.vidx.get(n.aux + row)? as usize))
    }

    /// How many types a node's direct children are.
    fn children(&self, k: usize) -> usize {
        let Some(n) = self.nodes.get(k) else { return 0 };
        let mut c = k + 1;
        let mut i = 0;
        while c < n.end {
            i += 1;
            c = self.nodes.get(c).map_or(usize::MAX, |x| x.end);
        }
        i
    }

    fn lc_index(&self, data: &[u8], n: &Node, row: usize) -> usize {
        match n.end.checked_sub(1).and_then(|i| self.nodes.get(i)) {
            Some(idx) => index_at(data, idx.off, idx.width, row),
            None => usize::MAX,
        }
    }

    /// A fixed-size value's bytes.
    #[inline(always)]
    pub(crate) fn fixed<'d>(&'d self, data: &'d [u8], n: &Node, row: usize) -> &'d [u8] {
        if row >= OWN_ROW {
            let at = row - OWN_ROW;
            return self.own.get(at..at + n.width).unwrap_or_default();
        }
        let from = n.off + row * n.width;
        data.get(from..from + n.width).unwrap_or_default()
    }

    /// The bytes of value `row` of node `k` if it is a plain column of type
    /// `ty`, whose values are `N` bytes each: most reads end here. `None`
    /// says nothing about the value, only that it takes the longer way.
    #[inline(always)]
    pub(crate) fn plain<const N: usize>(&self, data: &[u8], k: usize, row: usize, ty: Ty) -> Option<[u8; N]> {
        let n = self.nodes.get(k)?;
        if n.ty != ty || n.sparse || row >= OWN_ROW {
            return None;
        }
        let from = n.off.wrapping_add(row.wrapping_mul(N));
        data.get(from..)?.first_chunk::<N>().copied()
    }

    /// As [`plain`](Self::plain), for a `String` column.
    #[inline(always)]
    pub(crate) fn plain_string<'d>(&self, data: &'d [u8], k: usize, row: usize) -> Option<&'d [u8]> {
        let n = self.nodes.get(k)?;
        if n.ty != Ty::String || n.sparse || row >= OWN_ROW {
            return None;
        }
        let &(s, l) = self.strs.get(n.off.wrapping_add(row))?;
        data.get(s as usize..)?.get(..l as usize)
    }

    /// A string value's bytes.
    #[inline(always)]
    pub(crate) fn string<'d>(&self, data: &'d [u8], n: &Node, row: usize) -> &'d [u8] {
        match self.strs.get(n.off.saturating_add(row)) {
            Some(&(s, l)) => data.get(s as usize..s as usize + l as usize).unwrap_or_default(),
            None => &[],
        }
    }

    /// An array's or map's elements for value `row`, as rows of its child.
    #[inline]
    pub(crate) fn bounds(&self, data: &[u8], n: &Node, row: usize) -> (usize, usize) {
        let at = |i: usize| u64_le(data.get(n.off + i * 8..n.off + i * 8 + 8).unwrap_or_default()) as usize;
        let to = at(row);
        let from = if row == 0 { 0 } else { at(row - 1) };
        (from.min(to), to)
    }

    /// The name of an enum's value.
    pub(crate) fn enum_name(&self, n: &Node, v: i16) -> Option<&str> {
        let (from, to) = n.enums;
        let &(_, s, l) = self.enums.get(from..to)?.iter().find(|e| e.0 == v)?;
        self.enum_names.get(s as usize..s as usize + l as usize)
    }

    /// The value of an enum's name.
    pub(crate) fn enum_value(&self, n: &Node, name: &[u8]) -> Option<i16> {
        let (from, to) = n.enums;
        self.enums.get(from..to)?.iter().find_map(|&(v, s, l)| {
            (self.enum_names.as_bytes().get(s as usize..s as usize + l as usize) == Some(name)).then_some(v)
        })
    }

    /// The node after node `k`'s subtree: its next sibling.
    #[inline(always)]
    pub(crate) fn next_sibling(&self, k: usize) -> usize {
        self.nodes.get(k).map_or(usize::MAX, |n| n.end)
    }
}

#[inline(always)]
fn u128_le(b: &[u8]) -> u128 {
    let mut a = [0u8; 16];
    if let Some(s) = b.get(..16) {
        a.copy_from_slice(s);
    }
    u128::from_le_bytes(a)
}

pub(crate) fn u64_le(b: &[u8]) -> u64 {
    let mut a = [0u8; 8];
    if let Some(s) = b.get(..8) {
        a.copy_from_slice(s);
    }
    u64::from_le_bytes(a)
}

#[inline(always)]
/// Reads a `Dynamic` prefix's frame from `b`: its length, how many types
/// it names and where their names start; `Err(n)` when `b` must hold `n`
/// bytes at the least first.
fn dynamic_prefix(b: &[u8], max: usize) -> Result<std::result::Result<(usize, usize, usize), usize>> {
    let Some(v) = b.get(..8) else { return Ok(Err(8)) };
    if u64_le(v) != 3 {
        return Err(Error::Protocol(
            "a Dynamic column not in the flattened serialization (ClickHouse 25.6 or newer sends it)",
        ));
    }
    named_list(b, 8, max)
}

/// Reads a count and that many strings from `b[at..]`: where they end,
/// the count and where the strings start; `Err(n)` when `b` must hold `n`
/// bytes at the least first.
fn named_list(b: &[u8], at: usize, max: usize) -> Result<std::result::Result<(usize, usize, usize), usize>> {
    const BAD: Error = Error::Protocol("a malformed Dynamic or JSON prefix");
    let rest = b.get(at..).unwrap_or_default();
    let (n, used) = match uvarint(rest) {
        None => return Ok(Err(b.len() + 1)),
        Some(Err(())) => return Err(BAD),
        Some(Ok(v)) => v,
    };
    if n > MAX_NODES as u64 {
        return Err(Error::Unsupported("a column type with too many parts"));
    }
    let names_at = at + used;
    let mut at = names_at;
    for _ in 0..n {
        let (len, used) = match uvarint(b.get(at..).unwrap_or_default()) {
            None => return Ok(Err(at + 1)),
            Some(Err(())) => return Err(BAD),
            Some(Ok(v)) => v,
        };
        if len > max as u64 || len > 1 << 16 {
            return Err(BAD);
        }
        at += used + len as usize;
        if at > b.len() {
            return Ok(Err(at));
        }
    }
    Ok(Ok((at, n as usize, names_at)))
}

fn index_at(data: &[u8], off: usize, width: usize, i: usize) -> usize {
    let from = off + i * width;
    match data.get(from..from + width) {
        Some(&[a]) => a as usize,
        Some(&[a, b]) => u16::from_le_bytes([a, b]) as usize,
        Some(&[a, b, c, d]) => u32::from_le_bytes([a, b, c, d]) as usize,
        Some(b) if b.len() == 8 => usize::try_from(u64_le(b)).unwrap_or(usize::MAX),
        _ => usize::MAX,
    }
}

// ---- parsing types --------------------------------------------------------

struct Parser<'a> {
    col: &'a mut Column,
    insert: bool,
}

/// Geometry types, which the server names but sends as these.
fn alias(base: &str) -> Option<&'static str> {
    Some(match base {
        "Point" => "Tuple(Float64, Float64)",
        "Ring" | "LineString" => "Array(Tuple(Float64, Float64))",
        "Polygon" | "MultiLineString" => "Array(Array(Tuple(Float64, Float64)))",
        "MultiPolygon" => "Array(Array(Array(Tuple(Float64, Float64))))",
        _ => return None,
    })
}

fn simple(base: &str) -> Option<Ty> {
    use Ty::*;
    Some(match base {
        "Int8" => Int8,
        "Int16" => Int16,
        "Int32" => Int32,
        "Int64" => Int64,
        "Int128" => Int128,
        "Int256" => Int256,
        "UInt8" => UInt8,
        "UInt16" => UInt16,
        "UInt32" => UInt32,
        "UInt64" => UInt64,
        "UInt128" => UInt128,
        "UInt256" => UInt256,
        "Float32" => Float32,
        "Float64" => Float64,
        "BFloat16" => BFloat16,
        "Bool" => Bool,
        "String" => String,
        "Date" => Date,
        "Date32" => Date32,
        "DateTime" => DateTime,
        "Time" => Time,
        "UUID" => Uuid,
        "IPv4" => Ipv4,
        "IPv6" => Ipv6,
        "Nothing" => Nothing,
        "IntervalNanosecond"
        | "IntervalMicrosecond"
        | "IntervalMillisecond"
        | "IntervalSecond"
        | "IntervalMinute"
        | "IntervalHour"
        | "IntervalDay"
        | "IntervalWeek"
        | "IntervalMonth"
        | "IntervalQuarter"
        | "IntervalYear" => Int64,
        _ => return None,
    })
}

const MALFORMED: Error = Error::Protocol("a malformed column type");

impl Parser<'_> {
    /// Keeps a `JSON` node's typed paths, `path Type` among its type's
    /// arguments, sorted by path as the server sends them.
    fn json_defs(&mut self, k: usize, args: &str) -> Result<()> {
        let col = &mut *self.col;
        col.sort.clear();
        for a in Args::new(args) {
            if a.starts_with("max_dynamic_") || a.starts_with("SKIP ") || a.starts_with("SKIP\t") {
                continue;
            }
            let (path, ty) = if let Some(q) = a.strip_prefix('`') {
                let close = q.find('`').ok_or(MALFORMED)?;
                (q.get(..close).unwrap_or_default(), q.get(close + 1..).unwrap_or_default())
            } else {
                let sp = a.find(char::is_whitespace).ok_or(MALFORMED)?;
                (a.get(..sp).unwrap_or_default(), a.get(sp..).unwrap_or_default())
            };
            let ty = ty.trim();
            if path.is_empty() || ty.is_empty() || path.contains('\n') || ty.contains('\n') {
                return Err(MALFORMED);
            }
            // Offsets into `args`, a part of `type_name` or a type being
            // expanded: sorted here, copied below.
            let ps = (path.as_ptr() as usize).saturating_sub(args.as_ptr() as usize);
            let ts = (ty.as_ptr() as usize).saturating_sub(args.as_ptr() as usize);
            col.sort.push((ps, path.len(), ts, ty.len()));
        }
        col.sort.sort_unstable_by(|x, y| args.get(x.0..x.0 + x.1).cmp(&args.get(y.0..y.0 + y.1)));
        let start = col.json_defs.len();
        for &(ps, pl, ts, tl) in &col.sort {
            col.json_defs.push_str(args.get(ps..ps + pl).unwrap_or_default());
            col.json_defs.push('\n');
            col.json_defs.push_str(args.get(ts..ts + tl).unwrap_or_default());
            col.json_defs.push('\n');
        }
        let len = col.json_defs.len() - start;
        if let Some(n) = col.nodes.get_mut(k) {
            n.defs = (start as u32, len as u32);
        }
        Ok(())
    }

    fn add(&mut self, ty: Ty, parent: usize) -> Result<usize> {
        if self.col.nodes.len() >= MAX_NODES {
            return Err(Error::Unsupported("a column type with too many parts"));
        }
        self.col.nodes.push(Node::new(ty, parent));
        Ok(self.col.nodes.len() - 1)
    }

    fn close(&mut self, k: usize) {
        let end = self.col.nodes.len();
        if let Some(n) = self.col.nodes.get_mut(k) {
            n.end = end;
        }
    }

    fn push(&mut self, text: &str, parent: usize, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Unsupported("a column type that nests too deep"));
        }
        let text = text.trim();
        let (base, args) = match text.find('(') {
            Some(open) => {
                let inner = text.get(open + 1..).and_then(|s| s.strip_suffix(')')).ok_or(MALFORMED)?;
                (text.get(..open).unwrap_or_default().trim(), Some(inner))
            }
            None => (text, None),
        };
        if args.is_none() {
            if let Some(ty) = simple(base) {
                let k = self.add(ty, parent)?;
                self.close(k);
                return Ok(());
            }
            if let Some(a) = alias(base) {
                return self.push(a, parent, depth + 1);
            }
        }
        let args = args.unwrap_or("");
        match base {
            "Nullable" | "Array" => {
                let k = self.add(if base == "Array" { Ty::Array } else { Ty::Nullable }, parent)?;
                self.push(one(args)?, k, depth + 1)?;
                self.close(k);
            }
            "Map" => {
                let k = self.add(Ty::Map, parent)?;
                let mut n = 0;
                for a in Args::new(args) {
                    self.push(a, k, depth + 1)?;
                    n += 1;
                }
                if n != 2 {
                    return Err(MALFORMED);
                }
                self.close(k);
            }
            "Tuple" | "Nested" => {
                let nested = base == "Nested";
                let arr = if nested { self.add(Ty::Array, parent)? } else { parent };
                let k = self.add(Ty::Tuple, arr)?;
                for a in Args::new(args) {
                    self.push(field_type(a), k, depth + 1)?;
                }
                self.close(k);
                if nested {
                    self.close(arr);
                }
            }
            "LowCardinality" => {
                let inner = one(args)?;
                let (inner, nullable) = match inner.trim().strip_prefix("Nullable(") {
                    Some(rest) => (rest.strip_suffix(')').ok_or(MALFORMED)?, true),
                    None => (inner, false),
                };
                if self.insert {
                    // Sent as the type inside, which the server converts.
                    if nullable {
                        let k = self.add(Ty::Nullable, parent)?;
                        self.push(inner, k, depth + 1)?;
                        self.close(k);
                        return Ok(());
                    }
                    return self.push(inner, parent, depth + 1);
                }
                let k = self.add(Ty::LowCard, parent)?;
                if let Some(n) = self.col.nodes.get_mut(k) {
                    n.nullable = nullable;
                }
                self.push(inner, k, depth + 1)?;
                let idx = self.add(Ty::LcIdx, k)?;
                self.close(idx);
                self.close(k);
            }
            "SimpleAggregateFunction" => {
                let last = Args::new(args).last().ok_or(MALFORMED)?;
                self.push(last, parent, depth + 1)?;
            }
            "JSON" => {
                let k = self.add(Ty::Json, parent)?;
                if !self.insert {
                    self.json_defs(k, args)?;
                }
                self.close(k);
            }
            "DateTime" => {
                let k = self.add(Ty::DateTime, parent)?;
                self.close(k);
            }
            "DateTime64" | "Time64" => {
                let scale = number(Args::new(args).next().ok_or(MALFORMED)?, 0, 9)?;
                let k = self.add(if base == "Time64" { Ty::Time64 } else { Ty::DateTime64 }, parent)?;
                if let Some(n) = self.col.nodes.get_mut(k) {
                    n.scale = scale as u8;
                }
                self.close(k);
            }
            "FixedString" => {
                let w = number(one(args)?, 1, 1 << 20)?;
                let k = self.add(Ty::FixedString, parent)?;
                if let Some(n) = self.col.nodes.get_mut(k) {
                    n.width = w;
                }
                self.close(k);
            }
            "Decimal" | "Decimal32" | "Decimal64" | "Decimal128" | "Decimal256" => {
                let mut a = Args::new(args);
                let first = number(a.next().ok_or(MALFORMED)?, 0, 76)?;
                let (ty, scale) = match base {
                    "Decimal32" => (Ty::Decimal32, first),
                    "Decimal64" => (Ty::Decimal64, first),
                    "Decimal128" => (Ty::Decimal128, first),
                    "Decimal256" => (Ty::Decimal256, first),
                    _ => {
                        let scale = match a.next() {
                            Some(s) => number(s, 0, first)?,
                            None => 0,
                        };
                        let ty = match first {
                            0 => return Err(MALFORMED),
                            1..=9 => Ty::Decimal32,
                            10..=18 => Ty::Decimal64,
                            19..=38 => Ty::Decimal128,
                            _ => Ty::Decimal256,
                        };
                        (ty, scale)
                    }
                };
                let k = self.add(ty, parent)?;
                if let Some(n) = self.col.nodes.get_mut(k) {
                    n.scale = scale as u8;
                }
                self.close(k);
            }
            "Enum8" | "Enum16" => {
                let k = self.add(if base == "Enum8" { Ty::Enum8 } else { Ty::Enum16 }, parent)?;
                let from = self.col.enums.len();
                for a in Args::new(args) {
                    let (name, value) = a.rsplit_once('=').ok_or(MALFORMED)?;
                    let v: i16 = value.trim().parse().map_err(|_| MALFORMED)?;
                    let name = name.trim().strip_prefix('\'').and_then(|s| s.strip_suffix('\'')).ok_or(MALFORMED)?;
                    let start = self.col.enum_names.len();
                    unescape(name, &mut self.col.enum_names);
                    let len = self.col.enum_names.len() - start;
                    self.col.enums.push((v, start as u32, len as u32));
                }
                let to = self.col.enums.len();
                if let Some(n) = self.col.nodes.get_mut(k) {
                    n.enums = (from, to);
                }
                self.close(k);
            }
            "Variant" if !self.insert => {
                let k = self.add(Ty::Variant, parent)?;
                let mut n = 0;
                for a in Args::new(args) {
                    self.push(a, k, depth + 1)?;
                    n += 1;
                }
                if n == 0 || n > 254 {
                    return Err(MALFORMED);
                }
                self.close(k);
            }
            "Variant" => return Err(Error::Unsupported("inserts into Variant columns; insert into the type itself")),
            "Dynamic" if !self.insert => {
                let k = self.add(Ty::Dynamic, parent)?;
                self.close(k);
            }
            "Dynamic" => return Err(Error::Unsupported("inserts into Dynamic columns; insert into the type itself")),
            "Object" => return Err(Error::Unsupported("Object columns; cast them in the query")),
            "AggregateFunction" if !self.insert => self.agg(args, parent, depth)?,
            "AggregateFunction" => {
                return Err(Error::Unsupported(
                    "inserts into AggregateFunction columns; insert the states with -State in INSERT ... SELECT",
                ));
            }
            _ => return Err(Error::Unsupported("a column type the driver does not know; cast it in the query")),
        }
        Ok(())
    }
}

impl Parser<'_> {
    /// An `AggregateFunction(name, types...)`, of the functions whose state
    /// the driver reads: an `AggState` node and the node of the value it
    /// finalizes to.
    fn agg(&mut self, args: &str, parent: usize, depth: u32) -> Result<()> {
        const NOT_READ: Error =
            Error::Unsupported("an AggregateFunction whose state the driver does not read; finalize it in the query");
        const FUNCS: [&str; 9] =
            ["count", "uniqExact", "sum", "sumWithOverflow", "avg", "min", "max", "any", "anyLast"];
        let mut a = Args::new(args);
        let mut name = a.next().ok_or(MALFORMED)?.trim();
        if !name.is_empty() && name.bytes().all(|b| b.is_ascii_digit()) {
            // The state's version, before the name.
            name = a.next().ok_or(MALFORMED)?.trim();
        }
        let mut types = [""; 2];
        let mut n = 0;
        for t in a {
            if let Some(slot) = types.get_mut(n) {
                *slot = t.trim();
            }
            n += 1;
        }
        // The -If combinator keeps the state as it is and adds a condition.
        let (func, n) = match name.strip_suffix("If") {
            Some(f) if FUNCS.contains(&f) => (f, n.checked_sub(1).ok_or(MALFORMED)?),
            _ => (name, n),
        };
        if !FUNCS.contains(&func) {
            return Err(NOT_READ);
        }
        // A Nullable or LowCardinality argument wraps the state in another
        // function's, except count's.
        let wrapped = types.iter().take(n).any(|t| t.starts_with("Nullable") || t.starts_with("LowCardinality"));
        if wrapped && func != "count" {
            return Err(NOT_READ);
        }
        let k = self.add(Ty::AggState, parent)?;
        let agg = match func {
            "count" => {
                let v = self.add(Ty::UInt64, k)?;
                self.close(v);
                Agg::Count
            }
            _ => {
                let arg = types.first().copied().filter(|_| n >= 1).ok_or(NOT_READ)?;
                let enums = (self.col.enums.len(), self.col.enum_names.len());
                let v = self.col.nodes.len();
                self.push(arg, k, depth + 1)?;
                let node = self.col.nodes.get(v).copied().ok_or(MALFORMED)?;
                // Only a value of one node: a number, a string and so on.
                if node.end != v + 1 || matches!(node.ty, Ty::Json | Ty::Nothing | Ty::Dynamic) {
                    return Err(NOT_READ);
                }
                use Ty::*;
                // What a sum adds up in.
                let sum = match node.ty {
                    UInt8 | UInt16 | UInt32 | UInt64 | Bool => Some(UInt64),
                    Int8 | Int16 | Int32 | Int64 => Some(Int64),
                    Float32 | Float64 => Some(Float64),
                    UInt128 | Int128 | UInt256 | Int256 | Decimal256 => Some(node.ty),
                    Decimal32 | Decimal64 | Decimal128 => Some(Decimal128),
                    _ => None,
                };
                let set = |p: &mut Self, ty: Ty| {
                    if let Some(x) = p.col.nodes.get_mut(v) {
                        x.ty = ty;
                        x.width = ty.width();
                    }
                };
                match func {
                    "uniqExact" => {
                        // Numbers, dates and addresses are their own keys;
                        // anything else, and several arguments, a 128-bit hash.
                        let key = match node.ty {
                            _ if n > 1 => 16,
                            UInt8 | UInt16 | UInt32 | UInt64 | UInt128 | UInt256 | Int8 | Int16 | Int32 | Int64
                            | Int128 | Int256 | Float32 | Float64 | Bool | Date | Date32 | DateTime | Uuid | Ipv4
                            | Ipv6 => node.width,
                            BFloat16 => return Err(NOT_READ),
                            _ => 16,
                        };
                        self.col.nodes.truncate(v);
                        self.col.enums.truncate(enums.0);
                        self.col.enum_names.truncate(enums.1);
                        let c = self.add(UInt64, k)?;
                        self.close(c);
                        Agg::Uniq(key as u8)
                    }
                    "sum" => {
                        set(self, sum.ok_or(NOT_READ)?);
                        Agg::Sum
                    }
                    "sumWithOverflow" => {
                        sum.ok_or(NOT_READ)?;
                        Agg::Sum
                    }
                    "avg" => {
                        let ty = sum.filter(|t| matches!(t, UInt64 | Int64 | Float64 | UInt128 | Int128 | Decimal128));
                        let ty = ty.ok_or(NOT_READ)?;
                        set(self, Float64);
                        Agg::Avg(ty, node.scale)
                    }
                    // min, max, any, anyLast: the argument's own type.
                    _ if node.ty == String || node.width > 0 => Agg::Single,
                    _ => return Err(NOT_READ),
                }
            }
        };
        if let Some(x) = self.col.nodes.get_mut(k) {
            x.agg = Some(agg);
        }
        self.close(k);
        Ok(())
    }
}

/// The one argument of a type such as `Nullable(T)`.
fn one(args: &str) -> Result<&str> {
    let mut a = Args::new(args);
    match (a.next(), a.next()) {
        (Some(x), None) => Ok(x),
        _ => Err(MALFORMED),
    }
}

fn number(s: &str, low: usize, high: usize) -> Result<usize> {
    match s.trim().parse::<usize>() {
        Ok(n) if (low..=high).contains(&n) => Ok(n),
        _ => Err(MALFORMED),
    }
}

/// The type of a tuple's field, "name Type" or just "Type".
fn field_type(s: &str) -> &str {
    let s = s.trim();
    if let Some(q @ (b'`' | b'"')) = s.bytes().next() {
        let mut i = 1;
        let b = s.as_bytes();
        while let Some(&c) = b.get(i) {
            if c == b'\\' {
                i += 2;
                continue;
            }
            if c == q {
                if b.get(i + 1) == Some(&q) {
                    i += 2;
                    continue;
                }
                return s.get(i + 1..).unwrap_or_default().trim();
            }
            i += 1;
        }
        return s;
    }
    match (s.find(' '), s.find('(')) {
        (Some(sp), Some(p)) if p < sp => s,
        (Some(sp), _) => s.get(sp + 1..).unwrap_or_default().trim(),
        (None, _) => s,
    }
}

/// Undoes the backslash escapes of a quoted string's inside.
fn unescape(s: &str, out: &mut String) {
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('0') => out.push('\0'),
            Some(o) => out.push(o),
            None => {}
        }
    }
}

/// A type's arguments, split at the commas outside parentheses and quotes.
struct Args<'a> {
    s: &'a str,
    p: usize,
    done: bool,
}

impl<'a> Args<'a> {
    fn new(s: &'a str) -> Self {
        Args { s, p: 0, done: s.trim().is_empty() }
    }
}

impl<'a> Iterator for Args<'a> {
    type Item = &'a str;
    fn next(&mut self) -> Option<&'a str> {
        if self.done {
            return None;
        }
        let b = self.s.as_bytes();
        let start = self.p;
        let mut depth = 0i32;
        let mut i = start;
        while let Some(&c) = b.get(i) {
            match c {
                b'(' => depth += 1,
                b')' => depth -= 1,
                b'\'' | b'`' | b'"' => {
                    i += 1;
                    while let Some(&d) = b.get(i) {
                        if d == b'\\' {
                            i += 1;
                        } else if d == c {
                            break;
                        }
                        i += 1;
                    }
                }
                b',' if depth == 0 => {
                    self.p = i + 1;
                    return self.s.get(start..i).map(str::trim);
                }
                _ => {}
            }
            i += 1;
        }
        self.done = true;
        self.s.get(start..).map(str::trim)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tys(t: &str) -> Vec<Ty> {
        let mut c = Column::default();
        c.set_type(t, false).unwrap();
        c.nodes.iter().map(|n| n.ty).collect()
    }

    #[test]
    fn types() {
        use Ty::*;
        assert_eq!(tys("Array(Nullable(String))"), [Array, Nullable, String]);
        assert_eq!(tys("Map(LowCardinality(String), UInt64)"), [Map, LowCard, String, LcIdx, UInt64]);
        assert_eq!(tys("Tuple(a Int8, `b c` DateTime64(3, 'UTC'))"), [Tuple, Int8, DateTime64]);
        assert_eq!(tys("Nested(a Int8, b String)"), [Array, Tuple, Int8, String]);
        assert_eq!(tys("Point"), [Tuple, Float64, Float64]);
        assert_eq!(tys("SimpleAggregateFunction(sum, UInt64)"), [UInt64]);
        assert_eq!(tys("Decimal(20, 4)"), [Decimal128]);
        let mut c = Column::default();
        c.set_type("Enum8('a' = 1, 'b\\'c' = -2, 'x,y' = 3)", false).unwrap();
        let n = c.nodes[0];
        assert_eq!(c.enum_name(&n, -2), Some("b'c"));
        assert_eq!(c.enum_name(&n, 3), Some("x,y"));
        assert_eq!(c.enum_value(&n, b"a"), Some(1));
        let mut c = Column::default();
        c.set_type("LowCardinality(Nullable(String))", true).unwrap();
        assert_eq!(c.nodes.iter().map(|n| n.ty).collect::<Vec<_>>(), [Nullable, String]);
        for bad in ["Array(", "Nullable(String, String)", "Map(String)", "Variant()", "Wat", "FixedString(0)"] {
            assert!(Column::default().set_type(bad, false).is_err(), "{bad}");
        }
        let deep = "Array(".repeat(40) + "Int8" + &")".repeat(40);
        assert!(Column::default().set_type(&deep, false).is_err());
    }

    /// A sparse map: one default then a value, two defaults then a value,
    /// and one default to end.
    fn sparse_map() -> Vec<u8> {
        vec![1, 2, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40]
    }

    fn sparse(ty: &str, kinds: &[u8]) -> Column {
        let mut c = Column::default();
        c.set_type(ty, false).unwrap();
        c.begin();
        let mut k = 0;
        for &kind in kinds {
            k = c.kind(k, kind).unwrap();
        }
        assert!(k >= c.nodes.len());
        c
    }

    #[test]
    fn sparse_columns() {
        // UInt64: rows 1 and 4 hold 7 and 9, the rest the default 0.
        let mut data = sparse_map();
        data.extend_from_slice(&7u64.to_le_bytes());
        data.extend_from_slice(&9u64.to_le_bytes());
        let mut c = sparse("UInt64", &[1]);
        let mut pos = 0;
        assert_eq!(c.read(&data, &mut pos, 6, 1 << 20).unwrap(), 0);
        assert_eq!(pos, data.len());
        let get = |c: &Column, row| {
            let (k, row) = c.leaf(&data, 0, row).unwrap();
            u64_le(c.fixed(&data, &c.nodes[k], row))
        };
        assert_eq!((0..6).map(|r| get(&c, r)).collect::<Vec<_>>(), [0, 7, 0, 0, 9, 0]);
        // Read as the bytes come, one at a time.
        c.begin();
        c.kind(0, 1).unwrap();
        let mut pos = 0;
        for cut in 0..data.len() {
            assert!(c.read(&data[..cut], &mut pos, 6, 1 << 20).unwrap() > 0, "{cut}");
        }
        assert_eq!(c.read(&data, &mut pos, 6, 1 << 20).unwrap(), 0);
        assert_eq!((0..6).map(|r| get(&c, r)).collect::<Vec<_>>(), [0, 7, 0, 0, 9, 0]);
        // The next block, not sparse, reads as usual.
        c.begin();
        let dense: Vec<u8> = (1..=6u64).flat_map(u64::to_le_bytes).collect();
        let mut pos = 0;
        assert_eq!(c.read(&dense, &mut pos, 6, 1 << 20).unwrap(), 0);
        let (k, row) = c.leaf(&dense, 0, 5).unwrap();
        assert_eq!(u64_le(c.fixed(&dense, &c.nodes[k], row)), 6);

        // A tuple's elements, each with its own kind: the string sparse.
        let mut c = sparse("Tuple(UInt8, String, FixedString(3))", &[0, 0, 1, 1]);
        let mut data = vec![1, 2, 3, 4, 5, 6];
        data.extend_from_slice(&sparse_map());
        data.extend_from_slice(&[1, b'a', 2, b'b', b'c']);
        data.extend_from_slice(&sparse_map());
        data.extend_from_slice(b"xyzuvw");
        let mut pos = 0;
        assert_eq!(c.read(&data, &mut pos, 6, 1 << 20).unwrap(), 0);
        assert_eq!(pos, data.len());
        let s = |row| {
            let (k, row) = c.leaf(&data, 2, row).unwrap();
            c.string(&data, &c.nodes[k], row).to_vec()
        };
        assert_eq!((0..6).map(s).collect::<Vec<_>>(), [&b""[..], b"a", b"", b"", b"bc", b""]);
        let f = |row| {
            let (k, row) = c.leaf(&data, 3, row).unwrap();
            c.fixed(&data, &c.nodes[k], row).to_vec()
        };
        assert_eq!(f(0), [0, 0, 0]);
        assert_eq!(f(4), b"uvw");
        let (k, row) = c.leaf(&data, 1, 5).unwrap();
        assert_eq!(c.fixed(&data, &c.nodes[k], row), [6]);

        // Kinds a type cannot have, or that do not exist.
        let mut c = Column::default();
        c.set_type("Nullable(UInt8)", false).unwrap();
        assert!(c.kind(0, 1).is_err());
        assert!(c.kind(0, 2).is_err());
        c.set_type("Array(UInt8)", false).unwrap();
        assert_eq!(c.kind(0, 0).unwrap(), 2);

        // Maps that name more rows than the block, or fewer, or end early.
        for bad in [
            &[7, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40][..],
            &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40],
            &[6],
        ] {
            let mut c = sparse("UInt64", &[1]);
            let mut b = bad.to_vec();
            b.extend_from_slice(&[0; 64]);
            assert!(c.read(&b, &mut 0, 6, 1 << 20).is_err(), "{bad:?}");
        }
        // Bytes flipped anywhere never panic.
        let mut data = sparse_map();
        data.extend_from_slice(&[1, b'a', 2, b'b', b'c']);
        let mut c = sparse("String", &[1]);
        let mut seed = 11u64;
        for _ in 0..20000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut b = data.clone();
            let i = (seed % b.len() as u64) as usize;
            b[i] = (seed >> 32) as u8;
            c.begin();
            c.kind(0, 1).unwrap();
            let rows = (seed >> 40) as usize % 9;
            if c.read(&b, &mut 0, rows, 1 << 20).is_ok() {
                for row in 0..10 {
                    if let Some((k, r)) = c.leaf(&b, 0, row) {
                        let _ = c.string(&b, &c.nodes[k], r);
                    }
                }
            }
        }
    }

    #[test]
    fn aggregate_states() {
        use Ty::*;
        assert_eq!(tys("AggregateFunction(count)"), [AggState, UInt64]);
        assert_eq!(tys("AggregateFunction(sum, UInt8)"), [AggState, UInt64]);
        assert_eq!(tys("AggregateFunction(1, sumIf, Decimal32(2), UInt8)"), [AggState, Decimal128]);
        assert_eq!(tys("AggregateFunction(avg, Int32)"), [AggState, Float64]);
        assert_eq!(tys("AggregateFunction(uniqExact, Enum8('a' = 1))"), [AggState, UInt64]);
        assert_eq!(tys("Array(AggregateFunction(max, String))"), [Array, AggState, String]);
        for t in [
            "AggregateFunction(quantile(0.5), Float64)",
            "AggregateFunction(sum, Nullable(UInt64))",
            "AggregateFunction(min, Array(UInt8))",
            "AggregateFunction(sum, String)",
            "AggregateFunction(avg, Int256)",
            "AggregateFunction(sumIf)",
        ] {
            assert!(Column::default().set_type(t, false).is_err(), "{t}");
        }
        assert!(Column::default().set_type("AggregateFunction(count)", true).is_err());

        // A string's max over four groups: "ab", none, "" (as old servers
        // wrote it), "xyz".
        let mut c = Column::default();
        c.set_type("AggregateFunction(maxIf, String, UInt8)", false).unwrap();
        let mut data = 3i32.to_le_bytes().to_vec();
        data.extend_from_slice(b"ab\0");
        data.extend_from_slice(&(-1i32).to_le_bytes());
        data.extend_from_slice(&0i32.to_le_bytes());
        data.extend_from_slice(&4i32.to_le_bytes());
        data.extend_from_slice(b"xyz\0");
        for cut in 0..data.len() {
            c.begin();
            assert!(c.read(&data[..cut], &mut 0, 4, 1 << 20).unwrap() > 0, "{cut}");
        }
        // And read as the bytes come.
        c.begin();
        let mut pos = 0;
        for cut in 0..data.len() {
            assert!(c.read(&data[..cut], &mut pos, 4, 1 << 20).unwrap() > 0, "{cut}");
        }
        assert_eq!(c.read(&data, &mut pos, 4, 1 << 20).unwrap(), 0);
        assert_eq!(pos, data.len());
        let s = |row| c.leaf(&data, 0, row).map(|(k, r)| c.string(&data, &c.nodes[k], r).to_vec());
        assert_eq!([s(0), s(1), s(2), s(3)], [Some(b"ab".to_vec()), None, Some(vec![]), Some(b"xyz".to_vec())]);
        assert!(c.is_null(&data, 0, 1) && !c.is_null(&data, 0, 0));

        // uniqExact of UInt32: the set's count, then its keys; and avg.
        let mut c = Column::default();
        c.set_type("Tuple(AggregateFunction(uniqExact, UInt32), AggregateFunction(avg, UInt64))", false).unwrap();
        let mut data = vec![2];
        data.extend_from_slice(&[1, 0, 0, 0, 2, 0, 0, 0]);
        data.push(0);
        data.extend_from_slice(&10u64.to_le_bytes());
        data.push(4);
        data.extend_from_slice(&0u64.to_le_bytes());
        data.push(0);
        let mut pos = 0;
        assert_eq!(c.read(&data, &mut pos, 2, 1 << 20).unwrap(), 0);
        assert_eq!(pos, data.len());
        let num = |k, row| {
            let (k, r) = c.leaf(&data, k, row).unwrap();
            u64_le(c.fixed(&data, &c.nodes[k], r))
        };
        assert_eq!((num(1, 0), num(1, 1)), (2, 0));
        assert_eq!(f64::from_bits(num(3, 0)), 2.5);
        assert!(f64::from_bits(num(3, 1)).is_nan());

        // A set larger than any block, a flag that is neither, and bytes
        // flipped anywhere: errors, never a panic.
        let mut c = Column::default();
        c.set_type("AggregateFunction(uniqExact, UInt64)", false).unwrap();
        assert!(c.read(&[0xff, 0xff, 0xff, 0xff, 0x0f], &mut 0, 1, 1 << 20).is_err());
        let mut c = Column::default();
        c.set_type("AggregateFunction(min, UInt8)", false).unwrap();
        assert!(c.read(&[2, 0], &mut 0, 1, 1 << 20).is_err());
        let mut c = Column::default();
        c.set_type("Tuple(AggregateFunction(max, String), AggregateFunction(uniqExact, UInt32), AggregateFunction(avg, Decimal32(2)))", false).unwrap();
        let mut data = 3i32.to_le_bytes().to_vec();
        data.extend_from_slice(b"ab\0");
        data.extend_from_slice(&[1, 7, 0, 0, 0]);
        data.extend_from_slice(&250u128.to_le_bytes());
        data.push(2);
        let mut seed = 5u64;
        for _ in 0..20000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut b = data.clone();
            let i = (seed % b.len() as u64) as usize;
            b[i] = (seed >> 32) as u8;
            c.begin();
            if c.read(&b, &mut 0, 1, 1 << 20).is_ok() {
                for k in 0..c.nodes.len() {
                    if let Some((k, r)) = c.leaf(&b, k, 0) {
                        let _ = (c.string(&b, &c.nodes[k], r), c.fixed(&b, &c.nodes[k], r));
                    }
                }
            }
        }
        c.begin();
        assert_eq!(c.read(&data, &mut 0, 1, 1 << 20).unwrap(), 0);
        let (k, r) = c.leaf(&data, 5, 0).unwrap();
        assert_eq!(f64::from_le_bytes(c.fixed(&data, &c.nodes[k], r).try_into().unwrap()), 1.25);
    }

    #[test]
    fn variants() {
        use Ty::*;
        assert_eq!(tys("Variant(String, UInt64)"), [Variant, String, UInt64]);
        assert_eq!(tys("Array(Variant(Array(UInt8), String))"), [Array, Variant, Array, UInt8, String]);
        assert!(Column::default().set_type("Variant(String)", true).is_err());

        let mut c = Column::default();
        c.set_type("Variant(String, UInt64)", false).unwrap();
        let mut data = vec![0u8; 8];
        data.extend_from_slice(&[0, 1, 255, 0]);
        data.extend_from_slice(&[1, b'a', 2, b'b', b'c']);
        data.extend_from_slice(&7u64.to_le_bytes());
        // Every truncation asks for more; the whole reads.
        for cut in 0..data.len() {
            c.begin();
            let mut pos = 0;
            assert!(c.read(&data[..cut], &mut pos, 4, 1 << 20).unwrap() > 0, "{cut}");
        }
        c.begin();
        let mut pos = 0;
        assert_eq!(c.read(&data, &mut pos, 4, 1 << 20).unwrap(), 0);
        assert_eq!(pos, data.len());
        assert_eq!(c.variant(&data, 0, 0).map(|v| (v.0, v.2)), Some((0, 0)));
        assert_eq!(c.variant(&data, 0, 1).map(|v| (v.0, v.2)), Some((1, 0)));
        assert_eq!(c.variant(&data, 0, 2), None);
        assert!(c.is_null(&data, 0, 2));
        assert_eq!(c.variant(&data, 0, 3).map(|v| (v.0, v.2)), Some((0, 1)));
        let (k, row) = c.leaf(&data, 0, 3).unwrap();
        assert_eq!(c.string(&data, &c.nodes[k], row), b"bc");
        // A discriminator past the types, and a mode the driver does not read.
        let mut bad = data.clone();
        bad[9] = 2;
        c.begin();
        assert!(c.read(&bad, &mut 0, 4, 1 << 20).is_err());
        let mut bad = data.clone();
        bad[0] = 1;
        c.begin();
        assert!(c.read(&bad, &mut 0, 4, 1 << 20).is_err());
    }

    /// A Dynamic column's flattened prefix: version 3, the types, then
    /// one-byte indexes (the last is NULL) and each type's values.
    fn dynamic_block(types: &[&str]) -> Vec<u8> {
        let mut d = 3u64.to_le_bytes().to_vec();
        d.push(types.len() as u8);
        for t in types {
            d.push(t.len() as u8);
            d.extend_from_slice(t.as_bytes());
        }
        d
    }

    #[test]
    fn dynamics() {
        use Ty::*;
        assert_eq!(tys("Array(Dynamic)"), [Array, Dynamic]);
        assert!(Column::default().set_type("Dynamic", true).is_err());

        // Map(String, Dynamic), two rows; then a column after it, to see
        // that the nodes past the Dynamic move along.
        let mut c = Column::default();
        c.set_type("Tuple(Map(String, Dynamic), UInt8)", false).unwrap();
        let mut data = dynamic_block(&["String", "Array(Nullable(Int64))"]);
        // Map offsets: 1, 3 elements.
        data.extend_from_slice(&1u64.to_le_bytes());
        data.extend_from_slice(&3u64.to_le_bytes());
        for k in ["a", "b", "c"] {
            data.push(1);
            data.extend_from_slice(k.as_bytes());
        }
        // Indexes: String, NULL, Array.
        data.extend_from_slice(&[0, 2, 1]);
        data.extend_from_slice(&[2, b'h', b'i']);
        data.extend_from_slice(&2u64.to_le_bytes());
        data.extend_from_slice(&[0, 1]);
        data.extend_from_slice(&7i64.to_le_bytes());
        data.extend_from_slice(&0i64.to_le_bytes());
        data.extend_from_slice(&[9, 8]);
        for cut in 0..data.len() {
            c.begin();
            let mut pos = 0;
            assert!(c.read(&data[..cut], &mut pos, 2, 1 << 20).unwrap() > 0, "{cut}");
        }
        for _ in 0..3 {
            c.begin();
            let mut pos = 0;
            assert_eq!(c.read(&data, &mut pos, 2, 1 << 20).unwrap(), 0);
            assert_eq!(pos, data.len());
            assert_eq!(tys_of(&c), [Tuple, Map, String, Dynamic, String, Array, Nullable, Int64, UInt8]);
            let dy = 3;
            assert_eq!(c.variant(&data, dy, 0).map(|v| (v.0, v.2)), Some((0, 0)));
            assert!(c.is_null(&data, dy, 1));
            assert_eq!(c.variant(&data, dy, 2).map(|v| (v.0, v.2)), Some((1, 0)));
            let last = c.nodes.len() - 1;
            assert_eq!(c.fixed(&data, &c.nodes[last], 1), &[8]);
            let (a, l) = c.nodes[5].name;
            assert_eq!(&c.dyn_names[a as usize..(a + l) as usize], "Array(Nullable(Int64))");
        }
        // Another block with other types: the nodes follow.
        let mut other = dynamic_block(&["UInt64"]);
        other.extend_from_slice(&0u64.to_le_bytes());
        other.extend_from_slice(&0u64.to_le_bytes());
        other.extend_from_slice(&[1, 1]);
        c.begin();
        assert_eq!(c.read(&other, &mut 0, 2, 1 << 20).unwrap(), 0);
        assert_eq!(tys_of(&c), [Tuple, Map, String, Dynamic, UInt64, UInt8]);
        // Broken: another version, an index past the types, a type it does
        // not know, a count of types no block could hold; and bytes flipped
        // anywhere, which must never panic.
        let mut bad = data.clone();
        bad[0] = 2;
        c.begin();
        assert!(c.read(&bad, &mut 0, 2, 1 << 20).is_err());
        let mut bad = dynamic_block(&["Wat"]);
        bad.extend_from_slice(&data[8..]);
        c.begin();
        assert!(c.read(&bad, &mut 0, 2, 1 << 20).is_err());
        let mut bad = 3u64.to_le_bytes().to_vec();
        bad.extend_from_slice(&[0xff, 0xff, 0x7f]);
        c.begin();
        assert!(c.read(&bad, &mut 0, 2, 1 << 20).is_err());
        let mut seed = 7u64;
        for _ in 0..20000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut b = data.clone();
            let i = (seed % b.len() as u64) as usize;
            b[i] = (seed >> 32) as u8;
            c.begin();
            let mut pos = 0;
            if c.read(&b, &mut pos, 2, 1 << 20).is_ok() {
                for k in 0..c.nodes.len() {
                    for row in 0..4 {
                        let _ = (c.is_null(&b, k, row), c.variant(&b, k, row), c.leaf(&b, k, row));
                    }
                }
            }
        }
    }

    #[test]
    fn json_objects() {
        use Ty::*;
        let mut c = Column::default();
        c.set_type("Tuple(JSON(max_dynamic_paths=4, `b c` String, SKIP x, a.n UInt8), UInt8)", false).unwrap();
        assert_eq!(c.json_defs, "a.n\nUInt8\nb c\nString\n");
        // Flattened: version 3, the other paths, then the typed paths'
        // prefixes (none) and each other path's Dynamic prefix.
        let mut data = 3u64.to_le_bytes().to_vec();
        data.extend_from_slice(&[2, 1, b'z', 3, b'd', b'.', b'e']);
        data.extend(dynamic_block(&["Int64"]));
        data.extend(dynamic_block(&["String"]));
        // a.n, then b c, then z (Int64 on row 0, NULL on 1), then d.e
        // (NULL, then "q"), then the tuple's UInt8.
        data.extend_from_slice(&[5, 6]);
        data.extend_from_slice(&[1, b'x', 0]);
        data.extend_from_slice(&[0, 1]);
        data.extend_from_slice(&42i64.to_le_bytes());
        data.extend_from_slice(&[1, 0]);
        data.extend_from_slice(&[1, b'q']);
        data.extend_from_slice(&[7, 8]);
        for cut in 0..data.len() {
            c.begin();
            let mut pos = 0;
            assert!(c.read(&data[..cut], &mut pos, 2, 1 << 20).unwrap() > 0, "{cut}");
        }
        for _ in 0..3 {
            c.begin();
            let mut pos = 0;
            assert_eq!(c.read(&data, &mut pos, 2, 1 << 20).unwrap(), 0);
            assert_eq!(pos, data.len());
            assert_eq!(tys_of(&c), [Tuple, Object, UInt8, String, Dynamic, Int64, Dynamic, String, UInt8]);
            let name = |k: usize| {
                let (a, l) = c.nodes[k].name;
                &c.dyn_names[a as usize..(a + l) as usize]
            };
            assert_eq!([name(2), name(3), name(4), name(6)], ["a.n", "b c", "z", "d.e"]);
            assert_eq!(c.fixed(&data, &c.nodes[2], 1), &[6]);
            assert_eq!(c.string(&data, &c.nodes[3], 0), b"x");
            assert_eq!(c.variant(&data, 4, 0).map(|v| (v.0, v.2)), Some((0, 0)));
            assert!(c.is_null(&data, 4, 1));
            assert!(c.is_null(&data, 6, 0));
            assert_eq!(c.leaf(&data, 6, 1).map(|(k, r)| c.string(&data, &c.nodes[k], r)), Some(&b"q"[..]));
            assert_eq!(c.fixed(&data, &c.nodes[8], 1), &[8]);
        }
        // As text, the default: no paths.
        let mut text = 1u64.to_le_bytes().to_vec();
        text.extend_from_slice(&[2, b'{', b'}', 2, b'{', b'}', 1, 2]);
        c.begin();
        let mut pos = 0;
        assert_eq!(c.read(&text, &mut pos, 2, 1 << 20).unwrap(), 0);
        assert_eq!(tys_of(&c), [Tuple, Json, UInt8]);
        assert_eq!(c.string(&text, &c.nodes[1], 1), b"{}");
        // Broken at every byte: an error or a result, never a panic.
        for at in 0..data.len() {
            for b in [0x00, 0xff, 0x80, 0x01, 0x07] {
                let mut d = data.clone();
                d[at] = b;
                c.begin();
                let mut pos = 0;
                let _ = c.read(&d, &mut pos, 2, 1 << 20);
            }
        }
        // An unknown version is refused.
        c.begin();
        let mut pos = 0;
        assert!(c.read(&2u64.to_le_bytes(), &mut pos, 2, 1 << 20).is_err());
        assert!(Column::default().set_type("JSON(a)", false).is_err());
        assert!(Column::default().set_type("JSON(`a UInt8)", false).is_err());
        assert!(Column::default().set_type("JSON(a JSON)", false).is_ok());
    }

    fn tys_of(c: &Column) -> Vec<Ty> {
        c.nodes.iter().map(|n| n.ty).collect()
    }
}
