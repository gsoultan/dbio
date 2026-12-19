//! Columns, rows read in place from a fetched batch, and parameters.

use crate::error::{Error, Result};
use crate::value::{FromValue, ToSql, Value};

/// Hive's type ids (`TTypeId`).
pub mod type_id {
    #![allow(missing_docs)]
    pub const BOOLEAN: i32 = 0;
    pub const TINYINT: i32 = 1;
    pub const SMALLINT: i32 = 2;
    pub const INT: i32 = 3;
    pub const BIGINT: i32 = 4;
    pub const FLOAT: i32 = 5;
    pub const DOUBLE: i32 = 6;
    pub const STRING: i32 = 7;
    pub const TIMESTAMP: i32 = 8;
    pub const BINARY: i32 = 9;
    pub const ARRAY: i32 = 10;
    pub const MAP: i32 = 11;
    pub const STRUCT: i32 = 12;
    pub const UNION: i32 = 13;
    pub const USER_DEFINED: i32 = 14;
    pub const DECIMAL: i32 = 15;
    pub const NULL: i32 = 16;
    pub const DATE: i32 = 17;
    pub const VARCHAR: i32 = 18;
    pub const CHAR: i32 = 19;
    pub const INTERVAL_YEAR_MONTH: i32 = 20;
    pub const INTERVAL_DAY_TIME: i32 = 21;
    pub const TIMESTAMP_LOCAL_TZ: i32 = 22;
}

pub(crate) const TYPE_NAMES: [&str; 23] = [
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INT",
    "BIGINT",
    "FLOAT",
    "DOUBLE",
    "STRING",
    "TIMESTAMP",
    "BINARY",
    "ARRAY",
    "MAP",
    "STRUCT",
    "UNIONTYPE",
    "USER_DEFINED",
    "DECIMAL",
    "VOID",
    "DATE",
    "VARCHAR",
    "CHAR",
    "INTERVAL_YEAR_MONTH",
    "INTERVAL_DAY_TIME",
    "TIMESTAMP WITH LOCAL TIME ZONE",
];

/// A result column.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) type_name: String,
    pub(crate) type_id: i32,
    pub(crate) comment: String,
}

impl Column {
    /// The column's name. Hive names columns `table.column` unless
    /// `hive.resultset.use.unique.column.names` is false.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The column's type with its qualifiers, such as `INT`,
    /// `DECIMAL(10,2)` or `VARCHAR(20)`.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }

    /// The column's type id, one of [`type_id`].
    pub fn type_id(&self) -> i32 {
        self.type_id
    }

    /// The column's comment.
    pub fn comment(&self) -> &str {
        &self.comment
    }
}

/// The physical kinds a column of a batch comes as (`TColumn`'s fields).
pub(crate) const K_BOOL: u8 = 1;
pub(crate) const K_BYTE: u8 = 2;
pub(crate) const K_I16: u8 = 3;
pub(crate) const K_I32: u8 = 4;
pub(crate) const K_I64: u8 = 5;
pub(crate) const K_DOUBLE: u8 = 6;
pub(crate) const K_STRING: u8 = 7;
pub(crate) const K_BINARY: u8 = 8;

/// Where one column of a batch lies in the reply.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ColView {
    pub(crate) kind: u8,
    /// For fixed-size kinds, where the values start.
    pub(crate) at: u32,
    /// For text and binary, where the column's offsets start in
    /// [`Batch::offs`].
    pub(crate) offs: u32,
    /// The null bitmap: a bit per row, low bit first.
    pub(crate) nulls: (u32, u32),
}

/// A fetched batch: where its columns and values lie in the reply.
#[derive(Debug, Default)]
pub(crate) struct Batch {
    pub(crate) cols: Vec<ColView>,
    /// For each text or binary cell, where its length prefix is.
    pub(crate) offs: Vec<u32>,
    pub(crate) rows: usize,
    /// Whether the columns came serialized (compact Thrift), and lie in
    /// `compact` written out again, not in the reply.
    pub(crate) transcoded: bool,
    pub(crate) compact: Vec<u8>,
}

impl Batch {
    pub(crate) fn clear(&mut self) {
        self.cols.clear();
        self.offs.clear();
        self.rows = 0;
        self.transcoded = false;
    }

    /// The bytes the batch's columns lie in: the reply's, or the
    /// serialized columns written out again.
    #[inline]
    pub(crate) fn bytes<'a>(&'a self, reply: &'a [u8]) -> &'a [u8] {
        if self.transcoded { &self.compact } else { reply }
    }
}

#[inline]
fn be<const N: usize>(buf: &[u8], at: usize) -> Option<[u8; N]> {
    buf.get(at..at + N).and_then(|b| b.try_into().ok())
}

impl ColView {
    #[inline]
    fn is_null(&self, buf: &[u8], row: usize) -> bool {
        let (s, e) = (self.nulls.0 as usize, self.nulls.1 as usize);
        let byte = s + row / 8;
        byte < e && buf.get(byte).is_some_and(|b| b & (1 << (row % 8)) != 0)
    }

    /// The cell at `row`, which the batch has.
    #[inline]
    fn value<'a>(&self, buf: &'a [u8], offs: &[u32], col: &Column, row: usize) -> Result<Value<'a>> {
        if self.is_null(buf, row) {
            return Ok(Value::Null);
        }
        let at = self.at as usize;
        let v = match self.kind {
            K_BOOL => buf.get(at + row).map(|&b| Value::Bool(b != 0)),
            K_BYTE => buf.get(at + row).map(|&b| Value::Int(i64::from(b as i8))),
            K_I16 => be(buf, at + 2 * row).map(|b| Value::Int(i64::from(i16::from_be_bytes(b)))),
            K_I32 => be(buf, at + 4 * row).map(|b| Value::Int(i64::from(i32::from_be_bytes(b)))),
            K_I64 => be(buf, at + 8 * row).map(|b| Value::Int(i64::from_be_bytes(b))),
            K_DOUBLE => be(buf, at + 8 * row).map(|b| Value::Double(f64::from_bits(u64::from_be_bytes(b)))),
            _ => {
                let p = offs.get(self.offs as usize + row).map_or(usize::MAX, |&p| p as usize);
                let bytes = be(buf, p).and_then(|n| {
                    let n = u32::from_be_bytes(n) as usize;
                    buf.get(p + 4..p + 4 + n)
                });
                match bytes {
                    Some(b) if self.kind == K_BINARY => Some(Value::Bytes(b)),
                    Some(_) if col.type_id == type_id::NULL => Some(Value::Null),
                    Some(b) => match std::str::from_utf8(b) {
                        Ok(s) => Some(Value::Str(s)),
                        Err(_) => return Err(Error::conversion("STRING", "&str", "the text is not UTF-8")),
                    },
                    None => None,
                }
            }
        };
        v.ok_or(Error::Protocol("a cell outside its reply"))
    }
}

/// One row, borrowing the batch the server sent. It lives until the next
/// row is read, and copies nothing: `&str` and `&[u8]` values point into
/// the connection's read buffer.
#[derive(Clone, Copy)]
pub struct Row<'r> {
    pub(crate) buf: &'r [u8],
    pub(crate) cols: &'r [Column],
    pub(crate) batch: &'r Batch,
    pub(crate) row: usize,
}

impl<'r> Row<'r> {
    /// The number of columns.
    #[inline]
    pub fn len(&self) -> usize {
        self.cols.len()
    }

    /// Whether the row has no columns.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.cols.is_empty()
    }

    /// The columns' descriptions.
    #[inline]
    pub fn columns(&self) -> &'r [Column] {
        self.cols
    }

    /// The value of a column, by position or by name, converted to `T`.
    #[inline]
    pub fn get<T: FromValue<'r>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        T::from_value(self.value(idx)?)
    }

    /// The value of a column, by position or by name.
    #[inline]
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'r>> {
        let i = match idx.index(self.cols) {
            Some(i) => i,
            None => return Err(Error::ColumnNotFound),
        };
        match (self.batch.cols.get(i), self.cols.get(i)) {
            (Some(v), Some(c)) => v.value(self.buf, &self.batch.offs, c, self.row),
            _ => Err(Error::ColumnNotFound),
        }
    }

    /// Whether a column is NULL.
    #[inline]
    pub fn is_null(&self, idx: usize) -> bool {
        self.batch.cols.get(idx).is_none_or(|c| c.is_null(self.buf, self.row))
    }
}

impl std::fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut l = f.debug_map();
        for (i, c) in self.cols.iter().enumerate() {
            match self.value(i) {
                Ok(v) => l.entry(&c.name, &v),
                Err(e) => l.entry(&c.name, &e),
            };
        }
        l.finish()
    }
}

/// A column position or name.
pub trait ColumnIndex {
    /// The position, if there is such a column.
    fn index(&self, columns: &[Column]) -> Option<usize>;
}

impl ColumnIndex for usize {
    #[inline(always)]
    fn index(&self, columns: &[Column]) -> Option<usize> {
        (*self < columns.len()).then_some(*self)
    }
}

impl ColumnIndex for &str {
    /// The column of this name; failing that, the one whose name after its
    /// table's (`t.name`) is this.
    fn index(&self, columns: &[Column]) -> Option<usize> {
        columns
            .iter()
            .position(|c| c.name == *self)
            .or_else(|| columns.iter().position(|c| c.name.rsplit_once('.').is_some_and(|(_, n)| n == *self)))
    }
}

/// A type built from a whole row, such as a tuple of column values.
pub trait FromRow: Sized {
    /// Builds the value.
    fn from_row(row: &Row<'_>) -> Result<Self>;
}

macro_rules! from_row_tuple {
    ($($t:ident $i:tt),+) => {
        impl<$($t: for<'a> FromValue<'a>),+> FromRow for ($($t,)+) {
            #[inline]
            fn from_row(row: &Row<'_>) -> Result<Self> {
                Ok(($(row.get::<$t, usize>($i)?,)+))
            }
        }
    };
}
from_row_tuple!(A 0);
from_row_tuple!(A 0, B 1);
from_row_tuple!(A 0, B 1, C 2);
from_row_tuple!(A 0, B 1, C 2, D 3);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11);

// ---- parameters ---------------------------------------------------------------

/// Writes a statement with its `?` placeholders replaced by literals.
/// Placeholders inside quotes, backquotes and comments are left alone.
pub struct Binder<'a> {
    pub(crate) sql: &'a [u8],
    /// How far `sql` has been copied.
    pub(crate) at: usize,
    pub(crate) out: &'a mut Vec<u8>,
}

impl Binder<'_> {
    /// Binds the next parameter.
    #[inline]
    pub fn bind<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        if !self.next_placeholder() {
            return Err(Error::Usage("more parameters than ? placeholders in the statement"));
        }
        v.write_sql(self.out)
    }

    /// Copies the SQL up to the next placeholder and past it; false if
    /// there is none.
    fn next_placeholder(&mut self) -> bool {
        let sql = self.sql;
        let mut i = self.at;
        while let Some(&c) = sql.get(i) {
            match c {
                b'\'' | b'"' | b'`' => i = closing(sql, i, c),
                b'-' if sql.get(i + 1) == Some(&b'-') => {
                    i = sql.get(i..).and_then(|s| s.iter().position(|&b| b == b'\n')).map_or(sql.len(), |p| i + p);
                }
                b'/' if sql.get(i + 1) == Some(&b'*') => {
                    i = sql
                        .get(i + 2..)
                        .and_then(|s| s.windows(2).position(|w| w == b"*/"))
                        .map_or(sql.len(), |p| i + 2 + p + 2);
                }
                b'?' => {
                    self.out.extend_from_slice(sql.get(self.at..i).unwrap_or_default());
                    self.at = i + 1;
                    return true;
                }
                _ => i += 1,
            }
        }
        false
    }

    /// Copies the rest of the SQL, which must have no placeholder left.
    pub(crate) fn finish(&mut self) -> Result<()> {
        if self.next_placeholder() {
            return Err(Error::Usage("more ? placeholders in the statement than parameters"));
        }
        self.out.extend_from_slice(self.sql.get(self.at..).unwrap_or_default());
        self.at = self.sql.len();
        Ok(())
    }
}

/// The index just past the quoted text opened at `i`: single and double
/// quotes take backslash escapes, backquotes double themselves.
fn closing(s: &[u8], i: usize, q: u8) -> usize {
    let mut j = i + 1;
    while let Some(&c) = s.get(j) {
        if c == b'\\' && q != b'`' {
            j += 2;
            continue;
        }
        if c == q {
            if q == b'`' && s.get(j + 1) == Some(&b'`') {
                j += 2;
                continue;
            }
            return j + 1;
        }
        j += 1;
    }
    s.len()
}

/// The parameters of a statement: a tuple of values, `()` for none, or a
/// slice of `&dyn ToSql`. They replace, in order, the statement's `?`
/// placeholders. With none, the statement is sent as it is.
///
/// Tuples are written with no dynamic dispatch and no allocation.
pub trait Params {
    /// How many there are.
    fn count(&self) -> usize;
    /// Binds each value.
    fn encode(&self, b: &mut Binder<'_>) -> Result<()>;
}

impl Params for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &mut Binder<'_>) -> Result<()> {
        Ok(())
    }
}

macro_rules! params_tuple {
    ($n:expr; $($t:ident $i:tt),+) => {
        impl<$($t: ToSql),+> Params for ($($t,)+) {
            #[inline(always)]
            fn count(&self) -> usize {
                $n
            }
            #[inline(always)]
            fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
                $(b.bind(&self.$i)?;)+
                Ok(())
            }
        }
    };
}
params_tuple!(1; A 0);
params_tuple!(2; A 0, B 1);
params_tuple!(3; A 0, B 1, C 2);
params_tuple!(4; A 0, B 1, C 2, D 3);
params_tuple!(5; A 0, B 1, C 2, D 3, E 4);
params_tuple!(6; A 0, B 1, C 2, D 3, E 4, F 5);
params_tuple!(7; A 0, B 1, C 2, D 3, E 4, F 5, G 6);
params_tuple!(8; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);
params_tuple!(9; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8);
params_tuple!(10; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9);
params_tuple!(11; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10);
params_tuple!(12; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11);

impl Params for [&(dyn ToSql + Sync)] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        for v in self {
            b.bind(*v)?;
        }
        Ok(())
    }
}

impl<const N: usize> Params for [&(dyn ToSql + Sync); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        self.as_slice().encode(b)
    }
}

impl Params for Vec<&(dyn ToSql + Sync)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        self.as_slice().encode(b)
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline(always)]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline(always)]
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        (**self).encode(b)
    }
}

/// Writes `sql` with `params` bound into `out`.
pub(crate) fn bind<P: Params + ?Sized>(out: &mut Vec<u8>, sql: &str, params: &P) -> Result<()> {
    if params.count() == 0 {
        out.extend_from_slice(sql.as_bytes());
        return Ok(());
    }
    let mut b = Binder { sql: sql.as_bytes(), at: 0, out };
    params.encode(&mut b)?;
    b.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bound<P: Params + ?Sized>(sql: &str, p: &P) -> Result<String> {
        let mut out = Vec::new();
        bind(&mut out, sql, p)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn binding() {
        assert_eq!(bound("SELECT ?", &()).unwrap(), "SELECT ?");
        assert_eq!(
            bound("SELECT ?, '?', \"a\\\"?\", `x``?`, ? -- ?\n/* ? */ ?", &(1, "it's", -2.5)).unwrap(),
            "SELECT 1, '?', \"a\\\"?\", `x``?`, 'it\\'s' -- ?\n/* ? */ (-2.5)"
        );
        assert!(bound("SELECT ?", &(1, 2)).is_err());
        assert!(bound("SELECT ?, ?", &(1,)).is_err());
        assert_eq!(bound("SELECT ?", &[&7i64 as &(dyn ToSql + Sync)]).unwrap(), "SELECT 7");
    }
}
