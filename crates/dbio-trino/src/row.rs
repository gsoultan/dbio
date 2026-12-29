//! Columns, rows read in place from a page, and parameters.

use crate::error::{Error, Result};
use crate::json;
use crate::value::{FromValue, ToSql, Value};

/// How a column's values are read.
pub(crate) const K_TEXT: u8 = 0;
pub(crate) const K_BOOL: u8 = 1;
pub(crate) const K_INT: u8 = 2;
pub(crate) const K_FLOAT: u8 = 3;
pub(crate) const K_BINARY: u8 = 4;
pub(crate) const K_JSON: u8 = 5;

/// A result column.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) type_name: String,
    pub(crate) kind: u8,
}

impl Column {
    /// The column's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The column's Trino type as the coordinator wrote it, such as
    /// `varchar(10)`, `decimal(10,2)` or `array(integer)`.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }

    /// Sets the kind from the type.
    pub(crate) fn set_kind(&mut self) {
        let t = self.type_name.as_str();
        let base = t.split(['(', ' ']).next().unwrap_or_default();
        self.kind = match base {
            "boolean" => K_BOOL,
            "tinyint" | "smallint" | "integer" | "bigint" => K_INT,
            "real" | "double" => K_FLOAT,
            "varbinary" => K_BINARY,
            "array" | "map" | "row" => K_JSON,
            _ => K_TEXT,
        };
    }
}

/// What a cell of the current row is, and where.
pub(crate) const C_NULL: u8 = 0;
pub(crate) const C_TRUE: u8 = 1;
pub(crate) const C_FALSE: u8 = 2;
/// A number, its text in the page.
pub(crate) const C_NUM: u8 = 3;
/// A string with no escapes, its text (inside the quotes) in the page.
pub(crate) const C_STR: u8 = 4;
/// A string unescaped, or bytes decoded, into the row's scratch.
pub(crate) const C_SCRATCH: u8 = 5;
/// An array or object, its JSON in the page.
pub(crate) const C_JSON: u8 = 6;
/// A varbinary that is not base64.
pub(crate) const C_BAD: u8 = 7;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Cell {
    pub(crate) tag: u8,
    pub(crate) s: u32,
    pub(crate) e: u32,
}

/// Splits the row at `start` of `page` into `cells`, unescaping strings and
/// decoding varbinary into `scratch`. Returns the row's end.
pub(crate) fn split_row(
    page: &[u8],
    start: usize,
    cols: &[Column],
    cells: &mut Vec<Cell>,
    scratch: &mut Vec<u8>,
) -> Result<usize> {
    cells.clear();
    scratch.clear();
    let end = json::array(page, start, |s, e| {
        let kind = cols.get(cells.len()).map_or(K_TEXT, |c| c.kind);
        let cell = match page.get(s) {
            Some(b'n') => Cell { tag: C_NULL, s: 0, e: 0 },
            Some(b't') => Cell { tag: C_TRUE, s: 0, e: 0 },
            Some(b'f') => Cell { tag: C_FALSE, s: 0, e: 0 },
            Some(b'"') => {
                let raw = page.get(s + 1..e - 1).unwrap_or_default();
                if kind == K_BINARY {
                    let at = scratch.len();
                    if base64(raw, scratch) {
                        Cell { tag: C_SCRATCH, s: at as u32, e: scratch.len() as u32 }
                    } else {
                        scratch.truncate(at);
                        Cell { tag: C_BAD, s: 0, e: 0 }
                    }
                } else if raw.contains(&b'\\') {
                    let at = scratch.len();
                    json::unescape(raw, scratch)?;
                    Cell { tag: C_SCRATCH, s: at as u32, e: scratch.len() as u32 }
                } else {
                    Cell { tag: C_STR, s: (s + 1) as u32, e: (e - 1) as u32 }
                }
            }
            Some(b'[' | b'{') => Cell { tag: C_JSON, s: s as u32, e: e as u32 },
            _ => Cell { tag: C_NUM, s: s as u32, e: e as u32 },
        };
        cells.push(cell);
        Ok(())
    })?;
    if cells.len() != cols.len() {
        return Err(Error::Protocol("a row whose values do not match its columns"));
    }
    Ok(end)
}

/// Decodes standard base64 into `out`; false if it is not.
pub(crate) fn base64(s: &[u8], out: &mut Vec<u8>) -> bool {
    let mut acc: u32 = 0;
    let mut bits = 0;
    let mut pad = 0;
    for &c in s {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => {
                pad += 1;
                continue;
            }
            _ => return false,
        };
        if pad > 0 {
            return false;
        }
        acc = (acc << 6) | u32::from(v);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    pad <= 2 && (s.len().is_multiple_of(4) || pad == 0)
}

/// One row, borrowing the page the coordinator sent. It lives until the
/// next row is read, and copies nothing: `&str` and `&[u8]` values point
/// into the connection's read buffer, or, for text with escapes and
/// varbinary, into a buffer the connection keeps for the row.
#[derive(Clone, Copy)]
pub struct Row<'r> {
    pub(crate) page: &'r [u8],
    pub(crate) scratch: &'r [u8],
    pub(crate) cells: &'r [Cell],
    pub(crate) cols: &'r [Column],
}

const MISMATCH: Error = Error::Protocol("a value that does not match its column's type");

fn utf8(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| Error::conversion("varchar", "&str", "the text is not UTF-8"))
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
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'r>> {
        let i = idx.index(self.cols).ok_or(Error::ColumnNotFound)?;
        let (Some(c), Some(col)) = (self.cells.get(i), self.cols.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        let (s, e) = (c.s as usize, c.e as usize);
        Ok(match (c.tag, col.kind) {
            (C_NULL, _) => Value::Null,
            (C_TRUE, _) => Value::Bool(true),
            (C_FALSE, _) => Value::Bool(false),
            (C_JSON, _) => Value::Json(utf8(self.page.get(s..e).ok_or(MISMATCH)?)?),
            (C_NUM, K_INT) => Value::Int(json::int(self.page.get(s..e).ok_or(MISMATCH)?).ok_or(MISMATCH)?),
            (C_NUM, K_FLOAT) => Value::Double(json::float(self.page.get(s..e).ok_or(MISMATCH)?).ok_or(MISMATCH)?),
            (C_NUM, K_JSON) => Value::Json(utf8(self.page.get(s..e).ok_or(MISMATCH)?)?),
            (C_NUM, _) => Value::Str(utf8(self.page.get(s..e).ok_or(MISMATCH)?)?),
            (C_SCRATCH, K_BINARY) => Value::Bytes(self.scratch.get(s..e).ok_or(MISMATCH)?),
            (C_BAD, _) => return Err(Error::conversion("varbinary", "&[u8]", "not base64")),
            (C_STR | C_SCRATCH, kind) => {
                let b = if c.tag == C_STR { self.page.get(s..e) } else { self.scratch.get(s..e) };
                let t = utf8(b.ok_or(MISMATCH)?)?;
                match kind {
                    K_FLOAT => Value::Double(match t {
                        "NaN" => f64::NAN,
                        "Infinity" => f64::INFINITY,
                        "-Infinity" => f64::NEG_INFINITY,
                        _ => return Err(MISMATCH),
                    }),
                    K_INT | K_BOOL => return Err(MISMATCH),
                    _ => Value::Str(t),
                }
            }
            _ => return Err(MISMATCH),
        })
    }

    /// Whether a column is NULL.
    #[inline]
    pub fn is_null(&self, idx: usize) -> bool {
        self.cells.get(idx).is_none_or(|c| c.tag == C_NULL)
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
    /// The column of this name; failing that, the first whose name is this
    /// in another case.
    fn index(&self, columns: &[Column]) -> Option<usize> {
        columns
            .iter()
            .position(|c| c.name == *self)
            .or_else(|| columns.iter().position(|c| c.name.eq_ignore_ascii_case(self)))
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

/// Writes a statement's parameters, as the list of literals after
/// `EXECUTE ... USING`.
pub struct Binder<'a> {
    pub(crate) out: &'a mut Vec<u8>,
    pub(crate) n: usize,
}

impl Binder<'_> {
    /// Binds the next parameter.
    #[inline]
    pub fn bind<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        if self.n > 0 {
            self.out.extend_from_slice(b", ");
        }
        self.n += 1;
        v.write_sql(self.out)
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: &str) -> Column {
        let mut c = Column { name: "c".into(), type_name: t.into(), kind: 0 };
        c.set_kind();
        c
    }

    #[test]
    fn rows() {
        let cols = [
            col("bigint"),
            col("varchar"),
            col("double"),
            col("varbinary"),
            col("array(integer)"),
            col("decimal(5,2)"),
        ];
        let page = br#"[1, "a\"b", "NaN", "AAE=", [1, 2], 12.50]"#;
        let (mut cells, mut scratch) = (Vec::new(), Vec::new());
        let end = split_row(page, 0, &cols, &mut cells, &mut scratch).unwrap();
        assert_eq!(end, page.len());
        let r = Row { page, scratch: &scratch, cells: &cells, cols: &cols };
        assert_eq!(r.get::<i64, _>(0).unwrap(), 1);
        assert_eq!(r.get::<&str, _>(1).unwrap(), "a\"b");
        assert!(r.get::<f64, _>(2).unwrap().is_nan());
        assert_eq!(r.get::<&[u8], _>(3).unwrap(), [0, 1]);
        assert_eq!(r.value(4).unwrap(), Value::Json("[1, 2]"));
        assert_eq!(r.get::<&str, _>(5).unwrap(), "12.50");
        assert!(split_row(b"[1]", 0, &cols, &mut cells, &mut scratch).is_err());
        let mut out = Vec::new();
        assert!(base64(b"AAE", &mut out));
        assert!(!base64(b"A=E=", &mut out));
        assert!(!base64(b"A*", &mut out));
    }
}
