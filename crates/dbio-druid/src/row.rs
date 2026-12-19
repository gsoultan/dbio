//! Columns, rows read in place, and parameters.

use crate::error::{Error, Result};
use crate::json;
use crate::value::{FromValue, Timestamp, ToSql, Value};

/// How a column's values are read.
pub(crate) const K_TEXT: u8 = 0;
pub(crate) const K_BOOL: u8 = 1;
pub(crate) const K_INT: u8 = 2;
pub(crate) const K_FLOAT: u8 = 3;
pub(crate) const K_TIME: u8 = 4;
pub(crate) const K_JSON: u8 = 5;

/// A result column.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) type_name: String,
    pub(crate) sql_type: String,
    pub(crate) kind: u8,
}

impl Column {
    /// The column's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The column's Druid type, such as `LONG`, `STRING` or
    /// `ARRAY<STRING>`.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }

    /// The column's SQL type, such as `BIGINT`, `VARCHAR` or `TIMESTAMP`.
    pub fn sql_type(&self) -> &str {
        &self.sql_type
    }

    /// Sets the kind from the SQL type.
    pub(crate) fn set_kind(&mut self) {
        self.kind = match self.sql_type.as_str() {
            "BOOLEAN" => K_BOOL,
            "BIGINT" | "INTEGER" | "SMALLINT" | "TINYINT" => K_INT,
            "DOUBLE" | "FLOAT" | "REAL" | "DECIMAL" => K_FLOAT,
            "TIMESTAMP" | "DATE" => K_TIME,
            "VARCHAR" | "CHAR" => K_TEXT,
            _ => K_JSON,
        };
    }
}

/// What a cell of the current row is, and where.
pub(crate) const C_NULL: u8 = 0;
pub(crate) const C_TRUE: u8 = 1;
pub(crate) const C_FALSE: u8 = 2;
/// A number, its text in the row.
pub(crate) const C_NUM: u8 = 3;
/// A string with no escapes, its text (inside the quotes) in the row.
pub(crate) const C_STR: u8 = 4;
/// A string unescaped into the row's scratch.
pub(crate) const C_SCRATCH: u8 = 5;
/// An array or object, its JSON in the row.
pub(crate) const C_JSON: u8 = 6;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Cell {
    pub(crate) tag: u8,
    pub(crate) s: u32,
    pub(crate) e: u32,
}

/// Splits the row, a JSON array at `start` of `buf`, into `cells`,
/// unescaping strings into `scratch`. Returns the row's end.
pub(crate) fn split_row(
    buf: &[u8],
    start: usize,
    ncols: usize,
    cells: &mut Vec<Cell>,
    scratch: &mut Vec<u8>,
) -> Result<usize> {
    cells.clear();
    scratch.clear();
    let end = json::array(buf, start, |s, e| {
        if cells.len() == ncols {
            return Err(Error::Protocol("a row whose values do not match its columns"));
        }
        let cell = match buf.get(s) {
            Some(b'n') => Cell { tag: C_NULL, s: 0, e: 0 },
            Some(b't') => Cell { tag: C_TRUE, s: 0, e: 0 },
            Some(b'f') => Cell { tag: C_FALSE, s: 0, e: 0 },
            Some(b'"') => {
                let raw = buf.get(s + 1..e - 1).unwrap_or_default();
                if raw.contains(&b'\\') {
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
    if cells.len() != ncols {
        return Err(Error::Protocol("a row whose values do not match its columns"));
    }
    Ok(end)
}

/// One row, borrowing the line Druid sent. It lives until the next row is
/// read, and copies nothing: `&str` values point into the connection's read
/// buffer, or, for text with escapes, into a buffer the connection keeps
/// for the row.
#[derive(Clone, Copy)]
pub struct Row<'r> {
    pub(crate) page: &'r [u8],
    pub(crate) scratch: &'r [u8],
    pub(crate) cells: &'r [Cell],
    pub(crate) cols: &'r [Column],
}

const MISMATCH: Error = Error::Protocol("a value that does not match its column's type");

fn utf8(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| Error::conversion("VARCHAR", "&str", "the text is not UTF-8"))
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
        let text = |b: Option<&'r [u8]>| utf8(b.ok_or(MISMATCH)?);
        Ok(match (c.tag, col.kind) {
            (C_NULL, _) => Value::Null,
            (C_TRUE, _) => Value::Bool(true),
            (C_FALSE, _) => Value::Bool(false),
            (C_JSON, _) => Value::Json(text(self.page.get(s..e))?),
            (C_NUM, K_INT) => Value::Int(json::int(self.page.get(s..e).ok_or(MISMATCH)?).ok_or(MISMATCH)?),
            (C_NUM, K_FLOAT) => Value::Double(json::float(self.page.get(s..e).ok_or(MISMATCH)?).ok_or(MISMATCH)?),
            // Druid sends a BOOLEAN as 0 or 1 unless told otherwise.
            (C_NUM, K_BOOL) => Value::Bool(self.page.get(s..e) != Some(b"0")),
            (C_NUM, K_TIME) => Value::Timestamp(Timestamp::from_millis(
                json::int(self.page.get(s..e).ok_or(MISMATCH)?).ok_or(MISMATCH)?,
            )),
            (C_NUM, K_JSON) => Value::Json(text(self.page.get(s..e))?),
            (C_NUM, _) => Value::Str(text(self.page.get(s..e))?),
            (C_STR | C_SCRATCH, kind) => {
                let t = text(if c.tag == C_STR { self.page.get(s..e) } else { self.scratch.get(s..e) })?;
                match kind {
                    K_FLOAT => Value::Double(match t {
                        "NaN" => f64::NAN,
                        "Infinity" => f64::INFINITY,
                        "-Infinity" => f64::NEG_INFINITY,
                        _ => return Err(MISMATCH),
                    }),
                    K_TIME => Value::Timestamp(
                        Timestamp::parse(t)
                            .ok_or_else(|| Error::conversion("TIMESTAMP", "Timestamp", "not ISO 8601"))?,
                    ),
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

/// Writes a query's parameters, as the elements of its `parameters` list.
pub struct Binder<'a> {
    pub(crate) out: &'a mut Vec<u8>,
    pub(crate) n: usize,
}

impl Binder<'_> {
    /// Binds the next parameter.
    #[inline]
    pub fn bind<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        if self.n > 0 {
            self.out.push(b',');
        }
        self.n += 1;
        v.write_sql(self.out)
    }
}

/// The parameters of a statement: a tuple of values, `()` for none, or a
/// slice of `&dyn ToSql`. They replace, in order, the statement's `?`
/// placeholders.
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
        let mut c = Column { name: "c".into(), type_name: String::new(), sql_type: t.into(), kind: 0 };
        c.set_kind();
        c
    }

    #[test]
    fn rows() {
        let cols = [
            col("BIGINT"),
            col("VARCHAR"),
            col("DOUBLE"),
            col("BOOLEAN"),
            col("ARRAY"),
            col("TIMESTAMP"),
            col("TIMESTAMP"),
            col("VARCHAR"),
        ];
        let page = br#"[1,"a\"b","NaN",1,[1,2],"2026-01-02T03:04:05.006Z",86400000,7]"#;
        let (mut cells, mut scratch) = (Vec::new(), Vec::new());
        let end = split_row(page, 0, cols.len(), &mut cells, &mut scratch).unwrap();
        assert_eq!(end, page.len());
        let r = Row { page, scratch: &scratch, cells: &cells, cols: &cols };
        assert_eq!(r.get::<i64, _>(0).unwrap(), 1);
        assert_eq!(r.get::<&str, _>(1).unwrap(), "a\"b");
        assert!(r.get::<f64, _>(2).unwrap().is_nan());
        assert!(r.get::<bool, _>(3).unwrap());
        assert_eq!(r.value(4).unwrap(), Value::Json("[1,2]"));
        assert_eq!(r.get::<Timestamp, _>(5).unwrap().to_string(), "2026-01-02T03:04:05.006Z");
        assert_eq!(r.get::<Timestamp, _>(6).unwrap().millis, 86_400_000);
        assert_eq!(r.get::<&str, _>(7).unwrap(), "7");
        assert!(r.get::<i64, _>(1).is_err());
        assert!(split_row(b"[1]", 0, cols.len(), &mut cells, &mut scratch).is_err());
        assert!(split_row(b"[1,2]", 0, 1, &mut cells, &mut scratch).is_err());
    }
}
