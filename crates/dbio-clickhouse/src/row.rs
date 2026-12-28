//! Rows, parameters and the rows of an insert.

use crate::column::Column;
use crate::error::{Error, Result};
use crate::proto::{SETTING_CUSTOM, put_str, put_uvarint};
use crate::types::{Enc, EncCol, FromSql, Kind, Param, ParamOut, ToSql, Value};

/// One row, borrowing the block the server sent. It lives until the next
/// row is read, and copies nothing: `&str` and `&[u8]` values point into
/// the connection's read buffer.
#[derive(Clone, Copy)]
pub struct Row<'r> {
    pub(crate) data: &'r [u8],
    pub(crate) cols: &'r [Column],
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
    #[inline(always)]
    pub fn get<T: FromSql<'r>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        T::from_value(self.value(idx)?)
    }

    /// The value of a column, to convert later or to walk.
    #[inline(always)]
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'r>> {
        // A match, not `ok_or`, which would build and drop an error on
        // every call.
        match idx.index(self.cols).and_then(|i| self.cols.get(i)) {
            Some(col) => Ok(Value { col, data: self.data, k: 0, row: self.row }),
            None => Err(Error::ColumnNotFound),
        }
    }

    /// Whether a column is NULL.
    #[inline]
    pub fn is_null(&self, idx: usize) -> bool {
        self.cols.get(idx).is_none_or(|c| c.is_null(self.data, 0, self.row))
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
    fn index(&self, columns: &[Column]) -> Option<usize> {
        columns.iter().position(|c| c.name == *self)
    }
}

/// A type built from a whole row, such as a tuple of column values.
pub trait FromRow: Sized {
    /// Builds the value.
    fn from_row(row: &Row<'_>) -> Result<Self>;
}

macro_rules! from_row_tuple {
    ($($t:ident $i:tt),+) => {
        impl<$($t: for<'a> FromSql<'a>),+> FromRow for ($($t,)+) {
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

// ---- parameters --------------------------------------------------------------

/// Binds parameters to a statement's `?` placeholders: the SQL is copied
/// with each `?` outside quotes and comments replaced, and the values go
/// in the query's parameters, which the server binds.
pub struct Binder<'a> {
    pub(crate) sql: &'a [u8],
    /// How far `sql` has been copied.
    pub(crate) at: usize,
    pub(crate) out: &'a mut Vec<u8>,
    pub(crate) params: &'a mut Vec<u8>,
    pub(crate) scratch: &'a mut ParamOut,
    pub(crate) n: usize,
}

impl Binder<'_> {
    /// Binds the next parameter.
    pub fn bind<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        if !self.next_placeholder() {
            return Err(Error::Usage("more parameters than ? placeholders in the statement"));
        }
        self.n += 1;
        self.scratch.clear();
        v.to_param(&mut Param::top(self.scratch))?;
        let s = &*self.scratch;
        match s.kind {
            Kind::Null => self.out.extend_from_slice(b"NULL"),
            Kind::Number => {
                // A negative in parentheses, so "1-?" cannot become a comment.
                let neg = s.text.first() == Some(&b'-');
                if neg {
                    self.out.push(b'(');
                }
                self.out.extend_from_slice(&s.text);
                if neg {
                    self.out.push(b')');
                }
            }
            Kind::Text | Kind::Array => {
                let mut name = [b'p', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
                let len = name_digits(&mut name, self.n);
                let name = name.get(..len).unwrap_or_default();
                self.out.push(b'{');
                self.out.extend_from_slice(name);
                self.out.push(b':');
                self.out.extend_from_slice(&s.ty);
                self.out.push(b'}');
                // A custom setting whose value is the quoted text.
                put_str(self.params, name);
                put_uvarint(self.params, SETTING_CUSTOM);
                let escapes = s.text.iter().filter(|&&c| c == b'\\' || c == b'\'').count();
                put_uvarint(self.params, (2 + s.text.len() + escapes) as u64);
                self.params.push(b'\'');
                for &c in &s.text {
                    if c == b'\\' || c == b'\'' {
                        self.params.push(b'\\');
                    }
                    self.params.push(c);
                }
                self.params.push(b'\'');
            }
        }
        Ok(())
    }

    /// Copies the SQL up to the next placeholder and past it; false if
    /// there is none.
    fn next_placeholder(&mut self) -> bool {
        let sql = self.sql;
        let mut i = self.at;
        while let Some(&c) = sql.get(i) {
            match c {
                b'\'' | b'"' | b'`' => i = skip_quoted(sql, i, c),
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

/// Writes `n`'s digits after the `p` of a parameter's name.
fn name_digits(name: &mut [u8; 11], n: usize) -> usize {
    let mut d = [0u8; 10];
    let mut i = d.len();
    let mut m = n;
    loop {
        i -= 1;
        if let Some(c) = d.get_mut(i) {
            *c = b'0' + (m % 10) as u8;
        }
        m /= 10;
        if m == 0 || i == 0 {
            break;
        }
    }
    let digits = d.get(i..).unwrap_or_default();
    if let Some(dst) = name.get_mut(1..1 + digits.len()) {
        dst.copy_from_slice(digits);
    }
    1 + digits.len()
}

/// The index after the quoted literal or identifier opened at `i`, whose
/// quote doubled or backslashed stands for itself.
fn skip_quoted(s: &[u8], i: usize, q: u8) -> usize {
    let mut j = i + 1;
    while let Some(&c) = s.get(j) {
        if c == b'\\' {
            j += 2;
            continue;
        }
        if c == q {
            if s.get(j + 1) == Some(&q) {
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
/// slice of `&dyn ToSql`. They bind, in order, to the statement's `?`
/// placeholders.
///
/// Tuples are encoded with no dynamic dispatch and no allocation.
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

// ---- inserting -----------------------------------------------------------------

/// Where a row of an insert writes its values, one column after another.
pub struct RowWriter<'a> {
    pub(crate) cols: &'a mut [EncCol],
    pub(crate) i: usize,
}

impl RowWriter<'_> {
    /// Writes the next column's value.
    #[inline(always)]
    pub fn value<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        let col = self
            .cols
            .get_mut(self.i)
            .ok_or_else(|| Error::Usage("more values in the row than the insert's columns"))?;
        self.i += 1;
        v.encode(&mut Enc { col, k: 0 })
    }
}

/// A row of an insert: a tuple of values, one per column, in the order the
/// `INSERT` names them (the table's, when it names none).
pub trait InsertRow {
    /// Writes each value.
    fn write_row(&self, w: &mut RowWriter<'_>) -> Result<()>;
}

macro_rules! insert_tuple {
    ($($t:ident $i:tt),+) => {
        impl<$($t: ToSql),+> InsertRow for ($($t,)+) {
            #[inline(always)]
            fn write_row(&self, w: &mut RowWriter<'_>) -> Result<()> {
                $(w.value(&self.$i)?;)+
                Ok(())
            }
        }
    };
}
insert_tuple!(A 0);
insert_tuple!(A 0, B 1);
insert_tuple!(A 0, B 1, C 2);
insert_tuple!(A 0, B 1, C 2, D 3);
insert_tuple!(A 0, B 1, C 2, D 3, E 4);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14);
insert_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15);

impl InsertRow for [&(dyn ToSql + Sync)] {
    fn write_row(&self, w: &mut RowWriter<'_>) -> Result<()> {
        for v in self {
            w.value(*v)?;
        }
        Ok(())
    }
}

impl<R: InsertRow + ?Sized> InsertRow for &R {
    #[inline(always)]
    fn write_row(&self, w: &mut RowWriter<'_>) -> Result<()> {
        (**self).write_row(w)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bind<P: Params>(sql: &str, p: P) -> Result<(String, Vec<u8>)> {
        let (mut out, mut params, mut scratch) = (Vec::new(), Vec::new(), ParamOut::default());
        if p.count() == 0 {
            return Ok((sql.to_string(), params));
        }
        let mut b =
            Binder { sql: sql.as_bytes(), at: 0, out: &mut out, params: &mut params, scratch: &mut scratch, n: 0 };
        p.encode(&mut b)?;
        b.finish()?;
        Ok((String::from_utf8(out).unwrap(), params))
    }

    #[test]
    fn placeholders() {
        let (sql, params) = bind("SELECT ?, '?', `?`, ? -- ?\n, ? /* ? */", (1i64, "it's", -2i32)).unwrap();
        assert_eq!(sql, "SELECT 1, '?', `?`, {p2:String} -- ?\n, (-2) /* ? */");
        assert_eq!(params, b"\x02p2\x02\x07'it\\'s'");
        assert!(bind("SELECT ?", ()).is_ok()); // no parameters: the SQL is not looked at
        assert!(bind("SELECT ?, ?", (1,)).is_err());
        assert!(bind("SELECT 1", (1,)).is_err());
        let (sql, _) = bind("SELECT ?", (None::<i32>,)).unwrap();
        assert_eq!(sql, "SELECT NULL");
    }
}
