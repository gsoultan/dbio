//! Rows, columns and parameters.

use crate::error::{Error, Result};
use crate::types::{Format, FromSql, IsNull, Oid, ToSql};
use dbio_core::buf::BufMut;

/// A result column, as the server described it.
#[derive(Clone, Debug)]
pub struct Column {
    pub(crate) name: Box<str>,
    pub(crate) type_oid: Oid,
    pub(crate) table_oid: Oid,
    pub(crate) column_id: i16,
    pub(crate) format: Format,
}

impl Column {
    /// The column's name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The column's type.
    pub fn type_oid(&self) -> Oid {
        self.type_oid
    }
    /// The table the column comes from, or 0.
    pub fn table_oid(&self) -> Oid {
        self.table_oid
    }
    /// The column's number in that table, or 0.
    pub fn column_id(&self) -> i16 {
        self.column_id
    }
    /// The format the column's values arrive in.
    pub fn format(&self) -> Format {
        self.format
    }
}

/// Where one value sits in a DataRow: its offset, and its length, -1 for NULL.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Span {
    pub(crate) start: u32,
    pub(crate) len: i32,
}

/// Splits a DataRow body into value spans, checking every length against
/// the bytes there are.
#[inline]
pub(crate) fn split_data_row(body: &[u8], expect: usize, spans: &mut Vec<Span>) -> Result<()> {
    spans.clear();
    let bad = || Error::Protocol("malformed DataRow");
    let n = i16::from_be_bytes(*body.first_chunk::<2>().ok_or_else(bad)?) as usize;
    if n != expect {
        return Err(Error::Protocol("DataRow has a different number of columns than its description"));
    }
    let mut at = 2usize;
    for _ in 0..n {
        let len = i32::from_be_bytes(*body.get(at..).and_then(|b| b.first_chunk::<4>()).ok_or_else(bad)?);
        at += 4;
        if len >= 0 {
            if body.len() - at < len as usize {
                return Err(bad());
            }
            spans.push(Span { start: at as u32, len });
            at += len as usize;
        } else {
            spans.push(Span { start: at as u32, len: -1 });
        }
    }
    Ok(())
}

/// One row, borrowing the bytes the server sent. It lives until the next
/// row is read, and copies nothing: `&str` and `&[u8]` values point into
/// the connection's read buffer.
pub struct Row<'r> {
    pub(crate) body: &'r [u8],
    pub(crate) spans: &'r [Span],
    pub(crate) columns: &'r [Column],
}

impl<'r> Row<'r> {
    /// The number of columns.
    #[inline]
    pub fn len(&self) -> usize {
        self.spans.len()
    }
    /// Whether the row has no columns.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }
    /// The columns' descriptions.
    #[inline]
    pub fn columns(&self) -> &'r [Column] {
        self.columns
    }

    /// The value of a column, by position or by name, converted to `T`.
    #[inline]
    pub fn get<'a, T: FromSql<'a>, I: ColumnIndex>(&'a self, idx: I) -> Result<T> {
        let i = idx.index(self.columns).ok_or_else(|| Error::ColumnNotFound)?;
        let (Some(col), Some(&span)) = (self.columns.get(i), self.spans.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        if span.len < 0 {
            T::from_null(col.type_oid)
        } else {
            let s = span.start as usize;
            let raw = self.body.get(s..s + span.len as usize).ok_or(Error::Protocol("column outside its row"))?;
            T::from_sql(col.type_oid, col.format, raw)
        }
    }

    /// The raw bytes of a column, `None` for NULL, in the column's format.
    #[inline]
    pub fn raw(&self, idx: usize) -> Option<&'r [u8]> {
        let span = *self.spans.get(idx)?;
        let s = span.start as usize;
        if span.len < 0 { None } else { self.body.get(s..s + span.len as usize) }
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
        columns.iter().position(|c| &*c.name == *self)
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

/// Encodes one value with a length prefix, returning its format code.
#[inline(always)]
pub(crate) fn encode_value<T: ToSql + ?Sized>(v: &T, ty: Oid, out: &mut Vec<u8>) -> Result<Format> {
    let at = out.reserve_len();
    match v.to_sql(ty, out)? {
        IsNull::Yes => {
            out.truncate(at + 4);
            out.set_i32_at(at, -1i32);
            Ok(Format::Binary)
        }
        IsNull::No(f) => {
            let len = out.len() - at - 4;
            let len = i32::try_from(len)
                .map_err(|_| Error::conversion(ty, std::any::type_name::<T>(), "value larger than 2 GiB"))?;
            out.set_i32_at(at, len);
            Ok(f)
        }
    }
}

/// The parameters of a statement: a tuple of values, `()` for none, or a
/// slice of `&dyn ToSql` when the number is only known at run time.
///
/// Tuples are encoded with no dynamic dispatch and no allocation.
pub trait Params {
    /// How many there are.
    fn count(&self) -> usize;
    /// Encodes each with a length prefix for the parameter types `types`,
    /// pushing each one's format code onto `formats`.
    fn encode(&self, types: &[Oid], out: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()>;
    /// The type each value calls its own, for a parameter the caller leaves
    /// to the value.
    fn type_oids(&self, out: &mut Vec<Oid>);
}

impl Params for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &[Oid], _: &mut Vec<u8>, _: &mut Vec<Format>) -> Result<()> {
        Ok(())
    }
    fn type_oids(&self, _: &mut Vec<Oid>) {}
}

macro_rules! params_tuple {
    ($n:expr; $($t:ident $i:tt),+) => {
        impl<$($t: ToSql),+> Params for ($($t,)+) {
            #[inline(always)]
            fn count(&self) -> usize {
                $n
            }
            #[inline(always)]
            fn encode(&self, types: &[Oid], out: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()> {
                $(formats.push(encode_value(
                    &self.$i,
                    types.get($i).copied().ok_or(Error::ParamCount { expected: types.len(), got: $n })?,
                    out,
                )?);)+
                Ok(())
            }
            fn type_oids(&self, out: &mut Vec<Oid>) {
                $(out.push(self.$i.type_oid());)+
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
params_tuple!(13; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12);
params_tuple!(14; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13);
params_tuple!(15; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14);
params_tuple!(16; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15);

impl Params for [&(dyn ToSql + Sync)] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, types: &[Oid], out: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()> {
        for (v, &ty) in self.iter().zip(types) {
            formats.push(encode_value(*v, ty, out)?);
        }
        Ok(())
    }
    fn type_oids(&self, out: &mut Vec<Oid>) {
        out.extend(self.iter().map(|v| v.type_oid()));
    }
}

impl<const N: usize> Params for [&(dyn ToSql + Sync); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, types: &[Oid], out: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()> {
        self.as_slice().encode(types, out, formats)
    }
    fn type_oids(&self, out: &mut Vec<Oid>) {
        self.as_slice().type_oids(out)
    }
}

impl Params for Vec<&(dyn ToSql + Sync)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, types: &[Oid], out: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()> {
        self.as_slice().encode(types, out, formats)
    }
    fn type_oids(&self, out: &mut Vec<Oid>) {
        self.as_slice().type_oids(out)
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline(always)]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline(always)]
    fn encode(&self, types: &[Oid], out: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()> {
        (**self).encode(types, out, formats)
    }
    fn type_oids(&self, out: &mut Vec<Oid>) {
        (**self).type_oids(out)
    }
}
