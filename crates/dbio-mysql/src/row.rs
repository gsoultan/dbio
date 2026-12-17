//! Rows, columns and parameters.

use crate::error::{Error, Result};
use crate::proto::{lenenc, lenenc_int, lenenc_str};
use crate::types::{Format, FromSql, ToSql, column_type as ct};

/// A result column, as the server described it.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) ty: u8,
    pub(crate) flags: u16,
    pub(crate) charset: u16,
    pub(crate) decimals: u8,
    pub(crate) length: u32,
}

impl Column {
    /// The column's name, or its alias.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The type code, from [`column_type`](crate::types::column_type).
    pub fn column_type(&self) -> u8 {
        self.ty
    }
    /// The column flags, such as [`UNSIGNED_FLAG`](crate::types::UNSIGNED_FLAG).
    pub fn flags(&self) -> u16 {
        self.flags
    }
    /// The character set or collation number; 63 is binary.
    pub fn charset(&self) -> u16 {
        self.charset
    }
    /// The digits after the point, of a DECIMAL or a fractional temporal.
    pub fn decimals(&self) -> u8 {
        self.decimals
    }
    /// The column's maximum display length.
    pub fn length(&self) -> u32 {
        self.length
    }

    /// Fills the column from a column-definition packet, reusing its name's
    /// memory, so describing a result the connection has seen before does
    /// not allocate.
    #[inline]
    pub(crate) fn parse(&mut self, p: &[u8]) -> Result<()> {
        let mut at = 0;
        for _ in 0..4 {
            lenenc_str(p, &mut at)?; // catalog, schema, table, org_table
        }
        let (s, e) = lenenc_str(p, &mut at)?;
        let name = p.get(s..e).unwrap_or_default();
        if self.name.as_bytes() != name {
            self.name.clear();
            self.name.push_str(&String::from_utf8_lossy(name));
        }
        lenenc_str(p, &mut at)?; // org_name
        let fixed = lenenc_int(p, &mut at)? as usize;
        let Some(&[c0, c1, l0, l1, l2, l3, ty, f0, f1, decimals]) =
            p.get(at..at + fixed.max(10)).and_then(|f| f.get(..10))
        else {
            return Err(Error::Protocol("truncated column definition"));
        };
        self.charset = u16::from_le_bytes([c0, c1]);
        self.length = u32::from_le_bytes([l0, l1, l2, l3]);
        self.ty = ty;
        self.flags = u16::from_le_bytes([f0, f1]);
        self.decimals = decimals;
        Ok(())
    }
}

/// Where one value sits in a row: its offset, and its length, -1 for NULL.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Span {
    pub(crate) start: u32,
    pub(crate) len: i32,
}

const NULL: Span = Span { start: 0, len: -1 };

/// Splits a text row: each value a length-encoded string, or 0xfb for NULL.
#[inline]
pub(crate) fn split_text_row(body: &[u8], n: usize, spans: &mut Vec<Span>) -> Result<()> {
    spans.clear();
    let mut at = 0;
    for _ in 0..n {
        match lenenc(body, &mut at)? {
            None => spans.push(NULL),
            Some(len) => {
                if ((body.len() - at) as u64) < len {
                    return Err(Error::Protocol("truncated row"));
                }
                spans.push(Span { start: at as u32, len: len as i32 });
                at += len as usize;
            }
        }
    }
    if at != body.len() {
        return Err(Error::Protocol("a row has more values than its result has columns"));
    }
    Ok(())
}

/// Splits a binary row: a 0x00 header, a NULL bitmap offset by two bits,
/// then each non-NULL value in its type's format.
#[inline]
pub(crate) fn split_binary_row(body: &[u8], columns: &[Column], spans: &mut Vec<Span>) -> Result<()> {
    spans.clear();
    let bad = || Error::Protocol("truncated binary row");
    let n = columns.len();
    let bitmap = body.get(1..1 + (n + 9) / 8).ok_or_else(bad)?;
    let mut at = 1 + bitmap.len();
    for (i, col) in columns.iter().enumerate() {
        let bit = i + 2;
        if bitmap.get(bit / 8).is_some_and(|b| b & (1 << (bit % 8)) != 0) {
            spans.push(NULL);
            continue;
        }
        let (start, len) = match col.ty {
            ct::TINY => (at, 1),
            ct::SHORT | ct::YEAR => (at, 2),
            ct::INT24 | ct::LONG | ct::FLOAT => (at, 4),
            ct::LONGLONG | ct::DOUBLE => (at, 8),
            ct::DATE | ct::NEWDATE | ct::DATETIME | ct::TIMESTAMP | ct::TIME => {
                (at + 1, *body.get(at).ok_or_else(bad)? as usize)
            }
            ct::NULL => {
                spans.push(NULL);
                continue;
            }
            _ => {
                let mut p = at;
                let (s, e) = lenenc_str(body, &mut p)?;
                (s, e - s)
            }
        };
        if body.len() < start + len {
            return Err(bad());
        }
        spans.push(Span { start: start as u32, len: len as i32 });
        at = start + len;
    }
    if at != body.len() {
        return Err(Error::Protocol("a binary row is longer than its columns"));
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
    pub(crate) format: Format,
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
    /// The format the values came in.
    #[inline]
    pub fn format(&self) -> Format {
        self.format
    }

    /// The value of a column, by position or by name, converted to `T`.
    #[inline]
    pub fn get<'a, T: FromSql<'a>, I: ColumnIndex>(&'a self, idx: I) -> Result<T> {
        let i = idx.index(self.columns).ok_or_else(|| Error::ColumnNotFound)?;
        let (Some(col), Some(&span)) = (self.columns.get(i), self.spans.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        if span.len < 0 {
            T::from_null(col)
        } else {
            let s = span.start as usize;
            let raw = self.body.get(s..s + span.len as usize).ok_or(Error::Protocol("column outside its row"))?;
            T::from_sql(col, self.format, raw)
        }
    }

    /// The raw bytes of a column, `None` for NULL.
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

/// Where a COM_STMT_EXECUTE's parameter types and NULL bitmap sit in the
/// write buffer, so each value can be written after them and its type
/// filled in, in one pass.
#[derive(Clone, Copy)]
pub struct Slots {
    types: usize,
    nulls: usize,
}

impl Slots {
    pub(crate) fn new(types: usize, nulls: usize) -> Self {
        Self { types, nulls }
    }
}

/// Writes parameter `i` and records its type or its NULL bit.
#[inline(always)]
pub(crate) fn bind<T: ToSql + ?Sized>(v: &T, i: usize, out: &mut Vec<u8>, s: Slots) -> Result<()> {
    let t = s.types + 2 * i;
    // The caller sized the NULL bitmap and the type slots for every parameter.
    let (code, flag) = match v.to_sql(out)? {
        Some(ty) => (ty.code, if ty.unsigned { 0x80 } else { 0 }),
        None => {
            if let Some(b) = out.get_mut(s.nulls + i / 8) {
                *b |= 1 << (i % 8);
            }
            (ct::NULL, 0)
        }
    };
    match out.get_mut(t..t + 2) {
        Some(slot) => {
            slot.copy_from_slice(&[code, flag]);
            Ok(())
        }
        None => Err(Error::Protocol("parameter slots out of step")),
    }
}

/// The parameters of a statement: a tuple of values, `()` for none, or a
/// slice of `&dyn ToSql` when the number is only known at run time.
///
/// Tuples are encoded with no dynamic dispatch and no allocation.
pub trait Params {
    /// How many there are.
    fn count(&self) -> usize;
    /// Writes each value, filling in its type or NULL bit.
    fn encode(&self, out: &mut Vec<u8>, slots: Slots) -> Result<()>;
}

impl Params for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &mut Vec<u8>, _: Slots) -> Result<()> {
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
            fn encode(&self, out: &mut Vec<u8>, slots: Slots) -> Result<()> {
                $(bind(&self.$i, $i, out, slots)?;)+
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
params_tuple!(13; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12);
params_tuple!(14; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13);
params_tuple!(15; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14);
params_tuple!(16; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15);

impl Params for [&(dyn ToSql + Sync)] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, out: &mut Vec<u8>, slots: Slots) -> Result<()> {
        for (i, v) in self.iter().enumerate() {
            bind(*v, i, out, slots)?;
        }
        Ok(())
    }
}

impl<const N: usize> Params for [&(dyn ToSql + Sync); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, out: &mut Vec<u8>, slots: Slots) -> Result<()> {
        self.as_slice().encode(out, slots)
    }
}

impl Params for Vec<&(dyn ToSql + Sync)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, out: &mut Vec<u8>, slots: Slots) -> Result<()> {
        self.as_slice().encode(out, slots)
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline(always)]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline(always)]
    fn encode(&self, out: &mut Vec<u8>, slots: Slots) -> Result<()> {
        (**self).encode(out, slots)
    }
}
