//! Rows, columns and parameters.

use crate::error::{Error, Result};
use crate::proto::put_uint;
use crate::types::{FromSql, Kind, Param, ToSql, TypeInfo};

/// A result column, as the server described it.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) user_type: u32,
    pub(crate) flags: u16,
    pub(crate) info: TypeInfo,
    /// How an Always Encrypted column's values are encrypted.
    #[cfg(feature = "always-encrypted")]
    pub(crate) crypto: Option<crate::ae::Crypto>,
}

impl Column {
    /// The column's name, or its alias; empty for an unnamed expression.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The column's type: for an Always Encrypted column, that of its
    /// values once decrypted.
    pub fn type_info(&self) -> &TypeInfo {
        #[cfg(feature = "always-encrypted")]
        if let Some(c) = &self.crypto {
            return &c.base;
        }
        &self.info
    }
    /// Whether the column is Always Encrypted.
    pub fn is_encrypted(&self) -> bool {
        self.flags & 0x0800 != 0
    }
    /// The type as SQL Server names it: `INT`, `NVARCHAR` and so on;
    /// `TIMESTAMP` for a `rowversion`.
    pub fn type_name(&self) -> &'static str {
        if self.user_type == 0x50 { "TIMESTAMP" } else { self.type_info().type_name() }
    }
    /// Whether the column may hold NULL.
    pub fn nullable(&self) -> bool {
        self.flags & 1 != 0
    }
    /// The column's flags, as the protocol documents them.
    pub fn flags(&self) -> u16 {
        self.flags
    }
}

/// Where one value of a row lies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Loc {
    #[default]
    Null,
    /// In the read buffer, from the row's start.
    Buf,
    /// Gathered from chunks, in the row's arena.
    Arena,
    /// Converted to UTF-8, in the row's text buffer.
    Text,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Span {
    pub(crate) start: u32,
    pub(crate) len: u32,
    pub(crate) loc: Loc,
    /// The type the value is read as when it is not the column's: a
    /// `sql_variant`'s base type, or `varchar` in a code page the driver
    /// does not read, which is then only bytes.
    pub(crate) ty: Option<TypeInfo>,
}

#[derive(Clone, Copy)]
/// One row, borrowing the bytes the server sent. It lives until the next
/// row is read, and copies nothing: `&str` and `&[u8]` values point into
/// the connection's buffers.
pub struct Row<'r> {
    pub(crate) buf: &'r [u8],
    pub(crate) arena: &'r [u8],
    pub(crate) text: &'r [u8],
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

    #[inline]
    pub(crate) fn value(&self, span: &Span) -> Option<&'r [u8]> {
        let (s, e) = (span.start as usize, span.start as usize + span.len as usize);
        match span.loc {
            Loc::Null => None,
            Loc::Buf => self.buf.get(s..e),
            Loc::Arena => self.arena.get(s..e),
            Loc::Text => self.text.get(s..e),
        }
    }

    /// The value of a column, by position or by name, converted to `T`.
    #[inline]
    pub fn get<'a, T: FromSql<'a>, I: ColumnIndex>(&'a self, idx: I) -> Result<T> {
        let i = idx.index(self.columns).ok_or_else(|| Error::ColumnNotFound)?;
        let (Some(col), Some(span)) = (self.columns.get(i), self.spans.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        let info = span.ty.as_ref().unwrap_or(&col.info);
        match self.value(span) {
            None if span.loc == Loc::Null => T::from_null(info),
            None => Err(Error::Protocol("a value outside its row")),
            Some(raw) => T::from_sql(info, raw),
        }
    }

    /// The bytes of a column as they are read: UTF-8 for text, the wire's
    /// form for the rest; `None` for NULL.
    #[inline]
    pub fn raw(&self, idx: usize) -> Option<&'r [u8]> {
        self.value(self.spans.get(idx)?)
    }

    /// The type a column's value is read as: the column's, or a
    /// `sql_variant`'s base type.
    pub fn type_of(&self, idx: usize) -> Option<&TypeInfo> {
        let span = self.spans.get(idx)?;
        span.ty.as_ref().or_else(|| self.columns.get(idx).map(|c| &c.info))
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

/// Writes parameter `i`: its declaration, `@p<i+1> <type>`, and its RPC
/// parameter, unnamed (by position) and input only.
#[inline(always)]
pub(crate) fn bind<T: ToSql + ?Sized>(v: &T, i: usize, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()> {
    if i > 0 {
        decl.push(b',');
    }
    decl.extend_from_slice(b"@p");
    put_uint(decl, i as u64 + 1);
    decl.push(b' ');
    out.extend_from_slice(&[0, 0]);
    v.to_sql(&mut Param { decl, out })
}

/// The parameters of a statement: a tuple of values, `()` for none, or a
/// slice of `&dyn ToSql` when the number is only known at run time. They
/// are `@p1`, `@p2`, ... in the SQL.
///
/// Tuples are encoded with no dynamic dispatch and no allocation.
pub trait Params {
    /// How many there are.
    fn count(&self) -> usize;
    /// Writes each value's declaration into `decl` and its value into `out`.
    fn encode(&self, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()>;
}

impl Params for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &mut Vec<u8>, _: &mut Vec<u8>) -> Result<()> {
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
            fn encode(&self, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()> {
                $(bind(&self.$i, $i, decl, out)?;)+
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
    fn encode(&self, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()> {
        for (i, v) in self.iter().enumerate() {
            bind(*v, i, decl, out)?;
        }
        Ok(())
    }
}

impl<const N: usize> Params for [&(dyn ToSql + Sync); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(decl, out)
    }
}

impl Params for Vec<&(dyn ToSql + Sync)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(decl, out)
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline(always)]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline(always)]
    fn encode(&self, decl: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<()> {
        (**self).encode(decl, out)
    }
}

/// A `varchar` in a code page the driver does not read: its bytes only.
pub(crate) fn undecodable(info: &TypeInfo) -> TypeInfo {
    TypeInfo { kind: Kind::Binary, ..*info }
}
