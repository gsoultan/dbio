//! Rows, columns and parameters.

use crate::error::{Error, Result};
use crate::types::{BindCtx, FromSql, Param, ToSql, TypeInfo};

/// A result column, as the server described it.
#[derive(Clone, Debug, Default)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) info: TypeInfo,
    pub(crate) nullable: bool,
    /// What a define needs again: the continuation flags, the type's
    /// version, and the character length.
    pub(crate) cont_flag: u64,
    pub(crate) version: u32,
    pub(crate) char_len: u32,
    /// The type the column is fetched as, when it is not its own: `LONG`
    /// types for LOBs.
    pub(crate) define: u8,
    /// An object or collection column's type: its owner and name, and its
    /// description once looked up.
    pub(crate) obj_schema: String,
    pub(crate) obj_name: String,
    pub(crate) object: Option<std::sync::Arc<crate::object::ObjectType>>,
}

impl Column {
    /// The column's name, or its alias.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The column's type.
    pub fn type_info(&self) -> &TypeInfo {
        &self.info
    }
    /// The type as SQL names it: `NUMBER`, `VARCHAR2` and so on.
    pub fn type_name(&self) -> &'static str {
        self.info.type_name()
    }
    /// Whether the column may hold NULL.
    pub fn nullable(&self) -> bool {
        self.nullable
    }
}

/// Where one value of a row lies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Loc {
    #[default]
    Null,
    /// In the read buffer, at a position in the stream of replies.
    Buf,
    /// Gathered from chunks, in the row's arena.
    Arena,
    /// Converted to UTF-8, in the row's text buffer.
    Text,
    /// A value an earlier row sent, kept for a row that repeats it.
    Hold,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Span {
    pub(crate) start: usize,
    pub(crate) len: u32,
    pub(crate) loc: Loc,
}

/// One row, borrowing the bytes the server sent. It lives until the next
/// row is read, and copies nothing: `&str` and `&[u8]` values point into
/// the connection's buffers.
pub struct Row<'r> {
    pub(crate) buf: &'r [u8],
    /// Subtracted from a `Buf` span's start to find it in `buf`.
    pub(crate) moved: usize,
    pub(crate) arena: &'r [u8],
    pub(crate) text: &'r [u8],
    pub(crate) hold: &'r [u8],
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
    fn value(&self, span: &Span) -> Option<&'r [u8]> {
        let len = span.len as usize;
        let from = |b: &'r [u8], s: usize| b.get(s..s.checked_add(len)?);
        match span.loc {
            Loc::Null => None,
            Loc::Buf => from(self.buf, span.start.wrapping_sub(self.moved)),
            Loc::Arena => from(self.arena, span.start),
            Loc::Text => from(self.text, span.start),
            Loc::Hold => from(self.hold, span.start),
        }
    }

    /// The value of a column, by position or by name, converted to `T`.
    #[inline]
    pub fn get<'a, T: FromSql<'a>, I: ColumnIndex>(&'a self, idx: I) -> Result<T> {
        let i = idx.index(self.columns).ok_or_else(|| Error::ColumnNotFound)?;
        let (Some(col), Some(span)) = (self.columns.get(i), self.spans.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        match self.value(span) {
            None if span.loc == Loc::Null => T::from_null(&col.info),
            None => Err(Error::Protocol("a value outside its row")),
            Some(raw) => T::from_sql(&col.info, raw),
        }
    }

    /// The bytes of a column as they are read: UTF-8 for text, Oracle's own
    /// form for the rest; `None` for NULL.
    #[inline]
    pub fn raw(&self, idx: usize) -> Option<&'r [u8]> {
        self.value(self.spans.get(idx)?)
    }

    /// An object or collection column's value, unpacked; `None` for NULL.
    pub fn object<I: ColumnIndex>(&self, idx: I) -> Result<Option<crate::object::Object>> {
        let i = idx.index(self.columns).ok_or_else(|| Error::ColumnNotFound)?;
        let (Some(col), Some(span)) = (self.columns.get(i), self.spans.get(i)) else {
            return Err(Error::ColumnNotFound);
        };
        if col.info.ty != crate::types::types::OBJECT {
            return Err(Error::Unsupported("an object from a column that holds none"));
        }
        let Some(ty) = &col.object else {
            return Err(Error::Unsupported("an object of a type not described: one a cursor or OUT bind returned"));
        };
        match self.value(span) {
            None if span.loc == Loc::Null => Ok(None),
            None => Err(Error::Protocol("a value outside its row")),
            Some(raw) => crate::object::unpack(ty, raw).map(Some),
        }
    }

    /// The owner and name of an object or collection column's type.
    pub fn object_type_name(&self, idx: usize) -> Option<(&'r str, &'r str)> {
        let c = self.columns.get(idx)?;
        (c.info.ty == crate::types::types::OBJECT).then(|| (c.obj_schema.as_str(), c.obj_name.as_str()))
    }

    /// Whether a column is NULL.
    #[inline]
    pub fn is_null(&self, idx: usize) -> bool {
        self.spans.get(idx).is_none_or(|s| s.loc == Loc::Null)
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
    /// Oracle names unquoted columns in upper case; the name is matched
    /// exactly first, then ignoring case.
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

/// The buffers parameters are written into.
pub struct Binds<'a> {
    pub(crate) meta: &'a mut Vec<u8>,
    /// Each bind's type and character set form, for reading OUT binds back.
    pub(crate) kinds: &'a mut Vec<(u8, u8)>,
    pub(crate) vals: &'a mut Vec<u8>,
    pub(crate) longs: &'a mut Vec<u8>,
    pub(crate) ctx: BindCtx,
}

impl Binds<'_> {
    /// Writes one parameter.
    #[inline(always)]
    pub fn bind<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        v.to_sql(&mut Param { meta: self.meta, kinds: self.kinds, vals: self.vals, longs: self.longs, ctx: self.ctx })
    }
}

/// The parameters of a statement: a tuple of values, `()` for none, or a
/// slice of `&dyn ToSql` when the number is only known at run time. They
/// are bound by position to the placeholders in the SQL, `:1`, `:2` or
/// `:name`, in the order they first appear.
///
/// Tuples are encoded with no dynamic dispatch and no allocation.
pub trait Params {
    /// How many there are.
    fn count(&self) -> usize;
    /// Writes each value's type and value.
    fn encode(&self, b: &mut Binds<'_>) -> Result<()>;
}

impl Params for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &mut Binds<'_>) -> Result<()> {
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
            fn encode(&self, b: &mut Binds<'_>) -> Result<()> {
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
params_tuple!(13; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12);
params_tuple!(14; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13);
params_tuple!(15; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14);
params_tuple!(16; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15);

impl Params for [&(dyn ToSql + Sync)] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, b: &mut Binds<'_>) -> Result<()> {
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
    fn encode(&self, b: &mut Binds<'_>) -> Result<()> {
        self.as_slice().encode(b)
    }
}

impl Params for Vec<&(dyn ToSql + Sync)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, b: &mut Binds<'_>) -> Result<()> {
        self.as_slice().encode(b)
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline(always)]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline(always)]
    fn encode(&self, b: &mut Binds<'_>) -> Result<()> {
        (**self).encode(b)
    }
}
