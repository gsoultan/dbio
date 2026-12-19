//! Rows, and the parameters of a statement.

use crate::error::{Error, Result};
use crate::meta::{Columns, Meta};
use crate::types::{FromCql, ToCql, write_value};

/// Where a value sits in a row: its start in the frame's body and its
/// length, negative for null.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Span {
    pub(crate) start: u32,
    pub(crate) len: i32,
}

/// A row of a result. Its values are read where they lie in the frame the
/// server sent: `&str`, `&[u8]` and the collection views borrow them.
pub struct Row<'r> {
    pub(crate) body: &'r [u8],
    pub(crate) spans: &'r [Span],
    pub(crate) meta: &'r Meta,
}

impl<'r> Row<'r> {
    /// The value of a column, by index or by name.
    #[inline]
    pub fn get<'a, T: FromCql<'a>, I: ColumnIndex>(&'a self, idx: I) -> Result<T> {
        let i = idx.index(self.meta).ok_or(Error::ColumnNotFound)?;
        let span = self.spans.get(i).ok_or(Error::ColumnNotFound)?;
        let ty = self.meta.ty(i);
        if span.len < 0 {
            return T::from_null(ty);
        }
        let start = span.start as usize;
        let raw = self.body.get(start..start + span.len as usize).ok_or(crate::proto::MALFORMED)?;
        T::from_cql(ty, raw)
    }

    /// The raw bytes of a column's value, `None` for null.
    pub fn raw<I: ColumnIndex>(&self, idx: I) -> Result<Option<&'r [u8]>> {
        let i = idx.index(self.meta).ok_or(Error::ColumnNotFound)?;
        let span = self.spans.get(i).ok_or(Error::ColumnNotFound)?;
        if span.len < 0 {
            return Ok(None);
        }
        let start = span.start as usize;
        self.body.get(start..start + span.len as usize).map(Some).ok_or(crate::proto::MALFORMED)
    }

    /// The row's columns.
    pub fn columns(&self) -> Columns<'r> {
        Columns { meta: self.meta }
    }

    /// The number of columns.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Whether the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }
}

impl std::fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut l = f.debug_map();
        for (i, c) in self.columns().iter().enumerate() {
            l.entry(&c.name(), &self.raw(i).ok().flatten());
        }
        l.finish()
    }
}

/// Picks a column: a `usize` index or a `&str` name.
pub trait ColumnIndex {
    /// The position, if there is such a column.
    #[doc(hidden)]
    fn index(&self, meta: &Meta) -> Option<usize>;
}

impl ColumnIndex for usize {
    #[inline(always)]
    fn index(&self, meta: &Meta) -> Option<usize> {
        (*self < meta.len()).then_some(*self)
    }
}

impl ColumnIndex for &str {
    #[inline]
    fn index(&self, meta: &Meta) -> Option<usize> {
        meta.position(self)
    }
}

/// A type built from a whole row, such as a tuple of column values.
pub trait FromRow: Sized {
    /// Builds the value.
    fn from_row(row: &Row<'_>) -> Result<Self>;
}

macro_rules! from_row_tuple {
    ($($t:ident $i:tt),+) => {
        impl<$($t: for<'a> FromCql<'a>),+> FromRow for ($($t,)+) {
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

/// A statement's parameters: a tuple of [`ToCql`] values, a slice of
/// `&dyn ToCql`, or `()` for none.
pub trait Params {
    /// How many there are.
    fn count(&self) -> usize;
    /// Writes each value as its marker's type.
    #[doc(hidden)]
    fn encode(&self, markers: &Meta, out: &mut Vec<u8>) -> Result<()>;
}

impl Params for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &Meta, _: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }
}

macro_rules! params_tuple {
    ($n:expr; $($t:ident $i:tt),+) => {
        impl<$($t: ToCql),+> Params for ($($t,)+) {
            #[inline(always)]
            fn count(&self) -> usize {
                $n
            }
            #[inline(always)]
            fn encode(&self, markers: &Meta, out: &mut Vec<u8>) -> Result<()> {
                $(write_value(&self.$i, markers.ty($i), out)?;)+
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

impl Params for [&dyn ToCql] {
    #[inline]
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, markers: &Meta, out: &mut Vec<u8>) -> Result<()> {
        for (i, v) in self.iter().enumerate() {
            write_value(*v, markers.ty(i), out)?;
        }
        Ok(())
    }
}

impl<const N: usize> Params for [&dyn ToCql; N] {
    #[inline]
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, markers: &Meta, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(markers, out)
    }
}

impl Params for Vec<&dyn ToCql> {
    #[inline]
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, markers: &Meta, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(markers, out)
    }
}
