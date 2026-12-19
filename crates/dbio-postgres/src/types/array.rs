//! Arrays of any number of dimensions.

use super::{ArrayElem, Format, FromSql, IsNull, Oid, ToSql, array_elem_of, bad, wrong};
use crate::error::Result;
use dbio_core::buf::{BufMut, Reader};

/// The most dimensions PostgreSQL allows.
const MAXDIM: usize = 6;

/// An array of any number of dimensions, read in place: its dimensions,
/// and its elements in row-major order, decoded one by one as they are
/// iterated, so reading allocates nothing. A one-dimensional array reads
/// into a `Vec<T>` too.
#[derive(Clone, Copy, Debug)]
pub struct Array<'a, T> {
    elem: Oid,
    ndim: usize,
    dims: [(i32, i32); MAXDIM],
    left: usize,
    r: &'a [u8],
    _t: std::marker::PhantomData<fn() -> T>,
}

impl<T> Array<'_, T> {
    /// The number of dimensions; 0 for an empty array.
    pub fn ndim(&self) -> usize {
        self.ndim
    }
    /// Each dimension's length and lower bound, outermost first.
    pub fn dims(&self) -> impl Iterator<Item = (usize, i32)> + '_ {
        self.dims.iter().take(self.ndim).map(|&(n, lb)| (n as usize, lb))
    }
    /// The number of elements left to read.
    pub fn len(&self) -> usize {
        self.left
    }
    /// Whether none are left.
    pub fn is_empty(&self) -> bool {
        self.left == 0
    }
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Array<'a, T> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        if format != Format::Binary {
            return Err(wrong::<Self>(ty));
        }
        let elem = array_elem_of(ty).ok_or_else(|| wrong::<Self>(ty))?;
        let malformed = || bad::<Self>(ty, "malformed array");
        let mut r = Reader::new(raw);
        let ndim = usize::try_from(r.i32().ok_or_else(malformed)?).map_err(|_| malformed())?;
        let _flags = r.i32().ok_or_else(malformed)?;
        let _elem = r.u32().ok_or_else(malformed)?;
        if ndim > MAXDIM {
            return Err(malformed());
        }
        let mut dims = [(0, 1); MAXDIM];
        let mut total: usize = usize::from(ndim > 0);
        for d in dims.iter_mut().take(ndim) {
            let n = r.i32().ok_or_else(malformed)?;
            *d = (n, r.i32().ok_or_else(malformed)?);
            total = total.checked_mul(usize::try_from(n).map_err(|_| malformed())?).ok_or_else(malformed)?;
        }
        // Each element takes at least its length.
        if total > r.rest().len() / 4 {
            return Err(malformed());
        }
        Ok(Array { elem, ndim, dims, left: total, r: r.rest(), _t: std::marker::PhantomData })
    }
}

impl<'a, T: FromSql<'a>> Iterator for Array<'a, T> {
    type Item = Result<T>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let mut r = Reader::new(self.r);
        let item = match r.i32() {
            Some(n) if n < 0 => T::from_null(self.elem),
            Some(n) => match r.bytes(n as usize) {
                Some(b) => T::from_sql(self.elem, Format::Binary, b),
                None => Err(bad::<T>(self.elem, "malformed array")),
            },
            None => Err(bad::<T>(self.elem, "malformed array")),
        };
        self.r = r.rest();
        if item.is_err() {
            self.left = 0;
        }
        Some(item)
    }
}

/// An array of several dimensions to send: its dimensions, outermost
/// first, and its elements in row-major order.
#[derive(Clone, Copy, Debug)]
pub struct MultiArray<'a, T> {
    /// Each dimension's length.
    pub dims: &'a [usize],
    /// The elements, as many as the lengths multiplied.
    pub elems: &'a [T],
}

impl<T: ToSql + ArrayElem> ToSql for MultiArray<'_, T> {
    fn type_oid(&self) -> Oid {
        T::ARRAY
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        let elem = match ty {
            0 => T::ELEM,
            t => array_elem_of(t).ok_or_else(|| wrong::<Self>(t))?,
        };
        if self.dims.len() > MAXDIM {
            return Err(bad::<Self>(ty, "more than six dimensions"));
        }
        let total = self.dims.iter().try_fold(1usize, |a, &n| a.checked_mul(n));
        if self.dims.is_empty() || total != Some(self.elems.len()) {
            return Err(bad::<Self>(ty, "the dimensions do not match the number of elements"));
        }
        if self.elems.is_empty() {
            out.put_i32(0);
            out.put_i32(0);
            out.put_i32(elem as i32);
            return Ok(IsNull::No(Format::Binary));
        }
        out.put_i32(self.dims.len() as i32);
        let flags_at = out.len();
        out.put_i32(0);
        out.put_i32(elem as i32);
        for &n in self.dims {
            out.put_i32(i32::try_from(n).map_err(|_| bad::<Self>(ty, "a dimension too long"))?);
            out.put_i32(1);
        }
        for v in self.elems {
            let at = out.reserve_len();
            match v.to_sql(elem, out)? {
                IsNull::Yes => {
                    out.set_i32_at(at, -1);
                    out.set_i32_at(flags_at, 1);
                }
                IsNull::No(Format::Binary) => {
                    let n = (out.len() - at - 4) as i32;
                    out.set_i32_at(at, n);
                }
                IsNull::No(Format::Text) => return Err(bad::<Self>(ty, "an element with no binary form")),
            }
        }
        Ok(IsNull::No(Format::Binary))
    }
}
