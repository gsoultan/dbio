//! Ranges and multiranges of the built-in range types.

use super::{ArrayElem, Format, FromSql, IsNull, Oid, ToSql, bad, oid, wrong};
use crate::error::Result;
use dbio_core::buf::{BufMut, Reader};
use std::ops::Bound;

const EMPTY: u8 = 0x01;
const LB_INC: u8 = 0x02;
const UB_INC: u8 = 0x04;
const LB_INF: u8 = 0x08;
const UB_INF: u8 = 0x10;

/// A value of a range type: `int4range`, `int8range`, `numrange`,
/// `tsrange`, `tstzrange` or `daterange`, its bounds of the element's Rust
/// type: `Range<i32>`, `Range<Timestamp>`, `Range<Date>`, and so on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Range<T> {
    /// The lower bound.
    pub lower: Bound<T>,
    /// The upper bound.
    pub upper: Bound<T>,
    /// Whether the range is `empty`; its bounds are then unbounded.
    pub empty: bool,
}

impl<T> Range<T> {
    /// A range between two bounds.
    pub fn new(lower: Bound<T>, upper: Bound<T>) -> Self {
        Range { lower, upper, empty: false }
    }
    /// The empty range.
    pub fn empty() -> Self {
        Range { lower: Bound::Unbounded, upper: Bound::Unbounded, empty: true }
    }
}

/// An element type of a built-in range.
pub trait RangeElem {
    /// The range type.
    const RANGE: Oid;
}

macro_rules! range_elem {
    ($t:ty, $r:expr) => {
        impl RangeElem for $t {
            const RANGE: Oid = $r;
        }
    };
}
range_elem!(i32, oid::INT4RANGE);
range_elem!(i64, oid::INT8RANGE);
range_elem!(super::Numeric, oid::NUMRANGE);
range_elem!(super::Timestamp, oid::TSTZRANGE);
range_elem!(super::Date, oid::DATERANGE);
range_elem!(std::time::SystemTime, oid::TSTZRANGE);

/// The element type of a range type.
pub(super) fn range_elem_of(ty: Oid) -> Option<Oid> {
    Some(match ty {
        oid::INT4RANGE => oid::INT4,
        oid::INT8RANGE => oid::INT8,
        oid::NUMRANGE => oid::NUMERIC,
        oid::TSRANGE => oid::TIMESTAMP,
        oid::TSTZRANGE => oid::TIMESTAMPTZ,
        oid::DATERANGE => oid::DATE,
        _ => return None,
    })
}

/// The range type of a multirange type.
pub(super) fn multirange_range_of(ty: Oid) -> Option<Oid> {
    Some(match ty {
        oid::INT4MULTIRANGE => oid::INT4RANGE,
        oid::INT8MULTIRANGE => oid::INT8RANGE,
        oid::NUMMULTIRANGE => oid::NUMRANGE,
        oid::TSMULTIRANGE => oid::TSRANGE,
        oid::TSTZMULTIRANGE => oid::TSTZRANGE,
        oid::DATEMULTIRANGE => oid::DATERANGE,
        _ => return None,
    })
}

/// A range read in place: its flags and its bounds' bytes.
pub(super) struct RawRange<'a> {
    pub(super) flags: u8,
    pub(super) lower: Option<&'a [u8]>,
    pub(super) upper: Option<&'a [u8]>,
}

pub(super) fn split_range<T>(ty: Oid, raw: &[u8]) -> Result<RawRange<'_>> {
    let malformed = || bad::<T>(ty, "malformed range");
    let mut r = Reader::new(raw);
    let flags = r.u8().ok_or_else(malformed)?;
    let mut bound = |present: bool| -> Result<Option<&[u8]>> {
        if !present {
            return Ok(None);
        }
        let n = usize::try_from(r.i32().ok_or_else(malformed)?).map_err(|_| malformed())?;
        r.bytes(n).map(Some).ok_or_else(malformed)
    };
    let lower = bound(flags & (EMPTY | LB_INF) == 0)?;
    let upper = bound(flags & (EMPTY | UB_INF) == 0)?;
    if !r.is_empty() {
        return Err(malformed());
    }
    Ok(RawRange { flags, lower, upper })
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Range<T> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let elem = match format {
            Format::Binary => range_elem_of(ty).ok_or_else(|| wrong::<Range<T>>(ty))?,
            Format::Text => return Err(wrong::<Range<T>>(ty)),
        };
        let r = split_range::<Range<T>>(ty, raw)?;
        if r.flags & EMPTY != 0 {
            return Ok(Range::empty());
        }
        let bound = |b: Option<&'a [u8]>, inc: bool| -> Result<Bound<T>> {
            Ok(match b {
                None => Bound::Unbounded,
                Some(b) if inc => Bound::Included(T::from_sql(elem, Format::Binary, b)?),
                Some(b) => Bound::Excluded(T::from_sql(elem, Format::Binary, b)?),
            })
        };
        Ok(Range::new(bound(r.lower, r.flags & LB_INC != 0)?, bound(r.upper, r.flags & UB_INC != 0)?))
    }
}

impl<T: ToSql + RangeElem> ToSql for Range<T> {
    fn type_oid(&self) -> Oid {
        T::RANGE
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        let ty = if ty == 0 { T::RANGE } else { ty };
        let elem = range_elem_of(ty).ok_or_else(|| wrong::<Range<T>>(ty))?;
        if self.empty {
            out.push(EMPTY);
            return Ok(IsNull::No(Format::Binary));
        }
        let mut flags = 0;
        match self.lower {
            Bound::Included(_) => flags |= LB_INC,
            Bound::Unbounded => flags |= LB_INF,
            Bound::Excluded(_) => {}
        }
        match self.upper {
            Bound::Included(_) => flags |= UB_INC,
            Bound::Unbounded => flags |= UB_INF,
            Bound::Excluded(_) => {}
        }
        out.push(flags);
        for b in [&self.lower, &self.upper] {
            if let Bound::Included(v) | Bound::Excluded(v) = b {
                let at = out.reserve_len();
                match v.to_sql(elem, out)? {
                    IsNull::No(Format::Binary) => {
                        let n = (out.len() - at - 4) as i32;
                        out.set_i32_at(at, n);
                    }
                    _ => return Err(bad::<Range<T>>(ty, "a bound that is NULL or has no binary form")),
                }
            }
        }
        Ok(IsNull::No(Format::Binary))
    }
}

impl<T: RangeElem> ArrayElem for Range<T> {
    const ELEM: Oid = T::RANGE;
    const ARRAY: Oid = match T::RANGE {
        oid::INT4RANGE => oid::INT4RANGE_ARRAY,
        oid::INT8RANGE => oid::INT8RANGE_ARRAY,
        oid::NUMRANGE => oid::NUMRANGE_ARRAY,
        oid::TSRANGE => oid::TSRANGE_ARRAY,
        oid::TSTZRANGE => oid::TSTZRANGE_ARRAY,
        _ => oid::DATERANGE_ARRAY,
    };
}

/// A multirange read in place: iterating decodes its ranges one by one,
/// allocating nothing. A `Vec<Range<T>>` reads one too.
#[derive(Clone, Copy, Debug)]
pub struct Multirange<'a, T> {
    elem: Oid,
    left: usize,
    r: &'a [u8],
    _t: std::marker::PhantomData<fn() -> T>,
}

impl<T> Multirange<'_, T> {
    /// The number of ranges left.
    pub fn len(&self) -> usize {
        self.left
    }
    /// Whether there are none left.
    pub fn is_empty(&self) -> bool {
        self.left == 0
    }
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Multirange<'a, T> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let elem = match format {
            Format::Binary => multirange_range_of(ty).ok_or_else(|| wrong::<Self>(ty))?,
            Format::Text => return Err(wrong::<Self>(ty)),
        };
        let malformed = || bad::<Self>(ty, "malformed multirange");
        let mut r = Reader::new(raw);
        let n = usize::try_from(r.i32().ok_or_else(malformed)?).map_err(|_| malformed())?;
        // Each range takes at least its length and flags.
        if n > r.rest().len() / 5 {
            return Err(malformed());
        }
        Ok(Multirange { elem, left: n, r: r.rest(), _t: std::marker::PhantomData })
    }
}

impl<'a, T: FromSql<'a>> Iterator for Multirange<'a, T> {
    type Item = Result<Range<T>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let malformed = || bad::<Self>(self.elem, "malformed multirange");
        let mut r = Reader::new(self.r);
        let item = r
            .i32()
            .and_then(|n| usize::try_from(n).ok())
            .and_then(|n| r.bytes(n))
            .ok_or_else(malformed)
            .and_then(|b| Range::<T>::from_sql(self.elem, Format::Binary, b));
        self.r = r.rest();
        if item.is_err() {
            self.left = 0;
        }
        Some(item)
    }
}
