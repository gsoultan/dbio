//! The geometric types: `point`, `line`, `lseg`, `box`, `path`, `polygon`
//! and `circle`.

use super::{Format, FromSql, IsNull, Oid, ToSql, bad, oid, wrong};
use crate::error::Result;
use dbio_core::buf::{BufMut, Reader};

/// A `point`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Point {
    /// x.
    pub x: f64,
    /// y.
    pub y: f64,
}

/// A `line`: `a·x + b·y + c = 0`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Line {
    /// a.
    pub a: f64,
    /// b.
    pub b: f64,
    /// c.
    pub c: f64,
}

/// A `lseg`: the segment between two points.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LineSegment {
    /// One end.
    pub start: Point,
    /// The other.
    pub end: Point,
}

/// A `box`, by its upper right and lower left corners.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PgBox {
    /// The upper right corner.
    pub high: Point,
    /// The lower left corner.
    pub low: Point,
}

/// A `circle`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Circle {
    /// The center.
    pub center: Point,
    /// The radius.
    pub radius: f64,
}

/// A `path` or `polygon`: points, read in place from the row.
///
/// Iterating reads the points one by one; nothing is allocated.
#[derive(Clone, Copy, Debug)]
pub struct Points<'a> {
    raw: &'a [u8],
    closed: bool,
}

impl<'a> Points<'a> {
    /// The number of points.
    pub fn len(&self) -> usize {
        self.raw.len() / 16
    }
    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }
    /// Whether the path is closed; a polygon always is.
    pub fn closed(&self) -> bool {
        self.closed
    }
}

impl Iterator for Points<'_> {
    type Item = Point;
    fn next(&mut self) -> Option<Point> {
        let (p, rest) = self.raw.split_at_checked(16)?;
        self.raw = rest;
        let mut r = Reader::new(p);
        Some(Point { x: f64::from_bits(r.i64()? as u64), y: f64::from_bits(r.i64()? as u64) })
    }
}

/// A `path` to send: its points, and whether it is closed.
#[derive(Clone, Copy, Debug)]
pub struct Path<'a> {
    /// The points.
    pub points: &'a [Point],
    /// Whether the last point joins the first.
    pub closed: bool,
}

/// A `polygon` to send: its points.
#[derive(Clone, Copy, Debug)]
pub struct Polygon<'a>(pub &'a [Point]);

fn floats<const N: usize, T>(ty: Oid, raw: &[u8]) -> Result<[f64; N]> {
    if raw.len() != N * 8 {
        return Err(bad::<T>(ty, "wrong length"));
    }
    let mut out = [0.0; N];
    let mut r = Reader::new(raw);
    for v in &mut out {
        *v = f64::from_bits(r.i64().ok_or_else(|| bad::<T>(ty, "wrong length"))? as u64);
    }
    Ok(out)
}

fn put(out: &mut Vec<u8>, vs: &[f64]) {
    for v in vs {
        out.put_i64(v.to_bits() as i64);
    }
}

macro_rules! fixed_geo {
    ($t:ty, $oid:expr, $n:literal, |$v:ident| $to:expr, |$a:ident| $from:expr) => {
        impl ToSql for $t {
            fn type_oid(&self) -> Oid {
                $oid
            }
            fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
                if ty != $oid {
                    return Err(wrong::<$t>(ty));
                }
                let $v = self;
                put(out, &$to);
                Ok(IsNull::No(Format::Binary))
            }
        }
        impl FromSql<'_> for $t {
            fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
                if format != Format::Binary || ty != $oid {
                    return Err(wrong::<$t>(ty));
                }
                let $a = floats::<$n, $t>(ty, raw)?;
                Ok($from)
            }
        }
    };
}

fixed_geo!(Point, oid::POINT, 2, |v| [v.x, v.y], |a| {
    let [x, y] = a;
    Point { x, y }
});
fixed_geo!(Line, oid::LINE, 3, |v| [v.a, v.b, v.c], |a| {
    let [a, b, c] = a;
    Line { a, b, c }
});
fixed_geo!(LineSegment, oid::LSEG, 4, |v| [v.start.x, v.start.y, v.end.x, v.end.y], |a| {
    let [x1, y1, x2, y2] = a;
    LineSegment { start: Point { x: x1, y: y1 }, end: Point { x: x2, y: y2 } }
});
fixed_geo!(PgBox, oid::BOX, 4, |v| [v.high.x, v.high.y, v.low.x, v.low.y], |a| {
    let [x1, y1, x2, y2] = a;
    PgBox { high: Point { x: x1, y: y1 }, low: Point { x: x2, y: y2 } }
});
fixed_geo!(Circle, oid::CIRCLE, 3, |v| [v.center.x, v.center.y, v.radius], |a| {
    let [x, y, radius] = a;
    Circle { center: Point { x, y }, radius }
});

pub(super) fn decode_points(ty: Oid, raw: &[u8]) -> Result<Points<'_>> {
    let malformed = || bad::<Points<'_>>(ty, "malformed path or polygon");
    let mut r = Reader::new(raw);
    let closed = match ty {
        oid::PATH => r.u8().ok_or_else(malformed)? != 0,
        oid::POLYGON => true,
        _ => return Err(wrong::<Points<'_>>(ty)),
    };
    let n = usize::try_from(r.i32().ok_or_else(malformed)?).map_err(|_| malformed())?;
    let rest = r.rest();
    if n.checked_mul(16) != Some(rest.len()) {
        return Err(malformed());
    }
    Ok(Points { raw: rest, closed })
}

impl<'a> FromSql<'a> for Points<'a> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        if format != Format::Binary {
            return Err(wrong::<Points<'_>>(ty));
        }
        decode_points(ty, raw)
    }
}

fn put_points(ty: Oid, points: &[Point], out: &mut Vec<u8>) -> Result<()> {
    out.put_i32(i32::try_from(points.len()).map_err(|_| bad::<Points<'_>>(ty, "too many points"))?);
    for p in points {
        put(out, &[p.x, p.y]);
    }
    Ok(())
}

impl ToSql for Path<'_> {
    fn type_oid(&self) -> Oid {
        oid::PATH
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::PATH {
            return Err(wrong::<Path<'_>>(ty));
        }
        out.push(u8::from(self.closed));
        put_points(ty, self.points, out)?;
        Ok(IsNull::No(Format::Binary))
    }
}

impl ToSql for Polygon<'_> {
    fn type_oid(&self) -> Oid {
        oid::POLYGON
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::POLYGON {
            return Err(wrong::<Polygon<'_>>(ty));
        }
        put_points(ty, self.0, out)?;
        Ok(IsNull::No(Format::Binary))
    }
}
