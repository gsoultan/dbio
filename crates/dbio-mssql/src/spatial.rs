//! SQL Server's CLR types: `geometry`, `geography` and `hierarchyid`, read
//! from their binary form ([MS-SSCLRT]) in place, with no allocation.
//!
//! As parameters they go as text, which the server converts:
//! `geometry::STGeomFromText(@p1, 0)` or `hierarchyid::Parse(@p1)`, or just
//! a string where the column's type says what it is.
//!
//! [MS-SSCLRT]: https://learn.microsoft.com/openspecs/sql_server_protocols/ms-ssclrt

use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::types::{FromSql, TypeInfo};
use std::fmt::{self, Write};

/// Which CLR type a `UDT` column holds, from its type name.
pub(crate) const UDT_OTHER: u8 = 0;
pub(crate) const UDT_GEOMETRY: u8 = 1;
pub(crate) const UDT_GEOGRAPHY: u8 = 2;
pub(crate) const UDT_HIERARCHYID: u8 = 3;

/// The CLR type a name in UTF-16LE names.
pub(crate) fn udt_kind(name: &[u8]) -> u8 {
    let is = |s: &str| {
        name.len() == 2 * s.len()
            && name.chunks_exact(2).zip(s.bytes()).all(|(c, b)| matches!(c, [lo, 0] if lo.eq_ignore_ascii_case(&b)))
    };
    if is("geometry") {
        UDT_GEOMETRY
    } else if is("geography") {
        UDT_GEOGRAPHY
    } else if is("hierarchyid") {
        UDT_HIERARCHYID
    } else {
        UDT_OTHER
    }
}

#[cold]
fn broken(what: &'static str) -> Error {
    Error::conversion(ty::UDT, what, "a malformed value")
}

// ---- geometry and geography -----------------------------------------------------

/// A `geometry` or `geography` value, read in place. [`write_wkt`] (and
/// `Display`) give its well-known text as SQL Server's `AsTextZM()` does:
/// Z and M values included, a missing Z with an M as `NULL`, a geography's
/// points longitude first.
///
/// [`write_wkt`]: Spatial::write_wkt
#[derive(Debug, Clone, Copy)]
pub struct Spatial<'a> {
    raw: &'a [u8],
    geography: bool,
}

const HAS_Z: u8 = 0x01;
const HAS_M: u8 = 0x02;
const SINGLE_POINT: u8 = 0x08;
const SINGLE_LINE: u8 = 0x10;

/// Nesting allowed in a geometry collection, so a hostile value cannot
/// exhaust the stack.
const MAX_DEPTH: u32 = 64;

const SHAPES: [&str; 12] = [
    "GEOMETRY",
    "POINT",
    "LINESTRING",
    "POLYGON",
    "MULTIPOINT",
    "MULTILINESTRING",
    "MULTIPOLYGON",
    "GEOMETRYCOLLECTION",
    "CIRCULARSTRING",
    "COMPOUNDCURVE",
    "CURVEPOLYGON",
    "FULLGLOBE",
];

/// The parts of a value laid out, each a slice of the value.
struct Layout<'a> {
    flags: u8,
    version: u8,
    npoints: usize,
    points: &'a [u8],
    z: Option<&'a [u8]>,
    m: Option<&'a [u8]>,
    figures: &'a [u8],
    shapes: &'a [u8],
    segments: &'a [u8],
}

fn le_i32(b: &[u8], at: usize) -> Option<i32> {
    b.get(at..at + 4).and_then(|s| s.try_into().ok()).map(i32::from_le_bytes)
}

fn le_f64(b: &[u8], at: usize) -> Option<f64> {
    b.get(at..at + 8).and_then(|s| s.try_into().ok()).map(f64::from_le_bytes)
}

/// Takes `n` items of `size` bytes from `b` at `*at`, checked.
fn part<'a>(b: &'a [u8], at: &mut usize, n: usize, size: usize) -> Option<&'a [u8]> {
    let len = n.checked_mul(size)?;
    let s = b.get(*at..at.checked_add(len)?)?;
    *at += len;
    Some(s)
}

fn count(b: &[u8], at: &mut usize) -> Option<usize> {
    let n = le_i32(b, *at)?;
    *at += 4;
    usize::try_from(n).ok()
}

impl<'a> Spatial<'a> {
    /// A value in SQL Server's binary form, such as a `varbinary` cast
    /// from one holds; nothing is checked until it is read.
    pub fn new(raw: &'a [u8], geography: bool) -> Self {
        Spatial { raw, geography }
    }

    /// The value's spatial reference id.
    pub fn srid(&self) -> i32 {
        le_i32(self.raw, 0).unwrap_or(0)
    }

    /// Whether it is a `geography` (points as latitude and longitude).
    pub fn is_geography(&self) -> bool {
        self.geography
    }

    /// The value as the server sent it.
    pub fn raw(&self) -> &'a [u8] {
        self.raw
    }

    fn layout(&self) -> Option<Layout<'a>> {
        let b = self.raw;
        let version = *b.get(4)?;
        let flags = *b.get(5)?;
        if version != 1 && version != 2 {
            return None;
        }
        let mut at = 6;
        let dims = |n| (n, usize::from(flags & HAS_Z != 0), usize::from(flags & HAS_M != 0));
        let (npoints, zs, ms) = if flags & SINGLE_POINT != 0 {
            dims(1)
        } else if flags & SINGLE_LINE != 0 {
            dims(2)
        } else {
            dims(count(b, &mut at)?)
        };
        let points = part(b, &mut at, npoints, 16)?;
        let z = if zs == 1 { Some(part(b, &mut at, npoints, 8)?) } else { None };
        let m = if ms == 1 { Some(part(b, &mut at, npoints, 8)?) } else { None };
        let (figures, shapes, segments) = if flags & (SINGLE_POINT | SINGLE_LINE) != 0 {
            (&[][..], &[][..], &[][..])
        } else {
            let nf = count(b, &mut at)?;
            let figures = part(b, &mut at, nf, 5)?;
            let ns = count(b, &mut at)?;
            let shapes = part(b, &mut at, ns, 9)?;
            let segments = if version == 2 && at < b.len() {
                let n = count(b, &mut at)?;
                part(b, &mut at, n, 1)?
            } else {
                &[][..]
            };
            (figures, shapes, segments)
        };
        Some(Layout { flags, version, npoints, points, z, m, figures, shapes, segments })
    }

    /// Writes the value's well-known text to `out`.
    pub fn write_wkt<W: Write + ?Sized>(&self, out: &mut W) -> Result<()> {
        let l = self.layout().ok_or_else(|| broken("Spatial"))?;
        let w = Wkt { l: &l, geography: self.geography };
        let r = if l.flags & SINGLE_POINT != 0 {
            out.write_str("POINT (").and_then(|()| w.point(out, 0)).and_then(|()| out.write_str(")"))
        } else if l.flags & SINGLE_LINE != 0 {
            out.write_str("LINESTRING ").and_then(|()| w.run(out, 0, 2))
        } else if l.shapes.len() < 9 {
            return Err(broken("Spatial"));
        } else {
            let mut seg = 0;
            w.shape(out, 0, &mut seg, 0)
        };
        r.map_err(|_| broken("Spatial"))
    }
}

impl fmt::Display for Spatial<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_wkt(f).map_err(|_| fmt::Error)
    }
}

impl<'a> FromSql<'a> for Spatial<'a> {
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        match t.udt {
            UDT_GEOMETRY | UDT_GEOGRAPHY => Ok(Spatial { raw, geography: t.udt == UDT_GEOGRAPHY }),
            _ => Err(Error::conversion(t.ty, "Spatial", "not a geometry or geography")),
        }
    }
}

struct Wkt<'l, 'a> {
    l: &'l Layout<'a>,
    geography: bool,
}

impl Wkt<'_, '_> {
    fn point<W: Write + ?Sized>(&self, out: &mut W, i: usize) -> fmt::Result {
        let (a, b) = match (le_f64(self.l.points, 16 * i), le_f64(self.l.points, 16 * i + 8)) {
            (Some(a), Some(b)) => (a, b),
            _ => return Err(fmt::Error),
        };
        let (x, y) = if self.geography { (b, a) } else { (a, b) };
        write!(out, "{x} {y}")?;
        let z = self.l.z.map(|z| le_f64(z, 8 * i).unwrap_or(f64::NAN));
        let m = self.l.m.map(|m| le_f64(m, 8 * i).unwrap_or(f64::NAN));
        match (z, m) {
            (Some(z), _) if !z.is_nan() => write!(out, " {z}")?,
            (_, Some(m)) if !m.is_nan() => out.write_str(" NULL")?,
            _ => {}
        }
        if let Some(m) = m.filter(|m| !m.is_nan()) {
            write!(out, " {m}")?;
        }
        Ok(())
    }

    /// Points `from..to` in parentheses.
    fn run<W: Write + ?Sized>(&self, out: &mut W, from: usize, to: usize) -> fmt::Result {
        out.write_str("(")?;
        self.points(out, from, to)?;
        out.write_str(")")
    }

    fn points<W: Write + ?Sized>(&self, out: &mut W, from: usize, to: usize) -> fmt::Result {
        for i in from..to {
            if i > from {
                out.write_str(", ")?;
            }
            self.point(out, i)?;
        }
        Ok(())
    }

    fn shape_at(&self, i: usize) -> Option<(i32, i32, u8)> {
        let s = self.l.shapes.get(9 * i..9 * i + 9)?;
        Some((le_i32(s, 0)?, le_i32(s, 4)?, *s.get(8)?))
    }

    fn figure_at(&self, i: usize) -> Option<(u8, usize)> {
        let f = self.l.figures.get(5 * i..5 * i + 5)?;
        Some((*f.first()?, usize::try_from(le_i32(f, 1)?).ok()?))
    }

    fn nshapes(&self) -> usize {
        self.l.shapes.len() / 9
    }

    fn nfigures(&self) -> usize {
        self.l.figures.len() / 5
    }

    /// The figures of shape `i`: from its own offset to the next shape's
    /// that has one.
    fn figures_of(&self, i: usize) -> Option<(usize, usize)> {
        let (_, fo, _) = self.shape_at(i)?;
        // An empty shape has none, and -1 for its offset.
        let Ok(from) = usize::try_from(fo) else {
            return Some((0, 0));
        };
        let to = (i + 1..self.nshapes())
            .filter_map(|j| self.shape_at(j))
            .find_map(|(_, f, _)| usize::try_from(f).ok())
            .unwrap_or(self.nfigures());
        (from <= to && to <= self.nfigures()).then_some((from, to))
    }

    /// The points of figure `f`.
    fn points_of(&self, f: usize) -> Option<(usize, usize)> {
        let (_, from) = self.figure_at(f)?;
        let to = if f + 1 < self.nfigures() { self.figure_at(f + 1)?.1 } else { self.l.npoints };
        (from <= to && to <= self.l.npoints).then_some((from, to))
    }

    fn shape<W: Write + ?Sized>(&self, out: &mut W, i: usize, seg: &mut usize, depth: u32) -> fmt::Result {
        let (_, _, kind) = self.shape_at(i).ok_or(fmt::Error)?;
        let name = SHAPES.get(usize::from(kind)).ok_or(fmt::Error)?;
        out.write_str(name)?;
        if kind == 11 {
            return Ok(());
        }
        out.write_str(" ")?;
        self.body(out, i, kind, seg, depth)
    }

    /// What follows a shape's name.
    fn body<W: Write + ?Sized>(&self, out: &mut W, i: usize, kind: u8, seg: &mut usize, depth: u32) -> fmt::Result {
        if depth > MAX_DEPTH {
            return Err(fmt::Error);
        }
        match kind {
            // Point, LineString, CircularString: one figure.
            1 | 2 | 8 => match self.figures_of(i) {
                Some((f, t)) if t > f => {
                    let (a, b) = self.points_of(f).ok_or(fmt::Error)?;
                    self.run(out, a, b)
                }
                Some(_) => out.write_str("EMPTY"),
                None => Err(fmt::Error),
            },
            // Polygon, CurvePolygon: rings; CompoundCurve: one figure.
            3 | 9 | 10 => {
                let (f, t) = match self.figures_of(i) {
                    Some((f, t)) if t > f => (f, t),
                    Some(_) => return out.write_str("EMPTY"),
                    None => return Err(fmt::Error),
                };
                if kind == 9 {
                    return self.compound(out, f, seg);
                }
                out.write_str("(")?;
                for fig in f..t {
                    if fig > f {
                        out.write_str(", ")?;
                    }
                    self.ring(out, fig, kind == 10, seg)?;
                }
                out.write_str(")")
            }
            // The collections: their children, which follow them.
            4..=7 => {
                let mut any = false;
                let mut j = i + 1;
                while let Some((parent, _, k)) = self.shape_at(j) {
                    let parent = usize::try_from(parent).map_err(|_| fmt::Error)?;
                    if parent < i || parent >= j {
                        break;
                    }
                    if parent == i {
                        out.write_str(if any { ", " } else { "(" })?;
                        any = true;
                        if kind == 7 {
                            self.shape(out, j, seg, depth + 1)?;
                        } else {
                            self.body(out, j, k, seg, depth + 1)?;
                        }
                    }
                    j += 1;
                }
                out.write_str(if any { ")" } else { "EMPTY" })
            }
            _ => Err(fmt::Error),
        }
    }

    /// A ring of a polygon or curve polygon: in a curve polygon, its kind
    /// is its figure's.
    fn ring<W: Write + ?Sized>(&self, out: &mut W, fig: usize, curved: bool, seg: &mut usize) -> fmt::Result {
        let (attr, _) = self.figure_at(fig).ok_or(fmt::Error)?;
        let (a, b) = self.points_of(fig).ok_or(fmt::Error)?;
        match (curved && self.l.version == 2, attr) {
            (true, 2) => {
                out.write_str("CIRCULARSTRING ")?;
                self.run(out, a, b)
            }
            (true, 3) => {
                out.write_str("COMPOUNDCURVE ")?;
                self.compound(out, fig, seg)
            }
            _ => self.run(out, a, b),
        }
    }

    /// A compound curve's figure, its segments read from `seg` on.
    fn compound<W: Write + ?Sized>(&self, out: &mut W, fig: usize, seg: &mut usize) -> fmt::Result {
        let (a, b) = self.points_of(fig).ok_or(fmt::Error)?;
        if b <= a + 1 {
            return Err(fmt::Error);
        }
        out.write_str("(")?;
        let mut k = a;
        let mut open = false;
        while k + 1 < b {
            let s = *self.l.segments.get(*seg).ok_or(fmt::Error)?;
            *seg += 1;
            match s {
                // Line, Arc: more of the open part.
                0 | 1 if open => {
                    let n = if s == 0 { 1 } else { 2 };
                    for p in k + 1..=k + n {
                        if p >= b {
                            return Err(fmt::Error);
                        }
                        out.write_str(", ")?;
                        self.point(out, p)?;
                    }
                    k += n;
                }
                // FirstLine, FirstArc: a new part.
                2 | 3 => {
                    if open {
                        out.write_str("), ")?;
                    }
                    let n = if s == 2 { 1 } else { 2 };
                    if k + n >= b {
                        return Err(fmt::Error);
                    }
                    out.write_str(if s == 2 { "(" } else { "CIRCULARSTRING (" })?;
                    self.points(out, k, k + n + 1)?;
                    open = true;
                    k += n;
                }
                _ => return Err(fmt::Error),
            }
        }
        if open {
            out.write_str(")")?;
        }
        out.write_str(")")
    }
}

// ---- hierarchyid ----------------------------------------------------------------

/// A `hierarchyid` value, read in place; `Display` gives its path, such as
/// `/1/3.2/`, as the server's `ToString()` does.
#[derive(Debug, Clone, Copy)]
pub struct HierarchyId<'a> {
    raw: &'a [u8],
}

/// The encodings of a label, by the range of values each holds ([MS-SSCLRT]
/// 2.4): its first value, then its bits, `x` for one of the value's (high
/// first), `0` and `1` fixed, `T` the end: 1 for the last label of a
/// level, 0 for one a dot follows.
const PATTERNS: [(i64, &str); 13] = [
    (0, "01xxT"),
    (4, "100xxT"),
    (8, "101xxxT"),
    (16, "110xx0x1xxxT"),
    (80, "1110xxx0xxx0x1xxxT"),
    (1104, "11110xxxxx0xxx0x1xxxT"),
    (5200, "111110xxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxxT"),
    (4294972496, "111111xxxxxxxxxxxxxx0xxxxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxxT"),
    (-8, "00111xxxT"),
    (-72, "0010xx0x1xxxT"),
    (-4168, "000110xxxxx0xxx0x1xxxT"),
    (-4294971464, "000101xxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxxT"),
    (-281479271682120, "000100xxxxxxxxxxxxxx0xxxxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxxT"),
];

struct Bits<'a> {
    b: &'a [u8],
    at: usize,
}

impl Bits<'_> {
    fn get(&self, i: usize) -> Option<bool> {
        self.b.get(i / 8).map(|byte| byte & (0x80 >> (i % 8)) != 0)
    }

    /// Whether only the padding is left: zeros to the end.
    fn done(&self) -> bool {
        (self.at..self.b.len() * 8).all(|i| self.get(i) == Some(false))
    }

    /// The next label and whether it ends its level.
    fn label(&mut self) -> Option<(i64, bool)> {
        let (min, pat) = PATTERNS.iter().find(|(_, p)| {
            p.bytes()
                .take_while(|&c| c == b'0' || c == b'1')
                .enumerate()
                .all(|(k, c)| self.get(self.at + k) == Some(c == b'1'))
        })?;
        let mut v: i64 = 0;
        let mut last = false;
        for c in pat.bytes() {
            let bit = self.get(self.at)?;
            self.at += 1;
            match c {
                b'x' => v = (v << 1) | i64::from(bit),
                b'T' => last = bit,
                _ if bit != (c == b'1') => return None,
                _ => {}
            }
        }
        // A label a dot follows is stored one higher.
        let v = min.checked_add(v)?.checked_sub(i64::from(!last))?;
        Some((v, last))
    }
}

impl<'a> HierarchyId<'a> {
    /// A value in SQL Server's binary form; nothing is checked until it is
    /// read.
    pub fn new(raw: &'a [u8]) -> Self {
        HierarchyId { raw }
    }

    /// The value as the server sent it.
    pub fn raw(&self) -> &'a [u8] {
        self.raw
    }

    /// Calls `f` with each level's labels (one, or more for a level such as
    /// `3.2`), from the root down; fails on a malformed value.
    pub fn for_each_level(&self, mut f: impl FnMut(&[i64])) -> Result<()> {
        let mut bits = Bits { b: self.raw, at: 0 };
        // A level's labels: a few, as a path such as `/1.2.3/` holds.
        let mut level = [0i64; 16];
        let mut n = 0;
        while !bits.done() {
            let (v, last) = bits.label().ok_or_else(|| broken("HierarchyId"))?;
            *level.get_mut(n).ok_or_else(|| broken("HierarchyId"))? = v;
            n += 1;
            if last {
                f(level.get(..n).unwrap_or_default());
                n = 0;
            }
        }
        if n != 0 {
            return Err(broken("HierarchyId"));
        }
        Ok(())
    }

    /// How many levels below the root it is, as `GetLevel()`.
    pub fn level(&self) -> Result<usize> {
        let mut n = 0;
        self.for_each_level(|_| n += 1)?;
        Ok(n)
    }

    /// Writes the path, such as `/1/3.2/`, to `out`.
    pub fn write_path<W: Write + ?Sized>(&self, out: &mut W) -> Result<()> {
        out.write_str("/").map_err(|_| broken("HierarchyId"))?;
        let mut r = Ok(());
        self.for_each_level(|labels| {
            for (i, v) in labels.iter().enumerate() {
                if r.is_ok() {
                    r = if i > 0 { write!(out, ".{v}") } else { write!(out, "{v}") };
                }
            }
            if r.is_ok() {
                r = out.write_str("/");
            }
        })?;
        r.map_err(|_| broken("HierarchyId"))
    }
}

impl fmt::Display for HierarchyId<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_path(f).map_err(|_| fmt::Error)
    }
}

impl<'a> FromSql<'a> for HierarchyId<'a> {
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        match t.udt {
            UDT_HIERARCHYID => Ok(HierarchyId { raw }),
            _ => Err(Error::conversion(t.ty, "HierarchyId", "not a hierarchyid")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(hex: &str) -> String {
        let b: Vec<u8> = (0..hex.len() / 2).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect();
        HierarchyId { raw: &b }.to_string()
    }

    #[test]
    fn hierarchyid_paths() {
        assert_eq!(path(""), "/");
        assert_eq!(path("58"), "/1/");
        assert_eq!(path("62C0"), "/1.1/");
        assert_eq!(path("52C0"), "/0.1/");
        assert_eq!(path("5B40"), "/1/2/");
        assert_eq!(path("3F80"), "/-1/");
        assert_eq!(path("E02640"), "/100/");
        assert_eq!(path("80FD38"), "/3.-2.7/");
        assert_eq!(path("6240"), "/1.0/");
        assert_eq!(path("FC0000540B9D9910"), "/5000000000/");
    }

    #[test]
    fn broken_values_are_refused() {
        for b in [&[0xff][..], &[0x60], &[0x40, 0x01], &[0xfc, 0, 0]] {
            assert!(HierarchyId { raw: b }.write_path(&mut String::new()).is_err(), "{b:?}");
        }
        for len in 0..40 {
            let mut b = vec![0xa5u8; len];
            if let Some(v) = b.get_mut(4) {
                *v = 1;
            }
            let s = Spatial { raw: &b, geography: false };
            let _ = s.write_wkt(&mut String::new());
        }
    }
}
