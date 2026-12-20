//! `GEOMETRY` (MySQL's and MariaDB's spatial types) and `VECTOR` (MySQL 9's
//! and MariaDB 11.7's).

use super::{Format, FromSql, ParamType, ToSql, bad, ct, is_stringish, wrong};
use crate::error::Result;
use crate::proto::put_lenenc;
use crate::row::Column;

fn bytes<'a, T>(col: &Column, format: Format, raw: &'a [u8]) -> Result<&'a [u8]> {
    if format == Format::Binary && !is_stringish(col.ty) {
        return Err(wrong::<T>(col));
    }
    Ok(raw)
}

/// A spatial value as the server holds it: its SRID and its well-known
/// binary (WKB), read in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry<'a> {
    /// The spatial reference system; 0 when none was given.
    pub srid: u32,
    /// The geometry in OGC well-known binary.
    pub wkb: &'a [u8],
}

impl Geometry<'_> {
    /// The coordinates of a `POINT`; `None` for another geometry.
    pub fn point(&self) -> Option<(f64, f64)> {
        let (&order, rest) = self.wkb.split_first()?;
        let le = match order {
            1 => true,
            0 => false,
            _ => return None,
        };
        let word = |b: &[u8]| -> Option<[u8; 8]> { b.try_into().ok() };
        let ty: [u8; 4] = rest.get(..4)?.try_into().ok()?;
        let ty = if le { u32::from_le_bytes(ty) } else { u32::from_be_bytes(ty) };
        if ty != 1 || rest.len() != 20 {
            return None;
        }
        let f = |b: [u8; 8]| if le { f64::from_le_bytes(b) } else { f64::from_be_bytes(b) };
        Some((f(word(rest.get(4..12)?)?), f(word(rest.get(12..20)?)?)))
    }

    /// An owned copy.
    pub fn to_owned(&self) -> GeometryBuf {
        GeometryBuf { srid: self.srid, wkb: self.wkb.to_vec() }
    }
}

impl<'a> FromSql<'a> for Geometry<'a> {
    fn from_sql(col: &Column, format: Format, raw: &'a [u8]) -> Result<Self> {
        let raw = bytes::<Self>(col, format, raw)?;
        let (srid, wkb) = raw.split_first_chunk::<4>().ok_or_else(|| bad::<Self>(col, "shorter than an SRID"))?;
        Ok(Geometry { srid: u32::from_le_bytes(*srid), wkb })
    }
}

impl ToSql for Geometry<'_> {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        put_lenenc(out, 4 + self.wkb.len() as u64);
        out.extend_from_slice(&self.srid.to_le_bytes());
        out.extend_from_slice(self.wkb);
        Ok(Some(ParamType::new(ct::BLOB)))
    }
}

/// An owned [`Geometry`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GeometryBuf {
    /// The spatial reference system.
    pub srid: u32,
    /// The geometry in well-known binary.
    pub wkb: Vec<u8>,
}

impl GeometryBuf {
    /// A `POINT`, in little-endian WKB.
    pub fn point(srid: u32, x: f64, y: f64) -> Self {
        let mut wkb = Vec::with_capacity(21);
        wkb.push(1);
        wkb.extend_from_slice(&1u32.to_le_bytes());
        wkb.extend_from_slice(&x.to_le_bytes());
        wkb.extend_from_slice(&y.to_le_bytes());
        GeometryBuf { srid, wkb }
    }

    /// A view of it.
    pub fn as_ref(&self) -> Geometry<'_> {
        Geometry { srid: self.srid, wkb: &self.wkb }
    }
}

impl FromSql<'_> for GeometryBuf {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        Geometry::from_sql(col, format, raw).map(|g| g.to_owned())
    }
}

impl ToSql for GeometryBuf {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        self.as_ref().to_sql(out)
    }
}

/// A `VECTOR`: single-precision floats, little-endian, as both servers hold
/// them. `Vector(&slice)` sends a slice without copying it; reading into
/// `Vector` (of a `Vec<f32>`) allocates, [`VectorRef`] does not.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Vector<T = Vec<f32>>(pub T);

impl<T: AsRef<[f32]>> ToSql for Vector<T> {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        let v = self.0.as_ref();
        put_lenenc(out, 4 * v.len() as u64);
        for x in v {
            out.extend_from_slice(&x.to_le_bytes());
        }
        Ok(Some(ParamType::new(ct::BLOB)))
    }
}

impl FromSql<'_> for Vector<Vec<f32>> {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        Ok(Vector(VectorRef::from_sql(col, format, raw)?.iter().collect()))
    }
}

/// A `VECTOR` read in place.
#[derive(Clone, Copy, Debug)]
pub struct VectorRef<'a> {
    raw: &'a [u8],
}

impl<'a> VectorRef<'a> {
    /// How many elements.
    pub fn len(&self) -> usize {
        self.raw.len() / 4
    }
    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }
    /// The element at `i`.
    pub fn get(&self, i: usize) -> Option<f32> {
        let b: [u8; 4] = self.raw.get(i.checked_mul(4)?..i.checked_mul(4)?.checked_add(4)?)?.try_into().ok()?;
        Some(f32::from_le_bytes(b))
    }
    /// The elements.
    pub fn iter(&self) -> impl Iterator<Item = f32> + 'a {
        self.raw.chunks_exact(4).map(|c| f32::from_le_bytes(c.try_into().unwrap_or_default()))
    }
    /// Replaces what `out` holds with the elements, reusing its room.
    pub fn copy_into(&self, out: &mut Vec<f32>) {
        out.clear();
        out.extend(self.iter());
    }
}

impl<'a> FromSql<'a> for VectorRef<'a> {
    fn from_sql(col: &Column, format: Format, raw: &'a [u8]) -> Result<Self> {
        let raw = bytes::<Self>(col, format, raw)?;
        if raw.len() % 4 != 0 {
            return Err(bad::<Self>(col, "a vector's length is not a multiple of 4"));
        }
        Ok(VectorRef { raw })
    }
}
