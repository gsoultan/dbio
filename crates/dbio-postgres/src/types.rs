//! Conversions between Rust values and PostgreSQL's wire formats.
//!
//! Columns of the types below are asked for in binary, which is cheaper to
//! decode than text and exact for floats and timestamps. Every other column
//! comes as text, readable as `&str` or `String` whatever its type.
//!
//! | PostgreSQL | Rust |
//! | :--- | :--- |
//! | `bool` | `bool` |
//! | `int2`, `int4`, `int8`, `oid` | `i16`, `i32`, `i64`, `u32` (widening and checked narrowing between them) |
//! | `float4`, `float8` | `f32`, `f64` |
//! | `numeric` | `f64` (correctly rounded), [`Numeric`] (exact text), `String` |
//! | `text`, `varchar`, `bpchar`, `name`, `json`, `jsonb`, `xml`, any text column | `&str`, `String` |
//! | `bytea` | `&[u8]`, `Vec<u8>` |
//! | `uuid` | [`Uuid`], `[u8; 16]` |
//! | `timestamp`, `timestamptz` | [`Timestamp`], `SystemTime` |
//! | `date` | [`Date`] |
//! | `time`, `timetz`, `interval` | [`Time`], [`TimeTz`], [`Interval`], `Duration` |
//! | `inet`, `cidr` | [`Inet`], `IpAddr` (one address) |
//! | `macaddr`, `macaddr8` | [`MacAddr`], [`MacAddr8`] |
//! | `point`, `line`, `lseg`, `box`, `circle` | [`Point`], [`Line`], [`LineSegment`], [`PgBox`], [`Circle`] |
//! | `path`, `polygon` | [`Points`] to read, [`Path`] and [`Polygon`] to send |
//! | `int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange` | [`Range<T>`](Range) |
//! | their multiranges | [`Multirange<T>`](Multirange), `Vec<Range<T>>` to read, `&[Range<T>]` to send |
//! | arrays of the above, one dimension | `Vec<T>` |
//! | arrays of any dimensions | [`Array<T>`](Array) to read, [`MultiArray`] to send |
//! | NULL | `Option<T>` |
//!
//! `String` reads a column of any type above as PostgreSQL's own text
//! output writes it (timestamps in UTC).

use crate::error::{Error, Result};
use dbio_core::buf::BufMut;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod array;
mod ext;
mod geo;
mod net;
mod range;
mod text;
mod time;

pub use array::{Array, MultiArray};
pub use ext::{Hstore, HstoreIter, HstoreRef, MAX_VECTOR_DIMENSIONS, SparseVector, SparseVectorRef, Vector, VectorRef};
pub use geo::{Circle, Line, LineSegment, Path, PgBox, Point, Points, Polygon};
pub use net::{Inet, MacAddr, MacAddr8};
pub use range::{Multirange, Range, RangeElem};
pub use time::{Interval, Time, TimeTz};

/// A type's object identifier.
pub type Oid = u32;

/// The OIDs of the built-in types this crate knows.
#[allow(missing_docs)]
pub mod oid {
    use super::Oid;
    pub const BOOL: Oid = 16;
    pub const BYTEA: Oid = 17;
    pub const CHAR: Oid = 18;
    pub const NAME: Oid = 19;
    pub const INT8: Oid = 20;
    pub const INT2: Oid = 21;
    pub const INT4: Oid = 23;
    pub const TEXT: Oid = 25;
    pub const OID: Oid = 26;
    pub const JSON: Oid = 114;
    pub const XML: Oid = 142;
    pub const FLOAT4: Oid = 700;
    pub const FLOAT8: Oid = 701;
    pub const UNKNOWN: Oid = 705;
    pub const BOOL_ARRAY: Oid = 1000;
    pub const BYTEA_ARRAY: Oid = 1001;
    pub const INT2_ARRAY: Oid = 1005;
    pub const INT4_ARRAY: Oid = 1007;
    pub const TEXT_ARRAY: Oid = 1009;
    pub const VARCHAR_ARRAY: Oid = 1015;
    pub const INT8_ARRAY: Oid = 1016;
    pub const FLOAT4_ARRAY: Oid = 1021;
    pub const FLOAT8_ARRAY: Oid = 1022;
    pub const BPCHAR: Oid = 1042;
    pub const VARCHAR: Oid = 1043;
    pub const DATE: Oid = 1082;
    pub const TIME: Oid = 1083;
    pub const TIMESTAMP: Oid = 1114;
    pub const TIMESTAMPTZ: Oid = 1184;
    pub const INTERVAL: Oid = 1186;
    pub const NUMERIC: Oid = 1700;
    pub const UUID: Oid = 2950;
    pub const UUID_ARRAY: Oid = 2951;
    pub const JSONB: Oid = 3802;
    pub const JSON_ARRAY: Oid = 199;
    pub const POINT: Oid = 600;
    pub const LSEG: Oid = 601;
    pub const PATH: Oid = 602;
    pub const BOX: Oid = 603;
    pub const POLYGON: Oid = 604;
    pub const LINE: Oid = 628;
    pub const LINE_ARRAY: Oid = 629;
    pub const CIDR: Oid = 650;
    pub const CIDR_ARRAY: Oid = 651;
    pub const CIRCLE: Oid = 718;
    pub const CIRCLE_ARRAY: Oid = 719;
    pub const MACADDR8: Oid = 774;
    pub const MACADDR8_ARRAY: Oid = 775;
    pub const MACADDR: Oid = 829;
    pub const INET: Oid = 869;
    pub const CHAR_ARRAY: Oid = 1002;
    pub const NAME_ARRAY: Oid = 1003;
    pub const BPCHAR_ARRAY: Oid = 1014;
    pub const POINT_ARRAY: Oid = 1017;
    pub const LSEG_ARRAY: Oid = 1018;
    pub const PATH_ARRAY: Oid = 1019;
    pub const BOX_ARRAY: Oid = 1020;
    pub const POLYGON_ARRAY: Oid = 1027;
    pub const OID_ARRAY: Oid = 1028;
    pub const MACADDR_ARRAY: Oid = 1040;
    pub const INET_ARRAY: Oid = 1041;
    pub const TIMESTAMP_ARRAY: Oid = 1115;
    pub const DATE_ARRAY: Oid = 1182;
    pub const TIME_ARRAY: Oid = 1183;
    pub const TIMESTAMPTZ_ARRAY: Oid = 1185;
    pub const INTERVAL_ARRAY: Oid = 1187;
    pub const NUMERIC_ARRAY: Oid = 1231;
    pub const TIMETZ: Oid = 1266;
    pub const TIMETZ_ARRAY: Oid = 1270;
    pub const JSONB_ARRAY: Oid = 3807;
    pub const INT4RANGE: Oid = 3904;
    pub const INT4RANGE_ARRAY: Oid = 3905;
    pub const NUMRANGE: Oid = 3906;
    pub const NUMRANGE_ARRAY: Oid = 3907;
    pub const TSRANGE: Oid = 3908;
    pub const TSRANGE_ARRAY: Oid = 3909;
    pub const TSTZRANGE: Oid = 3910;
    pub const TSTZRANGE_ARRAY: Oid = 3911;
    pub const DATERANGE: Oid = 3912;
    pub const DATERANGE_ARRAY: Oid = 3913;
    pub const INT8RANGE: Oid = 3926;
    pub const INT8RANGE_ARRAY: Oid = 3927;
    pub const INT4MULTIRANGE: Oid = 4451;
    pub const NUMMULTIRANGE: Oid = 4532;
    pub const TSMULTIRANGE: Oid = 4533;
    pub const TSTZMULTIRANGE: Oid = 4534;
    pub const DATEMULTIRANGE: Oid = 4535;
    pub const INT8MULTIRANGE: Oid = 4536;
}

/// The format a value travels in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum Format {
    /// The type's text output.
    Text = 0,
    /// The type's binary send format.
    Binary = 1,
}

/// Whether a column of this type is asked for in binary.
pub(crate) fn binary_result(ty: Oid) -> bool {
    use oid::*;
    matches!(
        ty,
        BOOL | BYTEA
            | INT2
            | INT4
            | INT8
            | OID
            | FLOAT4
            | FLOAT8
            | NUMERIC
            | UUID
            | DATE
            | TIME
            | TIMETZ
            | TIMESTAMP
            | TIMESTAMPTZ
            | INTERVAL
            | INET
            | CIDR
            | MACADDR
            | MACADDR8
            | POINT
            | LINE
            | LSEG
            | BOX
            | PATH
            | POLYGON
            | CIRCLE
    ) || array_elem_of(ty).is_some()
        || range::range_elem_of(ty).is_some()
        || range::multirange_range_of(ty).is_some()
}

fn is_text_like(ty: Oid) -> bool {
    use oid::*;
    matches!(ty, TEXT | VARCHAR | BPCHAR | NAME | UNKNOWN | JSON | XML | CHAR)
}

/// How a parameter was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsNull {
    /// The value was written, in this format.
    No(Format),
    /// Nothing was written: the parameter is NULL.
    Yes,
}

/// A value that can be sent as a parameter or a COPY field.
///
/// `to_sql` is told the type the server expects, and writes the value's
/// bytes, without the length, in whichever format suits that type. Values
/// are encoded straight into the connection's write buffer, so sending one
/// never allocates.
pub trait ToSql {
    /// The value's own type, used where the server leaves the choice to the
    /// client: in binary COPY, whose types come from the table.
    fn type_oid(&self) -> Oid;
    /// Writes the value for a parameter of type `ty`.
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull>;
}

/// A value that can be read from a column.
///
/// `'a` is the lifetime of the row, so `&str` and `&[u8]` borrow the bytes
/// received and copy nothing.
pub trait FromSql<'a>: Sized {
    /// Decodes a non-NULL value of type `ty` sent in `format`.
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self>;
    /// Decodes NULL. Only `Option` accepts it.
    fn from_null(ty: Oid) -> Result<Self> {
        Err(Error::conversion(ty, std::any::type_name::<Self>(), "NULL into a type that cannot hold it"))
    }
}

fn wrong<T>(ty: Oid) -> Error {
    Error::conversion(ty, std::any::type_name::<T>(), "incompatible types")
}

fn bad<T>(ty: Oid, reason: &'static str) -> Error {
    Error::conversion(ty, std::any::type_name::<T>(), reason)
}

fn text<T>(ty: Oid, raw: &[u8]) -> Result<&str> {
    std::str::from_utf8(raw).map_err(|_| bad::<T>(ty, "not UTF-8"))
}

fn fixed<const N: usize, T>(ty: Oid, raw: &[u8]) -> Result<[u8; N]> {
    raw.try_into().map_err(|_| bad::<T>(ty, "wrong length"))
}

// ---- Option -------------------------------------------------------------

impl<T: ToSql> ToSql for Option<T> {
    fn type_oid(&self) -> Oid {
        self.as_ref().map_or(0, ToSql::type_oid)
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match self {
            Some(v) => v.to_sql(ty, out),
            None => Ok(IsNull::Yes),
        }
    }
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Option<T> {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        T::from_sql(ty, format, raw).map(Some)
    }
    #[inline]
    fn from_null(_: Oid) -> Result<Self> {
        Ok(None)
    }
}

impl<T: ToSql + ?Sized> ToSql for &T {
    fn type_oid(&self) -> Oid {
        (**self).type_oid()
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        (**self).to_sql(ty, out)
    }
}

impl<T: ToSql + ?Sized> ToSql for Box<T> {
    fn type_oid(&self) -> Oid {
        (**self).type_oid()
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        (**self).to_sql(ty, out)
    }
}

// ---- bool ---------------------------------------------------------------

impl ToSql for bool {
    fn type_oid(&self) -> Oid {
        oid::BOOL
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::BOOL => {
                out.push(*self as u8);
                Ok(IsNull::No(Format::Binary))
            }
            t if is_text_like(t) || t == 0 => {
                out.extend_from_slice(if *self { b"t" } else { b"f" });
                Ok(IsNull::No(Format::Text))
            }
            t => Err(wrong::<bool>(t)),
        }
    }
}

impl FromSql<'_> for bool {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, raw) {
            (Format::Binary, [b]) if ty == oid::BOOL => Ok(*b != 0),
            (Format::Text, b"t" | b"true") => Ok(true),
            (Format::Text, b"f" | b"false") => Ok(false),
            _ => Err(wrong::<bool>(ty)),
        }
    }
}

// ---- integers -----------------------------------------------------------

macro_rules! int {
    ($t:ty, $own:expr) => {
        impl ToSql for $t {
            fn type_oid(&self) -> Oid {
                $own
            }
            #[inline]
            fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
                let v = *self as i64;
                let fits = |lo: i64, hi: i64| {
                    if (lo..=hi).contains(&v) { Ok(()) } else { Err(bad::<$t>(ty, "out of range for the column")) }
                };
                match ty {
                    oid::INT8 => out.put_i64(v),
                    oid::INT4 => {
                        fits(i32::MIN as i64, i32::MAX as i64)?;
                        out.put_i32(v as i32)
                    }
                    oid::INT2 => {
                        fits(i16::MIN as i64, i16::MAX as i64)?;
                        out.put_i16(v as i16)
                    }
                    oid::OID => {
                        fits(0, u32::MAX as i64)?;
                        out.put_i32(v as u32 as i32)
                    }
                    oid::FLOAT8 => out.put_i64((v as f64).to_bits() as i64),
                    oid::NUMERIC | 0 => {
                        write_int_text(out, v);
                        return Ok(IsNull::No(Format::Text));
                    }
                    t if is_text_like(t) => {
                        write_int_text(out, v);
                        return Ok(IsNull::No(Format::Text));
                    }
                    t => return Err(wrong::<$t>(t)),
                }
                Ok(IsNull::No(Format::Binary))
            }
        }

        impl FromSql<'_> for $t {
            #[inline]
            fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
                let v: i64 = match format {
                    Format::Binary => match ty {
                        oid::INT8 => i64::from_be_bytes(fixed::<8, $t>(ty, raw)?),
                        oid::INT4 => i32::from_be_bytes(fixed::<4, $t>(ty, raw)?) as i64,
                        oid::INT2 => i16::from_be_bytes(fixed::<2, $t>(ty, raw)?) as i64,
                        oid::OID => u32::from_be_bytes(fixed::<4, $t>(ty, raw)?) as i64,
                        _ => return Err(wrong::<$t>(ty)),
                    },
                    Format::Text => text::<$t>(ty, raw)?.trim().parse().map_err(|_| wrong::<$t>(ty))?,
                };
                <$t>::try_from(v).map_err(|_| bad::<$t>(ty, "value out of range for the Rust type"))
            }
        }
    };
}

int!(i8, oid::INT2);
int!(i16, oid::INT2);
int!(i32, oid::INT4);
int!(i64, oid::INT8);
int!(u32, oid::OID);

fn write_int_text(out: &mut Vec<u8>, v: i64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let neg = v < 0;
    let mut u = v.unsigned_abs();
    // Twenty digits hold any u64, so `i` never runs below zero.
    while let Some(d) = i.checked_sub(1).and_then(|j| buf.get_mut(j)) {
        *d = b'0' + (u % 10) as u8;
        i -= 1;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    if neg {
        out.push(b'-');
    }
    out.extend_from_slice(buf.get(i..).unwrap_or_default());
}

// ---- floats -------------------------------------------------------------

impl ToSql for f64 {
    fn type_oid(&self) -> Oid {
        oid::FLOAT8
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::FLOAT8 => out.put_i64(self.to_bits() as i64),
            oid::FLOAT4 => out.put_i32((*self as f32).to_bits() as i32),
            oid::NUMERIC | 0 => {
                if !self.is_finite() {
                    out.extend_from_slice(if self.is_nan() {
                        b"NaN"
                    } else if *self > 0.0 {
                        b"Infinity"
                    } else {
                        b"-Infinity"
                    });
                } else {
                    use std::io::Write;
                    let _ = write!(out, "{self}");
                }
                return Ok(IsNull::No(Format::Text));
            }
            t if is_text_like(t) => {
                use std::io::Write;
                let _ = write!(out, "{self}");
                return Ok(IsNull::No(Format::Text));
            }
            t => return Err(wrong::<f64>(t)),
        }
        Ok(IsNull::No(Format::Binary))
    }
}

impl ToSql for f32 {
    fn type_oid(&self) -> Oid {
        oid::FLOAT4
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::FLOAT4 => {
                out.put_i32(self.to_bits() as i32);
                Ok(IsNull::No(Format::Binary))
            }
            _ => (*self as f64).to_sql(ty, out),
        }
    }
}

impl FromSql<'_> for f64 {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::FLOAT8) => Ok(f64::from_bits(u64::from_be_bytes(fixed::<8, f64>(ty, raw)?))),
            (Format::Binary, oid::FLOAT4) => Ok(f32::from_bits(u32::from_be_bytes(fixed::<4, f64>(ty, raw)?)) as f64),
            (Format::Binary, oid::NUMERIC) => numeric_to_f64(raw).ok_or_else(|| bad::<f64>(ty, "malformed numeric")),
            (Format::Binary, oid::INT8 | oid::INT4 | oid::INT2) => i64::from_sql(ty, format, raw).map(|v| v as f64),
            (Format::Text, _) => parse_float_text(text::<f64>(ty, raw)?).ok_or_else(|| wrong::<f64>(ty)),
            _ => Err(wrong::<f64>(ty)),
        }
    }
}

impl FromSql<'_> for f32 {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::FLOAT4) => Ok(f32::from_bits(u32::from_be_bytes(fixed::<4, f32>(ty, raw)?))),
            (Format::Text, _) => {
                let t = text::<f32>(ty, raw)?;
                t.trim()
                    .parse::<f32>()
                    .ok()
                    .or_else(|| parse_float_text(t).map(|v| v as f32))
                    .ok_or_else(|| wrong::<f32>(ty))
            }
            _ => f64::from_sql(ty, format, raw).map(|v| v as f32),
        }
    }
}

fn parse_float_text(s: &str) -> Option<f64> {
    match s.trim() {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        s => s.parse().ok(),
    }
}

// ---- numeric ------------------------------------------------------------

const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;

/// Writes a binary numeric's exact decimal text into `out`. `None` for a
/// malformed value.
fn numeric_text(raw: &[u8], out: &mut impl Extend<u8>) -> Option<()> {
    let mut r = dbio_core::buf::Reader::new(raw);
    let ndigits = r.i16()?;
    let weight = r.i16()? as i32;
    let sign = r.i16()? as u16;
    let dscale = r.i16()?;
    if ndigits < 0 || dscale < 0 {
        return None;
    }
    match sign {
        NUMERIC_NAN => {
            out.extend(*b"NaN");
            return Some(());
        }
        NUMERIC_PINF => {
            out.extend(*b"Infinity");
            return Some(());
        }
        NUMERIC_NINF => {
            out.extend(*b"-Infinity");
            return Some(());
        }
        0 | NUMERIC_NEG => {}
        _ => return None,
    }
    let digits = r.bytes(ndigits as usize * 2)?;
    if !r.is_empty() {
        return None;
    }
    let digit = |i: i32| -> u16 {
        if i < 0 || i >= ndigits as i32 {
            0
        } else {
            match digits.get(i as usize * 2..i as usize * 2 + 2) {
                Some(&[a, b]) => u16::from_be_bytes([a, b]),
                _ => 0,
            }
        }
    };
    if digits.chunks_exact(2).any(|d| matches!(*d, [a, b] if u16::from_be_bytes([a, b]) > 9999)) {
        return None;
    }
    if sign == NUMERIC_NEG {
        out.extend(*b"-");
    }
    // Integer part: groups 0..=weight.
    if weight < 0 {
        out.extend(*b"0");
    } else {
        for i in 0..=weight {
            let d = digit(i);
            let s = [
                b'0' + (d / 1000) as u8,
                b'0' + (d / 100 % 10) as u8,
                b'0' + (d / 10 % 10) as u8,
                b'0' + (d % 10) as u8,
            ];
            if i == 0 {
                let skip = if d >= 1000 {
                    0
                } else if d >= 100 {
                    1
                } else if d >= 10 {
                    2
                } else {
                    3
                };
                out.extend(s.iter().skip(skip).copied());
            } else {
                out.extend(s);
            }
        }
    }
    if dscale > 0 {
        out.extend(*b".");
        let mut left = dscale as i32;
        let mut i = weight + 1;
        while left > 0 {
            let d = digit(i);
            let s = [
                b'0' + (d / 1000) as u8,
                b'0' + (d / 100 % 10) as u8,
                b'0' + (d / 10 % 10) as u8,
                b'0' + (d % 10) as u8,
            ];
            let take = left.min(4) as usize;
            out.extend(s.iter().take(take).copied());
            left -= take as i32;
            i += 1;
        }
    }
    Some(())
}

/// A fixed-capacity byte sink on the stack, for formatting numbers that fit.
struct StackBuf<const N: usize> {
    buf: [u8; N],
    len: usize,
    overflow: bool,
}

impl<const N: usize> Extend<u8> for StackBuf<N> {
    fn extend<I: IntoIterator<Item = u8>>(&mut self, iter: I) {
        for b in iter {
            match self.buf.get_mut(self.len) {
                Some(slot) => {
                    *slot = b;
                    self.len += 1;
                }
                None => self.overflow = true,
            }
        }
    }
}

fn numeric_to_f64(raw: &[u8]) -> Option<f64> {
    // Correctly rounded: format the exact decimal and let the standard
    // library's parser round it, on the stack for every value of sensible size.
    let mut s = StackBuf::<128> { buf: [0; 128], len: 0, overflow: false };
    numeric_text(raw, &mut s)?;
    if !s.overflow {
        return parse_float_text(std::str::from_utf8(s.buf.get(..s.len)?).ok()?);
    }
    let mut v = Vec::new();
    numeric_text(raw, &mut v)?;
    parse_float_text(std::str::from_utf8(&v).ok()?)
}

/// A `numeric` as its exact decimal text, such as `-12.50`, `NaN` or
/// `Infinity`. As a parameter it is sent as that text.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct Numeric(pub String);

impl std::fmt::Display for Numeric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromSql<'_> for Numeric {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::NUMERIC) => {
                let mut v = Vec::with_capacity(raw.len() * 2 + 4);
                numeric_text(raw, &mut v).ok_or_else(|| bad::<Numeric>(ty, "malformed numeric"))?;
                Ok(Numeric(String::from_utf8(v).map_err(|_| bad::<Numeric>(ty, "malformed numeric"))?))
            }
            (Format::Binary, oid::INT2 | oid::INT4 | oid::INT8) => {
                Ok(Numeric(i64::from_sql(ty, format, raw)?.to_string()))
            }
            (Format::Text, _) => Ok(Numeric(text::<Numeric>(ty, raw)?.to_owned())),
            _ => Err(wrong::<Numeric>(ty)),
        }
    }
}

impl ToSql for Numeric {
    fn type_oid(&self) -> Oid {
        oid::NUMERIC
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty == oid::NUMERIC {
            let at = out.len();
            if numeric_binary(&self.0, out).is_none() {
                out.truncate(at);
                return Err(bad::<Numeric>(ty, "not a decimal number"));
            }
            return Ok(IsNull::No(Format::Binary));
        }
        self.0.as_str().to_sql(ty, out)
    }
}

/// Writes decimal text (`-12.50`, `1.5e3`, `NaN`, `Infinity`) as a binary
/// numeric. `None` if it is not one.
fn numeric_binary(s: &str, out: &mut Vec<u8>) -> Option<()> {
    let s = s.trim();
    let (neg, body) = match s.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let special = |sign: u16, out: &mut Vec<u8>| {
        for v in [0, 0, sign as i16, 0] {
            out.put_i16(v);
        }
        Some(())
    };
    if s.eq_ignore_ascii_case("nan") {
        return special(NUMERIC_NAN, out);
    }
    if body.eq_ignore_ascii_case("infinity") || body.eq_ignore_ascii_case("inf") {
        return special(if neg { NUMERIC_NINF } else { NUMERIC_PINF }, out);
    }
    let (mant, exp) = match body.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok().filter(|e| e.abs() <= 1000)?),
        None => (body, 0),
    };
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    let digits = |p: &str| p.bytes().all(|b| b.is_ascii_digit());
    if (int.is_empty() && frac.is_empty()) || !digits(int) || !digits(frac) {
        return None;
    }
    let (int, frac) = (int.as_bytes(), frac.as_bytes());
    let len = (int.len() + frac.len()) as i64;
    let digit = |k: i64| -> u16 {
        let k = match usize::try_from(k) {
            Ok(k) => k,
            Err(_) => return 0,
        };
        let d = match k.checked_sub(int.len()) {
            None => int.get(k),
            Some(f) => frac.get(f),
        };
        d.map_or(0, |d| u16::from(d - b'0'))
    };
    // The decimal point's place among the digits, and groups of four
    // aligned on it.
    let point = int.len() as i64 + exp;
    let dscale = u16::try_from((frac.len() as i64 - exp).max(0)).ok().filter(|&d| d <= 0x3FFF)?;
    let lead = (4 - point.rem_euclid(4)) % 4;
    let start = -lead;
    let groups = (len.max(point) - start + 3) / 4;
    let group = |g: i64| (0..4).fold(0u16, |a, j| a * 10 + digit(start + 4 * g + j));
    let first = (0..groups).find(|&g| group(g) != 0);
    let last = (0..groups).rev().find(|&g| group(g) != 0);
    let (first, last) = match (first, last) {
        (Some(f), Some(l)) => (f, l),
        _ => {
            // Zero, with its scale.
            for v in [0, 0, 0, dscale as i16] {
                out.put_i16(v);
            }
            return Some(());
        }
    };
    let weight = i16::try_from((point + lead) / 4 - 1 - first).ok()?;
    out.put_i16(i16::try_from(last - first + 1).ok()?);
    out.put_i16(weight);
    out.put_i16(if neg { NUMERIC_NEG as i16 } else { 0 });
    out.put_i16(dscale as i16);
    for g in first..=last {
        out.put_i16(group(g) as i16);
    }
    Some(())
}

// ---- text and bytes -----------------------------------------------------

impl ToSql for str {
    fn type_oid(&self) -> Oid {
        oid::TEXT
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::BYTEA => {
                out.extend_from_slice(self.as_bytes());
                Ok(IsNull::No(Format::Binary))
            }
            oid::JSONB => {
                // jsonb's binary form is a version byte and the text.
                out.push(1);
                out.extend_from_slice(self.as_bytes());
                Ok(IsNull::No(Format::Binary))
            }
            // Any other type, numeric, a date, an enum, takes its text form,
            // parsed by the server as a literal of the parameter's type.
            _ => {
                if self.as_bytes().contains(&0) {
                    return Err(bad::<&str>(ty, "text cannot hold a NUL byte"));
                }
                out.extend_from_slice(self.as_bytes());
                Ok(IsNull::No(Format::Text))
            }
        }
    }
}

impl ToSql for String {
    fn type_oid(&self) -> Oid {
        oid::TEXT
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        self.as_str().to_sql(ty, out)
    }
}

impl<'a> FromSql<'a> for &'a str {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        match format {
            Format::Text => text::<&str>(ty, raw),
            Format::Binary if is_text_like(ty) => text::<&str>(ty, raw),
            Format::Binary if ty == oid::JSONB => match raw.split_first() {
                Some((1, rest)) => text::<&str>(ty, rest),
                _ => Err(bad::<&str>(ty, "unknown jsonb version")),
            },
            Format::Binary => Err(wrong::<&str>(ty)),
        }
    }
}

impl FromSql<'_> for String {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        if format == Format::Binary && ty == oid::NUMERIC {
            return Numeric::from_sql(ty, format, raw).map(|n| n.0);
        }
        if format == Format::Binary && !is_text_like(ty) && ty != oid::JSONB {
            let mut s = String::new();
            return match text::write_text(ty, raw, &mut s) {
                Some(()) => Ok(s),
                None => Err(wrong::<String>(ty)),
            };
        }
        <&str>::from_sql(ty, format, raw).map(str::to_owned)
    }
}

impl ToSql for [u8] {
    fn type_oid(&self) -> Oid {
        oid::BYTEA
    }
    #[inline]
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::BYTEA | 0 => {
                out.extend_from_slice(self);
                Ok(IsNull::No(Format::Binary))
            }
            t => Err(wrong::<&[u8]>(t)),
        }
    }
}

impl ToSql for Vec<u8> {
    fn type_oid(&self) -> Oid {
        oid::BYTEA
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        self.as_slice().to_sql(ty, out)
    }
}

impl<'a> FromSql<'a> for &'a [u8] {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        match format {
            Format::Binary if ty == oid::BYTEA => Ok(raw),
            Format::Text if ty != oid::BYTEA => Ok(raw),
            _ => Err(wrong::<&[u8]>(ty)),
        }
    }
}

impl FromSql<'_> for Vec<u8> {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        <&[u8]>::from_sql(ty, format, raw).map(<[u8]>::to_vec)
    }
}

// ---- uuid ---------------------------------------------------------------

impl ToSql for [u8; 16] {
    fn type_oid(&self) -> Oid {
        oid::UUID
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::UUID => {
                out.extend_from_slice(self);
                Ok(IsNull::No(Format::Binary))
            }
            oid::BYTEA => self.as_slice().to_sql(ty, out),
            t => Err(wrong::<[u8; 16]>(t)),
        }
    }
}

impl FromSql<'_> for [u8; 16] {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match format {
            Format::Binary if ty == oid::UUID || ty == oid::BYTEA => fixed::<16, [u8; 16]>(ty, raw),
            _ => Err(wrong::<[u8; 16]>(ty)),
        }
    }
}

/// A UUID. Reads from binary or text, writes the 16 bytes, and prints in
/// the usual hyphenated lower-case form.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    /// The UUID's bytes.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl std::fmt::Display for Uuid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, b) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                f.write_str("-")?;
            }
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for Uuid {
    type Err = ();
    /// Parses 32 hex digits, with or without hyphens and braces.
    fn from_str(s: &str) -> std::result::Result<Self, ()> {
        let s = s.strip_prefix('{').and_then(|s| s.strip_suffix('}')).unwrap_or(s);
        let mut out = [0u8; 16];
        let mut n = 0;
        for c in s.bytes().filter(|&c| c != b'-') {
            let v = (c as char).to_digit(16).ok_or(())? as u8;
            if n >= 32 {
                return Err(());
            }
            if let Some(o) = out.get_mut(n / 2) {
                *o |= if n % 2 == 0 { v << 4 } else { v };
            }
            n += 1;
        }
        if n == 32 { Ok(Uuid(out)) } else { Err(()) }
    }
}

impl ToSql for Uuid {
    fn type_oid(&self) -> Oid {
        oid::UUID
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        self.0.to_sql(ty, out)
    }
}

impl FromSql<'_> for Uuid {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match format {
            Format::Text => text::<Uuid>(ty, raw)?.parse().map_err(|()| wrong::<Uuid>(ty)),
            Format::Binary => <[u8; 16]>::from_sql(ty, format, raw).map(Uuid),
        }
    }
}

// ---- time ---------------------------------------------------------------

/// Microseconds between the Unix epoch and PostgreSQL's, 2000-01-01.
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;
/// Days between 1970-01-01 and 2000-01-01.
const PG_EPOCH_UNIX_DAYS: i32 = 10_957;

/// A `timestamp` or `timestamptz` as PostgreSQL holds it: microseconds since
/// 2000-01-01 00:00:00 UTC. `i64::MAX` and `i64::MIN` are `infinity` and
/// `-infinity`. Reading one costs eight bytes and no conversion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(pub i64);

impl Timestamp {
    /// `infinity`.
    pub const INFINITY: Timestamp = Timestamp(i64::MAX);
    /// `-infinity`.
    pub const NEG_INFINITY: Timestamp = Timestamp(i64::MIN);

    /// Microseconds since the Unix epoch.
    pub fn unix_micros(self) -> i64 {
        self.0.saturating_add(PG_EPOCH_UNIX_MICROS)
    }
    /// From microseconds since the Unix epoch.
    pub fn from_unix_micros(us: i64) -> Self {
        Timestamp(us.saturating_sub(PG_EPOCH_UNIX_MICROS))
    }
}

fn is_timestamp(ty: Oid) -> bool {
    ty == oid::TIMESTAMP || ty == oid::TIMESTAMPTZ
}

impl ToSql for Timestamp {
    fn type_oid(&self) -> Oid {
        oid::TIMESTAMPTZ
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if !is_timestamp(ty) {
            return Err(wrong::<Timestamp>(ty));
        }
        out.put_i64(self.0);
        Ok(IsNull::No(Format::Binary))
    }
}

impl FromSql<'_> for Timestamp {
    #[inline]
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match format {
            Format::Binary if is_timestamp(ty) => Ok(Timestamp(i64::from_be_bytes(fixed::<8, Timestamp>(ty, raw)?))),
            _ => Err(wrong::<Timestamp>(ty)),
        }
    }
}

impl ToSql for SystemTime {
    fn type_oid(&self) -> Oid {
        oid::TIMESTAMPTZ
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        let us: i64 = match self.duration_since(UNIX_EPOCH) {
            Ok(d) => i64::try_from(d.as_micros()).ok(),
            Err(e) => i64::try_from(e.duration().as_micros()).ok().map(|v| -v),
        }
        .and_then(|us| us.checked_sub(PG_EPOCH_UNIX_MICROS))
        .ok_or_else(|| bad::<SystemTime>(ty, "out of PostgreSQL's range"))?;
        Timestamp(us).to_sql(ty, out)
    }
}

impl FromSql<'_> for SystemTime {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        let ts = Timestamp::from_sql(ty, format, raw)?;
        if ts == Timestamp::INFINITY || ts == Timestamp::NEG_INFINITY {
            return Err(bad::<SystemTime>(ty, "infinite timestamp"));
        }
        let us = ts.unix_micros();
        let d = Duration::from_micros(us.unsigned_abs());
        if us >= 0 { UNIX_EPOCH.checked_add(d) } else { UNIX_EPOCH.checked_sub(d) }
            .ok_or_else(|| bad::<SystemTime>(ty, "out of the platform's range"))
    }
}

/// A `date` as PostgreSQL holds it: days since 2000-01-01. `i32::MAX` and
/// `i32::MIN` are `infinity` and `-infinity`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(pub i32);

impl Date {
    /// Days since the Unix epoch.
    pub fn unix_days(self) -> i32 {
        self.0.saturating_add(PG_EPOCH_UNIX_DAYS)
    }
}

impl ToSql for Date {
    fn type_oid(&self) -> Oid {
        oid::DATE
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::DATE {
            return Err(wrong::<Date>(ty));
        }
        out.put_i32(self.0);
        Ok(IsNull::No(Format::Binary))
    }
}

impl FromSql<'_> for Date {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match format {
            Format::Binary if ty == oid::DATE => Ok(Date(i32::from_be_bytes(fixed::<4, Date>(ty, raw)?))),
            _ => Err(wrong::<Date>(ty)),
        }
    }
}

// ---- arrays -------------------------------------------------------------

/// An element type of a one-dimensional array parameter or column.
pub trait ArrayElem {
    /// The element's type.
    const ELEM: Oid;
    /// The array type.
    const ARRAY: Oid;
}

macro_rules! elem {
    ($t:ty, $e:expr, $a:expr) => {
        impl ArrayElem for $t {
            const ELEM: Oid = $e;
            const ARRAY: Oid = $a;
        }
    };
}
elem!(bool, oid::BOOL, oid::BOOL_ARRAY);
elem!(i16, oid::INT2, oid::INT2_ARRAY);
elem!(i32, oid::INT4, oid::INT4_ARRAY);
elem!(i64, oid::INT8, oid::INT8_ARRAY);
elem!(f32, oid::FLOAT4, oid::FLOAT4_ARRAY);
elem!(f64, oid::FLOAT8, oid::FLOAT8_ARRAY);
elem!(String, oid::TEXT, oid::TEXT_ARRAY);
elem!(&str, oid::TEXT, oid::TEXT_ARRAY);
elem!(Vec<u8>, oid::BYTEA, oid::BYTEA_ARRAY);
elem!([u8; 16], oid::UUID, oid::UUID_ARRAY);
elem!(Uuid, oid::UUID, oid::UUID_ARRAY);
elem!(Numeric, oid::NUMERIC, oid::NUMERIC_ARRAY);
elem!(Date, oid::DATE, oid::DATE_ARRAY);
elem!(Timestamp, oid::TIMESTAMPTZ, oid::TIMESTAMPTZ_ARRAY);
elem!(SystemTime, oid::TIMESTAMPTZ, oid::TIMESTAMPTZ_ARRAY);
elem!(Time, oid::TIME, oid::TIME_ARRAY);
elem!(TimeTz, oid::TIMETZ, oid::TIMETZ_ARRAY);
elem!(Interval, oid::INTERVAL, oid::INTERVAL_ARRAY);
elem!(Duration, oid::INTERVAL, oid::INTERVAL_ARRAY);
elem!(Inet, oid::INET, oid::INET_ARRAY);
elem!(std::net::IpAddr, oid::INET, oid::INET_ARRAY);
elem!(MacAddr, oid::MACADDR, oid::MACADDR_ARRAY);
elem!(MacAddr8, oid::MACADDR8, oid::MACADDR8_ARRAY);
elem!(Point, oid::POINT, oid::POINT_ARRAY);
elem!(Line, oid::LINE, oid::LINE_ARRAY);
elem!(LineSegment, oid::LSEG, oid::LSEG_ARRAY);
elem!(PgBox, oid::BOX, oid::BOX_ARRAY);
elem!(Circle, oid::CIRCLE, oid::CIRCLE_ARRAY);
impl<T: ArrayElem> ArrayElem for Option<T> {
    const ELEM: Oid = T::ELEM;
    const ARRAY: Oid = T::ARRAY;
}

fn array_elem_of(ty: Oid) -> Option<Oid> {
    use oid::*;
    Some(match ty {
        BOOL_ARRAY => BOOL,
        BYTEA_ARRAY => BYTEA,
        INT2_ARRAY => INT2,
        INT4_ARRAY => INT4,
        INT8_ARRAY => INT8,
        OID_ARRAY => OID,
        FLOAT4_ARRAY => FLOAT4,
        FLOAT8_ARRAY => FLOAT8,
        NUMERIC_ARRAY => NUMERIC,
        TEXT_ARRAY => TEXT,
        VARCHAR_ARRAY => VARCHAR,
        BPCHAR_ARRAY => BPCHAR,
        NAME_ARRAY => NAME,
        CHAR_ARRAY => CHAR,
        JSON_ARRAY => JSON,
        JSONB_ARRAY => JSONB,
        UUID_ARRAY => UUID,
        DATE_ARRAY => DATE,
        TIME_ARRAY => TIME,
        TIMETZ_ARRAY => TIMETZ,
        TIMESTAMP_ARRAY => TIMESTAMP,
        TIMESTAMPTZ_ARRAY => TIMESTAMPTZ,
        INTERVAL_ARRAY => INTERVAL,
        INET_ARRAY => INET,
        CIDR_ARRAY => CIDR,
        MACADDR_ARRAY => MACADDR,
        MACADDR8_ARRAY => MACADDR8,
        POINT_ARRAY => POINT,
        LINE_ARRAY => LINE,
        LSEG_ARRAY => LSEG,
        BOX_ARRAY => BOX,
        PATH_ARRAY => PATH,
        POLYGON_ARRAY => POLYGON,
        CIRCLE_ARRAY => CIRCLE,
        INT4RANGE_ARRAY => INT4RANGE,
        INT8RANGE_ARRAY => INT8RANGE,
        NUMRANGE_ARRAY => NUMRANGE,
        TSRANGE_ARRAY => TSRANGE,
        TSTZRANGE_ARRAY => TSTZRANGE,
        DATERANGE_ARRAY => DATERANGE,
        _ => return None,
    })
}

impl<T: ToSql + ArrayElem> ToSql for [T] {
    fn type_oid(&self) -> Oid {
        T::ARRAY
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        let n = i32::try_from(self.len()).map_err(|_| bad::<&[T]>(ty, "too many elements"))?;
        if let Some(range) = range::multirange_range_of(ty) {
            // A multirange: its ranges, each with its length.
            out.put_i32(n);
            for v in self {
                let at = out.reserve_len();
                match v.to_sql(range, out)? {
                    IsNull::No(Format::Binary) => {
                        let len = (out.len() - at - 4) as i32;
                        out.set_i32_at(at, len);
                    }
                    _ => return Err(bad::<&[T]>(ty, "a multirange holds ranges, none NULL")),
                }
            }
            return Ok(IsNull::No(Format::Binary));
        }
        let elem = match ty {
            0 => T::ELEM,
            t => array_elem_of(t).ok_or_else(|| wrong::<&[T]>(t))?,
        };
        out.put_i32(1); // dimensions
        let flags_at = out.len();
        out.put_i32(0); // has nulls
        out.put_i32(elem as i32);
        out.put_i32(n);
        out.put_i32(1); // lower bound
        let mut nulls = false;
        for v in self {
            let at = out.reserve_len();
            match v.to_sql(elem, out)? {
                IsNull::Yes => {
                    nulls = true;
                    out.set_i32_at(at, -1i32);
                }
                IsNull::No(Format::Binary) => {
                    let len = (out.len() - at - 4) as i32;
                    out.set_i32_at(at, len);
                }
                IsNull::No(Format::Text) => {
                    return Err(bad::<&[T]>(ty, "element has no binary form for the array's type"));
                }
            }
        }
        if nulls {
            out.set_i32_at(flags_at, 1i32);
        }
        Ok(IsNull::No(Format::Binary))
    }
}

impl<T: ToSql + ArrayElem> ToSql for Vec<T> {
    fn type_oid(&self) -> Oid {
        T::ARRAY
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        self.as_slice().to_sql(ty, out)
    }
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Vec<T> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        if format != Format::Binary {
            return Err(wrong::<Vec<T>>(ty));
        }
        let malformed = || bad::<Vec<T>>(ty, "malformed array");
        let mut r = dbio_core::buf::Reader::new(raw);
        if let Some(range) = range::multirange_range_of(ty) {
            let n = usize::try_from(r.i32().ok_or_else(malformed)?).map_err(|_| malformed())?;
            let mut v = Vec::with_capacity(n.min(r.rest().len() / 5));
            for _ in 0..n {
                let len = usize::try_from(r.i32().ok_or_else(malformed)?).map_err(|_| malformed())?;
                v.push(T::from_sql(range, Format::Binary, r.bytes(len).ok_or_else(malformed)?)?);
            }
            return Ok(v);
        }
        let elem = array_elem_of(ty).ok_or_else(|| wrong::<Vec<T>>(ty))?;
        let dims = r.i32().ok_or_else(malformed)?;
        let _flags = r.i32().ok_or_else(malformed)?;
        let _elem = r.u32().ok_or_else(malformed)?;
        if dims == 0 {
            return Ok(Vec::new());
        }
        if dims != 1 {
            return Err(bad::<Vec<T>>(ty, "only one-dimensional arrays decode into a Vec: read an Array"));
        }
        let n = r.i32().ok_or_else(malformed)?;
        let _lbound = r.i32().ok_or_else(malformed)?;
        // Never trust a count for an allocation larger than the bytes could hold.
        let n = usize::try_from(n).map_err(|_| malformed())?;
        let mut v = Vec::with_capacity(n.min(r.rest().len() / 4));
        for _ in 0..n {
            let len = r.i32().ok_or_else(malformed)?;
            if len < 0 {
                v.push(T::from_null(elem)?);
            } else {
                v.push(T::from_sql(elem, Format::Binary, r.bytes(len as usize).ok_or_else(malformed)?)?);
            }
        }
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric(ndigits: &[u16], weight: i16, sign: u16, dscale: i16) -> Vec<u8> {
        let mut v = Vec::new();
        v.put_i16(ndigits.len() as i16);
        v.put_i16(weight);
        v.put_i16(sign as i16);
        v.put_i16(dscale);
        for d in ndigits {
            v.put_i16(*d as i16);
        }
        v
    }

    fn ntext(raw: &[u8]) -> String {
        let mut v = Vec::new();
        numeric_text(raw, &mut v).unwrap();
        String::from_utf8(v).unwrap()
    }

    #[test]
    fn numerics() {
        assert_eq!(ntext(&numeric(&[1, 5000], 0, 0, 1)), "1.5");
        assert_eq!(ntext(&numeric(&[12, 3456, 7800], 1, NUMERIC_NEG, 4)), "-123456.7800");
        assert_eq!(ntext(&numeric(&[5], -1, 0, 4)), "0.0005");
        assert_eq!(ntext(&numeric(&[], 0, 0, 2)), "0.00");
        assert_eq!(ntext(&numeric(&[1], 2, 0, 0)), "100000000");
        assert_eq!(numeric_to_f64(&numeric(&[1, 5000], 0, 0, 1)), Some(1.5));
        assert!(numeric_to_f64(&numeric(&[], 0, NUMERIC_NAN, 0)).unwrap().is_nan());
        assert!(numeric_text(&numeric(&[10000], 0, 0, 0), &mut Vec::new()).is_none());
        assert!(numeric_text(&[0, 1], &mut Vec::new()).is_none());
    }

    #[test]
    fn ints_check_range() {
        let mut out = Vec::new();
        assert!(70000i64.to_sql(oid::INT2, &mut out).is_err());
        assert_eq!(7i64.to_sql(oid::INT4, &mut out).unwrap(), IsNull::No(Format::Binary));
        assert_eq!(out, 7i32.to_be_bytes());
        assert!(i16::from_sql(oid::INT8, Format::Binary, &70000i64.to_be_bytes()).is_err());
        assert_eq!(i64::from_sql(oid::INT2, Format::Binary, &5i16.to_be_bytes()).unwrap(), 5);
        assert!(i64::from_sql(oid::INT8, Format::Binary, &[1, 2]).is_err());
        out.clear();
        write_int_text(&mut out, i64::MIN);
        assert_eq!(out, i64::MIN.to_string().as_bytes());
    }

    #[test]
    fn arrays_round_trip() {
        let mut out = Vec::new();
        vec![Some(1i64), None, Some(3)].to_sql(oid::INT8_ARRAY, &mut out).unwrap();
        let back: Vec<Option<i64>> = Vec::from_sql(oid::INT8_ARRAY, Format::Binary, &out).unwrap();
        assert_eq!(back, vec![Some(1), None, Some(3)]);
        assert!(Vec::<i64>::from_sql(oid::INT8_ARRAY, Format::Binary, &out).is_err());
        // A count far beyond the bytes is refused without allocating for it.
        let mut evil = Vec::new();
        for v in [1, 0, oid::INT8 as i32, i32::MAX, 1] {
            evil.put_i32(v);
        }
        assert!(Vec::<i64>::from_sql(oid::INT8_ARRAY, Format::Binary, &evil).is_err());
    }

    #[test]
    fn times() {
        let t = SystemTime::from_sql(oid::TIMESTAMPTZ, Format::Binary, &0i64.to_be_bytes()).unwrap();
        assert_eq!(t.duration_since(UNIX_EPOCH).unwrap().as_secs(), 946_684_800);
        let mut out = Vec::new();
        t.to_sql(oid::TIMESTAMPTZ, &mut out).unwrap();
        assert_eq!(out, 0i64.to_be_bytes());
    }

    /// Every decoder of the richer types, fed broken bytes: an error or a
    /// value, never a panic.
    #[test]
    fn broken_values_never_panic() {
        use oid::*;
        let oids = [
            BOOL,
            INT2,
            INT4,
            INT8,
            OID,
            FLOAT4,
            FLOAT8,
            NUMERIC,
            BYTEA,
            UUID,
            JSONB,
            DATE,
            TIME,
            TIMETZ,
            TIMESTAMP,
            TIMESTAMPTZ,
            INTERVAL,
            INET,
            CIDR,
            MACADDR,
            MACADDR8,
            POINT,
            LINE,
            LSEG,
            BOX,
            PATH,
            POLYGON,
            CIRCLE,
            INT4RANGE,
            INT8RANGE,
            NUMRANGE,
            TSRANGE,
            TSTZRANGE,
            DATERANGE,
            INT4MULTIRANGE,
            NUMMULTIRANGE,
            DATEMULTIRANGE,
            INT4_ARRAY,
            TEXT_ARRAY,
            BOX_ARRAY,
            INT4RANGE_ARRAY,
            INET_ARRAY,
            NUMERIC_ARRAY,
        ];
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut raw = Vec::new();
        for round in 0..30_000usize {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            raw.clear();
            raw.extend((0..(seed % 48) as usize).map(|i| (seed.rotate_left(i as u32 * 7) & 0xff) as u8));
            // Plausible headers now and then, so decoding goes deeper.
            if round % 3 == 0 && raw.len() > 12 {
                raw[..4].copy_from_slice(&1i32.to_be_bytes());
                raw[8..12].copy_from_slice(&23u32.to_be_bytes());
            }
            let ty = oids[round % oids.len()];
            let f = Format::Binary;
            let _ = String::from_sql(ty, f, &raw);
            let _ = Inet::from_sql(ty, f, &raw);
            let _ = Interval::from_sql(ty, f, &raw);
            let _ = TimeTz::from_sql(ty, f, &raw);
            let _ = Duration::from_sql(ty, f, &raw);
            let _ = Circle::from_sql(ty, f, &raw);
            let _ = Points::from_sql(ty, f, &raw).map(|p| p.count());
            let _ = Range::<i32>::from_sql(ty, f, &raw);
            let _ = Range::<Numeric>::from_sql(ty, f, &raw);
            let _ = Multirange::<i32>::from_sql(ty, f, &raw).map(|m| m.count());
            let _ = Vec::<Range<i32>>::from_sql(ty, f, &raw);
            let _ = Array::<Option<i32>>::from_sql(ty, f, &raw).map(|a| a.count());
            let _ = Vec::<Option<String>>::from_sql(ty, f, &raw);
        }
    }

    #[test]
    fn numeric_binary_matches_text() {
        for (s, want) in [
            ("0", "0"),
            ("-0.00", "0.00"),
            ("12.5", "12.5"),
            ("-12.50", "-12.50"),
            ("0.0005", "0.0005"),
            ("1.5e3", "1500"),
            ("5e-6", "0.000005"),
            ("10000", "10000"),
            ("123456789.123456789", "123456789.123456789"),
            (".5", "0.5"),
            ("NaN", "NaN"),
            ("-Infinity", "-Infinity"),
        ] {
            let mut b = Vec::new();
            numeric_binary(s, &mut b).unwrap();
            assert_eq!(ntext(&b), want, "{s}");
        }
        for bad in ["", "x", "1.2.3", "e5", "1e", "--1", "1e5000"] {
            assert!(numeric_binary(bad, &mut Vec::new()).is_none(), "{bad}");
        }
    }
}
