//! Conversions between Rust values and MySQL's wire formats.
//!
//! Statements with parameters run as prepared statements, whose rows come in
//! the binary format; statements without run as text queries, whose values
//! all come as text. Every conversion below reads both.
//!
//! | MySQL | Rust |
//! | :--- | :--- |
//! | `TINYINT` … `BIGINT`, `YEAR`, signed or `UNSIGNED` | `i8` … `i64`, `u8` … `u64` (checked narrowing), `bool` |
//! | `FLOAT`, `DOUBLE` | `f32`, `f64` |
//! | `DECIMAL` | [`Decimal`] (exact text), `f64`, `String` |
//! | `CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `SET`, `JSON` | `&str`, `String` |
//! | `BINARY`, `VARBINARY`, `BLOB`, `BIT` | `&[u8]`, `Vec<u8>` |
//! | `DATETIME`, `TIMESTAMP` | [`DateTime`], `SystemTime` (as UTC) |
//! | `DATE` | [`Date`] |
//! | `TIME` | [`Time`], `Duration` (non-negative) |
//! | NULL | `Option<T>` |

use crate::error::{Error, Result};
use crate::proto::put_lenenc_bytes;
use crate::row::Column;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The column and parameter type codes of the protocol.
#[allow(missing_docs)]
pub mod column_type {
    pub const DECIMAL: u8 = 0x00;
    pub const TINY: u8 = 0x01;
    pub const SHORT: u8 = 0x02;
    pub const LONG: u8 = 0x03;
    pub const FLOAT: u8 = 0x04;
    pub const DOUBLE: u8 = 0x05;
    pub const NULL: u8 = 0x06;
    pub const TIMESTAMP: u8 = 0x07;
    pub const LONGLONG: u8 = 0x08;
    pub const INT24: u8 = 0x09;
    pub const DATE: u8 = 0x0a;
    pub const TIME: u8 = 0x0b;
    pub const DATETIME: u8 = 0x0c;
    pub const YEAR: u8 = 0x0d;
    pub const NEWDATE: u8 = 0x0e;
    pub const VARCHAR: u8 = 0x0f;
    pub const BIT: u8 = 0x10;
    pub const VECTOR: u8 = 0xf2;
    pub const JSON: u8 = 0xf5;
    pub const NEWDECIMAL: u8 = 0xf6;
    pub const ENUM: u8 = 0xf7;
    pub const SET: u8 = 0xf8;
    pub const TINY_BLOB: u8 = 0xf9;
    pub const MEDIUM_BLOB: u8 = 0xfa;
    pub const LONG_BLOB: u8 = 0xfb;
    pub const BLOB: u8 = 0xfc;
    pub const VAR_STRING: u8 = 0xfd;
    pub const STRING: u8 = 0xfe;
    pub const GEOMETRY: u8 = 0xff;
}
use column_type as ct;

mod spatial;
pub use spatial::{Geometry, GeometryBuf, Vector, VectorRef};

/// The column flag that marks an integer column `UNSIGNED`.
pub const UNSIGNED_FLAG: u16 = 0x20;
/// The column flag that marks a binary string or BLOB.
pub const BINARY_FLAG: u16 = 0x80;

/// The format a row's values arrive in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// A text query's row: every value is its text.
    Text,
    /// A prepared statement's row: numbers and temporals in binary.
    Binary,
}

/// The type a parameter is sent as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParamType {
    /// The type code, from [`column_type`].
    pub code: u8,
    /// Whether an integer is unsigned.
    pub unsigned: bool,
}

impl ParamType {
    /// A signed or untyped parameter of type `code`.
    pub const fn new(code: u8) -> Self {
        Self { code, unsigned: false }
    }
}

/// A value that can be sent as a parameter.
///
/// `to_sql` writes the value in the binary protocol's format straight into
/// the connection's write buffer and returns the type it was written as, or
/// `None` for NULL, having written nothing. Sending a value never allocates.
pub trait ToSql {
    /// Writes the value.
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>>;
}

/// A value that can be read from a column.
///
/// `'a` is the lifetime of the row, so `&str` and `&[u8]` borrow the bytes
/// received and copy nothing.
pub trait FromSql<'a>: Sized {
    /// Decodes a non-NULL value of column `col`. In the binary format the
    /// bytes of a temporal are those after its length byte, and those of a
    /// string are its contents.
    fn from_sql(col: &Column, format: Format, raw: &'a [u8]) -> Result<Self>;
    /// Decodes NULL. Only `Option` accepts it.
    fn from_null(col: &Column) -> Result<Self> {
        Err(Error::conversion(col.column_type(), std::any::type_name::<Self>(), "NULL into a type that cannot hold it"))
    }
}

#[cold]
fn wrong<T>(col: &Column) -> Error {
    Error::conversion(col.column_type(), std::any::type_name::<T>(), "incompatible types")
}

#[cold]
fn bad<T>(col: &Column, reason: &'static str) -> Error {
    Error::conversion(col.column_type(), std::any::type_name::<T>(), reason)
}

/// Whether a column's binary value is a length-encoded string.
pub(crate) fn is_stringish(ty: u8) -> bool {
    !matches!(
        ty,
        ct::TINY
            | ct::SHORT
            | ct::YEAR
            | ct::INT24
            | ct::LONG
            | ct::LONGLONG
            | ct::FLOAT
            | ct::DOUBLE
            | ct::DATE
            | ct::NEWDATE
            | ct::DATETIME
            | ct::TIMESTAMP
            | ct::TIME
            | ct::NULL
    )
}

// ---- Option, references -------------------------------------------------

impl<T: ToSql> ToSql for Option<T> {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        match self {
            Some(v) => v.to_sql(out),
            None => Ok(None),
        }
    }
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Option<T> {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &'a [u8]) -> Result<Self> {
        T::from_sql(col, format, raw).map(Some)
    }
    #[inline]
    fn from_null(_: &Column) -> Result<Self> {
        Ok(None)
    }
}

impl<T: ToSql + ?Sized> ToSql for &T {
    #[inline(always)]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        (**self).to_sql(out)
    }
}

impl<T: ToSql + ?Sized> ToSql for Box<T> {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        (**self).to_sql(out)
    }
}

// ---- integers -----------------------------------------------------------

/// An integer column's value, widened.
#[inline(always)]
fn int_of<T>(col: &Column, format: Format, raw: &[u8]) -> Result<i128> {
    if format == Format::Text || is_stringish(col.ty) {
        return parse_int(raw).ok_or_else(|| wrong::<T>(col));
    }
    let unsigned = col.flags & UNSIGNED_FLAG != 0;
    Ok(match (col.ty, raw) {
        (ct::TINY, &[b]) => {
            if unsigned {
                b as i128
            } else {
                b as i8 as i128
            }
        }
        (ct::SHORT | ct::YEAR, &[a, b]) => {
            let v = [a, b];
            if unsigned { u16::from_le_bytes(v) as i128 } else { i16::from_le_bytes(v) as i128 }
        }
        (ct::INT24 | ct::LONG, &[a, b, c, d]) => {
            let v = [a, b, c, d];
            if unsigned { u32::from_le_bytes(v) as i128 } else { i32::from_le_bytes(v) as i128 }
        }
        (ct::LONGLONG, &[a, b, c, d, e, f, g, h]) => {
            let v = [a, b, c, d, e, f, g, h];
            if unsigned { u64::from_le_bytes(v) as i128 } else { i64::from_le_bytes(v) as i128 }
        }
        _ => return Err(wrong::<T>(col)),
    })
}

#[inline]
fn parse_int(raw: &[u8]) -> Option<i128> {
    let (neg, digits) = match raw.split_first()? {
        (b'-', r) => (true, r),
        (b'+', r) => (false, r),
        _ => (false, raw),
    };
    if digits.is_empty() || digits.len() > 20 {
        return None;
    }
    let mut v: i128 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        v = v * 10 + (d - b'0') as i128;
    }
    Some(if neg { -v } else { v })
}

macro_rules! int {
    ($t:ty, $unsigned:expr) => {
        impl ToSql for $t {
            #[inline(always)]
            fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
                out.extend_from_slice(&(*self as i64).to_le_bytes());
                Ok(Some(ParamType { code: ct::LONGLONG, unsigned: $unsigned }))
            }
        }
        impl FromSql<'_> for $t {
            #[inline]
            fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
                let v = int_of::<$t>(col, format, raw)?;
                <$t>::try_from(v).map_err(|_| bad::<$t>(col, "out of range"))
            }
        }
    };
}
int!(i8, false);
int!(i16, false);
int!(i32, false);
int!(i64, false);
int!(u8, true);
int!(u16, true);
int!(u32, true);
int!(u64, true);

impl ToSql for bool {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        out.push(*self as u8);
        Ok(Some(ParamType::new(ct::TINY)))
    }
}

impl FromSql<'_> for bool {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        if col.ty == ct::BIT && format == Format::Binary || col.ty == ct::BIT && matches!(raw, &[0 | 1]) {
            return Ok(raw.iter().any(|&b| b != 0));
        }
        Ok(int_of::<bool>(col, format, raw)? != 0)
    }
}

// ---- floats -------------------------------------------------------------

impl ToSql for f64 {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        out.extend_from_slice(&self.to_le_bytes());
        Ok(Some(ParamType::new(ct::DOUBLE)))
    }
}

impl ToSql for f32 {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        out.extend_from_slice(&self.to_le_bytes());
        Ok(Some(ParamType::new(ct::FLOAT)))
    }
}

fn parse_float<T: std::str::FromStr>(col: &Column, raw: &[u8]) -> Result<T> {
    std::str::from_utf8(raw).ok().and_then(|s| s.parse().ok()).ok_or_else(|| wrong::<T>(col))
}

impl FromSql<'_> for f64 {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        if format == Format::Binary {
            match (col.ty, raw.len()) {
                (ct::DOUBLE, 8) => return Ok(f64::from_le_bytes(raw.try_into().unwrap_or_default())),
                (ct::FLOAT, 4) => return Ok(f32::from_le_bytes(raw.try_into().unwrap_or_default()) as f64),
                (t, _) if !is_stringish(t) => return int_of::<f64>(col, format, raw).map(|v| v as f64),
                _ => {}
            }
        }
        parse_float(col, raw)
    }
}

impl FromSql<'_> for f32 {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, col.ty, raw.len()) {
            (Format::Binary, ct::FLOAT, 4) => Ok(f32::from_le_bytes(raw.try_into().unwrap_or_default())),
            (Format::Binary, ct::DOUBLE, _) => Err(bad::<f32>(col, "a DOUBLE does not fit an f32 exactly")),
            (Format::Binary, t, _) if !is_stringish(t) => Err(wrong::<f32>(col)),
            _ => parse_float(col, raw),
        }
    }
}

// ---- strings and bytes --------------------------------------------------

/// A `DECIMAL`, as the exact text the server sends and takes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Decimal(pub String);

impl ToSql for Decimal {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        put_lenenc_bytes(out, self.0.as_bytes());
        Ok(Some(ParamType::new(ct::NEWDECIMAL)))
    }
}

impl FromSql<'_> for Decimal {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        String::from_sql(col, format, raw).map(Decimal)
    }
}

impl ToSql for str {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        put_lenenc_bytes(out, self.as_bytes());
        Ok(Some(ParamType::new(ct::STRING)))
    }
}

impl ToSql for String {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        self.as_str().to_sql(out)
    }
}

impl<'a> FromSql<'a> for &'a str {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &'a [u8]) -> Result<Self> {
        if format == Format::Binary && !is_stringish(col.ty) {
            return Err(wrong::<&str>(col));
        }
        std::str::from_utf8(raw).map_err(|_| bad::<&str>(col, "not UTF-8"))
    }
}

impl FromSql<'_> for String {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        <&str>::from_sql(col, format, raw).map(str::to_owned)
    }
}

/// A parameter whose value went ahead with
/// [`send_long_data`](crate::Conn::send_long_data): the execute carries
/// only its type (a BLOB), and the server takes the bytes it was sent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LongData;

impl ToSql for LongData {
    #[inline]
    fn to_sql(&self, _: &mut Vec<u8>) -> Result<Option<ParamType>> {
        Ok(Some(ParamType::new(ct::BLOB)))
    }
}

impl ToSql for [u8] {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        put_lenenc_bytes(out, self);
        Ok(Some(ParamType::new(ct::BLOB)))
    }
}

impl ToSql for Vec<u8> {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        self.as_slice().to_sql(out)
    }
}

impl<const N: usize> ToSql for [u8; N] {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        self.as_slice().to_sql(out)
    }
}

impl<'a> FromSql<'a> for &'a [u8] {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &'a [u8]) -> Result<Self> {
        if format == Format::Binary && !is_stringish(col.ty) {
            return Err(wrong::<&[u8]>(col));
        }
        Ok(raw)
    }
}

impl FromSql<'_> for Vec<u8> {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        <&[u8]>::from_sql(col, format, raw).map(<[u8]>::to_vec)
    }
}

// ---- temporals ----------------------------------------------------------

/// A `DATE`. MySQL allows a zero date, `0000-00-00`, which this holds as it is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    /// 0–9999.
    pub year: u16,
    /// 1–12, or 0 in a zero date.
    pub month: u8,
    /// 1–31, or 0 in a zero date.
    pub day: u8,
}

/// A `DATETIME` or `TIMESTAMP`, with no time zone, to the microsecond.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    /// The date.
    pub date: Date,
    /// 0–23.
    pub hour: u8,
    /// 0–59.
    pub minute: u8,
    /// 0–59.
    pub second: u8,
    /// 0–999999.
    pub micros: u32,
}

/// A `TIME`: a signed span of up to 838:59:59.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time {
    /// Whether the span is negative.
    pub negative: bool,
    /// 0–838.
    pub hours: u32,
    /// 0–59.
    pub minutes: u8,
    /// 0–59.
    pub seconds: u8,
    /// 0–999999.
    pub micros: u32,
}

fn is_datetime(ty: u8) -> bool {
    matches!(ty, ct::DATETIME | ct::TIMESTAMP | ct::DATE | ct::NEWDATE)
}

fn digits(b: &[u8]) -> Option<u32> {
    if b.is_empty() || b.len() > 9 {
        return None;
    }
    b.iter().try_fold(0u32, |v, &d| d.is_ascii_digit().then(|| v * 10 + (d - b'0') as u32))
}

/// Parses `.ffffff`, of one to six digits, into microseconds.
fn fraction(b: &[u8]) -> Option<u32> {
    if b.is_empty() || b.len() > 6 {
        return None;
    }
    Some(digits(b)? * 10u32.pow(6 - b.len() as u32))
}

impl DateTime {
    fn parse_binary(raw: &[u8]) -> Option<Self> {
        let mut dt = DateTime::default();
        let (date, time, micros) = match *raw {
            [] => return Some(dt),
            [y0, y1, mo, d] => ([y0, y1, mo, d], None, None),
            [y0, y1, mo, d, h, mi, s] => ([y0, y1, mo, d], Some([h, mi, s]), None),
            [y0, y1, mo, d, h, mi, s, u0, u1, u2, u3] => ([y0, y1, mo, d], Some([h, mi, s]), Some([u0, u1, u2, u3])),
            _ => return None,
        };
        let [y0, y1, month, day] = date;
        dt.date = Date { year: u16::from_le_bytes([y0, y1]), month, day };
        if let Some([h, mi, s]) = time {
            (dt.hour, dt.minute, dt.second) = (h, mi, s);
        }
        if let Some(u) = micros {
            dt.micros = u32::from_le_bytes(u);
        }
        Some(dt)
    }

    /// `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS` or `YYYY-MM-DD HH:MM:SS.ffffff`.
    fn parse_text(raw: &[u8]) -> Option<Self> {
        let (&[y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1], t) = raw.split_first_chunk::<10>()? else {
            return None;
        };
        let mut dt = DateTime {
            date: Date {
                year: digits(&[y0, y1, y2, y3])? as u16,
                month: digits(&[m0, m1])? as u8,
                day: digits(&[d0, d1])? as u8,
            },
            ..Default::default()
        };
        if t.is_empty() {
            return Some(dt);
        }
        let (&[b' ' | b'T', h0, h1, b':', i0, i1, b':', s0, s1], rest) = t.split_first_chunk::<9>()? else {
            return None;
        };
        dt.hour = digits(&[h0, h1])? as u8;
        dt.minute = digits(&[i0, i1])? as u8;
        dt.second = digits(&[s0, s1])? as u8;
        match rest {
            [] => {}
            [b'.', f @ ..] => dt.micros = fraction(f)?,
            _ => return None,
        }
        Some(dt)
    }

    fn write(&self, out: &mut Vec<u8>) {
        let d = self.date;
        let n: u8 = if self.micros != 0 {
            11
        } else if self.hour != 0 || self.minute != 0 || self.second != 0 {
            7
        } else if d.year != 0 || d.month != 0 || d.day != 0 {
            4
        } else {
            0
        };
        out.push(n);
        if n == 0 {
            return;
        }
        out.extend_from_slice(&d.year.to_le_bytes());
        out.extend_from_slice(&[d.month, d.day]);
        if n >= 7 {
            out.extend_from_slice(&[self.hour, self.minute, self.second]);
        }
        if n == 11 {
            out.extend_from_slice(&self.micros.to_le_bytes());
        }
    }

    /// Microseconds since the Unix epoch, reading the value as UTC.
    pub fn unix_micros(&self) -> i64 {
        let days = days_from_civil(self.date.year as i64, self.date.month as i64, self.date.day as i64);
        ((days * 86_400 + self.hour as i64 * 3600 + self.minute as i64 * 60 + self.second as i64) * 1_000_000)
            + self.micros as i64
    }

    /// The UTC date and time `micros` microseconds after the Unix epoch.
    pub fn from_unix_micros(micros: i64) -> Self {
        let secs = micros.div_euclid(1_000_000);
        let days = secs.div_euclid(86_400);
        let rem = secs.rem_euclid(86_400);
        let (y, m, d) = civil_from_days(days);
        DateTime {
            date: Date { year: y as u16, month: m as u8, day: d as u8 },
            hour: (rem / 3600) as u8,
            minute: (rem % 3600 / 60) as u8,
            second: (rem % 60) as u8,
            micros: micros.rem_euclid(1_000_000) as u32,
        }
    }
}

// Howard Hinnant's algorithms for the proleptic Gregorian calendar.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

impl FromSql<'_> for DateTime {
    #[inline]
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        let v = match format {
            Format::Binary if is_datetime(col.ty) => DateTime::parse_binary(raw),
            Format::Binary if !is_stringish(col.ty) => return Err(wrong::<DateTime>(col)),
            _ => DateTime::parse_text(raw),
        };
        v.ok_or_else(|| bad::<DateTime>(col, "not a date and time"))
    }
}

impl ToSql for DateTime {
    #[inline]
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        self.write(out);
        Ok(Some(ParamType::new(ct::DATETIME)))
    }
}

impl FromSql<'_> for Date {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        let dt = DateTime::from_sql(col, format, raw)?;
        if (dt.hour, dt.minute, dt.second, dt.micros) != (0, 0, 0, 0) {
            return Err(bad::<Date>(col, "the value has a time of day"));
        }
        Ok(dt.date)
    }
}

impl ToSql for Date {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        DateTime { date: *self, ..Default::default() }.write(out);
        Ok(Some(ParamType::new(ct::DATE)))
    }
}

impl FromSql<'_> for SystemTime {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        let us = DateTime::from_sql(col, format, raw)?.unix_micros();
        let d = Duration::from_micros(us.unsigned_abs());
        Ok(if us >= 0 { UNIX_EPOCH + d } else { UNIX_EPOCH - d })
    }
}

impl ToSql for SystemTime {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        let us = match self.duration_since(UNIX_EPOCH) {
            Ok(d) => i64::try_from(d.as_micros()),
            Err(e) => i64::try_from(e.duration().as_micros()).map(|v| -v),
        }
        .map_err(|_| Error::conversion(ct::DATETIME, "SystemTime", "out of range"))?;
        DateTime::from_unix_micros(us).to_sql(out)
    }
}

impl Time {
    fn parse_binary(raw: &[u8]) -> Option<Self> {
        let (head, micros) = match *raw {
            [] => return Some(Time::default()),
            [n, d0, d1, d2, d3, h, m, s] => ([n, d0, d1, d2, d3, h, m, s], 0),
            [n, d0, d1, d2, d3, h, m, s, u0, u1, u2, u3] => {
                ([n, d0, d1, d2, d3, h, m, s], u32::from_le_bytes([u0, u1, u2, u3]))
            }
            _ => return None,
        };
        let [n, d0, d1, d2, d3, h, minutes, seconds] = head;
        let days = u32::from_le_bytes([d0, d1, d2, d3]);
        Some(Time { negative: n != 0, hours: days.checked_mul(24)?.checked_add(h as u32)?, minutes, seconds, micros })
    }

    /// `[-]H…H:MM:SS[.ffffff]`.
    fn parse_text(raw: &[u8]) -> Option<Self> {
        let (negative, r) = match raw.split_first()? {
            (b'-', r) => (true, r),
            _ => (false, raw),
        };
        let c1 = r.iter().position(|&b| b == b':')?;
        let (hours, rest) = r.split_at(c1);
        let (&[_, m0, m1, b':', s0, s1], tail) = rest.split_first_chunk::<6>()? else {
            return None;
        };
        let micros = match tail {
            [] => 0,
            [b'.', f @ ..] => fraction(f)?,
            _ => return None,
        };
        Some(Time {
            negative,
            hours: digits(hours)?,
            minutes: digits(&[m0, m1])? as u8,
            seconds: digits(&[s0, s1])? as u8,
            micros,
        })
    }

    /// The span as a signed number of microseconds.
    pub fn total_micros(&self) -> i64 {
        let v = ((self.hours as i64 * 60 + self.minutes as i64) * 60 + self.seconds as i64) * 1_000_000
            + self.micros as i64;
        if self.negative { -v } else { v }
    }
}

impl FromSql<'_> for Time {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        let v = match format {
            Format::Binary if col.ty == ct::TIME => Time::parse_binary(raw),
            Format::Binary if !is_stringish(col.ty) => return Err(wrong::<Time>(col)),
            _ => Time::parse_text(raw),
        };
        v.ok_or_else(|| bad::<Time>(col, "not a time"))
    }
}

impl ToSql for Time {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        let (days, hours) = (self.hours / 24, (self.hours % 24) as u8);
        let n: u8 = if self.micros != 0 {
            12
        } else if self.hours != 0 || self.minutes != 0 || self.seconds != 0 {
            8
        } else {
            0
        };
        out.push(n);
        if n != 0 {
            out.push(self.negative as u8);
            out.extend_from_slice(&days.to_le_bytes());
            out.extend_from_slice(&[hours, self.minutes, self.seconds]);
            if n == 12 {
                out.extend_from_slice(&self.micros.to_le_bytes());
            }
        }
        Ok(Some(ParamType::new(ct::TIME)))
    }
}

impl FromSql<'_> for Duration {
    fn from_sql(col: &Column, format: Format, raw: &[u8]) -> Result<Self> {
        let t = Time::from_sql(col, format, raw)?;
        if t.negative && t.total_micros() != 0 {
            return Err(bad::<Duration>(col, "a negative TIME"));
        }
        Ok(Duration::from_micros(t.total_micros().unsigned_abs()))
    }
}

impl ToSql for Duration {
    fn to_sql(&self, out: &mut Vec<u8>) -> Result<Option<ParamType>> {
        let s = self.as_secs();
        let hours = u32::try_from(s / 3600).map_err(|_| Error::conversion(ct::TIME, "Duration", "out of range"))?;
        Time {
            negative: false,
            hours,
            minutes: (s % 3600 / 60) as u8,
            seconds: (s % 60) as u8,
            micros: self.subsec_micros(),
        }
        .to_sql(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datetime_text_and_binary() {
        let dt = DateTime::parse_text(b"2024-02-29 13:14:15.5").unwrap();
        assert_eq!(dt.date, Date { year: 2024, month: 2, day: 29 });
        assert_eq!((dt.hour, dt.minute, dt.second, dt.micros), (13, 14, 15, 500_000));
        let mut out = Vec::new();
        dt.write(&mut out);
        assert_eq!(out[0], 11);
        assert_eq!(DateTime::parse_binary(&out[1..]), Some(dt));
        assert!(DateTime::parse_text(b"2024-02-29 13:14").is_none());
        assert_eq!(DateTime::from_unix_micros(dt.unix_micros()), dt);
        assert_eq!(DateTime::from_unix_micros(0).date, Date { year: 1970, month: 1, day: 1 });
        let before = DateTime::parse_text(b"1969-12-31 23:59:59.999999").unwrap();
        assert_eq!(before.unix_micros(), -1);
    }

    #[test]
    fn time_text_and_binary() {
        let t = Time::parse_text(b"-838:59:59.000001").unwrap();
        assert!(t.negative);
        assert_eq!((t.hours, t.minutes, t.seconds, t.micros), (838, 59, 59, 1));
        let mut out = Vec::new();
        t.to_sql(&mut out).unwrap();
        assert_eq!(Time::parse_binary(&out[1..]), Some(t));
    }

    #[test]
    fn ints() {
        assert_eq!(parse_int(b"-9223372036854775808"), Some(i64::MIN as i128));
        assert_eq!(parse_int(b"18446744073709551615"), Some(u64::MAX as i128));
        assert_eq!(parse_int(b"1x"), None);
        assert_eq!(parse_int(b""), None);
    }
}
