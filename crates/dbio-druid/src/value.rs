//! Values: the cells of a result, read in place, and the parameters a
//! query is sent with.

use crate::error::{Error, Result};
use std::fmt;
use std::io::Write as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A cell of a result, borrowing the row it came in.
///
/// `BIGINT`, `INTEGER`, `SMALLINT` and `TINYINT` are [`Value::Int`];
/// `DOUBLE`, `FLOAT`, `REAL` and `DECIMAL` [`Value::Double`]; `BOOLEAN`
/// [`Value::Bool`]; `TIMESTAMP` and `DATE` [`Value::Timestamp`]; `VARCHAR`
/// and `CHAR` [`Value::Str`]; arrays and complex types, such as
/// `COMPLEX<json>`, [`Value::Json`], their JSON as Druid wrote it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// NULL.
    Null,
    /// A `BOOLEAN`.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A `DOUBLE`, `FLOAT`, `REAL` or `DECIMAL`.
    Double(f64),
    /// Text.
    Str(&'a str),
    /// A `TIMESTAMP` or `DATE`.
    Timestamp(Timestamp),
    /// An array, or a value of a complex type, as JSON.
    Json(&'a str),
}

impl Value<'_> {
    /// The value's kind, for errors.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::Null => "NULL",
            Value::Bool(_) => "BOOLEAN",
            Value::Int(_) => "BIGINT",
            Value::Double(_) => "DOUBLE",
            Value::Str(_) => "VARCHAR",
            Value::Timestamp(_) => "TIMESTAMP",
            Value::Json(_) => "JSON",
        }
    }

    /// Whether the value is NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

/// A type a cell converts to.
pub trait FromValue<'a>: Sized {
    /// Converts the value.
    fn from_value(v: Value<'a>) -> Result<Self>;
}

pub(crate) fn mismatch<T>(v: &Value<'_>, rust: &'static str) -> Result<T> {
    if v.is_null() {
        return Err(Error::conversion("NULL", rust, "the value is NULL; take an Option"));
    }
    Err(Error::conversion(v.kind(), rust, "the types do not match"))
}

impl<'a> FromValue<'a> for Value<'a> {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

impl FromValue<'_> for bool {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Bool(b) => Ok(b),
            Value::Int(n) => Ok(n != 0),
            v => mismatch(&v, "bool"),
        }
    }
}

macro_rules! from_int {
    ($($t:ty),*) => {$(
        impl FromValue<'_> for $t {
            #[inline]
            fn from_value(v: Value<'_>) -> Result<Self> {
                match v {
                    Value::Int(n) => <$t>::try_from(n)
                        .map_err(|_| Error::conversion("BIGINT", stringify!($t), "out of range")),
                    v => mismatch(&v, stringify!($t)),
                }
            }
        }
    )*};
}
from_int!(i8, i16, i32, u8, u16, u32, u64, isize, usize);

impl FromValue<'_> for i64 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Int(n) => Ok(n),
            v => mismatch(&v, "i64"),
        }
    }
}

impl FromValue<'_> for f64 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Double(f) => Ok(f),
            Value::Int(n) => Ok(n as f64),
            v => mismatch(&v, "f64"),
        }
    }
}

impl FromValue<'_> for f32 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        f64::from_value(v).map(|f| f as f32)
    }
}

impl<'a> FromValue<'a> for &'a str {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Str(s) | Value::Json(s) => Ok(s),
            v => mismatch(&v, "&str"),
        }
    }
}

impl FromValue<'_> for String {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&str>::from_value(v).map(str::to_owned)
    }
}

impl FromValue<'_> for Timestamp {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Timestamp(t) => Ok(t),
            v => mismatch(&v, "Timestamp"),
        }
    }
}

impl FromValue<'_> for SystemTime {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        Timestamp::from_value(v).map(Timestamp::to_system_time)
    }
}

// ---- timestamps -----------------------------------------------------------------

/// A `TIMESTAMP` or `DATE`: milliseconds since 1970-01-01 UTC, Druid's
/// precision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// Milliseconds since the epoch.
    pub millis: i64,
}

const MS_PER_DAY: i64 = 86_400_000;

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The date of a number of days since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// The number in the ASCII digits of `b`.
fn digits(b: &[u8]) -> Option<i64> {
    if b.is_empty() || b.len() > 9 {
        return None;
    }
    b.iter().try_fold(0i64, |a, &c| c.is_ascii_digit().then(|| a * 10 + i64::from(c - b'0')))
}

impl Timestamp {
    /// The timestamp `millis` milliseconds after the epoch.
    pub const fn from_millis(millis: i64) -> Self {
        Timestamp { millis }
    }

    /// The timestamp of a date and time in UTC; `None` if it is not one.
    pub fn from_utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32, milli: u32) -> Option<Self> {
        if !(1..=12).contains(&month) || day == 0 || day > 31 || hour > 23 || minute > 59 || second > 59 || milli > 999
        {
            return None;
        }
        let days = days_from_civil(i64::from(year), i64::from(month), i64::from(day));
        // A day past the month's end, such as February 30th, is refused.
        if civil_from_days(days).2 != day {
            return None;
        }
        let ms = days * MS_PER_DAY
            + i64::from(hour) * 3_600_000
            + i64::from(minute) * 60_000
            + i64::from(second) * 1000
            + i64::from(milli);
        Some(Timestamp { millis: ms })
    }

    /// The date and time in UTC: year, month, day, hour, minute, second and
    /// millisecond.
    pub fn to_utc(self) -> (i64, u32, u32, u32, u32, u32, u32) {
        let days = self.millis.div_euclid(MS_PER_DAY);
        let ms = self.millis.rem_euclid(MS_PER_DAY) as u32;
        let (y, m, d) = civil_from_days(days);
        (y, m, d, ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000)
    }

    /// The timestamp as a [`SystemTime`].
    pub fn to_system_time(self) -> SystemTime {
        let d = Duration::from_millis(self.millis.unsigned_abs());
        if self.millis >= 0 { UNIX_EPOCH + d } else { UNIX_EPOCH - d }
    }

    /// The timestamp of a [`SystemTime`], to the millisecond.
    pub fn from_system_time(t: SystemTime) -> Self {
        let ms = match t.duration_since(UNIX_EPOCH) {
            Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
            Err(e) => i64::try_from(e.duration().as_millis()).map_or(i64::MIN, |n| -n),
        };
        Timestamp { millis: ms }
    }

    /// Parses ISO 8601 as Druid writes it: `2026-01-02T03:04:05.678Z`, or
    /// with an offset such as `-08:00`, or a date alone.
    pub fn parse(s: &str) -> Option<Self> {
        let b = s.as_bytes();
        let (year, rest) = match b.first() {
            Some(b'-') => {
                let end = 1 + b.get(1..)?.iter().position(|&c| c == b'-')?;
                (-digits(b.get(1..end)?)?, b.get(end..)?)
            }
            _ => {
                let end = b.iter().position(|&c| c == b'-')?;
                (digits(b.get(..end)?)?, b.get(end..)?)
            }
        };
        let num = |r: &[u8], at: usize| digits(r.get(at..at + 2)?);
        if rest.first() != Some(&b'-') || rest.get(3) != Some(&b'-') {
            return None;
        }
        let (month, day) = (num(rest, 1)?, num(rest, 4)?);
        let mut t = rest.get(6..)?;
        let (mut h, mut mi, mut sec, mut ms, mut offset) = (0, 0, 0, 0i64, 0i64);
        if let Some(time) = t.strip_prefix(b"T").or_else(|| t.strip_prefix(b" ")) {
            if time.get(2) != Some(&b':') {
                return None;
            }
            h = num(time, 0)?;
            mi = num(time, 3)?;
            t = time.get(5..)?;
            if let Some(s) = t.strip_prefix(b":") {
                sec = num(s, 0)?;
                t = s.get(2..)?;
                if let Some(frac) = t.strip_prefix(b".") {
                    let n = frac.iter().take_while(|c| c.is_ascii_digit()).count();
                    if n == 0 {
                        return None;
                    }
                    for (i, &c) in frac.iter().take(n).enumerate() {
                        if i < 3 {
                            ms = ms * 10 + i64::from(c - b'0');
                        }
                    }
                    for _ in n..3 {
                        ms *= 10;
                    }
                    t = frac.get(n..)?;
                }
            }
            match t.first() {
                Some(b'Z') if t.len() == 1 => {}
                Some(&sign @ (b'+' | b'-')) => {
                    let o = t.get(1..)?;
                    let (oh, om) = match o.len() {
                        5 if o.get(2) == Some(&b':') => (num(o, 0)?, num(o, 3)?),
                        4 => (num(o, 0)?, num(o, 2)?),
                        2 => (num(o, 0)?, 0),
                        _ => return None,
                    };
                    offset = (oh * 60 + om) * 60_000;
                    if sign == b'-' {
                        offset = -offset;
                    }
                }
                None => {}
                _ => return None,
            }
        } else if !t.is_empty() {
            return None;
        }
        let y = i32::try_from(year).ok()?;
        let at = Timestamp::from_utc(y, month as u32, day as u32, h as u32, mi as u32, sec as u32, ms as u32)?;
        Some(Timestamp { millis: at.millis.checked_sub(offset)? })
    }
}

impl fmt::Display for Timestamp {
    /// ISO 8601 in UTC, as Druid writes it: `2026-01-02T03:04:05.678Z`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (y, m, d, h, mi, s, ms) = self.to_utc();
        write!(f, "{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{ms:03}Z")
    }
}

// ---- parameters -----------------------------------------------------------------

/// Appends `s` as a JSON string, quoted and escaped.
pub(crate) fn json_string(out: &mut Vec<u8>, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    let b = s.as_bytes();
    let mut start = 0;
    for (i, &c) in b.iter().enumerate() {
        let esc: &[u8] = match c {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0..=0x1f => b"",
            _ => continue,
        };
        out.extend_from_slice(b.get(start..i).unwrap_or_default());
        if esc.is_empty() {
            out.extend_from_slice(b"\\u00");
            out.push(HEX.get(usize::from(c >> 4)).copied().unwrap_or(b'0'));
            out.push(HEX.get(usize::from(c & 15)).copied().unwrap_or(b'0'));
        } else {
            out.extend_from_slice(esc);
        }
        start = i + 1;
    }
    out.extend_from_slice(b.get(start..).unwrap_or_default());
    out.push(b'"');
}

/// A value that can be sent as a query's parameter, written as Druid takes
/// it: `{"type": "BIGINT", "value": 1}`.
pub trait ToSql {
    /// Writes the parameter.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()>;
}

fn param(out: &mut Vec<u8>, ty: &str) {
    out.extend_from_slice(b"{\"type\":\"");
    out.extend_from_slice(ty.as_bytes());
    out.extend_from_slice(b"\",\"value\":");
}

impl<T: ToSql + ?Sized> ToSql for &T {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        (**self).write_sql(out)
    }
}

impl<T: ToSql> ToSql for Option<T> {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Some(v) => v.write_sql(out),
            None => {
                param(out, "VARCHAR");
                out.extend_from_slice(b"null}");
                Ok(())
            }
        }
    }
}

impl ToSql for bool {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        param(out, "BOOLEAN");
        out.extend_from_slice(if *self { b"true}" } else { b"false}" });
        Ok(())
    }
}

macro_rules! to_int {
    ($($t:ty),*) => {$(
        impl ToSql for $t {
            #[inline]
            fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
                let n = i64::try_from(*self).map_err(|_| Error::conversion("BIGINT", stringify!($t), "out of range"))?;
                param(out, "BIGINT");
                let _ = write!(out, "{n}}}");
                Ok(())
            }
        }
    )*};
}
to_int!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl ToSql for f64 {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        if !self.is_finite() {
            return Err(Error::conversion("DOUBLE", "f64", "NaN and infinities cannot be sent"));
        }
        param(out, "DOUBLE");
        let _ = write!(out, "{self:?}}}");
        Ok(())
    }
}

impl ToSql for f32 {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        f64::from(*self).write_sql(out)
    }
}

impl ToSql for str {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        param(out, "VARCHAR");
        json_string(out, self);
        out.push(b'}');
        Ok(())
    }
}

impl ToSql for String {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_str().write_sql(out)
    }
}

impl ToSql for Timestamp {
    /// A `TIMESTAMP`, sent as milliseconds since the epoch.
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        param(out, "TIMESTAMP");
        let _ = write!(out, "{}}}", self.millis);
        Ok(())
    }
}

impl ToSql for SystemTime {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        Timestamp::from_system_time(*self).write_sql(out)
    }
}

/// An element of an array parameter.
pub trait ArrayElem {
    /// Writes the element as JSON.
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()>;
}

impl ArrayElem for &str {
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        json_string(out, self);
        Ok(())
    }
}

impl ArrayElem for String {
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        json_string(out, self);
        Ok(())
    }
}

impl ArrayElem for i64 {
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        let _ = write!(out, "{self}");
        Ok(())
    }
}

impl ArrayElem for f64 {
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        if !self.is_finite() {
            return Err(Error::conversion("DOUBLE", "f64", "NaN and infinities cannot be sent"));
        }
        let _ = write!(out, "{self:?}");
        Ok(())
    }
}

impl<T: ArrayElem> ToSql for [T] {
    /// An `ARRAY`.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        param(out, "ARRAY");
        out.push(b'[');
        for (i, v) in self.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            v.write_json(out)?;
        }
        out.extend_from_slice(b"]}");
        Ok(())
    }
}

impl<T: ArrayElem> ToSql for Vec<T> {
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().write_sql(out)
    }
}

impl<T: ArrayElem, const N: usize> ToSql for [T; N] {
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().write_sql(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql<T: ToSql + ?Sized>(v: &T) -> String {
        let mut out = Vec::new();
        v.write_sql(&mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn params() {
        assert_eq!(sql(&1i32), r#"{"type":"BIGINT","value":1}"#);
        assert_eq!(sql("a\"\n\u{1}"), r#"{"type":"VARCHAR","value":"a\"\n\u0001"}"#);
        assert_eq!(sql(&1.5f64), r#"{"type":"DOUBLE","value":1.5}"#);
        assert_eq!(sql(&None::<i64>), r#"{"type":"VARCHAR","value":null}"#);
        assert_eq!(sql(&[1i64, 2]), r#"{"type":"ARRAY","value":[1,2]}"#);
        assert_eq!(sql(&["x"]), r#"{"type":"ARRAY","value":["x"]}"#);
        assert_eq!(sql(&Timestamp::from_millis(5)), r#"{"type":"TIMESTAMP","value":5}"#);
        assert!(u64::MAX.write_sql(&mut Vec::new()).is_err());
        assert!(f64::NAN.write_sql(&mut Vec::new()).is_err());
    }

    #[test]
    fn timestamps() {
        let t = Timestamp::parse("2026-01-02T03:04:05.678Z").unwrap();
        assert_eq!(t.to_string(), "2026-01-02T03:04:05.678Z");
        assert_eq!(Timestamp::parse("1970-01-01T00:00:00.000Z").unwrap().millis, 0);
        assert_eq!(Timestamp::parse("1969-12-31T16:00:00.000-08:00").unwrap().millis, 0);
        assert_eq!(Timestamp::parse("1970-01-01T05:30+05:30").unwrap().millis, 0);
        assert_eq!(Timestamp::parse("1970-01-02").unwrap().millis, MS_PER_DAY);
        assert_eq!(Timestamp::parse("1969-12-31T23:59:59.9999Z").unwrap().millis, -1);
        assert_eq!(Timestamp::parse("-0001-01-01T00:00:00Z").unwrap().to_utc().0, -1);
        for bad in ["", "2026", "2026-13-01", "2026-02-30", "2026-01-01T25:00Z", "2026-01-01X", "2026-01-01T00:00Zx"] {
            assert!(Timestamp::parse(bad).is_none(), "{bad}");
        }
        let t = Timestamp::from_millis(-1);
        assert_eq!(Timestamp::from_system_time(t.to_system_time()), t);
    }
}
