//! Values: the cells of a result, read in place, and the literals that
//! parameters are written as.

use crate::error::{Error, Result};
use std::fmt;
use std::io::Write as _;

/// A cell of a result, borrowing the page it came in.
///
/// The integer types are [`Value::Int`], `real` and `double`
/// [`Value::Double`], `varbinary` [`Value::Bytes`], `array`, `map` and
/// `row` [`Value::Json`] (their JSON, as the coordinator wrote it), and
/// everything else text: `varchar`, `char`, `decimal` (every digit kept),
/// `date`, `timestamp`, `time`, `uuid`, `json`, the intervals and the rest.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// NULL.
    Null,
    /// A `boolean`.
    Bool(bool),
    /// A `tinyint`, `smallint`, `integer` or `bigint`.
    Int(i64),
    /// A `real` or `double`.
    Double(f64),
    /// Text.
    Str(&'a str),
    /// A `varbinary`.
    Bytes(&'a [u8]),
    /// An `array`, `map` or `row`, or a value of a type this client does
    /// not know, as JSON.
    Json(&'a str),
}

impl Value<'_> {
    /// The value's kind, for errors.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::Null => "NULL",
            Value::Bool(_) => "boolean",
            Value::Int(_) => "an integer",
            Value::Double(_) => "double",
            Value::Str(_) => "varchar",
            Value::Bytes(_) => "varbinary",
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
                        .map_err(|_| Error::conversion("an integer", stringify!($t), "out of range")),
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
            // A decimal comes as text.
            Value::Str(s) => s.trim().parse().map_err(|_| Error::conversion("varchar", "f64", "not a number")),
            v => mismatch(&v, "f64"),
        }
    }
}

impl FromValue<'_> for f32 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Double(f) => Ok(f as f32),
            Value::Int(n) => Ok(n as f32),
            v => mismatch(&v, "f32"),
        }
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

impl<'a> FromValue<'a> for &'a [u8] {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Bytes(b) => Ok(b),
            Value::Str(s) => Ok(s.as_bytes()),
            v => mismatch(&v, "&[u8]"),
        }
    }
}

impl FromValue<'_> for Vec<u8> {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&[u8]>::from_value(v).map(<[u8]>::to_vec)
    }
}

// ---- dates and timestamps -------------------------------------------------------

/// A `date`: a day of the proleptic Gregorian calendar.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    /// The year, 1 to 9999.
    pub year: u16,
    /// The month, 1 to 12.
    pub month: u8,
    /// The day of the month, 1 to 31.
    pub day: u8,
}

/// A `timestamp`: a wall clock date and time, with no time zone, to the
/// nanosecond.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// The day.
    pub date: Date,
    /// The hour, 0 to 23.
    pub hour: u8,
    /// The minute, 0 to 59.
    pub minute: u8,
    /// The second, 0 to 59.
    pub second: u8,
    /// The nanosecond, 0 to 999,999,999.
    pub nanosecond: u32,
}

impl Date {
    /// A date, if it is one.
    pub fn new(year: u16, month: u8, day: u8) -> Option<Date> {
        let d = Date { year, month, day };
        d.valid().then_some(d)
    }

    fn valid(&self) -> bool {
        let leap = self.year.is_multiple_of(4) && (!self.year.is_multiple_of(100) || self.year.is_multiple_of(400));
        let days = match self.month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if leap => 29,
            2 => 28,
            _ => return false,
        };
        (1..=9999).contains(&self.year) && (1..=days).contains(&self.day)
    }

    /// Parses `YYYY-MM-DD`.
    pub fn parse(s: &str) -> Option<Date> {
        let b = s.as_bytes();
        if b.len() != 10 || b.get(4) != Some(&b'-') || b.get(7) != Some(&b'-') {
            return None;
        }
        let d = Date { year: digits(b, 0, 4)? as u16, month: digits(b, 5, 2)? as u8, day: digits(b, 8, 2)? as u8 };
        d.valid().then_some(d)
    }
}

impl Timestamp {
    /// Parses `YYYY-MM-DD HH:MM:SS`, with up to twelve digits of a
    /// second's fraction after a point, of which nine are kept.
    pub fn parse(s: &str) -> Option<Timestamp> {
        let b = s.as_bytes();
        let date = Date::parse(s.get(..10)?)?;
        if b.len() < 19 || b.get(10) != Some(&b' ') || b.get(13) != Some(&b':') || b.get(16) != Some(&b':') {
            return None;
        }
        let (hour, minute, second) = (digits(b, 11, 2)?, digits(b, 14, 2)?, digits(b, 17, 2)?);
        if hour > 23 || minute > 59 || second > 59 {
            return None;
        }
        let mut nanosecond = 0;
        if b.len() > 19 {
            let frac = b.get(20..)?;
            if b.get(19) != Some(&b'.') || frac.is_empty() || frac.len() > 12 {
                return None;
            }
            let kept = frac.len().min(9);
            if !frac.iter().all(u8::is_ascii_digit) {
                return None;
            }
            nanosecond = digits(frac, 0, kept)? * 10u32.pow(9 - kept as u32);
        }
        Some(Timestamp { date, hour: hour as u8, minute: minute as u8, second: second as u8, nanosecond })
    }
}

/// The number in `n` ASCII digits at `at`.
fn digits(b: &[u8], at: usize, n: usize) -> Option<u32> {
    b.get(at..at + n)?.iter().try_fold(0u32, |a, &c| c.is_ascii_digit().then(|| a * 10 + u32::from(c - b'0')))
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}-{:02}", self.year, self.month, self.day)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {:02}:{:02}:{:02}", self.date, self.hour, self.minute, self.second)?;
        if self.nanosecond != 0 {
            let mut n = self.nanosecond;
            let mut width = 9;
            while n.is_multiple_of(10) {
                n /= 10;
                width -= 1;
            }
            write!(f, ".{n:0width$}")?;
        }
        Ok(())
    }
}

impl FromValue<'_> for Date {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Str(s) => Date::parse(s).ok_or_else(|| Error::conversion("varchar", "Date", "not a date")),
            v => mismatch(&v, "Date"),
        }
    }
}

impl FromValue<'_> for Timestamp {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Str(s) => {
                Timestamp::parse(s).ok_or_else(|| Error::conversion("varchar", "Timestamp", "not a timestamp"))
            }
            v => mismatch(&v, "Timestamp"),
        }
    }
}

/// A `timestamp with time zone`: the wall clock in its zone, and the zone
/// as Trino names it, such as `America/Los_Angeles`, `UTC` or `+08:00`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimestampTz<'a> {
    /// The wall clock.
    pub timestamp: Timestamp,
    /// The zone.
    pub zone: &'a str,
}

impl<'a> FromValue<'a> for TimestampTz<'a> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        let bad = || Error::conversion("varchar", "TimestampTz", "not a timestamp with a zone");
        match v {
            Value::Str(s) => {
                let (at, zone) = s.rsplit_once(' ').ok_or_else(bad)?;
                Ok(TimestampTz { timestamp: Timestamp::parse(at).ok_or_else(bad)?, zone })
            }
            v => mismatch(&v, "TimestampTz"),
        }
    }
}

// ---- literals --------------------------------------------------------------------

/// A decimal number written as text, such as `-12.50`, sent as a `DECIMAL`
/// literal with every digit kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decimal<'a>(pub &'a str);

/// A value that a parameter is written as. Parameters are sent with the
/// query, prepared in its request's headers and run with
/// `EXECUTE ... USING`, each written as a SQL literal.
pub trait ToSql {
    /// Writes the value as a Trino literal.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()>;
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
                out.extend_from_slice(b"NULL");
                Ok(())
            }
        }
    }
}

impl ToSql for bool {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(if *self { b"TRUE" } else { b"FALSE" });
        Ok(())
    }
}

/// Writes an integer's digits, with a minus sign if `neg`.
#[inline]
fn write_int(out: &mut Vec<u8>, neg: bool, n: u64) {
    if neg {
        out.push(b'-');
    }
    let mut d = [0u8; 20];
    let mut i = d.len();
    let mut n = n;
    loop {
        i -= 1;
        if let Some(c) = d.get_mut(i) {
            *c = b'0' + (n % 10) as u8;
        }
        n /= 10;
        if n == 0 || i == 0 {
            break;
        }
    }
    out.extend_from_slice(d.get(i..).unwrap_or_default());
}

macro_rules! to_sql_signed {
    ($($t:ty),*) => {$(
        impl ToSql for $t {
            #[inline]
            fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
                let n = *self as i64;
                if n == i64::MIN {
                    // Its magnitude is not a bigint.
                    out.extend_from_slice(b"BIGINT '-9223372036854775808'");
                } else {
                    write_int(out, n < 0, n.unsigned_abs());
                }
                Ok(())
            }
        }
    )*};
}
to_sql_signed!(i8, i16, i32, i64, isize);

macro_rules! to_sql_unsigned {
    ($($t:ty),*) => {$(
        impl ToSql for $t {
            #[inline]
            fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
                let n = *self as u64;
                if n > i64::MAX as u64 {
                    // Past a bigint: a decimal.
                    out.extend_from_slice(b"DECIMAL '");
                    write_int(out, false, n);
                    out.push(b'\'');
                } else {
                    write_int(out, false, n);
                }
                Ok(())
            }
        }
    )*};
}
to_sql_unsigned!(u8, u16, u32, u64, usize);

/// Writes a double: `DOUBLE '...'` with its shortest form that reads back
/// the same; NaN and the infinities as functions.
fn write_float(out: &mut Vec<u8>, f: f64, debug: fmt::Arguments<'_>) -> Result<()> {
    if f.is_nan() {
        out.extend_from_slice(b"nan()");
    } else if f.is_infinite() {
        out.extend_from_slice(if f > 0.0 { b"infinity()" } else { b"-infinity()" });
    } else {
        out.extend_from_slice(b"DOUBLE '");
        out.write_fmt(debug).map_err(|_| Error::Usage("a float that cannot be written"))?;
        out.push(b'\'');
    }
    Ok(())
}

impl ToSql for f64 {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        write_float(out, *self, format_args!("{self:?}"))
    }
}

impl ToSql for f32 {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        write_float(out, f64::from(*self), format_args!("{self:?}"))
    }
}

impl ToSql for str {
    /// A varchar literal. Trino's strings have no escapes but a doubled
    /// quote, so this is all that keeps a value a value.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        out.reserve(self.len() + 2);
        out.push(b'\'');
        for (i, part) in self.split('\'').enumerate() {
            if i > 0 {
                out.extend_from_slice(b"''");
            }
            out.extend_from_slice(part.as_bytes());
        }
        out.push(b'\'');
        Ok(())
    }
}

impl ToSql for String {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_str().write_sql(out)
    }
}

impl ToSql for [u8] {
    /// A varbinary literal, `X'...'`.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.reserve(self.len() * 2 + 3);
        out.extend_from_slice(b"X'");
        for &c in self {
            out.push(HEX.get((c >> 4) as usize).copied().unwrap_or_default());
            out.push(HEX.get((c & 15) as usize).copied().unwrap_or_default());
        }
        out.push(b'\'');
        Ok(())
    }
}

impl ToSql for Vec<u8> {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().write_sql(out)
    }
}

impl<const N: usize> ToSql for [u8; N] {
    #[inline]
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().write_sql(out)
    }
}

impl ToSql for Decimal<'_> {
    /// `DECIMAL '...'`, the text checked to be a decimal number.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        let s = self.0.strip_prefix(['-', '+']).unwrap_or(self.0);
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        if (whole.is_empty() && frac.is_empty()) || !whole.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit()) {
            return Err(Error::conversion("decimal", "Decimal", "not a decimal number"));
        }
        out.extend_from_slice(b"DECIMAL '");
        out.extend_from_slice(self.0.as_bytes());
        out.push(b'\'');
        Ok(())
    }
}

impl ToSql for Date {
    /// `DATE 'YYYY-MM-DD'`.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        if !self.valid() {
            return Err(Error::conversion("date", "Date", "not a date"));
        }
        write!(out, "DATE '{self}'").map_err(|_| Error::Usage("a date that cannot be written"))
    }
}

impl ToSql for Timestamp {
    /// `TIMESTAMP 'YYYY-MM-DD HH:MM:SS.fffffffff'`.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        if !self.date.valid() || self.hour > 23 || self.minute > 59 || self.second > 59 || self.nanosecond > 999_999_999
        {
            return Err(Error::conversion("timestamp", "Timestamp", "not a timestamp"));
        }
        write!(out, "TIMESTAMP '{self}'").map_err(|_| Error::Usage("a timestamp that cannot be written"))
    }
}

impl ToSql for TimestampTz<'_> {
    /// `TIMESTAMP 'YYYY-MM-DD HH:MM:SS.fffffffff zone'`.
    fn write_sql(&self, out: &mut Vec<u8>) -> Result<()> {
        let t = &self.timestamp;
        if !t.date.valid() || t.hour > 23 || t.minute > 59 || t.second > 59 || t.nanosecond > 999_999_999 {
            return Err(Error::conversion("timestamp", "TimestampTz", "not a timestamp"));
        }
        if self.zone.is_empty() || self.zone.contains(['\'', ' ']) {
            return Err(Error::conversion("timestamp", "TimestampTz", "not a zone"));
        }
        write!(out, "TIMESTAMP '{t} {}'", self.zone).map_err(|_| Error::Usage("a timestamp that cannot be written"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lit<T: ToSql + ?Sized>(v: &T) -> String {
        let mut b = Vec::new();
        v.write_sql(&mut b).unwrap();
        String::from_utf8(b).unwrap()
    }

    #[test]
    fn literals() {
        assert_eq!(lit(&true), "TRUE");
        assert_eq!(lit(&0i32), "0");
        assert_eq!(lit(&-5i8), "-5");
        assert_eq!(lit(&i64::MIN), "BIGINT '-9223372036854775808'");
        assert_eq!(lit(&u64::MAX), "DECIMAL '18446744073709551615'");
        assert_eq!(lit(&1.0f64), "DOUBLE '1.0'");
        assert_eq!(lit(&-0.5f64), "DOUBLE '-0.5'");
        assert_eq!(lit(&0.1f32), "DOUBLE '0.1'");
        assert_eq!(lit(&f64::NAN), "nan()");
        assert_eq!(lit(&f64::NEG_INFINITY), "-infinity()");
        assert_eq!(lit("it's a\\b"), r"'it''s a\b'");
        assert_eq!(lit(&[0u8, 0xab][..]), "X'00ab'");
        assert_eq!(lit(&None::<i32>), "NULL");
        assert_eq!(lit(&Decimal("-12.50")), "DECIMAL '-12.50'");
        assert!(Decimal("1e5").write_sql(&mut Vec::new()).is_err());
        assert!(Decimal("-").write_sql(&mut Vec::new()).is_err());
        assert_eq!(lit(&Date::new(2024, 2, 29).unwrap()), "DATE '2024-02-29'");
        let t = Timestamp::parse("2024-01-02 03:04:05.12").unwrap();
        assert_eq!(t.nanosecond, 120_000_000);
        assert_eq!(lit(&t), "TIMESTAMP '2024-01-02 03:04:05.12'");
        assert_eq!(lit(&TimestampTz { timestamp: t, zone: "UTC" }), "TIMESTAMP '2024-01-02 03:04:05.12 UTC'");
    }

    #[test]
    fn parsing() {
        assert_eq!(Date::parse("2023-02-29"), None);
        assert_eq!(Date::parse("2023-2-1"), None);
        assert!(Timestamp::parse("2024-01-02 03:04:05").is_some());
        assert_eq!(Timestamp::parse("2024-01-02 03:04:05.123456789123").unwrap().nanosecond, 123_456_789);
        for bad in [
            "2024-01-02 24:00:00",
            "2024-01-02T03:04:05",
            "2024-01-02 03:04:05.",
            "2024-01-02 03:04:05.1234567890123",
            "2024-01-02 03:04:05.1234567890x",
            "x",
        ] {
            assert_eq!(Timestamp::parse(bad), None, "{bad}");
        }
        let tz = TimestampTz::from_value(Value::Str("2001-08-22 03:04:05.321 America/Los_Angeles")).unwrap();
        assert_eq!((tz.timestamp.second, tz.zone), (5, "America/Los_Angeles"));
        assert!(i8::from_value(Value::Int(300)).is_err());
        assert_eq!(Option::<i64>::from_value(Value::Null).unwrap(), None);
        assert!(i64::from_value(Value::Null).is_err());
    }
}
