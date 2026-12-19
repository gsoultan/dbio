//! A row event's values: their types, their sizes, and how they read.
//!
//! Values are read in place from the event. Those with a text form that is
//! not their bytes (DECIMAL, the temporals, JSON, SET) are small views that
//! print it with `Display`, so reading a row allocates nothing.

use crate::error::{Error, Result};
use std::fmt::{self, Write as _};

/// Column type codes as the binary log writes them.
#[allow(missing_docs)]
pub mod ty {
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
    pub const TIMESTAMP2: u8 = 0x11;
    pub const DATETIME2: u8 = 0x12;
    pub const TIME2: u8 = 0x13;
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

/// How many bytes of a table map's metadata a column of type `t` takes.
pub(crate) fn meta_len(t: u8) -> usize {
    use ty::*;
    match t {
        FLOAT | DOUBLE | BLOB | TINY_BLOB | MEDIUM_BLOB | LONG_BLOB | GEOMETRY | JSON | VECTOR | TIMESTAMP2
        | DATETIME2 | TIME2 => 1,
        VARCHAR | VAR_STRING | BIT | NEWDECIMAL | STRING | ENUM | SET => 2,
        _ => 0,
    }
}

/// Whether the signedness metadata has a bit for type `t`.
pub(crate) fn numeric(t: u8) -> bool {
    use ty::*;
    matches!(t, TINY | SHORT | INT24 | LONG | LONGLONG | FLOAT | DOUBLE | NEWDECIMAL | DECIMAL)
}

/// Whether the charset metadata has an entry for type `t`.
pub(crate) fn character(t: u8) -> bool {
    use ty::*;
    matches!(t, STRING | VARCHAR | VAR_STRING | BLOB | TINY_BLOB | MEDIUM_BLOB | LONG_BLOB)
}

pub(crate) fn blob(t: u8) -> bool {
    use ty::*;
    matches!(t, BLOB | TINY_BLOB | MEDIUM_BLOB | LONG_BLOB)
}

/// The collation of bytes rather than text.
pub(crate) const BINARY_COLLATION: u64 = 63;

/// A column as a table map describes it.
#[derive(Clone, Debug, Default)]
pub struct ColumnInfo {
    pub(crate) name: Box<str>,
    pub(crate) ty: u8,
    pub(crate) meta: u16,
    pub(crate) nullable: bool,
    pub(crate) unsigned: bool,
    pub(crate) collation: u64,
    pub(crate) labels: Box<[Box<str>]>,
    pub(crate) key: bool,
    pub(crate) invisible: bool,
}

impl ColumnInfo {
    /// The column's name: empty unless the log carries names
    /// (`binlog_row_metadata = FULL`) or the stream read them from
    /// `information_schema`.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The type code the values are written in; for CHAR, ENUM and SET,
    /// which the log writes as `STRING`, the real one. See [`ty`].
    pub fn column_type(&self) -> u8 {
        self.ty
    }
    /// The type's metadata: a length, a precision and scale, or a
    /// fractional-second precision.
    pub fn meta(&self) -> u16 {
        self.meta
    }
    /// Whether the column may be NULL.
    pub fn nullable(&self) -> bool {
        self.nullable
    }
    /// Whether an integer, decimal or float is unsigned, when known.
    pub fn unsigned(&self) -> bool {
        self.unsigned
    }
    /// The collation of a character column when known, else 0; 63 is binary.
    pub fn collation(&self) -> u64 {
        self.collation
    }
    /// An ENUM's or SET's labels, when known.
    pub fn labels(&self) -> &[Box<str>] {
        &self.labels
    }
    /// Whether the column is part of the primary key, when known.
    pub fn is_key(&self) -> bool {
        self.key
    }
    /// Whether the column is invisible, when known.
    pub fn invisible(&self) -> bool {
        self.invisible
    }
}

fn le(b: &[u8]) -> u64 {
    b.iter().rev().fold(0u64, |v, &c| v << 8 | u64::from(c))
}

fn be(b: &[u8]) -> u64 {
    b.iter().fold(0u64, |v, &c| v << 8 | u64::from(c))
}

/// Groups of fewer than nine digits: their size in binary DECIMAL.
const DIGITS_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

fn decimal_len(precision: usize, scale: usize) -> Option<usize> {
    if !(1..=65).contains(&precision) || scale > 30 || scale > precision {
        return None;
    }
    let intg = precision - scale;
    Some(
        intg / 9 * 4
            + DIGITS_BYTES.get(intg % 9).copied().unwrap_or(0)
            + scale / 9 * 4
            + DIGITS_BYTES.get(scale % 9).copied().unwrap_or(0),
    )
}

/// The length prefix of `size` bytes, then that many bytes: the total.
fn prefixed(b: &[u8], size: usize) -> Option<usize> {
    if !(1..=4).contains(&size) {
        return None;
    }
    let n = usize::try_from(le(b.get(..size)?)).ok()?;
    let total = size.checked_add(n)?;
    (total <= b.len()).then_some(total)
}

/// How many bytes the non-NULL value of `c` at the front of `b` takes, or
/// `None` if `b` is too short or the type unknown.
pub(crate) fn value_len(c: &ColumnInfo, b: &[u8]) -> Option<usize> {
    use ty::*;
    let fixed = |n: usize| (b.len() >= n).then_some(n);
    let fsp = c.meta as usize;
    match c.ty {
        TINY | YEAR => fixed(1),
        SHORT => fixed(2),
        INT24 | DATE | NEWDATE | TIME => fixed(3),
        LONG | FLOAT | TIMESTAMP => fixed(4),
        LONGLONG | DOUBLE | DATETIME => fixed(8),
        NEWDECIMAL => fixed(decimal_len((c.meta & 0xff) as usize, (c.meta >> 8) as usize)?),
        TIME2 if fsp <= 6 => fixed(3 + fsp.div_ceil(2)),
        DATETIME2 if fsp <= 6 => fixed(5 + fsp.div_ceil(2)),
        TIMESTAMP2 if fsp <= 6 => fixed(4 + fsp.div_ceil(2)),
        BIT => {
            let bits = (c.meta & 0xff) as usize + 8 * (c.meta >> 8) as usize;
            let size = bits.div_ceil(8);
            if size > 8 { None } else { fixed(size) }
        }
        ENUM => match c.meta & 0xff {
            n @ 1..=2 => fixed(n as usize),
            _ => None,
        },
        SET => match c.meta & 0xff {
            n @ 1..=8 => fixed(n as usize),
            _ => None,
        },
        VARCHAR | VAR_STRING | STRING => prefixed(b, if c.meta > 255 { 2 } else { 1 }),
        BLOB | TINY_BLOB | MEDIUM_BLOB | LONG_BLOB | GEOMETRY | JSON | VECTOR => prefixed(b, c.meta as usize),
        NULL => Some(0),
        _ => None,
    }
}

// ---- values ----------------------------------------------------------------

/// A DECIMAL in MySQL's binary form, printed exactly by `Display`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decimal<'a> {
    raw: &'a [u8],
    precision: u8,
    scale: u8,
}

impl<'a> Decimal<'a> {
    /// Its precision.
    pub fn precision(&self) -> u8 {
        self.precision
    }
    /// Its scale.
    pub fn scale(&self) -> u8 {
        self.scale
    }
    /// The raw bytes, as the log stores them.
    pub fn raw(&self) -> &'a [u8] {
        self.raw
    }

    /// Calls `f` with each group's value and digit count, after the sign.
    fn groups(&self, mut f: impl FnMut(u64, usize, bool) -> fmt::Result) -> std::result::Result<bool, fmt::Error> {
        let (p, s) = (self.precision as usize, self.scale as usize);
        let intg = p.saturating_sub(s);
        let first = self.raw.first().copied().unwrap_or(0);
        let negative = first & 0x80 == 0;
        let mask = if negative { 0xff } else { 0 };
        let mut pos = 0usize;
        let mut take = |n: usize| -> u64 {
            let mut v = 0u64;
            for k in 0..n {
                let mut c = self.raw.get(pos + k).copied().unwrap_or(0);
                if pos + k == 0 {
                    c ^= 0x80;
                }
                v = v << 8 | u64::from(c ^ mask);
            }
            pos += n;
            v
        };
        let lead = intg % 9;
        if lead > 0 {
            f(take(DIGITS_BYTES.get(lead).copied().unwrap_or(0)), lead, true)?;
        }
        for _ in 0..intg / 9 {
            f(take(4), 9, true)?;
        }
        for _ in 0..s / 9 {
            f(take(4), 9, false)?;
        }
        let tail = s % 9;
        if tail > 0 {
            f(take(DIGITS_BYTES.get(tail).copied().unwrap_or(0)), tail, false)?;
        }
        Ok(negative)
    }
}

impl fmt::Display for Decimal<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // First pass: is it zero (no "-0"), and where do digits start?
        let mut zero = true;
        let negative = self.groups(|v, _, _| {
            zero &= v == 0;
            Ok(())
        })?;
        if negative && !zero {
            f.write_char('-')?;
        }
        let mut started = false;
        let mut in_frac = false;
        let mut buf = [0u8; 9];
        self.groups(|v, digits, int| {
            if !int && !in_frac {
                if !started {
                    f.write_char('0')?;
                    started = true;
                }
                f.write_char('.')?;
                in_frac = true;
            }
            // The group's digits, zero-padded to its width.
            let mut x = v;
            for k in (0..digits.min(9)).rev() {
                if let Some(d) = buf.get_mut(k) {
                    *d = b'0' + (x % 10) as u8;
                }
                x /= 10;
            }
            let s = buf.get(..digits.min(9)).unwrap_or_default();
            let s = if int && !started {
                // Leading zeros of the integer part are dropped.
                let t = s.iter().position(|&c| c != b'0').unwrap_or(s.len());
                let rest = s.get(t..).unwrap_or_default();
                if !rest.is_empty() {
                    started = true;
                }
                rest
            } else {
                s
            };
            f.write_str(std::str::from_utf8(s).unwrap_or(""))
        })?;
        if !started {
            f.write_char('0')?;
        }
        Ok(())
    }
}

/// A DATE.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    /// The year, 0 to 9999.
    pub year: u16,
    /// The month, 1 to 12, or 0 in a zero date.
    pub month: u8,
    /// The day, 1 to 31, or 0 in a zero date.
    pub day: u8,
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}-{:02}", self.year, self.month, self.day)
    }
}

fn write_fraction(f: &mut fmt::Formatter<'_>, micros: u32, fsp: u8) -> fmt::Result {
    if fsp == 0 {
        return Ok(());
    }
    let mut digits = [b'0'; 6];
    let mut x = micros;
    for d in digits.iter_mut().rev() {
        *d = b'0' + (x % 10) as u8;
        x /= 10;
    }
    f.write_char('.')?;
    f.write_str(std::str::from_utf8(digits.get(..fsp.min(6) as usize).unwrap_or_default()).unwrap_or(""))
}

/// A DATETIME, or a TIMESTAMP in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    /// The date.
    pub date: Date,
    /// The hour, 0 to 23.
    pub hour: u8,
    /// The minute.
    pub minute: u8,
    /// The second.
    pub second: u8,
    /// The microseconds.
    pub micros: u32,
    /// The fractional-second precision the column has, 0 to 6.
    pub fsp: u8,
}

impl fmt::Display for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {:02}:{:02}:{:02}", self.date, self.hour, self.minute, self.second)?;
        write_fraction(f, self.micros, self.fsp)
    }
}

/// A TIME, which may be negative and past 24 hours.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Time {
    /// Whether it is negative.
    pub negative: bool,
    /// The hours, up to 838.
    pub hours: u32,
    /// The minutes.
    pub minutes: u8,
    /// The seconds.
    pub seconds: u8,
    /// The microseconds.
    pub micros: u32,
    /// The fractional-second precision, 0 to 6.
    pub fsp: u8,
}

impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.negative {
            f.write_char('-')?;
        }
        write!(f, "{:02}:{:02}:{:02}", self.hours, self.minutes, self.seconds)?;
        write_fraction(f, self.micros, self.fsp)
    }
}

/// A TIMESTAMP: seconds since 1970 UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// Seconds since 1970-01-01 00:00:00 UTC; 0 is the zero timestamp.
    pub seconds: u32,
    /// The microseconds.
    pub micros: u32,
    /// The fractional-second precision, 0 to 6.
    pub fsp: u8,
}

impl Timestamp {
    /// The same instant as a date and time in UTC.
    pub fn to_utc(&self) -> DateTime {
        if self.seconds == 0 && self.micros == 0 {
            return DateTime {
                date: Date { year: 0, month: 0, day: 0 },
                hour: 0,
                minute: 0,
                second: 0,
                micros: 0,
                fsp: self.fsp,
            };
        }
        let secs = i64::from(self.seconds);
        let days = secs.div_euclid(86_400);
        let rem = secs.rem_euclid(86_400);
        // Howard Hinnant's civil_from_days.
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let y = yoe + era * 400 + i64::from(m <= 2);
        DateTime {
            date: Date { year: y as u16, month: m as u8, day: d as u8 },
            hour: (rem / 3600) as u8,
            minute: (rem / 60 % 60) as u8,
            second: (rem % 60) as u8,
            micros: self.micros,
            fsp: self.fsp,
        }
    }

    /// Microseconds since 1970 UTC.
    pub fn unix_micros(&self) -> i64 {
        i64::from(self.seconds) * 1_000_000 + i64::from(self.micros)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.to_utc().fmt(f)
    }
}

/// A SET: a bitmask, with the labels where the stream knows them. Its
/// `Display` joins the labels with commas, or prints the mask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Set<'a> {
    /// Bit `i` set means label `i` is in the set.
    pub bits: u64,
    /// The column's labels, empty if unknown.
    pub labels: &'a [Box<str>],
}

impl fmt::Display for Set<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.labels.is_empty() {
            return write!(f, "{}", self.bits);
        }
        let mut first = true;
        for (i, l) in self.labels.iter().enumerate().take(64) {
            if self.bits & (1 << i) != 0 {
                if !first {
                    f.write_char(',')?;
                }
                f.write_str(l)?;
                first = false;
            }
        }
        Ok(())
    }
}

/// A JSON column in MySQL's binary form; `Display` prints it as JSON text.
/// (MariaDB's JSON is text, and arrives as a string.)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Json<'a> {
    raw: &'a [u8],
}

impl<'a> Json<'a> {
    /// The binary value as the log stores it.
    pub fn raw(&self) -> &'a [u8] {
        self.raw
    }
}

impl fmt::Display for Json<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some((&kind, rest)) = self.raw.split_first() else {
            return f.write_str("null");
        };
        // A hostile value can point many entries at one subtree: the text
        // is bounded so a small value cannot expand without end.
        let mut w = JsonWriter { f, left: (32 * self.raw.len()).max(1 << 20) };
        w.value(kind, rest, 0)
    }
}

const MAX_JSON_DEPTH: usize = 150;

struct JsonWriter<'f, 'g> {
    f: &'f mut fmt::Formatter<'g>,
    left: usize,
}

impl JsonWriter<'_, '_> {
    fn put(&mut self, s: &str) -> fmt::Result {
        self.left = self.left.checked_sub(s.len()).ok_or(fmt::Error)?;
        self.f.write_str(s)
    }

    fn put_fmt(&mut self, a: fmt::Arguments<'_>) -> fmt::Result {
        self.left = self.left.checked_sub(24).ok_or(fmt::Error)?;
        self.f.write_fmt(a)
    }

    fn string(&mut self, s: &[u8]) -> fmt::Result {
        self.put("\"")?;
        let text = String::from_utf8_lossy(s);
        for c in text.chars() {
            match c {
                '"' => self.put("\\\"")?,
                '\\' => self.put("\\\\")?,
                '\n' => self.put("\\n")?,
                '\r' => self.put("\\r")?,
                '\t' => self.put("\\t")?,
                c if (c as u32) < 0x20 => self.put_fmt(format_args!("\\u{:04x}", c as u32))?,
                c => {
                    let mut b = [0u8; 4];
                    self.put(c.encode_utf8(&mut b))?
                }
            }
        }
        self.put("\"")
    }

    fn value(&mut self, kind: u8, b: &[u8], depth: usize) -> fmt::Result {
        if depth > MAX_JSON_DEPTH {
            return Err(fmt::Error);
        }
        let n = |k: usize| b.get(..k).ok_or(fmt::Error);
        match kind {
            0x00..=0x03 => self.container(kind, b, depth),
            0x04 => match b.first() {
                Some(0) => self.put("null"),
                Some(1) => self.put("true"),
                Some(2) => self.put("false"),
                _ => Err(fmt::Error),
            },
            0x05 => self.put_fmt(format_args!("{}", le(n(2)?) as u16 as i16)),
            0x06 => self.put_fmt(format_args!("{}", le(n(2)?) as u16)),
            0x07 => self.put_fmt(format_args!("{}", le(n(4)?) as u32 as i32)),
            0x08 => self.put_fmt(format_args!("{}", le(n(4)?) as u32)),
            0x09 => self.put_fmt(format_args!("{}", le(n(8)?) as i64)),
            0x0a => self.put_fmt(format_args!("{}", le(n(8)?))),
            0x0b => {
                let v = f64::from_bits(le(n(8)?));
                if !v.is_finite() {
                    return Err(fmt::Error);
                }
                self.put_fmt(format_args!("{v:?}"))
            }
            0x0c => {
                let s = var_string(b).ok_or(fmt::Error)?;
                self.string(s)
            }
            0x0f => self.opaque(b),
            _ => Err(fmt::Error),
        }
    }

    fn container(&mut self, kind: u8, b: &[u8], depth: usize) -> fmt::Result {
        let large = kind == 0x01 || kind == 0x03;
        let object = kind == 0x00 || kind == 0x01;
        let word = if large { 4 } else { 2 };
        let read = |at: usize| -> std::result::Result<usize, fmt::Error> {
            usize::try_from(le(b.get(at..at + word).ok_or(fmt::Error)?)).map_err(|_| fmt::Error)
        };
        let count = read(0)?;
        let size = read(word)?;
        let b = b.get(..size).ok_or(fmt::Error)?;
        let header = 2 * word;
        let (key_entry, value_entry) = (word + 2, 1 + word);
        let entries = if object { key_entry + value_entry } else { value_entry };
        if header + count.checked_mul(entries).ok_or(fmt::Error)? > b.len() {
            return Err(fmt::Error);
        }
        self.put(if object { "{" } else { "[" })?;
        let values = header + if object { count * key_entry } else { 0 };
        for i in 0..count {
            if i > 0 {
                self.put(", ")?;
            }
            if object {
                let at = header + i * key_entry;
                let offset = usize::try_from(le(b.get(at..at + word).ok_or(fmt::Error)?)).map_err(|_| fmt::Error)?;
                let len = le(b.get(at + word..at + word + 2).ok_or(fmt::Error)?) as usize;
                self.string(b.get(offset..offset + len).ok_or(fmt::Error)?)?;
                self.put(": ")?;
            }
            let at = values + i * value_entry;
            let t = *b.get(at).ok_or(fmt::Error)?;
            let inlined = matches!(t, 0x04..=0x06) || (large && matches!(t, 0x07 | 0x08));
            if inlined {
                self.value(t, b.get(at + 1..at + 1 + word).ok_or(fmt::Error)?, depth + 1)?;
            } else {
                let offset =
                    usize::try_from(le(b.get(at + 1..at + 1 + word).ok_or(fmt::Error)?)).map_err(|_| fmt::Error)?;
                self.value(t, b.get(offset..).ok_or(fmt::Error)?, depth + 1)?;
            }
        }
        self.put(if object { "}" } else { "]" })
    }

    /// A value of a MySQL type JSON has no form for: a DECIMAL as a number,
    /// a temporal as a string, anything else as base64 behind its type.
    fn opaque(&mut self, b: &[u8]) -> fmt::Result {
        let (&t, rest) = b.split_first().ok_or(fmt::Error)?;
        let data = var_string(rest).ok_or(fmt::Error)?;
        match t {
            ty::NEWDECIMAL => {
                let (&p, rest) = data.split_first().ok_or(fmt::Error)?;
                let (&s, raw) = rest.split_first().ok_or(fmt::Error)?;
                let len = decimal_len(p as usize, s as usize).ok_or(fmt::Error)?;
                let d = Decimal { raw: raw.get(..len).ok_or(fmt::Error)?, precision: p, scale: s };
                self.put_fmt(format_args!("{d}"))
            }
            ty::DATE | ty::DATETIME | ty::TIMESTAMP | ty::TIME => {
                let packed = le(data.get(..8).ok_or(fmt::Error)?) as i64;
                self.put("\"")?;
                if t == ty::TIME {
                    let mut tm = packed_time(packed, 6);
                    if tm.micros == 0 {
                        tm.fsp = 0;
                    }
                    self.put_fmt(format_args!("{tm}"))?;
                } else {
                    let mut dt = packed_datetime(packed);
                    if t == ty::DATE {
                        self.put_fmt(format_args!("{}", dt.date))?;
                    } else {
                        if dt.micros != 0 {
                            dt.fsp = 6;
                        }
                        self.put_fmt(format_args!("{dt}"))?;
                    }
                }
                self.put("\"")
            }
            _ => {
                self.put_fmt(format_args!("\"base64:type{t}:"))?;
                const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
                for chunk in data.chunks(3) {
                    let v = chunk.iter().enumerate().fold(0u32, |v, (i, &c)| v | u32::from(c) << (16 - 8 * i));
                    let mut out = [b'='; 4];
                    for (i, o) in out.iter_mut().enumerate().take(chunk.len() + 1) {
                        *o = B64.get(((v >> (18 - 6 * i)) & 63) as usize).copied().unwrap_or(b'=');
                    }
                    self.put(std::str::from_utf8(&out).unwrap_or(""))?;
                }
                self.put("\"")
            }
        }
    }
}

/// A length of 7 bits a byte, low first, then that many bytes.
fn var_string(b: &[u8]) -> Option<&[u8]> {
    let mut n = 0usize;
    for i in 0..5 {
        let c = *b.get(i)?;
        n |= ((c & 0x7f) as usize) << (7 * i);
        if c & 0x80 == 0 {
            return b.get(i + 1..i + 1 + n);
        }
    }
    None
}

/// The server's packed TIME: hours, minutes, seconds above 24 bits of
/// microseconds.
fn packed_time(packed: i64, fsp: u8) -> Time {
    let negative = packed < 0;
    let p = packed.unsigned_abs();
    let (hms, micros) = (p >> 24, p % (1 << 24));
    Time {
        negative,
        hours: (hms >> 12 & 0x3ff) as u32,
        minutes: (hms >> 6 & 63) as u8,
        seconds: (hms & 63) as u8,
        micros: micros as u32,
        fsp,
    }
}

/// The server's packed DATETIME: year*13+month, day, hour, minute, second
/// above 24 bits of microseconds.
fn packed_datetime(packed: i64) -> DateTime {
    let p = packed.unsigned_abs();
    let (ymdhms, micros) = (p >> 24, p % (1 << 24));
    let (ymd, hms) = (ymdhms >> 17, ymdhms % (1 << 17));
    let ym = ymd >> 5;
    DateTime {
        date: Date { year: (ym / 13) as u16, month: (ym % 13) as u8, day: (ymd & 31) as u8 },
        hour: (hms >> 12) as u8,
        minute: (hms >> 6 & 63) as u8,
        second: (hms & 63) as u8,
        micros: micros as u32,
        fsp: 0,
    }
}

/// One value of a row, read in place.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// NULL.
    Null,
    /// A signed integer.
    Int(i64),
    /// An unsigned integer (the table map or `information_schema` says so).
    UInt(u64),
    /// FLOAT.
    Float(f32),
    /// DOUBLE.
    Double(f64),
    /// DECIMAL.
    Decimal(Decimal<'a>),
    /// YEAR; 0 is the zero year.
    Year(u16),
    /// DATE.
    Date(Date),
    /// TIME.
    Time(Time),
    /// DATETIME.
    DateTime(DateTime),
    /// TIMESTAMP.
    Timestamp(Timestamp),
    /// BIT.
    Bit(u64),
    /// ENUM: the index (0 for the empty value) and its label where known.
    Enum(u16, Option<&'a str>),
    /// SET.
    Set(Set<'a>),
    /// CHAR, VARCHAR, TEXT: the bytes, in the column's character set.
    Text(&'a [u8]),
    /// BINARY, VARBINARY, BLOB.
    Bytes(&'a [u8]),
    /// JSON (MySQL's binary form).
    Json(Json<'a>),
    /// GEOMETRY, in MySQL's internal form (SRID then WKB).
    Geometry(&'a [u8]),
    /// VECTOR: little-endian `f32`s.
    Vector(&'a [u8]),
}

impl fmt::Display for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("NULL"),
            Value::Int(v) => v.fmt(f),
            Value::UInt(v) | Value::Bit(v) => v.fmt(f),
            Value::Float(v) => v.fmt(f),
            Value::Double(v) => v.fmt(f),
            Value::Decimal(v) => v.fmt(f),
            Value::Year(v) => write!(f, "{v:04}"),
            Value::Date(v) => v.fmt(f),
            Value::Time(v) => v.fmt(f),
            Value::DateTime(v) => v.fmt(f),
            Value::Timestamp(v) => v.fmt(f),
            Value::Enum(i, l) => match l {
                Some(l) => f.write_str(l),
                None => i.fmt(f),
            },
            Value::Set(v) => v.fmt(f),
            Value::Text(b) => f.write_str(&String::from_utf8_lossy(b)),
            Value::Bytes(b) | Value::Geometry(b) | Value::Vector(b) => {
                f.write_str("0x")?;
                b.iter().try_for_each(|c| write!(f, "{c:02x}"))
            }
            Value::Json(j) => j.fmt(f),
        }
    }
}

/// Reads the non-NULL value of `c` in `b`, which [`value_len`] sized.
pub(crate) fn decode<'a>(c: &'a ColumnInfo, b: &'a [u8]) -> Result<Value<'a>> {
    use ty::*;
    let bad = || Error::Protocol("binlog value malformed");
    let int = |n: usize| -> Result<Value<'a>> {
        let u = le(b.get(..n).ok_or_else(bad)?);
        if c.unsigned {
            Ok(Value::UInt(u))
        } else {
            let shift = 64 - 8 * n as u32;
            Ok(Value::Int(((u << shift) as i64) >> shift))
        }
    };
    let fsp = c.meta.min(6) as u8;
    let frac = |b: &[u8]| -> u32 {
        let v = be(b) as u32;
        match b.len() {
            1 => v * 10_000,
            2 => v * 100,
            _ => v,
        }
    };
    Ok(match c.ty {
        TINY => int(1)?,
        SHORT => int(2)?,
        INT24 => int(3)?,
        LONG => int(4)?,
        LONGLONG => int(8)?,
        FLOAT => Value::Float(f32::from_bits(le(b.get(..4).ok_or_else(bad)?) as u32)),
        DOUBLE => Value::Double(f64::from_bits(le(b.get(..8).ok_or_else(bad)?))),
        NEWDECIMAL => Value::Decimal(Decimal { raw: b, precision: (c.meta & 0xff) as u8, scale: (c.meta >> 8) as u8 }),
        YEAR => {
            let y = *b.first().ok_or_else(bad)?;
            Value::Year(if y == 0 { 0 } else { 1900 + u16::from(y) })
        }
        DATE | NEWDATE => {
            let v = le(b.get(..3).ok_or_else(bad)?);
            Value::Date(Date { year: (v >> 9) as u16, month: (v >> 5 & 15) as u8, day: (v & 31) as u8 })
        }
        TIME => {
            let v = ((le(b.get(..3).ok_or_else(bad)?) << 40) as i64) >> 40;
            let a = v.unsigned_abs();
            Value::Time(Time {
                negative: v < 0,
                hours: (a / 10_000) as u32,
                minutes: (a / 100 % 100) as u8,
                seconds: (a % 100) as u8,
                micros: 0,
                fsp: 0,
            })
        }
        DATETIME => {
            let v = le(b.get(..8).ok_or_else(bad)?);
            let (d, t) = (v / 1_000_000, v % 1_000_000);
            Value::DateTime(DateTime {
                date: Date { year: (d / 10_000) as u16, month: (d / 100 % 100) as u8, day: (d % 100) as u8 },
                hour: (t / 10_000) as u8,
                minute: (t / 100 % 100) as u8,
                second: (t % 100) as u8,
                micros: 0,
                fsp: 0,
            })
        }
        TIMESTAMP => Value::Timestamp(Timestamp { seconds: le(b.get(..4).ok_or_else(bad)?) as u32, micros: 0, fsp: 0 }),
        TIMESTAMP2 => Value::Timestamp(Timestamp {
            seconds: be(b.get(..4).ok_or_else(bad)?) as u32,
            micros: frac(b.get(4..).unwrap_or_default()),
            fsp,
        }),
        DATETIME2 => {
            let packed = (be(b.get(..5).ok_or_else(bad)?) as i64 - 0x80_0000_0000).unsigned_abs();
            let (ymd, hms) = (packed >> 17, packed % (1 << 17));
            let ym = ymd >> 5;
            Value::DateTime(DateTime {
                date: Date { year: (ym / 13) as u16, month: (ym % 13) as u8, day: (ymd & 31) as u8 },
                hour: (hms >> 12) as u8,
                minute: (hms >> 6 & 63) as u8,
                second: (hms & 63) as u8,
                micros: frac(b.get(5..).unwrap_or_default()),
                fsp,
            })
        }
        TIME2 => {
            // As the server's my_time_packed_from_binary.
            let packed: i64 = if fsp >= 5 {
                be(b.get(..6).ok_or_else(bad)?) as i64 - 0x8000_0000_0000
            } else {
                let mut intpart = be(b.get(..3).ok_or_else(bad)?) as i64 - 0x80_0000;
                match fsp {
                    0 => intpart << 24,
                    1 | 2 => {
                        let mut f = i64::from(*b.get(3).ok_or_else(bad)?);
                        if intpart < 0 && f != 0 {
                            intpart += 1;
                            f -= 0x100;
                        }
                        (intpart << 24) + f * 10_000
                    }
                    _ => {
                        let mut f = be(b.get(3..5).ok_or_else(bad)?) as i64;
                        if intpart < 0 && f != 0 {
                            intpart += 1;
                            f -= 0x1_0000;
                        }
                        (intpart << 24) + f * 100
                    }
                }
            };
            Value::Time(packed_time(packed, fsp))
        }
        BIT => Value::Bit(be(b)),
        ENUM => {
            let i = le(b) as u16;
            let label =
                if i == 0 { (!c.labels.is_empty()).then_some("") } else { c.labels.get(i as usize - 1).map(|l| &**l) };
            Value::Enum(i, label)
        }
        SET => Value::Set(Set { bits: le(b), labels: &c.labels }),
        VARCHAR | VAR_STRING | STRING | BLOB | TINY_BLOB | MEDIUM_BLOB | LONG_BLOB => {
            let size = match c.ty {
                VARCHAR | VAR_STRING | STRING => {
                    if c.meta > 255 {
                        2
                    } else {
                        1
                    }
                }
                _ => c.meta as usize,
            };
            let p = b.get(size..).ok_or_else(bad)?;
            if c.collation == BINARY_COLLATION || (c.collation == 0 && blob(c.ty)) {
                Value::Bytes(p)
            } else {
                Value::Text(p)
            }
        }
        JSON => Value::Json(Json { raw: b.get(c.meta as usize..).ok_or_else(bad)? }),
        GEOMETRY => Value::Geometry(b.get(c.meta as usize..).ok_or_else(bad)?),
        VECTOR => Value::Vector(b.get(c.meta as usize..).ok_or_else(bad)?),
        NULL => Value::Null,
        _ => return Err(Error::Protocol("binlog column type not supported")),
    })
}

// ---- conversions -------------------------------------------------------------

/// A Rust type a binlog value converts to.
pub trait FromValue<'a>: Sized {
    /// Converts `v`, of column `col`.
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self>;
}

fn conv<T>(col: &ColumnInfo, reason: &'static str) -> Error {
    Error::conversion(col.ty, std::any::type_name::<T>(), reason)
}

impl<'a> FromValue<'a> for Value<'a> {
    fn from_value(_: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Null => Ok(None),
            v => T::from_value(col, v).map(Some),
        }
    }
}

macro_rules! int_from_value {
    ($($t:ty),*) => {$(
        impl<'a> FromValue<'a> for $t {
            fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
                let r = match v {
                    Value::Int(i) => <$t>::try_from(i).ok(),
                    Value::UInt(u) | Value::Bit(u) => <$t>::try_from(u).ok(),
                    Value::Year(y) => <$t>::try_from(y).ok(),
                    Value::Enum(i, _) => <$t>::try_from(i).ok(),
                    Value::Null => return Err(conv::<$t>(col, "NULL into a type that cannot hold it")),
                    _ => return Err(conv::<$t>(col, "incompatible types")),
                };
                r.ok_or_else(|| conv::<$t>(col, "out of range"))
            }
        }
    )*};
}
int_from_value!(i8, i16, i32, i64, u8, u16, u32, u64);

impl<'a> FromValue<'a> for bool {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        i64::from_value(col, v).map(|i| i != 0)
    }
}

impl<'a> FromValue<'a> for f64 {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Double(d) => Ok(d),
            Value::Float(f) => Ok(f64::from(f)),
            Value::Int(i) => Ok(i as f64),
            Value::UInt(u) => Ok(u as f64),
            Value::Decimal(d) => {
                // Formatted into a stack buffer: no allocation.
                let mut buf = StackStr::<80>::new();
                write!(buf, "{d}").map_err(|_| conv::<f64>(col, "decimal too long"))?;
                buf.as_str().parse().map_err(|_| conv::<f64>(col, "not a number"))
            }
            Value::Null => Err(conv::<f64>(col, "NULL into a type that cannot hold it")),
            _ => Err(conv::<f64>(col, "incompatible types")),
        }
    }
}

impl<'a> FromValue<'a> for f32 {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Float(f) => Ok(f),
            v => f64::from_value(col, v).map(|d| d as f32),
        }
    }
}

impl<'a> FromValue<'a> for &'a [u8] {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Text(b) | Value::Bytes(b) | Value::Geometry(b) | Value::Vector(b) => Ok(b),
            Value::Null => Err(conv::<&[u8]>(col, "NULL into a type that cannot hold it")),
            _ => Err(conv::<&[u8]>(col, "incompatible types")),
        }
    }
}

impl<'a> FromValue<'a> for &'a str {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Text(b) | Value::Bytes(b) => std::str::from_utf8(b).map_err(|_| conv::<&str>(col, "not UTF-8")),
            Value::Enum(_, Some(l)) => Ok(l),
            Value::Null => Err(conv::<&str>(col, "NULL into a type that cannot hold it")),
            _ => Err(conv::<&str>(col, "incompatible types; use String for a value printed as text")),
        }
    }
}

impl<'a> FromValue<'a> for Vec<u8> {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        <&[u8]>::from_value(col, v).map(<[u8]>::to_vec)
    }
}

impl<'a> FromValue<'a> for String {
    /// Any value as its text: JSON as JSON text, DECIMAL exact, temporals
    /// as the server prints them.
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Text(b) | Value::Bytes(b) => {
                String::from_utf8(b.to_vec()).map_err(|_| conv::<String>(col, "not UTF-8"))
            }
            Value::Null => Err(conv::<String>(col, "NULL into a type that cannot hold it")),
            v => {
                let mut s = String::new();
                write!(s, "{v}").map_err(|_| conv::<String>(col, "value malformed"))?;
                Ok(s)
            }
        }
    }
}

macro_rules! view_from_value {
    ($($t:ident),*) => {$(
        impl<'a> FromValue<'a> for $t {
            fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
                match v {
                    Value::$t(x) => Ok(x),
                    _ => Err(conv::<$t>(col, "incompatible types")),
                }
            }
        }
    )*};
}
view_from_value!(Date, Time, DateTime, Timestamp);

impl<'a> FromValue<'a> for Decimal<'a> {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Decimal(d) => Ok(d),
            _ => Err(conv::<Decimal<'_>>(col, "incompatible types")),
        }
    }
}

impl<'a> FromValue<'a> for Json<'a> {
    fn from_value(col: &'a ColumnInfo, v: Value<'a>) -> Result<Self> {
        match v {
            Value::Json(j) => Ok(j),
            _ => Err(conv::<Json<'_>>(col, "incompatible types")),
        }
    }
}

/// A string on the stack, for formatting without allocating.
struct StackStr<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> StackStr<N> {
    fn new() -> Self {
        Self { buf: [0; N], len: 0 }
    }
    fn as_str(&self) -> &str {
        std::str::from_utf8(self.buf.get(..self.len).unwrap_or_default()).unwrap_or("")
    }
}

impl<const N: usize> fmt::Write for StackStr<N> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let end = self.len.checked_add(s.len()).filter(|&e| e <= N).ok_or(fmt::Error)?;
        self.buf.get_mut(self.len..end).ok_or(fmt::Error)?.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: u8, meta: u16) -> ColumnInfo {
        ColumnInfo { ty: t, meta, ..Default::default() }
    }

    fn dec(bytes: &[u8], p: u8, s: u8) -> String {
        Decimal { raw: bytes, precision: p, scale: s }.to_string()
    }

    #[test]
    fn decimals() {
        // DECIMAL(10,2): 1234567.89 and -1234567.89, as MySQL writes them.
        assert_eq!(dec(&[0x80, 0x12, 0xd6, 0x87, 0x59], 10, 2), "1234567.89");
        assert_eq!(dec(&[0x7f, 0xed, 0x29, 0x78, 0xa6], 10, 2), "-1234567.89");
        // DECIMAL(5,2) 0.00 and -0.00.
        assert_eq!(dec(&[0x80, 0x00, 0x00], 5, 2), "0.00");
        assert_eq!(dec(&[0x7f, 0xff, 0xff], 5, 2), "0.00");
        // DECIMAL(4,0) 12
        assert_eq!(dec(&[0x80, 0x0c], 4, 0), "12");
        assert_eq!(decimal_len(10, 2), Some(5));
        assert_eq!(decimal_len(66, 0), None);
    }

    #[test]
    fn temporals() {
        let t = Timestamp { seconds: 1_700_000_000, micros: 120_000, fsp: 3 };
        assert_eq!(t.to_string(), "2023-11-14 22:13:20.120");
        assert_eq!(Timestamp { seconds: 0, micros: 0, fsp: 0 }.to_string(), "0000-00-00 00:00:00");
        let c = col(ty::DATETIME2, 0);
        // 2024-02-29 13:14:15
        let ym: u64 = 2024 * 13 + 2;
        let packed = (ym << 5 | 29) << 17 | (13 << 12 | 14 << 6 | 15);
        let raw = (packed + 0x80_0000_0000).to_be_bytes();
        let v = decode(&c, &raw[3..]).unwrap();
        assert_eq!(v.to_string(), "2024-02-29 13:14:15");
        let c = col(ty::TIME2, 0);
        let raw = ((0x80_0000u64 - ((1 << 12 | 2 << 6 | 3) as u64)) as u32).to_be_bytes();
        assert_eq!(decode(&c, &raw[1..]).unwrap().to_string(), "-01:02:03");
        let c = col(ty::DATE, 0);
        let d: u32 = 2024 << 9 | 3 << 5 | 7;
        assert_eq!(decode(&c, &d.to_le_bytes()[..3]).unwrap().to_string(), "2024-03-07");
    }

    #[test]
    fn json_text() {
        // {"a": [1, "x", true]} in MySQL's binary form.
        let mut arr = vec![];
        arr.extend_from_slice(&3u16.to_le_bytes());
        arr.extend_from_slice(&0u16.to_le_bytes()); // size, patched
        arr.push(0x05);
        arr.extend_from_slice(&1u16.to_le_bytes());
        arr.push(0x0c);
        let str_at = 4 + 9;
        arr.extend_from_slice(&(str_at as u16).to_le_bytes());
        arr.push(0x04);
        arr.extend_from_slice(&1u16.to_le_bytes());
        arr.extend_from_slice(&[1, b'x']);
        let n = arr.len() as u16;
        arr[2..4].copy_from_slice(&n.to_le_bytes());
        let mut obj = vec![];
        obj.extend_from_slice(&1u16.to_le_bytes());
        obj.extend_from_slice(&0u16.to_le_bytes());
        let key_at = 4 + 4 + 3;
        obj.extend_from_slice(&(key_at as u16).to_le_bytes());
        obj.extend_from_slice(&1u16.to_le_bytes());
        obj.push(0x02);
        obj.extend_from_slice(&((key_at + 1) as u16).to_le_bytes());
        obj.push(b'a');
        obj.extend_from_slice(&arr);
        let n = obj.len() as u16;
        obj[2..4].copy_from_slice(&n.to_le_bytes());
        let mut raw = vec![0x00];
        raw.extend_from_slice(&obj);
        assert_eq!(Json { raw: &raw }.to_string(), r#"{"a": [1, "x", true]}"#);
        assert_eq!(Json { raw: &[] }.to_string(), "null");
        // A container that claims more than it holds fails, never panics.
        let mut s = String::new();
        assert!(write!(s, "{}", Json { raw: &[0x02, 9, 0, 3, 0] }).is_err());
    }

    #[test]
    fn sets_and_enums() {
        let labels: Box<[Box<str>]> = vec!["a".into(), "b".into(), "c".into()].into();
        assert_eq!(Set { bits: 0b101, labels: &labels }.to_string(), "a,c");
        assert_eq!(Set { bits: 5, labels: &[] }.to_string(), "5");
        let c = ColumnInfo { ty: ty::ENUM, meta: 1, labels, ..Default::default() };
        assert_eq!(decode(&c, &[2]).unwrap(), Value::Enum(2, Some("b")));
        assert_eq!(value_len(&c, &[2]), Some(1));
    }

    #[test]
    fn conversions() {
        let c = col(ty::LONG, 0);
        let b = (-5i32).to_le_bytes();
        let v = decode(&c, &b).unwrap();
        assert_eq!(i64::from_value(&c, v).unwrap(), -5);
        assert!(u8::from_value(&c, v).is_err());
        let c = ColumnInfo { ty: ty::LONG, unsigned: true, ..Default::default() };
        assert_eq!(decode(&c, &u32::MAX.to_le_bytes()).unwrap(), Value::UInt(u64::from(u32::MAX)));
        let c = col(ty::NEWDECIMAL, 2 << 8 | 10);
        let v = decode(&c, &[0x80, 0x12, 0xd6, 0x87, 0x59]).unwrap();
        assert_eq!(f64::from_value(&c, v).unwrap(), 1_234_567.89);
        assert_eq!(String::from_value(&c, v).unwrap(), "1234567.89");
    }
}
