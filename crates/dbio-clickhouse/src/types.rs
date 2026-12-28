//! Conversions between ClickHouse's types and Rust's.
//!
//! | ClickHouse | Rust |
//! | :--- | :--- |
//! | `Int8` ... `Int256`, `UInt8` ... `UInt256` | `i8` ... `i128`, `u8` ... `u128`, checked |
//! | `Float32`, `Float64`, `BFloat16` | `f32`, `f64` |
//! | `Bool` | `bool` |
//! | `String`, `FixedString(N)`, `JSON`, enums | `&str`, `String`, `&[u8]`, `Vec<u8>` |
//! | `Date`, `Date32` | [`Date`] |
//! | `DateTime`, `DateTime64(P)` | [`Timestamp`], `SystemTime` |
//! | `Decimal(P, S)` | [`Decimal`] |
//! | `UUID` | [`Uuid`] |
//! | `IPv4`, `IPv6` | `Ipv4Addr`, `Ipv6Addr`, `IpAddr` |
//! | `Nullable(T)` | `Option<T>` |
//! | `Array(T)` | `Vec<T>`, or [`Array`] to walk it without allocating |
//! | `Map(K, V)` | `HashMap<K, V>`, `BTreeMap<K, V>` |
//! | `Tuple(A, B, ...)` | `(A, B, ...)` |
//! | `LowCardinality(T)` | whatever `T` reads as |
//!
//! Every `DateTime` is a point in time, whatever zone the column names:
//! the zone only says how the server shows it as text.

use crate::column::{Column, Node, Ty};
use crate::error::{Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// ---- values ----------------------------------------------------------------

/// One value of a row: a column at a row, or an element inside an array,
/// a map or a tuple. It borrows the block it lies in.
#[derive(Clone, Copy)]
pub struct Value<'r> {
    pub(crate) col: &'r Column,
    pub(crate) data: &'r [u8],
    pub(crate) k: usize,
    pub(crate) row: usize,
}

impl<'r> Value<'r> {
    /// Whether the value is NULL.
    #[inline]
    pub fn is_null(&self) -> bool {
        self.col.is_null(self.data, self.k, self.row)
    }

    /// The value converted to `T`.
    #[inline]
    pub fn get<T: FromSql<'r>>(self) -> Result<T> {
        T::from_value(self)
    }

    /// The type of the column the value is of.
    pub fn column_type(&self) -> &'r str {
        &self.col.type_name
    }

    /// For a value of a `Variant` column: which of its types it holds,
    /// counted from 0 in the order the column's type names them (the
    /// server sorts them by name), and the value as that type. `None` for
    /// NULL and for a value of any other type.
    ///
    /// [`get`](Self::get) reads a variant's value as it is without this:
    /// asking for the Rust type of the type the row holds.
    pub fn variant(&self) -> Option<(usize, Value<'r>)> {
        let col: &'r Column = self.col;
        let k = match col.node(self.k)?.ty {
            Ty::Variant => self.k,
            _ => return None,
        };
        let (i, child, row) = col.variant(self.data, k, self.row)?;
        Some((i, self.at(child, row)))
    }

    /// For a value of a `Dynamic` column: the name of the type it holds,
    /// such as `Int64` or `Array(Nullable(String))`, and the value as that
    /// type. `None` for NULL and for a value of any other type.
    ///
    /// [`get`](Self::get) reads it as it is without this, as the Rust type
    /// of the type the row holds.
    pub fn dynamic(&self) -> Option<(&'r str, Value<'r>)> {
        let col: &'r Column = self.col;
        if col.node(self.k)?.ty != Ty::Dynamic {
            return None;
        }
        let (_, child, row) = col.variant(self.data, self.k, self.row)?;
        let (a, l) = col.node(child)?.name;
        let name = col.dyn_names.get(a as usize..(a + l) as usize).unwrap_or("");
        Some((name, self.at(child, row)))
    }

    /// For a value of a `JSON` column read natively (with the setting
    /// `output_format_native_write_json_as_string` at 0): the object, its
    /// paths and their values. `None` for JSON read as text, the default,
    /// and for a value of any other type.
    pub fn json(&self) -> Option<Json<'r>> {
        let col: &'r Column = self.col;
        let n = col.node(self.k)?;
        (n.ty == Ty::Object).then_some(Json { v: *self, end: n.end })
    }

    #[inline(always)]
    fn at(&self, k: usize, row: usize) -> Value<'r> {
        Value { col: self.col, data: self.data, k, row }
    }

    /// The value's own node and row past any `Nullable` or `LowCardinality`.
    #[inline(always)]
    fn leaf(&self, rust: &'static str) -> Result<(&'r Node, usize)> {
        self.leaf_k(rust).map(|(_, n, row)| (n, row))
    }

    /// As `leaf`, with the node's index.
    #[inline(always)]
    fn leaf_k(&self, rust: &'static str) -> Result<(usize, &'r Node, usize)> {
        let col: &'r Column = self.col;
        match col.leaf(self.data, self.k, self.row) {
            Some((k, row)) => match col.node(k) {
                Some(n) => Ok((k, n, row)),
                None => Err(Error::Protocol("a value outside its column")),
            },
            None => Err(Error::conversion(self.root_name(), rust, "the value is NULL; ask for an Option")),
        }
    }

    fn root_name(&self) -> &'static str {
        self.col.node(self.k).map_or("?", |n| n.ty.name())
    }

    /// [`Column::plain`] for this value.
    #[inline(always)]
    fn plain<const N: usize>(&self, ty: Ty) -> Option<[u8; N]> {
        self.col.plain(self.data, self.k, self.row, ty)
    }

    #[inline(always)]
    fn fixed(&self, n: &Node, row: usize) -> &'r [u8] {
        let col: &'r Column = self.col;
        col.fixed(self.data, n, row)
    }
}

/// A JSON object read natively: its paths, such as `a.b`, each with the
/// value the row holds there. A typed path of the column's type reads as
/// that type; any other as a `Dynamic`, its value of the type the row
/// holds. It borrows the block, as values do.
#[derive(Clone, Copy, Debug)]
pub struct Json<'r> {
    v: Value<'r>,
    end: usize,
}

impl<'r> Json<'r> {
    /// The value at `path`, or `None` where the row has none.
    pub fn get(&self, path: &str) -> Option<Value<'r>> {
        self.iter().find(|(p, _)| *p == path).map(|(_, v)| v)
    }

    /// The paths the row holds a value at, and their values: the typed
    /// paths first, in order of name, then the rest as the block names
    /// them. A path whose value is NULL is left out, as JSON has no NULL
    /// apart from a missing path.
    pub fn iter(&self) -> impl Iterator<Item = (&'r str, Value<'r>)> + 'r {
        let v = self.v;
        let end = self.end;
        let col: &'r Column = v.col;
        let mut c = v.k + 1;
        std::iter::from_fn(move || {
            while c < end {
                let n = col.node(c)?;
                let k = c;
                c = n.end.max(c + 1);
                let value = v.at(k, v.row);
                if value.is_null() {
                    continue;
                }
                let (a, l) = n.name;
                return Some((col.dyn_names.get(a as usize..(a + l) as usize).unwrap_or(""), value));
            }
            None
        })
    }
}

impl std::fmt::Debug for Value<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Value").field("type", &self.root_name()).field("null", &self.is_null()).finish()
    }
}

/// A type a value can be read as.
pub trait FromSql<'r>: Sized {
    /// Converts the value.
    fn from_value(v: Value<'r>) -> Result<Self>;
}

impl<'r, T: FromSql<'r>> FromSql<'r> for Option<T> {
    #[inline]
    fn from_value(v: Value<'r>) -> Result<Self> {
        if v.is_null() { Ok(None) } else { T::from_value(v).map(Some) }
    }
}

impl<'r> FromSql<'r> for Value<'r> {
    #[inline]
    fn from_value(v: Value<'r>) -> Result<Self> {
        Ok(v)
    }
}

#[inline(always)]
fn le<const N: usize>(b: &[u8]) -> [u8; N] {
    let mut a = [0u8; N];
    if let Some(s) = b.get(..N) {
        a.copy_from_slice(s);
    }
    a
}

/// An integer of either sign, as wide as any column's.
enum Int {
    S(i128),
    U(u128),
}

/// A 256-bit little-endian integer, if it fits 128 bits.
fn wide(b: &[u8], signed: bool) -> Option<Int> {
    let lo = le::<16>(b);
    let hi = le::<16>(b.get(16..).unwrap_or_default());
    let neg = signed && hi[15] & 0x80 != 0;
    let fill = if neg { 0xff } else { 0 };
    if hi.iter().any(|&x| x != fill) {
        return None;
    }
    let v = u128::from_le_bytes(lo);
    if signed {
        let s = v as i128;
        if (s < 0) != neg {
            return None;
        }
        Some(Int::S(s))
    } else {
        Some(Int::U(v))
    }
}

#[inline(never)]
fn int_of(v: &Value<'_>, rust: &'static str) -> Result<Int> {
    let (n, row) = v.leaf(rust)?;
    let b = v.fixed(n, row);
    Ok(match n.ty {
        Ty::Int8 | Ty::Enum8 => Int::S(i8::from_le_bytes(le(b)) as i128),
        Ty::Int16 | Ty::Enum16 => Int::S(i16::from_le_bytes(le(b)) as i128),
        Ty::Int32 | Ty::Time => Int::S(i32::from_le_bytes(le(b)) as i128),
        Ty::Int64 | Ty::Time64 => Int::S(i64::from_le_bytes(le(b)) as i128),
        Ty::Int128 => Int::S(i128::from_le_bytes(le(b))),
        Ty::UInt8 | Ty::Bool => Int::U(b.first().copied().unwrap_or(0) as u128),
        Ty::UInt16 => Int::U(u16::from_le_bytes(le(b)) as u128),
        Ty::UInt32 | Ty::DateTime => Int::U(u32::from_le_bytes(le(b)) as u128),
        Ty::UInt64 => Int::U(u64::from_le_bytes(le(b)) as u128),
        Ty::UInt128 => Int::U(u128::from_le_bytes(le(b))),
        Ty::Int256 | Ty::UInt256 => {
            wide(b, n.ty == Ty::Int256).ok_or_else(|| Error::conversion(n.ty.name(), rust, "out of range"))?
        }
        t => return Err(Error::conversion(t.name(), rust, "not an integer")),
    })
}

macro_rules! from_int {
    ($($t:ident $($native:ident)?),+) => {$(
        impl FromSql<'_> for $t {
            #[inline(always)]
            fn from_value(v: Value<'_>) -> Result<Self> {
                #[inline(never)]
                fn any(v: Value<'_>) -> Result<$t> {
                    let r = match int_of(&v, stringify!($t))? {
                        Int::S(x) => <$t>::try_from(x).ok(),
                        Int::U(x) => <$t>::try_from(x).ok(),
                    };
                    r.ok_or_else(|| Error::conversion(v.root_name(), stringify!($t), "out of range"))
                }
                $(if let Some(b) = v.plain(Ty::$native) {
                    return Ok(<$t>::from_le_bytes(b));
                })?
                any(v)
            }
        }
    )+};
}
from_int!(
    i8 Int8, i16 Int16, i32 Int32, i64 Int64, i128 Int128, isize, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128,
    usize
);

impl FromSql<'_> for f64 {
    #[inline(always)]
    fn from_value(v: Value<'_>) -> Result<Self> {
        if let Some(b) = v.plain(Ty::Float64) {
            return Ok(f64::from_le_bytes(b));
        }
        f64_of(v)
    }
}

#[inline(never)]
fn f64_of(v: Value<'_>) -> Result<f64> {
    let (n, row) = v.leaf("f64")?;
    let b = v.fixed(n, row);
    match n.ty {
        Ty::Float64 => Ok(f64::from_le_bytes(le(b))),
        Ty::Float32 => Ok(f32::from_le_bytes(le(b)) as f64),
        Ty::BFloat16 => Ok(f32::from_bits((u16::from_le_bytes(le(b)) as u32) << 16) as f64),
        // A decimal, to the nearest float.
        Ty::Decimal32 | Ty::Decimal64 | Ty::Decimal128 | Ty::Decimal256 => {
            let d = Decimal::from_value(v)?;
            Ok(d.mantissa as f64 / 10f64.powi(d.scale as i32))
        }
        t => Err(Error::conversion(t.name(), "f64", "not a float")),
    }
}

impl FromSql<'_> for f32 {
    #[inline(always)]
    fn from_value(v: Value<'_>) -> Result<Self> {
        if let Some(b) = v.plain(Ty::Float32) {
            return Ok(f32::from_le_bytes(b));
        }
        f32_of(v)
    }
}

#[inline(never)]
fn f32_of(v: Value<'_>) -> Result<f32> {
    let (n, row) = v.leaf("f32")?;
    let b = v.fixed(n, row);
    match n.ty {
        Ty::Float32 => Ok(f32::from_le_bytes(le(b))),
        Ty::BFloat16 => Ok(f32::from_bits((u16::from_le_bytes(le(b)) as u32) << 16)),
        t => Err(Error::conversion(t.name(), "f32", "not a Float32")),
    }
}

impl FromSql<'_> for bool {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, row) = v.leaf("bool")?;
        match n.ty {
            Ty::Bool | Ty::UInt8 => Ok(v.fixed(n, row).first().is_some_and(|&b| b != 0)),
            t => Err(Error::conversion(t.name(), "bool", "not a Bool")),
        }
    }
}

/// The bytes of a text value: a string, a fixed string without its zero
/// padding, JSON's text, or an enum's name.
#[inline(always)]
fn bytes_of<'r>(v: &Value<'r>, rust: &'static str) -> Result<&'r [u8]> {
    match v.col.plain_string(v.data, v.k, v.row) {
        Some(b) => Ok(b),
        None => bytes_of_any(v, rust),
    }
}

#[inline(never)]
fn bytes_of_any<'r>(v: &Value<'r>, rust: &'static str) -> Result<&'r [u8]> {
    let (n, row) = v.leaf(rust)?;
    let col: &'r Column = v.col;
    match n.ty {
        Ty::String | Ty::Json => Ok(col.string(v.data, n, row)),
        Ty::FixedString => {
            let b = col.fixed(v.data, n, row);
            let end = b.iter().rposition(|&c| c != 0).map_or(0, |i| i + 1);
            Ok(b.get(..end).unwrap_or_default())
        }
        Ty::Enum8 | Ty::Enum16 => {
            let b = col.fixed(v.data, n, row);
            let x = if n.ty == Ty::Enum8 { i8::from_le_bytes(le(b)) as i16 } else { i16::from_le_bytes(le(b)) };
            col.enum_name(n, x)
                .map(str::as_bytes)
                .ok_or_else(|| Error::conversion(n.ty.name(), rust, "a value the enum does not name"))
        }
        t => Err(Error::conversion(t.name(), rust, "not text")),
    }
}

impl<'r> FromSql<'r> for &'r str {
    #[inline(always)]
    fn from_value(v: Value<'r>) -> Result<Self> {
        std::str::from_utf8(bytes_of(&v, "&str")?).map_err(|_| Error::conversion(v.root_name(), "&str", "not UTF-8"))
    }
}

impl FromSql<'_> for String {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&str>::from_value(v).map(str::to_owned)
    }
}

impl<'r> FromSql<'r> for &'r [u8] {
    #[inline]
    fn from_value(v: Value<'r>) -> Result<Self> {
        let (n, row) = v.leaf("&[u8]")?;
        if n.ty == Ty::FixedString {
            // The bytes as they are, padding and all.
            let col: &'r Column = v.col;
            return Ok(col.fixed(v.data, n, row));
        }
        bytes_of(&v, "&[u8]")
    }
}

impl FromSql<'_> for Vec<u8> {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&[u8]>::from_value(v).map(<[u8]>::to_vec)
    }
}

/// A UUID, its bytes in the order they are written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Uuid(pub [u8; 16]);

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
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let mut out = [0u8; 16];
        let mut n = 0;
        let mut hi: Option<u8> = None;
        for c in s.bytes().filter(|&c| c != b'-') {
            let d = (c as char).to_digit(16).ok_or_else(|| Error::conversion("UUID", "&str", "not a UUID"))? as u8;
            match hi.take() {
                None => hi = Some(d),
                Some(h) => {
                    *out.get_mut(n).ok_or_else(|| Error::conversion("UUID", "&str", "not a UUID"))? = h << 4 | d;
                    n += 1;
                }
            }
        }
        if n != 16 || hi.is_some() {
            return Err(Error::conversion("UUID", "&str", "not a UUID"));
        }
        Ok(Uuid(out))
    }
}

impl FromSql<'_> for Uuid {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, row) = v.leaf("Uuid")?;
        if n.ty != Ty::Uuid {
            return Err(Error::conversion(n.ty.name(), "Uuid", "not a UUID"));
        }
        // Two little-endian halves, the high one first.
        let b = v.fixed(n, row);
        let hi = u64::from_le_bytes(le(b));
        let lo = u64::from_le_bytes(le(b.get(8..).unwrap_or_default()));
        let mut out = [0u8; 16];
        out[..8].copy_from_slice(&hi.to_be_bytes());
        out[8..].copy_from_slice(&lo.to_be_bytes());
        Ok(Uuid(out))
    }
}

impl FromSql<'_> for Ipv4Addr {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, row) = v.leaf("Ipv4Addr")?;
        match n.ty {
            Ty::Ipv4 => Ok(Ipv4Addr::from(u32::from_le_bytes(le(v.fixed(n, row))))),
            t => Err(Error::conversion(t.name(), "Ipv4Addr", "not an IPv4")),
        }
    }
}

impl FromSql<'_> for Ipv6Addr {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, row) = v.leaf("Ipv6Addr")?;
        match n.ty {
            Ty::Ipv6 => Ok(Ipv6Addr::from(le::<16>(v.fixed(n, row)))),
            Ty::Ipv4 => Ok(Ipv4Addr::from(u32::from_le_bytes(le(v.fixed(n, row)))).to_ipv6_mapped()),
            t => Err(Error::conversion(t.name(), "Ipv6Addr", "not an IP address")),
        }
    }
}

impl FromSql<'_> for IpAddr {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, _) = v.leaf("IpAddr")?;
        if n.ty == Ty::Ipv4 { Ipv4Addr::from_value(v).map(IpAddr::V4) } else { Ipv6Addr::from_value(v).map(IpAddr::V6) }
    }
}

// ---- dates and times ---------------------------------------------------------

/// A date: days since 1970-01-01, negative before.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Date(pub i32);

impl Date {
    /// The date of a year, month (1 to 12) and day (1 to 31).
    pub fn from_ymd(y: i32, m: u32, d: u32) -> Self {
        Date(days_from_civil(y as i64, m, d) as i32)
    }
    /// The year, month and day.
    pub fn ymd(self) -> (i32, u32, u32) {
        let (y, m, d) = civil_from_days(self.0 as i64);
        (y as i32, m, d)
    }
}

/// A point in time: seconds since 1970-01-01 00:00:00 UTC, negative
/// before, and nanoseconds into the second.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Timestamp {
    /// Whole seconds since the epoch.
    pub secs: i64,
    /// Nanoseconds after them, below a billion.
    pub nanos: u32,
}

impl Timestamp {
    /// The time `us` microseconds after the epoch.
    pub fn from_unix_micros(us: i64) -> Self {
        Timestamp { secs: us.div_euclid(1_000_000), nanos: (us.rem_euclid(1_000_000) * 1000) as u32 }
    }
    /// Microseconds since the epoch, rounded down.
    pub fn unix_micros(self) -> i64 {
        self.secs.saturating_mul(1_000_000).saturating_add((self.nanos / 1000) as i64)
    }
    /// The time `ns` nanoseconds after the epoch.
    pub fn from_unix_nanos(ns: i128) -> Self {
        Timestamp { secs: ns.div_euclid(1_000_000_000) as i64, nanos: ns.rem_euclid(1_000_000_000) as u32 }
    }
    /// Nanoseconds since the epoch.
    pub fn unix_nanos(self) -> i128 {
        self.secs as i128 * 1_000_000_000 + self.nanos as i128
    }
    /// The UTC date and time: year, month, day, hour, minute, second.
    pub fn utc(self) -> (i32, u32, u32, u32, u32, u32) {
        let days = self.secs.div_euclid(86400);
        let s = self.secs.rem_euclid(86400) as u32;
        let (y, m, d) = civil_from_days(days);
        (y as i32, m, d, s / 3600, s / 60 % 60, s % 60)
    }
    /// The time of a UTC date and time.
    pub fn from_utc(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32, nanos: u32) -> Self {
        let days = days_from_civil(y as i64, mo, d);
        Timestamp { secs: days * 86400 + (h * 3600 + mi * 60 + s) as i64, nanos }
    }
}

impl From<SystemTime> for Timestamp {
    fn from(t: SystemTime) -> Self {
        match t.duration_since(UNIX_EPOCH) {
            Ok(d) => Timestamp { secs: d.as_secs() as i64, nanos: d.subsec_nanos() },
            Err(e) => {
                let d = e.duration();
                Timestamp::from_unix_nanos(-(d.as_nanos() as i128))
            }
        }
    }
}

impl From<Timestamp> for SystemTime {
    fn from(t: Timestamp) -> Self {
        if t.secs >= 0 {
            UNIX_EPOCH + Duration::new(t.secs as u64, t.nanos)
        } else {
            UNIX_EPOCH - Duration::from_secs(t.secs.unsigned_abs()) + Duration::from_nanos(t.nanos as u64)
        }
    }
}

const POW10: [i64; 10] = [1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000];

#[inline(always)]
fn pow10(s: u8) -> i64 {
    POW10.get(s as usize).copied().unwrap_or(1)
}

impl Timestamp {
    /// From a `DateTime64` of precision `scale`. The usual ones divide by a
    /// constant, which costs a multiplication.
    #[inline(always)]
    fn from_ticks(ticks: i64, scale: u8) -> Self {
        let split = |unit: i64, nanos: i64| Timestamp {
            secs: ticks.div_euclid(unit),
            nanos: (ticks.rem_euclid(unit) * nanos) as u32,
        };
        match scale {
            3 => split(1_000, 1_000_000),
            6 => split(1_000_000, 1_000),
            9 => split(1_000_000_000, 1),
            s => split(pow10(s), pow10(9 - s.min(9))),
        }
    }

    /// As a `DateTime64` of precision `scale`, or `None` out of its range.
    #[inline(always)]
    fn ticks(self, scale: u8) -> Option<i64> {
        let join = |unit: i64, nanos: i64| self.secs.checked_mul(unit)?.checked_add(i64::from(self.nanos) / nanos);
        match scale {
            3 => join(1_000, 1_000_000),
            6 => join(1_000_000, 1_000),
            9 => join(1_000_000_000, 1),
            s => join(pow10(s), pow10(9 - s.min(9))),
        }
    }
}

impl FromSql<'_> for Timestamp {
    #[inline(always)]
    fn from_value(v: Value<'_>) -> Result<Self> {
        if let Some(b) = v.plain(Ty::DateTime64) {
            let scale = v.col.node(v.k).map_or(0, |n| n.scale);
            return Ok(Timestamp::from_ticks(i64::from_le_bytes(b), scale));
        }
        timestamp_of(v)
    }
}

#[inline(never)]
fn timestamp_of(v: Value<'_>) -> Result<Timestamp> {
    let (n, row) = v.leaf("Timestamp")?;
    let b = v.fixed(n, row);
    Ok(match n.ty {
        Ty::DateTime => Timestamp { secs: u32::from_le_bytes(le(b)) as i64, nanos: 0 },
        Ty::DateTime64 => Timestamp::from_ticks(i64::from_le_bytes(le(b)), n.scale),
        Ty::Date => Timestamp { secs: u16::from_le_bytes(le(b)) as i64 * 86400, nanos: 0 },
        Ty::Date32 => Timestamp { secs: i32::from_le_bytes(le(b)) as i64 * 86400, nanos: 0 },
        t => return Err(Error::conversion(t.name(), "Timestamp", "not a date or time")),
    })
}

impl FromSql<'_> for SystemTime {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        Timestamp::from_value(v).map(SystemTime::from)
    }
}

impl FromSql<'_> for Date {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, row) = v.leaf("Date")?;
        let b = v.fixed(n, row);
        match n.ty {
            Ty::Date => Ok(Date(u16::from_le_bytes(le(b)) as i32)),
            Ty::Date32 => Ok(Date(i32::from_le_bytes(le(b)))),
            t => Err(Error::conversion(t.name(), "Date", "not a Date")),
        }
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The proleptic Gregorian date of a count of days since 1970-01-01.
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

// ---- decimals --------------------------------------------------------------

/// A decimal: `mantissa` × 10^-`scale`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Decimal {
    /// The digits, as an integer.
    pub mantissa: i128,
    /// How many of them are after the point.
    pub scale: u8,
}

impl Decimal {
    /// A decimal of `mantissa` × 10^-`scale`.
    pub fn new(mantissa: i128, scale: u8) -> Self {
        Decimal { mantissa, scale }
    }

    /// The same value at another scale, if it is exact there and fits.
    pub fn rescale(self, scale: u8) -> Option<Decimal> {
        if scale >= self.scale {
            let f = 10i128.checked_pow((scale - self.scale) as u32)?;
            Some(Decimal { mantissa: self.mantissa.checked_mul(f)?, scale })
        } else {
            let f = 10i128.checked_pow((self.scale - scale) as u32)?;
            (self.mantissa % f == 0).then(|| Decimal { mantissa: self.mantissa / f, scale })
        }
    }
}

impl std::fmt::Display for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let neg = self.mantissa < 0;
        let digits = self.mantissa.unsigned_abs().to_string();
        let s = self.scale as usize;
        if neg {
            f.write_str("-")?;
        }
        if s == 0 {
            return f.write_str(&digits);
        }
        if digits.len() <= s {
            write!(f, "0.{}{digits}", "0".repeat(s - digits.len()))
        } else {
            let (a, b) = digits.split_at(digits.len() - s);
            write!(f, "{a}.{b}")
        }
    }
}

impl FromSql<'_> for Decimal {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        let (n, row) = v.leaf("Decimal")?;
        let b = v.fixed(n, row);
        let mantissa = match n.ty {
            Ty::Decimal32 => i32::from_le_bytes(le(b)) as i128,
            Ty::Decimal64 => i64::from_le_bytes(le(b)) as i128,
            Ty::Decimal128 => i128::from_le_bytes(le(b)),
            Ty::Decimal256 => match wide(b, true) {
                Some(Int::S(x)) => x,
                _ => return Err(Error::conversion("Decimal256", "Decimal", "more digits than 128 bits hold")),
            },
            t => return Err(Error::conversion(t.name(), "Decimal", "not a Decimal")),
        };
        Ok(Decimal { mantissa, scale: n.scale })
    }
}

// ---- arrays, maps and tuples ------------------------------------------------

/// An array's elements, walked without allocating.
#[derive(Clone, Copy)]
pub struct Array<'r> {
    v: Value<'r>,
    from: usize,
    to: usize,
}

impl<'r> Array<'r> {
    /// How many elements.
    pub fn len(&self) -> usize {
        self.to - self.from
    }
    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.to == self.from
    }
    /// Element `i`.
    pub fn get(&self, i: usize) -> Option<Value<'r>> {
        (i < self.len()).then(|| self.v.at(self.v.k, self.from + i))
    }
    /// The elements.
    pub fn iter(&self) -> impl Iterator<Item = Value<'r>> + 'r {
        let v = self.v;
        (self.from..self.to).map(move |row| v.at(v.k, row))
    }
}

impl<'r> FromSql<'r> for Array<'r> {
    #[inline]
    fn from_value(v: Value<'r>) -> Result<Self> {
        let (k, n, row) = v.leaf_k("Array")?;
        if n.ty != Ty::Array {
            return Err(Error::conversion(n.ty.name(), "Array", "not an Array"));
        }
        let (from, to) = v.col.bounds(v.data, n, row);
        Ok(Array { v: v.at(k + 1, 0), from, to })
    }
}

/// A type that can be an array's element, for `Vec<T>` and `&[T]`: every
/// type that converts, except `u8`, whose `Vec<u8>` and `&[u8]` are bytes,
/// a `String`. An `Array(UInt8)` reads as [`Array`] or `Vec<u16>`.
pub trait ArrayElem {}

macro_rules! array_elem {
    ($($t:ty),+) => {$(impl ArrayElem for $t {})+};
}
array_elem!(
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    u16,
    u32,
    u64,
    u128,
    usize,
    f32,
    f64,
    bool,
    String,
    Vec<u8>,
    Uuid,
    Ipv4Addr,
    Ipv6Addr,
    IpAddr,
    Date,
    Timestamp,
    SystemTime,
    Decimal
);
impl ArrayElem for str {}
impl ArrayElem for [u8] {}
impl ArrayElem for Value<'_> {}
impl ArrayElem for Array<'_> {}
impl<T> ArrayElem for Option<T> {}
impl<T: ArrayElem> ArrayElem for Vec<T> {}
impl<T: ArrayElem> ArrayElem for [T] {}
impl<T: ArrayElem, const N: usize> ArrayElem for [T; N] {}
impl<T: ArrayElem + ?Sized> ArrayElem for &T {}
impl<K, V> ArrayElem for HashMap<K, V> {}
impl<K, V> ArrayElem for BTreeMap<K, V> {}
macro_rules! array_elem_tuple {
    ($($t:ident),+) => { impl<$($t),+> ArrayElem for ($($t,)+) {} };
}
array_elem_tuple!(A);
array_elem_tuple!(A, B);
array_elem_tuple!(A, B, C);
array_elem_tuple!(A, B, C, D);
array_elem_tuple!(A, B, C, D, E);
array_elem_tuple!(A, B, C, D, E, F);

impl<'r, T: FromSql<'r> + ArrayElem> FromSql<'r> for Vec<T> {
    fn from_value(v: Value<'r>) -> Result<Self> {
        let a = Array::from_value(v)?;
        let mut out = Vec::with_capacity(a.len());
        for e in a.iter() {
            out.push(T::from_value(e)?);
        }
        Ok(out)
    }
}

/// A map's keys and values: their nodes and the rows they span.
fn map_of<'r>(v: &Value<'r>, rust: &'static str) -> Result<(Value<'r>, Value<'r>, usize, usize)> {
    let (k, n, row) = v.leaf_k(rust)?;
    if n.ty != Ty::Map {
        return Err(Error::conversion(n.ty.name(), rust, "not a Map"));
    }
    let (from, to) = v.col.bounds(v.data, n, row);
    let keys = v.at(k + 1, 0);
    let vals = v.at(v.col.next_sibling(k + 1), 0);
    Ok((keys, vals, from, to))
}

impl<'r, K: FromSql<'r> + Eq + Hash, V: FromSql<'r>> FromSql<'r> for HashMap<K, V> {
    fn from_value(v: Value<'r>) -> Result<Self> {
        let (keys, vals, from, to) = map_of(&v, "HashMap")?;
        let mut out = HashMap::with_capacity(to - from);
        for row in from..to {
            out.insert(K::from_value(keys.at(keys.k, row))?, V::from_value(vals.at(vals.k, row))?);
        }
        Ok(out)
    }
}

impl<'r, K: FromSql<'r> + Ord, V: FromSql<'r>> FromSql<'r> for BTreeMap<K, V> {
    fn from_value(v: Value<'r>) -> Result<Self> {
        let (keys, vals, from, to) = map_of(&v, "BTreeMap")?;
        let mut out = BTreeMap::new();
        for row in from..to {
            out.insert(K::from_value(keys.at(keys.k, row))?, V::from_value(vals.at(vals.k, row))?);
        }
        Ok(out)
    }
}

macro_rules! from_tuple {
    ($n:expr; $($t:ident),+) => {
        impl<'r, $($t: FromSql<'r>),+> FromSql<'r> for ($($t,)+) {
            fn from_value(v: Value<'r>) -> Result<Self> {
                let (k0, n, row) = v.leaf_k("tuple")?;
                if n.ty != Ty::Tuple {
                    return Err(Error::conversion(n.ty.name(), "tuple", "not a Tuple"));
                }
                let mut k = k0 + 1;
                let mut fields = 0;
                let mut c = k;
                while c < n.end {
                    fields += 1;
                    c = v.col.next_sibling(c);
                }
                if fields != $n {
                    return Err(Error::conversion("Tuple", "tuple", "another number of fields"));
                }
                #[allow(unused_assignments)]
                let r = ($({
                    let x = $t::from_value(v.at(k, row))?;
                    k = v.col.next_sibling(k);
                    x
                },)+);
                Ok(r)
            }
        }
    };
}
from_tuple!(1; A);
from_tuple!(2; A, B);
from_tuple!(3; A, B, C);
from_tuple!(4; A, B, C, D);
from_tuple!(5; A, B, C, D, E);
from_tuple!(6; A, B, C, D, E, F);

// Tuples sent: as parameters and into a `Tuple` column.
macro_rules! to_tuple {
    ($n:expr; $($t:ident $i:tt),+) => {
        impl<$($t: ToSql),+> ToSql for ($($t,)+) {
            fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
                p.tuple(|t| {
                    $(t.push(&self.$i)?;)+
                    Ok(())
                })
            }
            fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
                let mut e = e.value();
                let n = e.node();
                if n.ty != Ty::Tuple {
                    return Err(e.mismatch("tuple"));
                }
                let mut fields = 0;
                let mut c = e.k + 1;
                while c < n.end {
                    fields += 1;
                    c = e.col.col.next_sibling(c);
                }
                if fields != $n {
                    return Err(Error::conversion("Tuple", "tuple", "another number of fields"));
                }
                let mut k = e.k + 1;
                #[allow(unused_assignments)]
                {
                    $(
                        self.$i.encode(&mut Enc { col: e.col, k })?;
                        k = e.col.col.next_sibling(k);
                    )+
                }
                e.put(&[]);
                Ok(())
            }
        }
    };
}
to_tuple!(1; A 0);
to_tuple!(2; A 0, B 1);
to_tuple!(3; A 0, B 1, C 2);
to_tuple!(4; A 0, B 1, C 2, D 3);
to_tuple!(5; A 0, B 1, C 2, D 3, E 4);
to_tuple!(6; A 0, B 1, C 2, D 3, E 4, F 5);

/// Writes a map's entries into a `Map` column.
fn encode_map<'k, K: ToSql + 'k, V: ToSql + 'k>(
    e: &mut Enc<'_>,
    entries: impl Iterator<Item = (&'k K, &'k V)>,
    rust: &'static str,
) -> Result<()> {
    let mut e = e.value();
    if e.ty() != Ty::Map {
        return Err(e.mismatch(rust));
    }
    let kk = e.k + 1;
    let vk = e.col.col.next_sibling(kk);
    for (k, v) in entries {
        k.encode(&mut Enc { col: e.col, k: kk })?;
        v.encode(&mut Enc { col: e.col, k: vk })?;
    }
    let total = e.col.counts.get(kk).copied().unwrap_or(0) as u64;
    e.put(&total.to_le_bytes());
    Ok(())
}

impl<K: ToSql, V: ToSql, S> ToSql for HashMap<K, V, S> {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.map(|m| {
            for (k, v) in self {
                m.push(k, v)?;
            }
            Ok(())
        })
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        encode_map(e, self.iter(), "HashMap")
    }
}

impl<K: ToSql, V: ToSql> ToSql for BTreeMap<K, V> {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.map(|m| {
            for (k, v) in self {
                m.push(k, v)?;
            }
            Ok(())
        })
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        encode_map(e, self.iter(), "BTreeMap")
    }
}

// ---- parameters --------------------------------------------------------------

/// What a parameter wrote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Kind {
    #[default]
    Number,
    Text,
    Null,
    Array,
}

/// Scratch a parameter is written into, reused from one to the next.
#[derive(Default)]
pub(crate) struct ParamOut {
    pub(crate) text: Vec<u8>,
    pub(crate) ty: Vec<u8>,
    pub(crate) kind: Kind,
    tmp: Vec<u8>,
}

impl ParamOut {
    pub(crate) fn clear(&mut self) {
        self.text.clear();
        self.ty.clear();
        self.kind = Kind::Number;
    }
}

/// Where a parameter writes itself: the server binds it, never splicing
/// it into the SQL. A number, a bool or NULL takes the place of its `?` as
/// a literal, which carries nothing but itself; anything else is sent as
/// text with its type, `{p1:String}` in the SQL.
pub struct Param<'a> {
    out: &'a mut ParamOut,
    /// Inside an array, whose text holds the elements' quoted text.
    elem: bool,
    /// Whether the element's type is still wanted: an array's first.
    want_ty: bool,
    wrote_ty: bool,
    null: bool,
}

impl<'a> Param<'a> {
    pub(crate) fn top(out: &'a mut ParamOut) -> Self {
        Param { out, elem: false, want_ty: true, wrote_ty: false, null: false }
    }

    fn ty(&mut self, ty: &str) {
        if self.want_ty {
            self.out.ty.extend_from_slice(ty.as_bytes());
            self.wrote_ty = true;
            self.want_ty = false;
        }
    }

    /// A number or a bool: `f` writes its literal, digits, a sign, a point
    /// and an exponent, or `true`, `false`, `nan`, `inf`.
    pub fn number(&mut self, ty: &str, f: impl FnOnce(&mut Vec<u8>)) {
        self.ty(ty);
        f(&mut self.out.text);
        if !self.elem {
            self.out.kind = Kind::Number;
        }
    }

    /// A value in the text format of its type, `f` writing it with
    /// [`escape`] where it may hold any byte.
    pub fn text(&mut self, ty: &str, f: impl FnOnce(&mut Vec<u8>)) {
        self.ty(ty);
        if !self.elem {
            f(&mut self.out.text);
            self.out.kind = Kind::Text;
            return;
        }
        // Quoted, as an array holds it.
        let mut tmp = std::mem::take(&mut self.out.tmp);
        tmp.clear();
        f(&mut tmp);
        let t = &mut self.out.text;
        t.push(b'\'');
        for &c in &tmp {
            if c == b'\'' {
                t.push(b'\\');
            }
            t.push(c);
        }
        t.push(b'\'');
        self.out.tmp = tmp;
    }

    /// NULL.
    pub fn null(&mut self) {
        self.null = true;
        if self.elem {
            self.out.text.extend_from_slice(b"NULL");
        } else {
            self.out.kind = Kind::Null;
        }
    }

    /// An array: `f` pushes its elements.
    pub fn array(&mut self, f: impl FnOnce(&mut ArrayParam<'_>) -> Result<()>) -> Result<()> {
        let want = self.want_ty;
        self.want_ty = false;
        if want {
            self.wrote_ty = true;
            self.out.ty.extend_from_slice(b"Array(");
        }
        let ty_start = self.out.ty.len();
        self.out.text.push(b'[');
        let mut a = ArrayParam { out: self.out, n: 0, want_ty: want, has_ty: false, nullable: false };
        f(&mut a)?;
        let (has_ty, nullable) = (a.has_ty, a.nullable);
        self.out.text.push(b']');
        if want {
            if !has_ty {
                self.out.ty.extend_from_slice(b"Nothing");
            }
            if nullable && !self.out.ty.get(ty_start..).is_some_and(|t| t.starts_with(b"Nullable(")) {
                // Wrapped in place, through the reused scratch.
                let mut tmp = std::mem::take(&mut self.out.tmp);
                tmp.clear();
                tmp.extend_from_slice(self.out.ty.get(ty_start..).unwrap_or_default());
                self.out.ty.truncate(ty_start);
                self.out.ty.extend_from_slice(b"Nullable(");
                self.out.ty.extend_from_slice(&tmp);
                self.out.ty.push(b')');
                self.out.tmp = tmp;
            }
            self.out.ty.push(b')');
        }
        if !self.elem {
            self.out.kind = Kind::Array;
        }
        Ok(())
    }

    /// A tuple: `f` pushes its fields, `(a, b)`. A field that is NULL has
    /// the type `Nullable(Nothing)`.
    pub fn tuple(&mut self, f: impl FnOnce(&mut TupleParam<'_>) -> Result<()>) -> Result<()> {
        let want = self.want_ty;
        self.want_ty = false;
        if want {
            self.wrote_ty = true;
            self.out.ty.extend_from_slice(b"Tuple(");
        }
        self.out.text.push(b'(');
        let mut t = TupleParam { out: self.out, n: 0, want_ty: want };
        f(&mut t)?;
        let n = t.n;
        if n == 1 {
            // `(a)` is a parenthesized value; `(a,)` is a tuple.
            self.out.text.push(b',');
        }
        self.out.text.push(b')');
        if want {
            self.out.ty.push(b')');
        }
        if !self.elem {
            self.out.kind = Kind::Array;
        }
        Ok(())
    }

    /// A map: `f` pushes its entries, `{k: v}`. Its key and value types
    /// are those of its first entry.
    pub fn map(&mut self, f: impl FnOnce(&mut MapParam<'_>) -> Result<()>) -> Result<()> {
        let want = self.want_ty;
        self.want_ty = false;
        if want {
            self.wrote_ty = true;
            self.out.ty.extend_from_slice(b"Map(");
        }
        self.out.text.push(b'{');
        let mut m = MapParam { out: self.out, n: 0, want_ty: want };
        f(&mut m)?;
        let n = m.n;
        self.out.text.push(b'}');
        if want {
            if n == 0 {
                self.out.ty.extend_from_slice(b"String, String");
            }
            self.out.ty.push(b')');
        }
        if !self.elem {
            self.out.kind = Kind::Array;
        }
        Ok(())
    }
}

/// Writes one element of a composite parameter, with its type if wanted,
/// `Nullable(Nothing)` for a NULL, which has none.
fn elem<T: ToSql + ?Sized>(out: &mut ParamOut, want_ty: bool, v: &T) -> Result<()> {
    let mut p = Param { out, elem: true, want_ty, wrote_ty: false, null: false };
    v.to_param(&mut p)?;
    let (wrote, null) = (p.wrote_ty, p.null);
    if want_ty && !wrote {
        out.ty.extend_from_slice(if null { b"Nullable(Nothing)" } else { b"Nothing" });
    }
    Ok(())
}

/// A tuple parameter's fields.
pub struct TupleParam<'a> {
    out: &'a mut ParamOut,
    n: usize,
    want_ty: bool,
}

impl TupleParam<'_> {
    /// Appends a field.
    pub fn push<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        if self.n > 0 {
            self.out.text.push(b',');
            if self.want_ty {
                self.out.ty.extend_from_slice(b", ");
            }
        }
        self.n += 1;
        elem(self.out, self.want_ty, v)
    }
}

/// A map parameter's entries.
pub struct MapParam<'a> {
    out: &'a mut ParamOut,
    n: usize,
    want_ty: bool,
}

impl MapParam<'_> {
    /// Appends an entry.
    pub fn push<K: ToSql + ?Sized, V: ToSql + ?Sized>(&mut self, k: &K, v: &V) -> Result<()> {
        let want = self.want_ty && self.n == 0;
        if self.n > 0 {
            self.out.text.push(b',');
        }
        self.n += 1;
        elem(self.out, want, k)?;
        self.out.text.push(b':');
        if want {
            self.out.ty.extend_from_slice(b", ");
        }
        elem(self.out, want, v)
    }
}

/// An array parameter's elements.
pub struct ArrayParam<'a> {
    out: &'a mut ParamOut,
    n: usize,
    want_ty: bool,
    has_ty: bool,
    nullable: bool,
}

impl ArrayParam<'_> {
    /// Appends an element.
    pub fn push<T: ToSql + ?Sized>(&mut self, v: &T) -> Result<()> {
        if self.n > 0 {
            self.out.text.push(b',');
        }
        self.n += 1;
        let mut p =
            Param { out: self.out, elem: true, want_ty: self.want_ty && !self.has_ty, wrote_ty: false, null: false };
        v.to_param(&mut p)?;
        let (wrote, null) = (p.wrote_ty, p.null);
        self.has_ty |= wrote;
        self.nullable |= null;
        Ok(())
    }
}

/// Appends `s` in ClickHouse's escaped text format: backslash, tab,
/// newline, carriage return and NUL escaped.
pub fn escape(out: &mut Vec<u8>, s: &[u8]) {
    for &c in s {
        match c {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            0 => out.extend_from_slice(b"\\0"),
            c => out.push(c),
        }
    }
}

// ---- inserting -----------------------------------------------------------------

/// A column of an insert, its values gathered node by node.
#[derive(Default)]
pub(crate) struct EncCol {
    pub(crate) col: Column,
    /// The type the server named, which the encoders were made for.
    pub(crate) src_type: String,
    /// The type sent: the server's, `LowCardinality` left out.
    pub(crate) send_type: String,
    pub(crate) bufs: Vec<Vec<u8>>,
    pub(crate) counts: Vec<usize>,
    /// Where a column of one node stood before the row being written: its
    /// buffer's length and its count.
    pub(crate) mark: (usize, usize),
}

impl EncCol {
    pub(crate) fn prepare(&mut self, name: &str, ty: &str) -> Result<()> {
        if self.src_type != ty || self.col.nodes.is_empty() {
            self.col.set_type(ty, true)?;
            self.src_type.clear();
            self.src_type.push_str(ty);
            insert_type(ty, &mut self.send_type);
            self.bufs.resize_with(self.col.nodes.len(), Vec::new);
            self.counts.resize(self.col.nodes.len(), 0);
        }
        if self.col.name != name {
            self.col.name.clear();
            self.col.name.push_str(name);
        }
        self.clear();
        Ok(())
    }

    pub(crate) fn clear(&mut self) {
        for b in &mut self.bufs {
            b.clear();
            if b.capacity() > crate::io::BUF_KEEP {
                b.shrink_to(0);
            }
        }
        self.counts.iter_mut().for_each(|c| *c = 0);
    }
}

/// The type an insert sends for a column of type `ty`: `LowCardinality`
/// left out, its values sent as the type inside, which the server
/// converts.
fn insert_type(ty: &str, out: &mut String) {
    out.clear();
    let mut drop_close = Vec::new();
    let mut rest = ty;
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix("LowCardinality(") {
            drop_close.push(true);
            rest = r;
            continue;
        }
        let Some(c) = rest.chars().next() else { break };
        match c {
            '(' => {
                drop_close.push(false);
                out.push(c);
            }
            ')' => {
                if !drop_close.pop().unwrap_or(false) {
                    out.push(c);
                }
            }
            '\'' => {
                // A quoted name, copied as it is.
                let b = rest.as_bytes();
                let mut i = 1;
                while let Some(&d) = b.get(i) {
                    if d == b'\\' {
                        i += 1;
                    } else if d == b'\'' {
                        break;
                    }
                    i += 1;
                }
                let end = (i + 1).min(rest.len());
                out.push_str(rest.get(..end).unwrap_or_default());
                rest = rest.get(end..).unwrap_or_default();
                continue;
            }
            _ => out.push(c),
        }
        rest = rest.get(c.len_utf8()..).unwrap_or_default();
    }
}

/// Where an insert's value writes itself: one column's node.
pub struct Enc<'a> {
    pub(crate) col: &'a mut EncCol,
    pub(crate) k: usize,
}

/// What writing a value needs to know of its node.
#[derive(Clone, Copy)]
struct Shape {
    ty: Ty,
    width: usize,
    scale: u8,
    end: usize,
}

impl Enc<'_> {
    #[inline(always)]
    fn node(&self) -> Shape {
        // Not a copy of the node, which is large, for each value written.
        self.col.col.nodes.get(self.k).map_or(Shape { ty: Ty::Nothing, width: 1, scale: 0, end: 0 }, |n| Shape {
            ty: n.ty,
            width: n.width,
            scale: n.scale,
            end: n.end,
        })
    }

    #[inline(always)]
    fn ty(&self) -> Ty {
        self.col.col.nodes.get(self.k).map_or(Ty::Nothing, |n| n.ty)
    }

    /// Writes a value the column holds as these very bytes, when its type is
    /// `ty`: most values end here. `false` if it is not.
    #[inline(always)]
    fn native<const N: usize>(&mut self, ty: Ty, b: [u8; N]) -> bool {
        if self.ty() != ty {
            return false;
        }
        self.put(&b);
        true
    }

    #[inline(always)]
    fn put(&mut self, b: &[u8]) {
        if let Some(buf) = self.col.bufs.get_mut(self.k) {
            buf.extend_from_slice(b);
        }
        if let Some(c) = self.col.counts.get_mut(self.k) {
            *c += 1;
        }
    }

    #[inline(always)]
    fn put_str(&mut self, b: &[u8]) {
        if let Some(buf) = self.col.bufs.get_mut(self.k) {
            crate::proto::put_str(buf, b);
        }
        if let Some(c) = self.col.counts.get_mut(self.k) {
            *c += 1;
        }
    }

    fn enum_name(&self, v: i16) -> Option<&str> {
        self.col.col.enum_name(self.col.col.nodes.get(self.k)?, v)
    }

    fn enum_value(&self, name: &[u8]) -> Option<i16> {
        self.col.col.enum_value(self.col.col.nodes.get(self.k)?, name)
    }

    fn mismatch(&self, rust: &'static str) -> Error {
        Error::conversion(self.ty().name(), rust, "the column's type does not take this value")
    }

    /// The node a non-NULL value goes to: past a `Nullable`, whose null
    /// map gets a 0.
    #[inline(always)]
    fn value(&mut self) -> Enc<'_> {
        if self.ty() == Ty::Nullable {
            self.put(&[0]);
            return Enc { col: self.col, k: self.k + 1 };
        }
        Enc { col: self.col, k: self.k }
    }

    /// A NULL.
    fn null(&mut self) -> Result<()> {
        match self.ty() {
            Ty::Nullable => {
                self.put(&[1]);
                self.default_at(self.k + 1);
                Ok(())
            }
            Ty::Nothing => {
                self.put(&[0]);
                Ok(())
            }
            t => Err(Error::conversion(t.name(), "None", "NULL into a column that is not Nullable")),
        }
    }

    /// A default value for the subtree at `k`, under a NULL.
    fn default_at(&mut self, k: usize) {
        let Some(n) = self.col.col.nodes.get(k).copied() else { return };
        let mut e = Enc { col: self.col, k };
        match n.ty {
            Ty::Nullable => {
                e.put(&[1]);
                e.default_at(k + 1);
            }
            Ty::Array | Ty::Map => {
                let total = e.col.counts.get(k + 1).copied().unwrap_or(0) as u64;
                e.put(&total.to_le_bytes());
            }
            Ty::Tuple => {
                e.put(&[]);
                let mut c = k + 1;
                while c < n.end {
                    e.default_at(c);
                    c = e.col.col.next_sibling(c);
                }
            }
            Ty::String | Ty::Json => e.put(&[0]),
            _ => {
                if let Some(buf) = e.col.bufs.get_mut(k) {
                    buf.resize(buf.len() + n.width, 0);
                }
                if let Some(c) = e.col.counts.get_mut(k) {
                    *c += 1;
                }
            }
        }
    }

    fn int(&mut self, v: Int, rust: &'static str) -> Result<()> {
        let mut e = self.value();
        let n = e.node();
        let range = || Error::conversion(n.ty.name(), rust, "out of the column's range");
        macro_rules! put {
            ($t:ty) => {{
                let x: $t = match v {
                    Int::S(x) => <$t>::try_from(x).map_err(|_| range())?,
                    Int::U(x) => <$t>::try_from(x).map_err(|_| range())?,
                };
                e.put(&x.to_le_bytes());
            }};
        }
        match n.ty {
            Ty::Int8 => put!(i8),
            Ty::Int16 => put!(i16),
            Ty::Int32 | Ty::Time => put!(i32),
            Ty::Int64 | Ty::Time64 => put!(i64),
            Ty::Int128 => put!(i128),
            Ty::UInt8 => put!(u8),
            Ty::UInt16 => put!(u16),
            Ty::UInt32 | Ty::DateTime => put!(u32),
            Ty::UInt64 => put!(u64),
            Ty::UInt128 => put!(u128),
            Ty::Int256 | Ty::UInt256 => {
                let (lo, neg) = match v {
                    Int::S(x) if n.ty == Ty::UInt256 && x < 0 => return Err(range()),
                    Int::S(x) => (x as u128, x < 0),
                    Int::U(x) if n.ty == Ty::Int256 && x > i128::MAX as u128 => {
                        // Still fits 256 bits, as a positive number.
                        (x, false)
                    }
                    Int::U(x) => (x, false),
                };
                let mut b = [if neg { 0xff } else { 0 }; 32];
                b[..16].copy_from_slice(&lo.to_le_bytes());
                e.put(&b);
            }
            Ty::Bool => match v {
                Int::S(0) | Int::U(0) => e.put(&[0]),
                Int::S(1) | Int::U(1) => e.put(&[1]),
                _ => return Err(range()),
            },
            Ty::Enum8 | Ty::Enum16 => {
                let x = match v {
                    Int::S(x) => i16::try_from(x).map_err(|_| range())?,
                    Int::U(x) => i16::try_from(x).map_err(|_| range())?,
                };
                if e.enum_name(x).is_none() {
                    return Err(Error::conversion(n.ty.name(), rust, "a value the enum does not name"));
                }
                if n.ty == Ty::Enum8 {
                    e.put(&(x as i8).to_le_bytes());
                } else {
                    e.put(&x.to_le_bytes());
                }
            }
            t => return Err(Error::conversion(t.name(), rust, "the column's type does not take an integer")),
        }
        Ok(())
    }

    fn text(&mut self, s: &[u8], rust: &'static str) -> Result<()> {
        let mut e = self.value();
        let n = e.node();
        match n.ty {
            Ty::String | Ty::Json => e.put_str(s),
            Ty::FixedString => {
                if s.len() > n.width {
                    return Err(Error::conversion("FixedString", rust, "longer than the column's width"));
                }
                if let Some(buf) = e.col.bufs.get_mut(e.k) {
                    buf.extend_from_slice(s);
                    buf.resize(buf.len() + n.width - s.len(), 0);
                }
                if let Some(c) = e.col.counts.get_mut(e.k) {
                    *c += 1;
                }
            }
            Ty::Enum8 | Ty::Enum16 => {
                let x = e
                    .enum_value(s)
                    .ok_or_else(|| Error::conversion(n.ty.name(), rust, "a name the enum does not have"))?;
                if n.ty == Ty::Enum8 {
                    e.put(&(x as i8).to_le_bytes());
                } else {
                    e.put(&x.to_le_bytes());
                }
            }
            t => return Err(Error::conversion(t.name(), rust, "the column's type does not take text")),
        }
        Ok(())
    }

    fn time(&mut self, t: Timestamp, rust: &'static str) -> Result<()> {
        let mut e = self.value();
        let n = e.node();
        let range = || Error::conversion(n.ty.name(), rust, "out of the column's range");
        match n.ty {
            Ty::DateTime => {
                let s = u32::try_from(t.secs).map_err(|_| range())?;
                e.put(&s.to_le_bytes());
            }
            Ty::DateTime64 => {
                let ticks = t.ticks(n.scale).ok_or_else(range)?;
                e.put(&ticks.to_le_bytes());
            }
            Ty::Date => {
                let d = u16::try_from(t.secs.div_euclid(86400)).map_err(|_| range())?;
                e.put(&d.to_le_bytes());
            }
            Ty::Date32 => {
                let d = i32::try_from(t.secs.div_euclid(86400)).map_err(|_| range())?;
                e.put(&d.to_le_bytes());
            }
            ty => return Err(Error::conversion(ty.name(), rust, "the column's type does not take a time")),
        }
        Ok(())
    }

    fn float(&mut self, v: f64, rust: &'static str) -> Result<()> {
        let mut e = self.value();
        match e.ty() {
            Ty::Float64 => e.put(&v.to_le_bytes()),
            Ty::Float32 => e.put(&(v as f32).to_le_bytes()),
            Ty::BFloat16 => e.put(&(((v as f32).to_bits() >> 16) as u16).to_le_bytes()),
            t => return Err(Error::conversion(t.name(), rust, "the column's type does not take a float")),
        }
        Ok(())
    }
}

/// A type a value can be sent as: as a query parameter, and into an
/// insert's column.
pub trait ToSql {
    /// Writes the value as a query parameter.
    fn to_param(&self, p: &mut Param<'_>) -> Result<()>;
    /// Writes the value into an insert's column.
    fn encode(&self, e: &mut Enc<'_>) -> Result<()>;
}

impl<T: ToSql + ?Sized> ToSql for &T {
    #[inline(always)]
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        (**self).to_param(p)
    }
    #[inline(always)]
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        (**self).encode(e)
    }
}

impl<T: ToSql> ToSql for Option<T> {
    #[inline]
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        match self {
            Some(v) => v.to_param(p),
            None => {
                p.null();
                Ok(())
            }
        }
    }
    #[inline]
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        match self {
            Some(v) => v.encode(e),
            None => e.null(),
        }
    }
}

/// Writes an integer's digits without allocating.
fn write_int(out: &mut Vec<u8>, v: Int) {
    let (neg, mut m) = match v {
        Int::S(x) => (x < 0, x.unsigned_abs()),
        Int::U(x) => (false, x),
    };
    let mut d = [0u8; 40];
    let mut i = d.len();
    loop {
        i -= 1;
        if let Some(c) = d.get_mut(i) {
            *c = b'0' + (m % 10) as u8;
        }
        m /= 10;
        if m == 0 || i == 0 {
            break;
        }
    }
    if neg {
        out.push(b'-');
    }
    out.extend_from_slice(d.get(i..).unwrap_or_default());
}

macro_rules! to_int {
    ($($t:ident $($native:ident)?, $wide:ident, $name:expr);+ $(;)?) => {$(
        impl ToSql for $t {
            #[inline]
            fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
                p.number($name, |o| write_int(o, Int::$wide(*self as _)));
                Ok(())
            }
            #[inline]
            fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
                $(if e.native(Ty::$native, self.to_le_bytes()) {
                    return Ok(());
                })?
                e.int(Int::$wide(*self as _), stringify!($t))
            }
        }
    )+};
}
to_int!(
    i8 Int8, S, "Int64"; i16 Int16, S, "Int64"; i32 Int32, S, "Int64"; i64 Int64, S, "Int64"; isize, S, "Int64";
    i128 Int128, S, "Int128"; u8 UInt8, U, "UInt64"; u16 UInt16, U, "UInt64"; u32 UInt32, U, "UInt64";
    u64 UInt64, U, "UInt64"; usize, U, "UInt64"; u128 UInt128, U, "UInt128";
);

impl ToSql for bool {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.number("Bool", |o| o.extend_from_slice(if *self { b"true" } else { b"false" }));
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        let mut e = e.value();
        match e.ty() {
            Ty::Bool | Ty::UInt8 => {
                e.put(&[*self as u8]);
                Ok(())
            }
            _ => Err(e.mismatch("bool")),
        }
    }
}

fn write_float(out: &mut Vec<u8>, v: f64) {
    use std::io::Write;
    if v.is_nan() {
        out.extend_from_slice(b"nan");
    } else if v.is_infinite() {
        out.extend_from_slice(if v > 0.0 { b"inf" } else { b"-inf" });
    } else {
        let _ = write!(out, "{v:e}");
    }
}

impl ToSql for f64 {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.number("Float64", |o| write_float(o, *self));
        Ok(())
    }
    #[inline]
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        if e.native(Ty::Float64, self.to_le_bytes()) {
            return Ok(());
        }
        e.float(*self, "f64")
    }
}

impl ToSql for f32 {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.number("Float32", |o| write_float(o, *self as f64));
        Ok(())
    }
    #[inline]
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        if e.native(Ty::Float32, self.to_le_bytes()) {
            return Ok(());
        }
        e.float(*self as f64, "f32")
    }
}

impl ToSql for str {
    #[inline]
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.text("String", |o| escape(o, self.as_bytes()));
        Ok(())
    }
    #[inline]
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        e.text(self.as_bytes(), "&str")
    }
}

impl ToSql for String {
    #[inline]
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        self.as_str().to_param(p)
    }
    #[inline]
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        e.text(self.as_bytes(), "String")
    }
}

/// Bytes, as a `String` or `FixedString`.
impl ToSql for [u8] {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.text("String", |o| escape(o, self));
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        e.text(self, "&[u8]")
    }
}

impl<T: ToSql + ArrayElem> ToSql for Vec<T> {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        self.as_slice().to_param(p)
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        self.as_slice().encode(e)
    }
}

/// An array.
impl<T: ToSql + ArrayElem> ToSql for [T] {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.array(|a| {
            for v in self {
                a.push(v)?;
            }
            Ok(())
        })
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        let mut e = e.value();
        if e.ty() != Ty::Array {
            return Err(e.mismatch("slice"));
        }
        let k = e.k;
        for v in self {
            v.encode(&mut Enc { col: e.col, k: k + 1 })?;
        }
        let total = e.col.counts.get(k + 1).copied().unwrap_or(0) as u64;
        e.put(&total.to_le_bytes());
        Ok(())
    }
}

impl<T: ToSql + ArrayElem, const N: usize> ToSql for [T; N] {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        self.as_slice().to_param(p)
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        self.as_slice().encode(e)
    }
}

/// Writes a UTC time as `YYYY-MM-DD hh:mm:ss.nnnnnnnnn`.
fn write_time(out: &mut Vec<u8>, t: Timestamp) {
    use std::io::Write;
    let (y, mo, d, h, mi, s) = t.utc();
    let _ = write!(out, "{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{:09}", t.nanos);
}

impl ToSql for Timestamp {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        p.text("DateTime64(9, 'UTC')", |o| write_time(o, *self));
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        e.time(*self, "Timestamp")
    }
}

impl ToSql for SystemTime {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        Timestamp::from(*self).to_param(p)
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        e.time(Timestamp::from(*self), "SystemTime")
    }
}

impl ToSql for Date {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        use std::io::Write;
        let (y, m, d) = self.ymd();
        p.text("Date32", |o| {
            let _ = write!(o, "{y:04}-{m:02}-{d:02}");
        });
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        e.time(Timestamp { secs: self.0 as i64 * 86400, nanos: 0 }, "Date")
    }
}

impl ToSql for Uuid {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        use std::io::Write;
        p.text("UUID", |o| {
            let _ = write!(o, "{self}");
        });
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        let mut e = e.value();
        if e.ty() != Ty::Uuid {
            return Err(e.mismatch("Uuid"));
        }
        let hi = u64::from_be_bytes(le(&self.0));
        let lo = u64::from_be_bytes(le(self.0.get(8..).unwrap_or_default()));
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&hi.to_le_bytes());
        b[8..].copy_from_slice(&lo.to_le_bytes());
        e.put(&b);
        Ok(())
    }
}

impl ToSql for Ipv4Addr {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        use std::io::Write;
        p.text("IPv4", |o| {
            let _ = write!(o, "{self}");
        });
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        let mut e = e.value();
        match e.ty() {
            Ty::Ipv4 => e.put(&u32::from(*self).to_le_bytes()),
            Ty::Ipv6 => e.put(&self.to_ipv6_mapped().octets()),
            _ => return Err(e.mismatch("Ipv4Addr")),
        }
        Ok(())
    }
}

impl ToSql for Ipv6Addr {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        use std::io::Write;
        p.text("IPv6", |o| {
            let _ = write!(o, "{self}");
        });
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        let mut e = e.value();
        if e.ty() != Ty::Ipv6 {
            return Err(e.mismatch("Ipv6Addr"));
        }
        e.put(&self.octets());
        Ok(())
    }
}

impl ToSql for IpAddr {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        match self {
            IpAddr::V4(a) => a.to_param(p),
            IpAddr::V6(a) => a.to_param(p),
        }
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        match self {
            IpAddr::V4(a) => a.encode(e),
            IpAddr::V6(a) => a.encode(e),
        }
    }
}

impl ToSql for Decimal {
    fn to_param(&self, p: &mut Param<'_>) -> Result<()> {
        use std::io::Write;
        let mut ty = [0u8; 24];
        let mut w = &mut ty[..];
        let _ = write!(w, "Decimal(38, {})", self.scale.min(38));
        let left = w.len();
        let ty = std::str::from_utf8(ty.get(..24 - left).unwrap_or_default()).unwrap_or("Decimal(38, 0)");
        p.text(ty, |o| {
            let _ = write!(o, "{self}");
        });
        Ok(())
    }
    fn encode(&self, e: &mut Enc<'_>) -> Result<()> {
        let mut e = e.value();
        let n = e.node();
        let range = || Error::conversion(n.ty.name(), "Decimal", "does not fit the column's precision and scale");
        let m = self.rescale(n.scale).ok_or_else(range)?.mantissa;
        match n.ty {
            Ty::Decimal32 => e.put(&i32::try_from(m).map_err(|_| range())?.to_le_bytes()),
            Ty::Decimal64 => e.put(&i64::try_from(m).map_err(|_| range())?.to_le_bytes()),
            Ty::Decimal128 => e.put(&m.to_le_bytes()),
            Ty::Decimal256 => {
                let mut b = [if m < 0 { 0xff } else { 0 }; 32];
                b[..16].copy_from_slice(&m.to_le_bytes());
                e.put(&b);
            }
            _ => return Err(e.mismatch("Decimal")),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates() {
        for (y, m, d) in [(1970, 1, 1), (2000, 2, 29), (1900, 1, 1), (2299, 12, 31), (1969, 12, 31)] {
            let days = days_from_civil(y, m, d);
            assert_eq!(civil_from_days(days), (y, m, d));
        }
        assert_eq!(days_from_civil(1970, 1, 2), 1);
        let t = Timestamp::from_utc(2026, 1, 2, 3, 4, 5, 6);
        assert_eq!(t.utc(), (2026, 1, 2, 3, 4, 5));
        let mut o = Vec::new();
        write_time(&mut o, t);
        assert_eq!(o, b"2026-01-02 03:04:05.000000006");
        assert_eq!(Timestamp::from_unix_micros(-1), Timestamp { secs: -1, nanos: 999_999_000 });
        // Whole multiples of 100 ns: Windows keeps SystemTime in those.
        assert_eq!(SystemTime::from(Timestamp { secs: -2, nanos: 500 }), UNIX_EPOCH - Duration::new(1, 999_999_500));
        assert_eq!(Timestamp::from(UNIX_EPOCH - Duration::new(1, 999_999_500)), Timestamp { secs: -2, nanos: 500 });
    }

    #[test]
    fn decimals_and_uuids() {
        assert_eq!(Decimal::new(-12345, 2).to_string(), "-123.45");
        assert_eq!(Decimal::new(5, 3).to_string(), "0.005");
        assert_eq!(Decimal::new(150, 2).rescale(1), Some(Decimal::new(15, 1)));
        assert_eq!(Decimal::new(155, 2).rescale(1), None);
        let u: Uuid = "61f0c404-5cb3-11e7-907b-a6006ad3dba0".parse().unwrap();
        assert_eq!(u.to_string(), "61f0c404-5cb3-11e7-907b-a6006ad3dba0");
        assert!("61f0c404".parse::<Uuid>().is_err());
    }

    #[test]
    fn insert_types() {
        let mut s = String::new();
        insert_type("Map(LowCardinality(String), Array(LowCardinality(Nullable(String))))", &mut s);
        assert_eq!(s, "Map(String, Array(Nullable(String)))");
        insert_type("Enum8('LowCardinality(' = 1)", &mut s);
        assert_eq!(s, "Enum8('LowCardinality(' = 1)");
    }

    #[test]
    fn params() {
        let mut out = ParamOut::default();
        let v: Vec<Option<&str>> = vec![Some("a'b"), None];
        v.to_param(&mut Param::top(&mut out)).unwrap();
        assert_eq!(out.text, b"['a\\'b',NULL]");
        assert_eq!(out.ty, b"Array(Nullable(String))");
        assert_eq!(out.kind, Kind::Array);
        out.clear();
        let v: Vec<Vec<i64>> = vec![vec![1, -2], vec![]];
        v.to_param(&mut Param::top(&mut out)).unwrap();
        assert_eq!(out.text, b"[[1,-2],[]]");
        assert_eq!(out.ty, b"Array(Array(Int64))");
        out.clear();
        let v: Vec<i64> = vec![];
        v.to_param(&mut Param::top(&mut out)).unwrap();
        assert_eq!((out.text.as_slice(), out.ty.as_slice()), (&b"[]"[..], &b"Array(Nothing)"[..]));
        out.clear();
        i64::MIN.to_param(&mut Param::top(&mut out)).unwrap();
        assert_eq!(out.text, b"-9223372036854775808");
        out.clear();
        Decimal::new(-5, 1).to_param(&mut Param::top(&mut out)).unwrap();
        assert_eq!((out.text.as_slice(), out.ty.as_slice()), (&b"-0.5"[..], &b"Decimal(38, 1)"[..]));
    }
}

#[cfg(test)]
mod ticks_tests {
    use super::*;

    /// The precisions that divide by a constant agree with the rest, and
    /// both ways round, before 1970 too.
    #[test]
    fn ticks_of_every_precision() {
        for scale in 0..=9u8 {
            let unit = 10i64.pow(scale.into());
            for ticks in
                [0, 1, -1, unit - 1, unit, -unit, -unit - 1, 1_767_323_045 * unit + 7 % unit, i64::MAX, i64::MIN]
            {
                let t = Timestamp::from_ticks(ticks, scale);
                assert_eq!(t.secs, ticks.div_euclid(unit), "{ticks} at {scale}");
                assert_eq!(t.nanos as i64, ticks.rem_euclid(unit) * 10i64.pow(9 - u32::from(scale)));
                if ticks != i64::MIN {
                    assert_eq!(t.ticks(scale), Some(ticks), "{ticks} at {scale}");
                }
            }
            let far = Timestamp { secs: i64::MAX, nanos: 0 };
            assert_eq!(far.ticks(scale), (scale == 0).then_some(i64::MAX));
        }
    }
}
