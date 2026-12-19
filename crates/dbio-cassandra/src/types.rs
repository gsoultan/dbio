//! Conversions between Rust values and CQL's.
//!
//! | CQL | Rust |
//! | :--- | :--- |
//! | `tinyint` … `bigint`, `counter`, `varint` | `i8` … `i64`, `i128`, `u16` … `u64` (checked narrowing and widening) |
//! | `float`, `double` | `f32`, `f64` |
//! | `decimal` | [`Decimal`] |
//! | `ascii`, `text` | `&str`, `String` |
//! | `blob` | `&[u8]`, `Vec<u8>` (and any value's raw bytes) |
//! | `boolean` | `bool` |
//! | `uuid`, `timeuuid` | [`Uuid`] |
//! | `timestamp` | `SystemTime`, `i64` (milliseconds) |
//! | `date` | [`Date`] |
//! | `time` | `Duration` (since midnight), `i64` (nanoseconds) |
//! | `duration` | [`CqlDuration`] |
//! | `inet` | `IpAddr`, `Ipv4Addr`, `Ipv6Addr` |
//! | `list`, `set` | [`List`] (read in place), `Vec`, `HashSet`, `BTreeSet`; slices and arrays to write |
//! | `map` | [`Map`] (read in place), `HashMap`, `BTreeMap` |
//! | `tuple` | Rust tuples |
//! | user-defined types | [`Udt`] to read, [`write_udt`] to write |
//! | `vector<T, n>` | `Vec<T>`, slices and arrays |
//! | null | `Option<T>`; [`Unset`] leaves a marker unset |

use crate::error::{Error, Result};
use crate::meta::{Type, bad, type_id as t, wrong};
use crate::proto::Notation;
use dbio_core::buf::Reader;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{BuildHasher, Hash};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// What [`ToCql::to_cql`] wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsNull {
    /// A value.
    No,
    /// Null: nothing was written.
    Yes,
    /// Nothing was written, and the marker is left unset (see [`Unset`]).
    Unset,
}

/// A value that can be sent for a bind marker.
///
/// `to_cql` writes the value's bytes, without their length, straight into
/// the request, encoded as the marker's type `ty`, and never allocates.
pub trait ToCql {
    /// Writes the value.
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull>;
}

/// A value that can be read from a column.
///
/// `'a` is the lifetime of the row, so `&str`, `&[u8]`, [`List`], [`Map`]
/// and [`Udt`] borrow the bytes received and copy nothing.
pub trait FromCql<'a>: Sized {
    /// Decodes a value of type `ty`.
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self>;
    /// Decodes null. Only `Option` accepts it.
    fn from_null(ty: Type<'a>) -> Result<Self> {
        Err(bad::<Self>(ty, "null into a type that cannot hold it"))
    }
}

/// Writes `v` as a `[bytes]` of type `ty`: its length, then it.
#[inline]
pub(crate) fn write_value<V: ToCql + ?Sized>(v: &V, ty: Type<'_>, out: &mut Vec<u8>) -> Result<()> {
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    let n = match v.to_cql(ty, out) {
        Ok(IsNull::No) => {
            let n = out.len() - at - 4;
            i32::try_from(n).map_err(|_| Error::Usage("a value larger than 2 GiB"))?
        }
        Ok(IsNull::Yes) => -1,
        Ok(IsNull::Unset) => -2,
        Err(e) => {
            out.truncate(at);
            return Err(e);
        }
    };
    if let Some(slot) = out.get_mut(at..at + 4) {
        slot.copy_from_slice(&n.to_be_bytes());
    }
    Ok(())
}

/// Writes an element of a collection, which cannot be null or unset.
fn write_elem<V: ToCql + ?Sized>(v: &V, ty: Type<'_>, out: &mut Vec<u8>) -> Result<()> {
    let at = out.len();
    write_value(v, ty, out)?;
    match out.get(at..at + 4) {
        Some([0xff, 0xff, 0xff, _]) => Err(bad::<V>(ty, "null in a collection")),
        _ => Ok(()),
    }
}

/// Reads a `[bytes]`: `None` is null.
#[inline]
fn read_value<'a>(r: &mut Reader<'a>, ty: Type<'_>) -> Result<Option<&'a [u8]>> {
    r.value().ok_or_else(|| bad::<[u8]>(ty, "a value cut short"))
}

#[inline]
fn decode<'a, T: FromCql<'a>>(ty: Type<'a>, v: Option<&'a [u8]>) -> Result<T> {
    match v {
        Some(raw) => T::from_cql(ty, raw),
        None => T::from_null(ty),
    }
}

/// Leaves a bind marker unset: an `INSERT` writes no value for its column,
/// where null would write a tombstone.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unset;

impl ToCql for Unset {
    #[inline]
    fn to_cql(&self, _: Type<'_>, _: &mut Vec<u8>) -> Result<IsNull> {
        Ok(IsNull::Unset)
    }
}

impl<T: ToCql + ?Sized> ToCql for &T {
    #[inline(always)]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        (**self).to_cql(ty, out)
    }
}

impl<T: ToCql + ?Sized> ToCql for Box<T> {
    #[inline(always)]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        (**self).to_cql(ty, out)
    }
}

impl<T: ToCql> ToCql for Option<T> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match self {
            Some(v) => v.to_cql(ty, out),
            None => Ok(IsNull::Yes),
        }
    }
}

impl<'a, T: FromCql<'a>> FromCql<'a> for Option<T> {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        T::from_cql(ty, raw).map(Some)
    }
    #[inline]
    fn from_null(_: Type<'a>) -> Result<Self> {
        Ok(None)
    }
}

// Integers.

/// Writes `v` as the integer type `ty` is, checking that it fits.
fn put_int<R: ?Sized>(v: i128, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
    let range = || bad::<R>(ty, "out of the column's range");
    match ty.id() {
        t::TINYINT => out.push(i8::try_from(v).map_err(|_| range())? as u8),
        t::SMALLINT => out.extend_from_slice(&i16::try_from(v).map_err(|_| range())?.to_be_bytes()),
        t::INT => out.extend_from_slice(&i32::try_from(v).map_err(|_| range())?.to_be_bytes()),
        t::BIGINT | t::COUNTER | t::TIMESTAMP => {
            out.extend_from_slice(&i64::try_from(v).map_err(|_| range())?.to_be_bytes())
        }
        t::TIME => {
            if !(0..86_400_000_000_000).contains(&v) {
                return Err(range());
            }
            out.extend_from_slice(&(v as i64).to_be_bytes())
        }
        t::VARINT => put_varint(v, out),
        _ => return Err(wrong::<R>(ty)),
    }
    Ok(IsNull::No)
}

/// The shortest two's complement big-endian bytes of `v`.
fn put_varint(v: i128, out: &mut Vec<u8>) {
    let b = v.to_be_bytes();
    let mut i = 0;
    while i < 15 {
        let (Some(&x), Some(&y)) = (b.get(i), b.get(i + 1)) else { break };
        if (x == 0 && y & 0x80 == 0) || (x == 0xff && y & 0x80 != 0) {
            i += 1;
        } else {
            break;
        }
    }
    out.extend_from_slice(b.get(i..).unwrap_or_default());
}

/// A two's complement big-endian integer of up to 16 bytes.
fn varint(raw: &[u8]) -> Option<i128> {
    if raw.is_empty() || raw.len() > 16 {
        return None;
    }
    let neg = raw.first().is_some_and(|b| b & 0x80 != 0);
    let mut b = if neg { [0xff; 16] } else { [0; 16] };
    b.get_mut(16 - raw.len()..)?.copy_from_slice(raw);
    Some(i128::from_be_bytes(b))
}

/// Reads any integer type as an `i128`.
fn get_int<R>(ty: Type<'_>, raw: &[u8]) -> Result<i128> {
    let size = || bad::<R>(ty, "a value of the wrong size");
    Ok(match ty.id() {
        t::TINYINT => i8::from_be_bytes(raw.try_into().map_err(|_| size())?) as i128,
        t::SMALLINT => i16::from_be_bytes(raw.try_into().map_err(|_| size())?) as i128,
        t::INT => i32::from_be_bytes(raw.try_into().map_err(|_| size())?) as i128,
        t::BIGINT | t::COUNTER | t::TIMESTAMP | t::TIME => {
            i64::from_be_bytes(raw.try_into().map_err(|_| size())?) as i128
        }
        t::VARINT => varint(raw).ok_or_else(|| bad::<R>(ty, "a varint too large for the type"))?,
        _ => return Err(wrong::<R>(ty)),
    })
}

macro_rules! int_type {
    ($($t:ty),*) => {$(
        impl ToCql for $t {
            #[inline]
            fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
                put_int::<$t>(*self as i128, ty, out)
            }
        }

        impl<'a> FromCql<'a> for $t {
            #[inline]
            fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
                <$t>::try_from(get_int::<$t>(ty, raw)?).map_err(|_| bad::<$t>(ty, "out of the type's range"))
            }
        }
    )*};
}
// No `u8`: `[u8]` and `Vec<u8>` are blobs. `tinyint` is `i8`.
int_type!(i8, i16, i32, i64, i128, u16, u32, u64);

impl ToCql for bool {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::BOOLEAN {
            return Err(wrong::<bool>(ty));
        }
        out.push(*self as u8);
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for bool {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        match (ty.id(), raw) {
            (t::BOOLEAN, [b]) => Ok(*b != 0),
            (t::BOOLEAN, _) => Err(bad::<bool>(ty, "a value of the wrong size")),
            _ => Err(wrong::<bool>(ty)),
        }
    }
}

impl ToCql for f32 {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty.id() {
            t::FLOAT => out.extend_from_slice(&self.to_be_bytes()),
            t::DOUBLE => out.extend_from_slice(&(*self as f64).to_be_bytes()),
            _ => return Err(wrong::<f32>(ty)),
        }
        Ok(IsNull::No)
    }
}

impl ToCql for f64 {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty.id() {
            t::DOUBLE => out.extend_from_slice(&self.to_be_bytes()),
            // Only what a float holds exactly: nothing is rounded unseen.
            t::FLOAT if (*self as f32) as f64 == *self || self.is_nan() => {
                out.extend_from_slice(&(*self as f32).to_be_bytes())
            }
            t::FLOAT => return Err(bad::<f64>(ty, "a value a float cannot hold exactly")),
            _ => return Err(wrong::<f64>(ty)),
        }
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for f32 {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        match ty.id() {
            t::FLOAT => {
                Ok(f32::from_be_bytes(raw.try_into().map_err(|_| bad::<f32>(ty, "a value of the wrong size"))?))
            }
            _ => Err(wrong::<f32>(ty)),
        }
    }
}

impl<'a> FromCql<'a> for f64 {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        let size = || bad::<f64>(ty, "a value of the wrong size");
        match ty.id() {
            t::DOUBLE => Ok(f64::from_be_bytes(raw.try_into().map_err(|_| size())?)),
            t::FLOAT => Ok(f32::from_be_bytes(raw.try_into().map_err(|_| size())?) as f64),
            _ => Err(wrong::<f64>(ty)),
        }
    }
}

// Text and bytes.

impl ToCql for str {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty.id() {
            t::VARCHAR => {}
            t::ASCII if self.is_ascii() => {}
            t::ASCII => return Err(bad::<str>(ty, "text that is not ASCII")),
            _ => return Err(wrong::<str>(ty)),
        }
        out.extend_from_slice(self.as_bytes());
        Ok(IsNull::No)
    }
}

impl ToCql for String {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        self.as_str().to_cql(ty, out)
    }
}

impl<'a> FromCql<'a> for &'a str {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        match ty.id() {
            t::VARCHAR | t::ASCII => std::str::from_utf8(raw).map_err(|_| bad::<&str>(ty, "text that is not UTF-8")),
            _ => Err(wrong::<&str>(ty)),
        }
    }
}

impl<'a> FromCql<'a> for String {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        <&str>::from_cql(ty, raw).map(str::to_owned)
    }
}

impl<'a> FromCql<'a> for Box<str> {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        <&str>::from_cql(ty, raw).map(Box::from)
    }
}

impl ToCql for [u8] {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty.id() {
            t::BLOB | t::CUSTOM => {
                out.extend_from_slice(self);
                Ok(IsNull::No)
            }
            _ => Err(wrong::<[u8]>(ty)),
        }
    }
}

impl ToCql for Vec<u8> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        self.as_slice().to_cql(ty, out)
    }
}

/// Any column's value as the bytes the server sent: `blob`'s contents, or
/// another type's encoding.
impl<'a> FromCql<'a> for &'a [u8] {
    #[inline]
    fn from_cql(_: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        Ok(raw)
    }
}

impl<'a> FromCql<'a> for Vec<u8> {
    #[inline]
    fn from_cql(_: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        Ok(raw.to_vec())
    }
}

/// A value already encoded as its CQL type, sent as it is.
#[derive(Clone, Copy, Debug)]
pub struct RawValue<'a>(pub &'a [u8]);

impl ToCql for RawValue<'_> {
    #[inline]
    fn to_cql(&self, _: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        out.extend_from_slice(self.0);
        Ok(IsNull::No)
    }
}

// UUIDs.

/// A `uuid` or `timeuuid`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    /// The UUID of these bytes.
    pub const fn from_bytes(b: [u8; 16]) -> Self {
        Uuid(b)
    }

    /// Its bytes.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// A random (version 4) UUID, from the operating system's generator.
    pub fn new_v4() -> Self {
        let mut b = [0u8; 16];
        Self::fill(&mut b);
        b[6] = (b[6] & 0x0f) | 0x40;
        b[8] = (b[8] & 0x3f) | 0x80;
        Uuid(b)
    }

    fn fill(b: &mut [u8]) {
        if dbio_core::random::fill_random(b).is_err() {
            // No generator: the clock's bits, mixed, serve for uniqueness.
            let mut x = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0x9e37, |d| d.as_nanos() as u64);
            for v in b.iter_mut() {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *v = x as u8;
            }
        }
    }

    /// A time-based (version 1) UUID for `time`, as `timeuuid` columns hold,
    /// with a random clock sequence and node.
    pub fn time_based(time: SystemTime) -> Self {
        let mut b = [0u8; 16];
        Self::fill(&mut b[8..]);
        // 100-nanosecond intervals since 1582-10-15, the Gregorian reform.
        const GREGORIAN: u64 = 0x01b2_1dd2_1381_4000;
        let ticks = match time.duration_since(UNIX_EPOCH) {
            Ok(d) => GREGORIAN.wrapping_add((d.as_nanos() / 100) as u64),
            Err(e) => GREGORIAN.wrapping_sub((e.duration().as_nanos() / 100) as u64),
        };
        b[0..4].copy_from_slice(&(ticks as u32).to_be_bytes());
        b[4..6].copy_from_slice(&((ticks >> 32) as u16).to_be_bytes());
        b[6..8].copy_from_slice(&(((ticks >> 48) as u16 & 0x0fff) | 0x1000).to_be_bytes());
        b[8] = (b[8] & 0x3f) | 0x80;
        Uuid(b)
    }

    /// The UUID's version.
    pub fn version(&self) -> u8 {
        self.0[6] >> 4
    }

    /// When a version 1 UUID was made; `None` for other versions.
    pub fn time(&self) -> Option<SystemTime> {
        if self.version() != 1 {
            return None;
        }
        let b = &self.0;
        let ticks = (u64::from(u16::from_be_bytes([b[6], b[7]]) & 0x0fff) << 48)
            | (u64::from(u16::from_be_bytes([b[4], b[5]])) << 32)
            | u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]]));
        const GREGORIAN: u64 = 0x01b2_1dd2_1381_4000;
        let unix = ticks as i128 - GREGORIAN as i128;
        let d = Duration::from_nanos((unix.unsigned_abs() * 100).min(u64::MAX as u128) as u64);
        if unix >= 0 { UNIX_EPOCH.checked_add(d) } else { UNIX_EPOCH.checked_sub(d) }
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

impl std::fmt::Debug for Uuid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::str::FromStr for Uuid {
    type Err = Error;

    /// Parses the canonical form, or 32 hex digits.
    fn from_str(s: &str) -> Result<Self> {
        let invalid = || Error::Usage("an invalid UUID");
        let dashed = s.len() == 36;
        let mut out = [0u8; 16];
        let mut n = 0;
        let mut hi = None;
        for (i, c) in s.bytes().enumerate() {
            if dashed && matches!(i, 8 | 13 | 18 | 23) {
                if c != b'-' {
                    return Err(invalid());
                }
                continue;
            }
            let d = (c as char).to_digit(16).ok_or_else(invalid)? as u8;
            match hi.take() {
                None => hi = Some(d),
                Some(h) => {
                    *out.get_mut(n).ok_or_else(invalid)? = h << 4 | d;
                    n += 1;
                }
            }
        }
        if n != 16 || hi.is_some() {
            return Err(invalid());
        }
        Ok(Uuid(out))
    }
}

impl ToCql for Uuid {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty.id() {
            t::UUID => {}
            t::TIMEUUID if self.version() == 1 => {}
            t::TIMEUUID => return Err(bad::<Uuid>(ty, "a UUID that is not time-based")),
            _ => return Err(wrong::<Uuid>(ty)),
        }
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for Uuid {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        match ty.id() {
            t::UUID | t::TIMEUUID => {
                Ok(Uuid(raw.try_into().map_err(|_| bad::<Uuid>(ty, "a value of the wrong size"))?))
            }
            _ => Err(wrong::<Uuid>(ty)),
        }
    }
}

// Addresses.

impl ToCql for IpAddr {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        match self {
            IpAddr::V4(a) => a.to_cql(ty, out),
            IpAddr::V6(a) => a.to_cql(ty, out),
        }
    }
}

impl ToCql for Ipv4Addr {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::INET {
            return Err(wrong::<Ipv4Addr>(ty));
        }
        out.extend_from_slice(&self.octets());
        Ok(IsNull::No)
    }
}

impl ToCql for Ipv6Addr {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::INET {
            return Err(wrong::<Ipv6Addr>(ty));
        }
        out.extend_from_slice(&self.octets());
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for IpAddr {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::INET {
            return Err(wrong::<IpAddr>(ty));
        }
        if let Ok(b) = <[u8; 4]>::try_from(raw) {
            return Ok(IpAddr::from(b));
        }
        if let Ok(b) = <[u8; 16]>::try_from(raw) {
            return Ok(IpAddr::from(b));
        }
        Err(bad::<IpAddr>(ty, "an address of neither 4 nor 16 bytes"))
    }
}

impl<'a> FromCql<'a> for Ipv4Addr {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        match IpAddr::from_cql(ty, raw)? {
            IpAddr::V4(a) => Ok(a),
            IpAddr::V6(_) => Err(bad::<Ipv4Addr>(ty, "an IPv6 address")),
        }
    }
}

impl<'a> FromCql<'a> for Ipv6Addr {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        match IpAddr::from_cql(ty, raw)? {
            IpAddr::V4(a) => Ok(a.to_ipv6_mapped()),
            IpAddr::V6(a) => Ok(a),
        }
    }
}

// Times.

impl ToCql for SystemTime {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::TIMESTAMP {
            return Err(wrong::<SystemTime>(ty));
        }
        let ms = match self.duration_since(UNIX_EPOCH) {
            Ok(d) => i64::try_from(d.as_millis()),
            Err(e) => i64::try_from(e.duration().as_millis()).map(|m| -m),
        }
        .map_err(|_| bad::<SystemTime>(ty, "out of the column's range"))?;
        out.extend_from_slice(&ms.to_be_bytes());
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for SystemTime {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::TIMESTAMP {
            return Err(wrong::<SystemTime>(ty));
        }
        let ms = i64::from_be_bytes(raw.try_into().map_err(|_| bad::<SystemTime>(ty, "a value of the wrong size"))?);
        let d = Duration::from_millis(ms.unsigned_abs());
        if ms >= 0 { UNIX_EPOCH.checked_add(d) } else { UNIX_EPOCH.checked_sub(d) }
            .ok_or_else(|| bad::<SystemTime>(ty, "out of the platform's range"))
    }
}

/// A `time`: nanoseconds since midnight.
impl ToCql for Duration {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::TIME {
            return Err(wrong::<Duration>(ty));
        }
        put_int::<Duration>(self.as_nanos() as i128, ty, out)
    }
}

impl<'a> FromCql<'a> for Duration {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::TIME {
            return Err(wrong::<Duration>(ty));
        }
        let ns = i64::from_be_bytes(raw.try_into().map_err(|_| bad::<Duration>(ty, "a value of the wrong size"))?);
        u64::try_from(ns).map(Duration::from_nanos).map_err(|_| bad::<Duration>(ty, "a negative time"))
    }
}

/// A `date`: days, centred on 2^31 at 1970-01-01, as the protocol holds
/// them.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Date(pub u32);

const DATE_EPOCH: i64 = 1 << 31;

impl Date {
    /// The date this many days from 1970-01-01, if CQL can hold it.
    pub fn from_days_since_epoch(days: i64) -> Option<Self> {
        u32::try_from(days.checked_add(DATE_EPOCH)?).ok().map(Date)
    }

    /// Days from 1970-01-01.
    pub fn days_since_epoch(self) -> i64 {
        self.0 as i64 - DATE_EPOCH
    }

    /// The date of a year, month (1–12) and day (1–31) of the proleptic
    /// Gregorian calendar, if valid.
    pub fn from_ymd(year: i32, month: u32, day: u32) -> Option<Self> {
        if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year as i64, month) {
            return None;
        }
        // Howard Hinnant's days_from_civil.
        let y = year as i64 - (month <= 2) as i64;
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let m = month as i64;
        let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as i64 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        Self::from_days_since_epoch(era * 146_097 + doe - 719_468)
    }

    /// The year, month (1–12) and day (1–31).
    pub fn ymd(self) -> (i64, u32, u32) {
        let z = self.days_since_epoch() + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
        let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
        (yoe + era * 400 + (m <= 2) as i64, m, d)
    }
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

impl std::fmt::Display for Date {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (y, m, d) = self.ymd();
        write!(f, "{y:04}-{m:02}-{d:02}")
    }
}

impl ToCql for Date {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::DATE {
            return Err(wrong::<Date>(ty));
        }
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for Date {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::DATE {
            return Err(wrong::<Date>(ty));
        }
        Ok(Date(u32::from_be_bytes(raw.try_into().map_err(|_| bad::<Date>(ty, "a value of the wrong size"))?)))
    }
}

/// A `duration`: months, days and nanoseconds, kept apart as their lengths
/// vary.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct CqlDuration {
    /// Months.
    pub months: i32,
    /// Days.
    pub days: i32,
    /// Nanoseconds.
    pub nanos: i64,
}

impl std::fmt::Display for CqlDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.months != 0 {
            write!(f, "{}mo", self.months)?;
        }
        if self.days != 0 {
            write!(f, "{}d", self.days)?;
        }
        if self.nanos != 0 || (self.months == 0 && self.days == 0) {
            write!(f, "{}ns", self.nanos)?;
        }
        Ok(())
    }
}

/// Reads an unsigned variable-length integer, as durations and vectors
/// write them.
pub(crate) fn read_uvint(b: &mut &[u8]) -> Option<u64> {
    let (&first, rest) = b.split_first()?;
    let extra = first.leading_ones() as usize;
    let (tail, rest) = (rest.get(..extra)?, rest.get(extra..)?);
    let mut v = if extra >= 8 { 0 } else { (first & (0xff >> extra)) as u64 };
    for &x in tail {
        v = v << 8 | x as u64;
    }
    *b = rest;
    Some(v)
}

fn read_vint(b: &mut &[u8]) -> Option<i64> {
    let u = read_uvint(b)?;
    Some((u >> 1) as i64 ^ -((u & 1) as i64))
}

/// An unsigned variable-length integer's bytes, and how many there are.
fn uvint_bytes(v: u64) -> ([u8; 9], usize) {
    let mut extra = 0usize;
    while extra < 8 && v >= 1u64 << (7 * (extra + 1)) {
        extra += 1;
    }
    let mut buf = [0u8; 9];
    let mut x = v;
    for i in (1..=extra).rev() {
        if let Some(s) = buf.get_mut(i) {
            *s = x as u8;
        }
        x >>= 8;
    }
    buf[0] = if extra == 8 { 0xff } else { (x as u8) | (0xff00u16 >> extra) as u8 };
    (buf, extra + 1)
}

pub(crate) fn put_uvint(out: &mut Vec<u8>, v: u64) {
    let (b, n) = uvint_bytes(v);
    out.extend_from_slice(b.get(..n).unwrap_or_default());
}

fn put_vint(out: &mut Vec<u8>, v: i64) {
    put_uvint(out, ((v << 1) ^ (v >> 63)) as u64);
}

impl ToCql for CqlDuration {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::DURATION {
            return Err(wrong::<CqlDuration>(ty));
        }
        put_vint(out, self.months as i64);
        put_vint(out, self.days as i64);
        put_vint(out, self.nanos);
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for CqlDuration {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::DURATION {
            return Err(wrong::<CqlDuration>(ty));
        }
        let mut b = raw;
        let (Some(m), Some(d), Some(n)) = (read_vint(&mut b), read_vint(&mut b), read_vint(&mut b)) else {
            return Err(bad::<CqlDuration>(ty, "a malformed duration"));
        };
        match (i32::try_from(m), i32::try_from(d)) {
            (Ok(months), Ok(days)) if b.is_empty() => Ok(CqlDuration { months, days, nanos: n }),
            _ => Err(bad::<CqlDuration>(ty, "a malformed duration")),
        }
    }
}

/// A `decimal`: `unscaled × 10^-scale`, exact. Values whose unscaled part
/// needs more than 128 bits are read as `&[u8]`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct Decimal {
    /// The digits, as an integer.
    pub unscaled: i128,
    /// The power of ten they are divided by.
    pub scale: i32,
}

impl std::fmt::Display for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let digits = self.unscaled.unsigned_abs();
        if self.unscaled < 0 {
            f.write_str("-")?;
        }
        if self.scale <= 0 {
            write!(f, "{digits}")?;
            for _ in 0..self.scale.unsigned_abs().min(400) {
                f.write_str("0")?;
            }
            return Ok(());
        }
        let p = 10u128.checked_pow(self.scale as u32);
        match p {
            Some(p) => {
                let (int, frac) = (digits / p, digits % p);
                write!(f, "{int}.{frac:0width$}", width = self.scale as usize)
            }
            // More places than any i128 has digits: all of them are fraction.
            None => {
                let s = digits.to_string();
                f.write_str("0.")?;
                for _ in 0..(self.scale as usize).saturating_sub(s.len()).min(1 << 16) {
                    f.write_str("0")?;
                }
                f.write_str(&s)
            }
        }
    }
}

impl std::str::FromStr for Decimal {
    type Err = Error;

    /// Parses plain or exponent notation: `-12.50`, `1.5e3`.
    fn from_str(s: &str) -> Result<Self> {
        let invalid = || Error::Usage("an invalid decimal");
        let (mant, exp) = match s.find(['e', 'E']) {
            Some(i) => (s.get(..i).unwrap_or(""), s.get(i + 1..).unwrap_or("").parse::<i32>().map_err(|_| invalid())?),
            None => (s, 0),
        };
        let (neg, body) = match mant.as_bytes().first() {
            Some(b'-') => (true, mant.get(1..).unwrap_or("")),
            Some(b'+') => (false, mant.get(1..).unwrap_or("")),
            _ => (false, mant),
        };
        let mut unscaled: i128 = 0;
        let mut scale: i32 = 0;
        let mut dot = false;
        let mut any = false;
        for c in body.bytes() {
            match c {
                b'.' if !dot => dot = true,
                b'0'..=b'9' => {
                    any = true;
                    unscaled =
                        unscaled.checked_mul(10).and_then(|v| v.checked_add((c - b'0') as i128)).ok_or_else(invalid)?;
                    if dot {
                        scale += 1;
                    }
                }
                _ => return Err(invalid()),
            }
        }
        if !any {
            return Err(invalid());
        }
        Ok(Decimal {
            unscaled: if neg { -unscaled } else { unscaled },
            scale: scale.checked_sub(exp).ok_or_else(invalid)?,
        })
    }
}

impl ToCql for Decimal {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty.id() != t::DECIMAL {
            return Err(wrong::<Decimal>(ty));
        }
        out.extend_from_slice(&self.scale.to_be_bytes());
        put_varint(self.unscaled, out);
        Ok(IsNull::No)
    }
}

impl<'a> FromCql<'a> for Decimal {
    #[inline]
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::DECIMAL {
            return Err(wrong::<Decimal>(ty));
        }
        let (scale, digits) = raw.split_first_chunk::<4>().ok_or_else(|| bad::<Decimal>(ty, "a malformed decimal"))?;
        let unscaled = varint(digits).ok_or_else(|| bad::<Decimal>(ty, "a decimal too large for 128 bits"))?;
        Ok(Decimal { unscaled, scale: i32::from_be_bytes(*scale) })
    }
}

// Collections.

/// Writes `items` as a list, set or vector of `ty`.
fn put_seq<'v, T: ToCql + 'v>(
    items: impl ExactSizeIterator<Item = &'v T>,
    ty: Type<'_>,
    out: &mut Vec<u8>,
) -> Result<IsNull> {
    if let Some(elem) = ty.elem() {
        let n = i32::try_from(items.len()).map_err(|_| bad::<[T]>(ty, "too many elements"))?;
        out.extend_from_slice(&n.to_be_bytes());
        for v in items {
            write_elem(v, elem, out)?;
        }
        return Ok(IsNull::No);
    }
    let Some((elem, dim)) = ty.vector() else { return Err(wrong::<[T]>(ty)) };
    if items.len() != dim {
        return Err(bad::<[T]>(ty, "a vector of another dimension"));
    }
    let fixed = elem.fixed_size();
    for v in items {
        let at = out.len();
        match v.to_cql(elem, out)? {
            IsNull::No => {}
            _ => return Err(bad::<T>(elem, "null in a vector")),
        }
        let n = out.len() - at;
        match fixed {
            Some(size) if size == n => {}
            Some(_) => return Err(bad::<T>(elem, "an element of the wrong size")),
            None => {
                // The length goes before the element: write it after, then
                // turn it to the front.
                let (len, k) = uvint_bytes(n as u64);
                out.extend_from_slice(len.get(..k).unwrap_or_default());
                out.get_mut(at..).unwrap_or_default().rotate_right(k);
            }
        }
    }
    Ok(IsNull::No)
}

impl<T: ToCql> ToCql for [T] {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_seq(self.iter(), ty, out)
    }
}

impl<T: ToCql> ToCql for Vec<T> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_seq(self.iter(), ty, out)
    }
}

impl<T: ToCql, const N: usize> ToCql for [T; N] {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_seq(self.iter(), ty, out)
    }
}

impl<T: ToCql, S> ToCql for HashSet<T, S> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_seq(self.iter(), ty, out)
    }
}

impl<T: ToCql> ToCql for BTreeSet<T> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_seq(self.iter(), ty, out)
    }
}

fn put_map<'v, K: ToCql + 'v, V: ToCql + 'v>(
    items: impl ExactSizeIterator<Item = (&'v K, &'v V)>,
    ty: Type<'_>,
    out: &mut Vec<u8>,
) -> Result<IsNull> {
    let Some((kt, vt)) = ty.key_value() else { return Err(wrong::<(K, V)>(ty)) };
    let n = i32::try_from(items.len()).map_err(|_| bad::<(K, V)>(ty, "too many entries"))?;
    out.extend_from_slice(&n.to_be_bytes());
    for (k, v) in items {
        write_elem(k, kt, out)?;
        write_elem(v, vt, out)?;
    }
    Ok(IsNull::No)
}

impl<K: ToCql, V: ToCql, S> ToCql for HashMap<K, V, S> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_map(self.iter(), ty, out)
    }
}

impl<K: ToCql, V: ToCql> ToCql for BTreeMap<K, V> {
    #[inline]
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
        put_map(self.iter(), ty, out)
    }
}

/// A list's or set's elements, read where they lie, or a vector's.
pub struct List<'a, T> {
    elem: Type<'a>,
    r: &'a [u8],
    left: usize,
    vector: bool,
    _t: std::marker::PhantomData<fn() -> T>,
}

impl<'a, T> List<'a, T> {
    /// How many elements are left.
    pub fn len(&self) -> usize {
        self.left
    }
    /// Whether none are left.
    pub fn is_empty(&self) -> bool {
        self.left == 0
    }
}

impl<'a, T: FromCql<'a>> Iterator for List<'a, T> {
    type Item = Result<T>;

    #[inline]
    fn next(&mut self) -> Option<Result<T>> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let raw = if self.vector {
            let n = match self.elem.fixed_size() {
                Some(n) => Some(n),
                None => read_uvint(&mut self.r).and_then(|n| usize::try_from(n).ok()),
            };
            match n.and_then(|n| Some((self.r.get(..n)?, self.r.get(n..)?))) {
                Some((v, rest)) => {
                    self.r = rest;
                    Some(v)
                }
                None => {
                    self.left = 0;
                    return Some(Err(bad::<T>(self.elem, "a vector cut short")));
                }
            }
        } else {
            let mut rd = Reader::new(self.r);
            let v = match read_value(&mut rd, self.elem) {
                Ok(v) => v,
                Err(e) => {
                    self.left = 0;
                    return Some(Err(e));
                }
            };
            self.r = rd.rest();
            v
        };
        Some(decode(self.elem, raw))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl<'a, T: FromCql<'a>> FromCql<'a> for List<'a, T> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if let Some(elem) = ty.elem() {
            let mut r = Reader::new(raw);
            let n = r.i32().and_then(|n| usize::try_from(n).ok()).ok_or_else(|| bad::<Self>(ty, "a malformed list"))?;
            // Each element takes at least its 4-byte length.
            if n > r.rest().len() / 4 {
                return Err(bad::<Self>(ty, "a malformed list"));
            }
            return Ok(List { elem, r: r.rest(), left: n, vector: false, _t: std::marker::PhantomData });
        }
        let Some((elem, dim)) = ty.vector() else { return Err(wrong::<Self>(ty)) };
        if dim > raw.len() {
            return Err(bad::<Self>(ty, "a malformed vector"));
        }
        Ok(List { elem, r: raw, left: dim, vector: true, _t: std::marker::PhantomData })
    }
}

impl<'a, T: FromCql<'a>> FromCql<'a> for Vec<T> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        let list = List::<T>::from_cql(ty, raw)?;
        let mut out = Vec::with_capacity(list.len());
        for v in list {
            out.push(v?);
        }
        Ok(out)
    }
}

impl<'a, T: FromCql<'a> + Hash + Eq, S: BuildHasher + Default> FromCql<'a> for HashSet<T, S> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        let list = List::<T>::from_cql(ty, raw)?;
        let mut out = HashSet::with_capacity_and_hasher(list.len(), S::default());
        for v in list {
            out.insert(v?);
        }
        Ok(out)
    }
}

impl<'a, T: FromCql<'a> + Ord> FromCql<'a> for BTreeSet<T> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        List::<T>::from_cql(ty, raw)?.collect()
    }
}

/// A map's entries, read where they lie.
pub struct Map<'a, K, V> {
    kt: Type<'a>,
    vt: Type<'a>,
    r: Reader<'a>,
    left: usize,
    _t: std::marker::PhantomData<fn() -> (K, V)>,
}

impl<'a, K, V> Map<'a, K, V> {
    /// How many entries are left.
    pub fn len(&self) -> usize {
        self.left
    }
    /// Whether none are left.
    pub fn is_empty(&self) -> bool {
        self.left == 0
    }
}

impl<'a, K: FromCql<'a>, V: FromCql<'a>> Iterator for Map<'a, K, V> {
    type Item = Result<(K, V)>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let entry = (|| {
            let k = read_value(&mut self.r, self.kt)?;
            let v = read_value(&mut self.r, self.vt)?;
            Ok((decode(self.kt, k)?, decode(self.vt, v)?))
        })();
        if entry.is_err() {
            self.left = 0;
        }
        Some(entry)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl<'a, K: FromCql<'a>, V: FromCql<'a>> FromCql<'a> for Map<'a, K, V> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        let Some((kt, vt)) = ty.key_value() else { return Err(wrong::<Self>(ty)) };
        let mut r = Reader::new(raw);
        let n = r.i32().and_then(|n| usize::try_from(n).ok()).ok_or_else(|| bad::<Self>(ty, "a malformed map"))?;
        if n > r.rest().len() / 8 {
            return Err(bad::<Self>(ty, "a malformed map"));
        }
        Ok(Map { kt, vt, r, left: n, _t: std::marker::PhantomData })
    }
}

impl<'a, K: FromCql<'a> + Hash + Eq, V: FromCql<'a>, S: BuildHasher + Default> FromCql<'a> for HashMap<K, V, S> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        let map = Map::<K, V>::from_cql(ty, raw)?;
        let mut out = HashMap::with_capacity_and_hasher(map.len(), S::default());
        for e in map {
            let (k, v) = e?;
            out.insert(k, v);
        }
        Ok(out)
    }
}

impl<'a, K: FromCql<'a> + Ord, V: FromCql<'a>> FromCql<'a> for BTreeMap<K, V> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        Map::<K, V>::from_cql(ty, raw)?.collect()
    }
}

/// A user-defined type's value, read where it lies.
#[derive(Clone, Copy)]
pub struct Udt<'a> {
    ty: Type<'a>,
    raw: &'a [u8],
}

impl<'a> Udt<'a> {
    /// The field `name`, decoded; a field the value does not hold, as one
    /// added to the type after it was written, is null.
    pub fn get<T: FromCql<'a>>(&self, name: &str) -> Result<T> {
        let mut r = Reader::new(self.raw);
        for (n, ty) in self.ty.fields() {
            let v = if r.is_empty() { None } else { read_value(&mut r, ty)? };
            if n == name {
                return decode(ty, v);
            }
        }
        Err(Error::ColumnNotFound)
    }

    /// Each field's name, type and raw value (`None` for null).
    pub fn fields(&self) -> impl Iterator<Item = Result<(&'a str, Type<'a>, Option<&'a [u8]>)>> + 'a {
        let mut r = Reader::new(self.raw);
        self.ty.fields().map(move |(n, ty)| {
            let v = if r.is_empty() { None } else { read_value(&mut r, ty)? };
            Ok((n, ty, v))
        })
    }
}

impl<'a> FromCql<'a> for Udt<'a> {
    fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
        if ty.id() != t::UDT {
            return Err(wrong::<Self>(ty));
        }
        Ok(Udt { ty, raw })
    }
}

/// Writes a user-defined type's value from `fields`, by name: the type's
/// fields that `fields` leaves out are null. For a [`ToCql`] of your own:
///
/// ```
/// use dbio_cassandra::{IsNull, Result, ToCql, Type, write_udt};
///
/// struct Address { street: String, zip: i32 }
///
/// impl ToCql for Address {
///     fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
///         write_udt(ty, out, &[("street", &self.street), ("zip", &self.zip)])
///     }
/// }
/// ```
pub fn write_udt(ty: Type<'_>, out: &mut Vec<u8>, fields: &[(&str, &dyn ToCql)]) -> Result<IsNull> {
    if ty.id() != t::UDT {
        return Err(wrong::<dyn ToCql>(ty));
    }
    let mut used = 0;
    for (name, fty) in ty.fields() {
        match fields.iter().find(|(n, _)| *n == name) {
            Some((_, v)) => {
                used += 1;
                write_value(*v, fty, out)?
            }
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    if used != fields.len() {
        return Err(bad::<dyn ToCql>(ty, "a field the type does not have"));
    }
    Ok(IsNull::No)
}

macro_rules! tuples {
    ($($t:ident $i:tt),+) => {
        impl<$($t: ToCql),+> ToCql for ($($t,)+) {
            fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> Result<IsNull> {
                if ty.id() != t::TUPLE {
                    return Err(wrong::<Self>(ty));
                }
                let mut elems = ty.tuple_elems();
                $(
                    let (_, et) = elems.next().ok_or_else(|| bad::<Self>(ty, "a tuple of another length"))?;
                    write_value(&self.$i, et, out)?;
                )+
                if elems.next().is_some() {
                    return Err(bad::<Self>(ty, "a tuple of another length"));
                }
                Ok(IsNull::No)
            }
        }

        impl<'a, $($t: FromCql<'a>),+> FromCql<'a> for ($($t,)+) {
            fn from_cql(ty: Type<'a>, raw: &'a [u8]) -> Result<Self> {
                if ty.id() != t::TUPLE {
                    return Err(wrong::<Self>(ty));
                }
                let mut elems = ty.tuple_elems();
                let mut r = Reader::new(raw);
                Ok(($({
                    let _ = $i;
                    let (_, et) = elems.next().ok_or_else(|| bad::<Self>(ty, "a tuple of another length"))?;
                    let v = if r.is_empty() { None } else { read_value(&mut r, et)? };
                    decode::<$t>(et, v)?
                },)+))
            }
        }
    };
}
tuples!(A 0);
tuples!(A 0, B 1);
tuples!(A 0, B 1, C 2);
tuples!(A 0, B 1, C 2, D 3);
tuples!(A 0, B 1, C 2, D 3, E 4);
tuples!(A 0, B 1, C 2, D 3, E 4, F 5);

#[cfg(test)]
mod tests {
    use super::*;

    fn ty(b: &[u8]) -> Type<'_> {
        Type::at(b)
    }

    #[test]
    fn varints() {
        for v in
            [0i128, 1, -1, 127, 128, -128, -129, 255, 256, i64::MAX as i128, i64::MIN as i128, i128::MAX, i128::MIN]
        {
            let mut out = Vec::new();
            put_varint(v, &mut out);
            assert_eq!(varint(&out), Some(v), "{v}");
        }
        let mut out = Vec::new();
        put_varint(128, &mut out);
        assert_eq!(out, [0, 128]);
        out.clear();
        put_varint(-129, &mut out);
        assert_eq!(out, [0xff, 0x7f]);
    }

    #[test]
    fn vints() {
        for v in [0u64, 1, 127, 128, 16383, 16384, u32::MAX as u64, u64::MAX] {
            let mut out = Vec::new();
            put_uvint(&mut out, v);
            let mut b = &out[..];
            assert_eq!(read_uvint(&mut b), Some(v));
            assert!(b.is_empty());
        }
        let d = CqlDuration { months: -3, days: 40, nanos: -1_000_000_007 };
        let mut out = Vec::new();
        let dt = [0u8, 0x15];
        d.to_cql(ty(&dt), &mut out).unwrap();
        assert_eq!(CqlDuration::from_cql(ty(&dt), &out).unwrap(), d);
    }

    #[test]
    fn dates() {
        for (y, m, d) in [(1970, 1, 1), (2000, 2, 29), (1582, 10, 15), (-44, 3, 15), (9999, 12, 31)] {
            let date = Date::from_ymd(y, m, d).unwrap();
            assert_eq!(date.ymd(), (y as i64, m, d));
        }
        assert_eq!(Date::from_ymd(1970, 1, 1).unwrap().0, 1 << 31);
        assert_eq!(Date::from_ymd(2024, 3, 1).unwrap().to_string(), "2024-03-01");
        assert!(Date::from_ymd(2023, 2, 29).is_none());
    }

    #[test]
    fn decimals() {
        for s in ["0", "1.5", "-12.50", "0.001", "123456789012345678901234567.89"] {
            assert_eq!(s.parse::<Decimal>().unwrap().to_string(), s);
        }
        assert_eq!("1.5e3".parse::<Decimal>().unwrap().to_string(), "1500");
        assert_eq!("15E-1".parse::<Decimal>().unwrap(), Decimal { unscaled: 15, scale: 1 });
        assert!("1..2".parse::<Decimal>().is_err());
        let dt = [0u8, 6];
        let d: Decimal = "-3.14159".parse().unwrap();
        let mut out = Vec::new();
        d.to_cql(ty(&dt), &mut out).unwrap();
        assert_eq!(Decimal::from_cql(ty(&dt), &out).unwrap(), d);
    }

    #[test]
    fn uuids() {
        let u: Uuid = "550e8400-e29b-41d4-a716-446655440000".parse().unwrap();
        assert_eq!(u.to_string(), "550e8400-e29b-41d4-a716-446655440000");
        assert_eq!("550e8400e29b41d4a716446655440000".parse::<Uuid>().unwrap(), u);
        assert!("550e8400-e29b-41d4-a716-44665544000".parse::<Uuid>().is_err());
        assert_eq!(Uuid::new_v4().version(), 4);
        let now = SystemTime::now();
        let tu = Uuid::time_based(now);
        assert_eq!(tu.version(), 1);
        let back = tu.time().unwrap();
        let diff = now.duration_since(back).unwrap_or_else(|e| e.duration());
        assert!(diff < Duration::from_micros(1), "{diff:?}");
    }

    #[test]
    fn ints_check_ranges() {
        let int = [0u8, 9];
        let tiny = [0u8, 0x14];
        let mut out = Vec::new();
        assert!(300i64.to_cql(ty(&tiny), &mut out).is_err());
        out.clear();
        5i64.to_cql(ty(&int), &mut out).unwrap();
        assert_eq!(out, [0, 0, 0, 5]);
        assert_eq!(i64::from_cql(ty(&int), &out).unwrap(), 5);
        assert!(u16::from_cql(ty(&int), &(-1i32).to_be_bytes()).is_err());
        assert!(i32::from_cql(ty(&int), &[0, 0, 1]).is_err());
    }

    #[test]
    fn collections() {
        let list_int = [0u8, 0x20, 0, 9];
        let mut out = Vec::new();
        [1i32, 2, 3].to_cql(ty(&list_int), &mut out).unwrap();
        let v: Vec<i32> = Vec::from_cql(ty(&list_int), &out).unwrap();
        assert_eq!(v, [1, 2, 3]);
        let map = [0u8, 0x21, 0, 0x0d, 0, 9];
        let mut m = BTreeMap::new();
        m.insert("a".to_string(), 1i32);
        m.insert("b".to_string(), 2);
        out.clear();
        m.to_cql(ty(&map), &mut out).unwrap();
        let back: BTreeMap<String, i32> = BTreeMap::from_cql(ty(&map), &out).unwrap();
        assert_eq!(back, m);
        // A count the bytes cannot hold is an error, not an allocation.
        assert!(Vec::<i32>::from_cql(ty(&list_int), &[0x7f, 0xff, 0xff, 0xff]).is_err());
        let tuple = [0u8, 0x31, 0, 2, 0, 9, 0, 0x0d];
        out.clear();
        (7i32, "x").to_cql(ty(&tuple), &mut out).unwrap();
        let (a, b): (i32, &str) = FromCql::from_cql(ty(&tuple), &out).unwrap();
        assert_eq!((a, b), (7, "x"));
    }

    #[test]
    fn vectors() {
        let class = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 3)";
        let mut tb = vec![0u8, 0];
        tb.extend_from_slice(&(class.len() as u16).to_be_bytes());
        tb.extend_from_slice(class.as_bytes());
        let vt = ty(&tb);
        assert_eq!(vt.id(), t::VECTOR);
        assert_eq!(vt.to_string(), "vector<float, 3>");
        let mut out = Vec::new();
        [1.0f32, 2.5, -3.0].to_cql(vt, &mut out).unwrap();
        assert_eq!(out.len(), 12);
        let v: Vec<f32> = Vec::from_cql(vt, &out).unwrap();
        assert_eq!(v, [1.0, 2.5, -3.0]);
        assert!([1.0f32].to_cql(vt, &mut out).is_err());
        let class = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.UTF8Type, 2)";
        let mut tb = vec![0u8, 0];
        tb.extend_from_slice(&(class.len() as u16).to_be_bytes());
        tb.extend_from_slice(class.as_bytes());
        out.clear();
        ["ab", "cde"].to_cql(ty(&tb), &mut out).unwrap();
        assert_eq!(out, [2, b'a', b'b', 3, b'c', b'd', b'e']);
        let v: Vec<&str> = Vec::from_cql(ty(&tb), &out).unwrap();
        assert_eq!(v, ["ab", "cde"]);
    }
}
