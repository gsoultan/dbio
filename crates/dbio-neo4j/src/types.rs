//! Conversions between Rust values and Bolt's, and Bolt's graph, temporal
//! and spatial types.

use crate::error::{Error, Result};
use crate::packstream::{List, Map, Struct, Value, Writer};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// A value that can be sent as a query parameter.
pub trait ToBolt {
    /// Writes the value.
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()>;
}

/// A value that can be read from a record: borrowed from the reply where it
/// can be (`&str`, `&[u8]`, [`List`], [`Map`], [`Node`]...).
pub trait FromBolt<'a>: Sized {
    /// Converts the value.
    fn from_bolt(v: Value<'a>) -> Result<Self>;
}

/// The name of a value's Bolt type, for errors.
pub(crate) fn type_name(v: &Value<'_>) -> &'static str {
    match v {
        Value::Null => "Null",
        Value::Bool(_) => "Boolean",
        Value::Int(_) => "Integer",
        Value::Float(_) => "Float",
        Value::Bytes(_) => "Bytes",
        Value::String(_) => "String",
        Value::List(_) => "List",
        Value::Map(_) => "Map",
        Value::Struct(s) => match s.tag {
            tag::NODE => "Node",
            tag::RELATIONSHIP => "Relationship",
            tag::UNBOUND => "UnboundRelationship",
            tag::PATH => "Path",
            tag::DATE => "Date",
            tag::TIME => "Time",
            tag::LOCAL_TIME => "LocalTime",
            tag::DATE_TIME | tag::DATE_TIME_LEGACY => "DateTime",
            tag::DATE_TIME_ZONE | tag::DATE_TIME_ZONE_LEGACY => "DateTimeZoneId",
            tag::LOCAL_DATE_TIME => "LocalDateTime",
            tag::DURATION => "Duration",
            tag::POINT_2D => "Point2D",
            tag::POINT_3D => "Point3D",
            _ => "Structure",
        },
    }
}

fn wrong<T>(v: &Value<'_>, rust: &'static str) -> Result<T> {
    if *v == Value::Null {
        return Err(Error::conversion("Null", rust, "null into a type that cannot hold it; use Option"));
    }
    Err(Error::conversion(type_name(v), rust, "a value of another type"))
}

/// The structure tags.
pub(crate) mod tag {
    pub(crate) const NODE: u8 = b'N';
    pub(crate) const RELATIONSHIP: u8 = b'R';
    pub(crate) const UNBOUND: u8 = b'r';
    pub(crate) const PATH: u8 = b'P';
    pub(crate) const DATE: u8 = b'D';
    pub(crate) const TIME: u8 = b'T';
    pub(crate) const LOCAL_TIME: u8 = b't';
    pub(crate) const DATE_TIME: u8 = b'I';
    pub(crate) const DATE_TIME_ZONE: u8 = b'i';
    pub(crate) const DATE_TIME_LEGACY: u8 = b'F';
    pub(crate) const DATE_TIME_ZONE_LEGACY: u8 = b'f';
    pub(crate) const LOCAL_DATE_TIME: u8 = b'd';
    pub(crate) const DURATION: u8 = b'E';
    pub(crate) const POINT_2D: u8 = b'X';
    pub(crate) const POINT_3D: u8 = b'Y';
}

// ---- To Bolt ----

impl<T: ToBolt + ?Sized> ToBolt for &T {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        (**self).to_bolt(w)
    }
}

impl<T: ToBolt + ?Sized> ToBolt for Box<T> {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        (**self).to_bolt(w)
    }
}

impl<T: ToBolt> ToBolt for Option<T> {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        match self {
            Some(v) => v.to_bolt(w),
            None => {
                w.null();
                Ok(())
            }
        }
    }
}

impl ToBolt for bool {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.bool(*self);
        Ok(())
    }
}

macro_rules! int_to_bolt {
    ($($t:ty),*) => {$(
        impl ToBolt for $t {
            #[inline]
            fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
                let v = i64::try_from(*self).map_err(|_| Error::conversion("Integer", stringify!($t), "out of range"))?;
                w.int(v);
                Ok(())
            }
        }
    )*};
}
int_to_bolt!(i8, i16, i32, i64, u16, u32, u64, isize, usize, i128, u128);

impl ToBolt for f64 {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.float(*self);
        Ok(())
    }
}

impl ToBolt for f32 {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.float(*self as f64);
        Ok(())
    }
}

impl ToBolt for str {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.string(self)
    }
}

impl ToBolt for String {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.string(self)
    }
}

impl ToBolt for [u8] {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.bytes(self)
    }
}

impl ToBolt for Vec<u8> {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.bytes(self)
    }
}

impl<T: ToBolt> ToBolt for [T] {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.list(self.len())?;
        self.iter().try_for_each(|v| v.to_bolt(w))
    }
}

impl<T: ToBolt> ToBolt for Vec<T> {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        self.as_slice().to_bolt(w)
    }
}

impl<T: ToBolt, const N: usize> ToBolt for [T; N] {
    #[inline]
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        self.as_slice().to_bolt(w)
    }
}

impl<K: AsRef<str>, V: ToBolt, S> ToBolt for HashMap<K, V, S> {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.map(self.len())?;
        self.iter().try_for_each(|(k, v)| {
            w.key(k.as_ref())?;
            v.to_bolt(w)
        })
    }
}

impl<K: AsRef<str>, V: ToBolt> ToBolt for BTreeMap<K, V> {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.map(self.len())?;
        self.iter().try_for_each(|(k, v)| {
            w.key(k.as_ref())?;
            v.to_bolt(w)
        })
    }
}

/// A map of named values written from pairs, borrowed: `Props(&[("name",
/// &"Ada"), ("born", &1815)])`. Nothing is collected, so it costs no
/// allocation.
pub struct Props<'a>(pub &'a [(&'a str, &'a dyn ToBolt)]);

impl ToBolt for Props<'_> {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.map(self.0.len())?;
        self.0.iter().try_for_each(|(k, v)| {
            w.key(k)?;
            v.to_bolt(w)
        })
    }
}

// ---- From Bolt ----

impl<'a> FromBolt<'a> for Value<'a> {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromBolt<'a>> FromBolt<'a> for Option<T> {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Null => Ok(None),
            v => T::from_bolt(v).map(Some),
        }
    }
}

impl FromBolt<'_> for bool {
    #[inline]
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Bool(b) => Ok(b),
            v => wrong(&v, "bool"),
        }
    }
}

macro_rules! int_from_bolt {
    ($($t:ty),*) => {$(
        impl FromBolt<'_> for $t {
            #[inline]
            fn from_bolt(v: Value<'_>) -> Result<Self> {
                match v {
                    Value::Int(i) => <$t>::try_from(i).map_err(|_| Error::conversion("Integer", stringify!($t), "out of range")),
                    v => wrong(&v, stringify!($t)),
                }
            }
        }
    )*};
}
int_from_bolt!(i8, i16, i32, i64, u16, u32, u64, isize, usize, i128, u128);

impl FromBolt<'_> for f64 {
    #[inline]
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Float(f) => Ok(f),
            // Exactly, or not at all.
            Value::Int(i) if i.unsigned_abs() <= 1 << 53 => Ok(i as f64),
            Value::Int(_) => Err(Error::conversion("Integer", "f64", "not exactly a float")),
            v => wrong(&v, "f64"),
        }
    }
}

impl FromBolt<'_> for f32 {
    #[inline]
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let f = f64::from_bolt(v)?;
        let g = f as f32;
        if g as f64 == f || f.is_nan() { Ok(g) } else { Err(Error::conversion("Float", "f32", "not exactly an f32")) }
    }
}

impl<'a> FromBolt<'a> for &'a str {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::String(s) => std::str::from_utf8(s).map_err(|_| Error::conversion("String", "&str", "not UTF-8")),
            v => wrong(&v, "&str"),
        }
    }
}

impl FromBolt<'_> for String {
    #[inline]
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        <&str>::from_bolt(v).map(str::to_owned)
    }
}

impl FromBolt<'_> for Box<str> {
    #[inline]
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        <&str>::from_bolt(v).map(Box::from)
    }
}

impl<'a> FromBolt<'a> for &'a [u8] {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Bytes(b) => Ok(b),
            v => wrong(&v, "&[u8]"),
        }
    }
}

impl FromBolt<'_> for Vec<u8> {
    #[inline]
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        <&[u8]>::from_bolt(v).map(<[u8]>::to_vec)
    }
}

impl<'a> FromBolt<'a> for List<'a> {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::List(l) => Ok(l),
            v => wrong(&v, "List"),
        }
    }
}

impl<'a> FromBolt<'a> for Map<'a> {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Map(m) => Ok(m),
            v => wrong(&v, "Map"),
        }
    }
}

impl<'a> FromBolt<'a> for Struct<'a> {
    #[inline]
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Struct(s) => Ok(s),
            v => wrong(&v, "Struct"),
        }
    }
}

macro_rules! list_from_bolt {
    ($($c:ident $(: $b:ident)?),*) => {$(
        impl<'a, T: FromBolt<'a> $(+ $b)?> FromBolt<'a> for $c<T> {
            fn from_bolt(v: Value<'a>) -> Result<Self> {
                List::from_bolt(v)?.iter_as::<T>().collect()
            }
        }
    )*};
}
use std::collections::{BTreeSet, HashSet};
list_from_bolt!(Vec, BTreeSet: Ord);

impl<'a, T: FromBolt<'a> + Eq + std::hash::Hash> FromBolt<'a> for HashSet<T> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        List::from_bolt(v)?.iter_as::<T>().collect()
    }
}

impl<'a, V: FromBolt<'a>> FromBolt<'a> for HashMap<String, V> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        Map::from_bolt(v)?.iter().map(|e| e.and_then(|(k, v)| Ok((k.to_owned(), V::from_bolt(v)?)))).collect()
    }
}

impl<'a, V: FromBolt<'a>> FromBolt<'a> for BTreeMap<String, V> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        Map::from_bolt(v)?.iter().map(|e| e.and_then(|(k, v)| Ok((k.to_owned(), V::from_bolt(v)?)))).collect()
    }
}

impl<'a, V: FromBolt<'a>> FromBolt<'a> for HashMap<&'a str, V> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        Map::from_bolt(v)?.iter().map(|e| e.and_then(|(k, v)| Ok((k, V::from_bolt(v)?)))).collect()
    }
}

/// The structure `v` must be, with tag `t`.
fn structure<'a>(v: Value<'a>, t: u8, rust: &'static str) -> Result<Struct<'a>> {
    match v {
        Value::Struct(s) if s.tag == t => Ok(s),
        v => wrong(&v, rust),
    }
}

fn int(v: Value<'_>) -> Result<i64> {
    i64::from_bolt(v)
}

// ---- Graph ----

/// A node, read in place.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Node<'a> {
    /// The legacy numeric id.
    pub id: i64,
    /// The element id (Bolt 5); empty from a Bolt 4.4 server.
    pub element_id: &'a str,
    /// The labels.
    pub labels: List<'a>,
    /// The properties.
    pub props: Map<'a>,
}

impl<'a> Node<'a> {
    /// The labels, as strings.
    pub fn labels(&self) -> impl Iterator<Item = Result<&'a str>> + 'a {
        self.labels.iter_as::<&str>()
    }

    /// Whether the node has `label`.
    pub fn has_label(&self, label: &str) -> bool {
        self.labels().any(|l| l.is_ok_and(|l| l == label))
    }

    /// A property converted to `T`; a missing one converts as null.
    pub fn get<T: FromBolt<'a>>(&self, key: &str) -> Result<T> {
        self.props.get(key)
    }
}

impl<'a> FromBolt<'a> for Node<'a> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        let s = structure(v, tag::NODE, "Node")?;
        let mut f = s.fields();
        let mut next = || f.next().unwrap_or(Ok(Value::Null));
        let id = int(next()?)?;
        let labels = List::from_bolt(next()?)?;
        let props = Map::from_bolt(next()?)?;
        let element_id = if s.len() >= 4 { <&str>::from_bolt(next()?)? } else { "" };
        Ok(Node { id, element_id, labels, props })
    }
}

/// A relationship, read in place.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Relationship<'a> {
    /// The legacy numeric id.
    pub id: i64,
    /// The element id (Bolt 5).
    pub element_id: &'a str,
    /// The start node's legacy id.
    pub start_id: i64,
    /// The start node's element id (Bolt 5).
    pub start_element_id: &'a str,
    /// The end node's legacy id.
    pub end_id: i64,
    /// The end node's element id (Bolt 5).
    pub end_element_id: &'a str,
    /// The type.
    pub rel_type: &'a str,
    /// The properties.
    pub props: Map<'a>,
}

impl<'a> Relationship<'a> {
    /// A property converted to `T`; a missing one converts as null.
    pub fn get<T: FromBolt<'a>>(&self, key: &str) -> Result<T> {
        self.props.get(key)
    }
}

impl<'a> FromBolt<'a> for Relationship<'a> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        let s = structure(v, tag::RELATIONSHIP, "Relationship")?;
        let mut f = s.fields();
        let mut next = || f.next().unwrap_or(Ok(Value::Null));
        let id = int(next()?)?;
        let start_id = int(next()?)?;
        let end_id = int(next()?)?;
        let rel_type = <&str>::from_bolt(next()?)?;
        let props = Map::from_bolt(next()?)?;
        let (mut element_id, mut start_element_id, mut end_element_id) = ("", "", "");
        if s.len() >= 8 {
            element_id = <&str>::from_bolt(next()?)?;
            start_element_id = <&str>::from_bolt(next()?)?;
            end_element_id = <&str>::from_bolt(next()?)?;
        }
        Ok(Relationship { id, element_id, start_id, start_element_id, end_id, end_element_id, rel_type, props })
    }
}

/// A relationship in a path, which names no nodes: the path places it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UnboundRelationship<'a> {
    /// The legacy numeric id.
    pub id: i64,
    /// The element id (Bolt 5).
    pub element_id: &'a str,
    /// The type.
    pub rel_type: &'a str,
    /// The properties.
    pub props: Map<'a>,
}

impl<'a> FromBolt<'a> for UnboundRelationship<'a> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        let s = structure(v, tag::UNBOUND, "UnboundRelationship")?;
        let mut f = s.fields();
        let mut next = || f.next().unwrap_or(Ok(Value::Null));
        let id = int(next()?)?;
        let rel_type = <&str>::from_bolt(next()?)?;
        let props = Map::from_bolt(next()?)?;
        let element_id = if s.len() >= 4 { <&str>::from_bolt(next()?)? } else { "" };
        Ok(UnboundRelationship { id, element_id, rel_type, props })
    }
}

/// A path: its distinct nodes and relationships, and the sequence that
/// walks them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Path<'a> {
    nodes: List<'a>,
    rels: List<'a>,
    indices: List<'a>,
}

impl<'a> Path<'a> {
    /// The distinct nodes.
    pub fn nodes(&self) -> impl Iterator<Item = Result<Node<'a>>> + 'a {
        self.nodes.iter_as()
    }

    /// The distinct relationships.
    pub fn relationships(&self) -> impl Iterator<Item = Result<UnboundRelationship<'a>>> + 'a {
        self.rels.iter_as()
    }

    /// The walk, as Bolt gives it: pairs of a relationship index (1-based,
    /// negative when walked backwards) and a node index.
    pub fn indices(&self) -> impl Iterator<Item = Result<i64>> + 'a {
        self.indices.iter_as()
    }

    /// The number of relationships walked.
    pub fn len(&self) -> usize {
        self.indices.len() / 2
    }

    /// Whether the path is a single node.
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }
}

impl<'a> FromBolt<'a> for Path<'a> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        let s = structure(v, tag::PATH, "Path")?;
        let [n, r, i] = s.exactly::<3>("Path")?;
        Ok(Path { nodes: List::from_bolt(n)?, rels: List::from_bolt(r)?, indices: List::from_bolt(i)? })
    }
}

// ---- Temporal ----

/// A date without a time zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(i64);

impl Date {
    /// The date this many days after 1970-01-01 (or before, negative).
    pub const fn from_days_since_epoch(days: i64) -> Self {
        Date(days)
    }

    /// Days since 1970-01-01.
    pub const fn days_since_epoch(self) -> i64 {
        self.0
    }

    /// The date of a year, a month (1–12) and a day, if it exists.
    pub fn from_ymd(year: i64, month: u32, day: u32) -> Option<Self> {
        if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
            return None;
        }
        // Howard Hinnant's days_from_civil.
        let y = year - (month <= 2) as i64;
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let m = month as i64;
        let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as i64 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        Some(Date(era * 146_097 + doe - 719_468))
    }

    /// The year, month (1–12) and day (1–31).
    pub fn ymd(self) -> (i64, u32, u32) {
        let z = self.0.saturating_add(719_468);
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

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (y, m, d) = self.ymd();
        write!(f, "{y:04}-{m:02}-{d:02}")
    }
}

/// A time of day without a time zone, in nanoseconds since midnight.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LocalTime(pub i64);

impl LocalTime {
    /// The time of an hour, minute, second and nanosecond.
    pub fn new(hour: u32, minute: u32, second: u32, nano: u32) -> Option<Self> {
        (hour < 24 && minute < 60 && second < 60 && nano < 1_000_000_000)
            .then(|| LocalTime(((hour as i64 * 60 + minute as i64) * 60 + second as i64) * 1_000_000_000 + nano as i64))
    }
}

/// A time of day at an offset from UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Time {
    /// Nanoseconds since midnight, local.
    pub nanos: i64,
    /// The offset from UTC, in seconds.
    pub offset: i32,
}

/// A date and time without a time zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LocalDateTime {
    /// Seconds since 1970-01-01T00:00, as if it were UTC.
    pub secs: i64,
    /// Nanoseconds in the second.
    pub nanos: u32,
}

/// An instant with the offset from UTC it was written at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DateTime {
    /// Seconds since the Unix epoch, UTC.
    pub secs: i64,
    /// Nanoseconds in the second.
    pub nanos: u32,
    /// The offset from UTC, in seconds.
    pub offset: i32,
}

impl DateTime {
    /// The instant, as a `SystemTime`.
    pub fn to_system_time(self) -> SystemTime {
        to_system_time(self.secs, self.nanos)
    }
}

/// An instant in a named time zone, such as `Europe/Paris`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ZonedDateTime<'a> {
    /// Seconds since the Unix epoch: UTC when `utc` is set, the zone's
    /// wall clock (as if it were UTC) when not, as a Bolt 4.4 server without
    /// the UTC patch sends it.
    pub secs: i64,
    /// Nanoseconds in the second.
    pub nanos: u32,
    /// The zone's name.
    pub zone: &'a str,
    /// Whether `secs` is UTC.
    pub utc: bool,
}

/// A Cypher duration: months, days, seconds and nanoseconds, each kept
/// apart, since a month has no fixed length.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Duration {
    /// Months.
    pub months: i64,
    /// Days.
    pub days: i64,
    /// Seconds.
    pub secs: i64,
    /// Nanoseconds.
    pub nanos: i32,
}

/// A point in two dimensions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point2D {
    /// The coordinate reference system: 7203 Cartesian, 4326 WGS-84.
    pub srid: u32,
    /// x, or longitude.
    pub x: f64,
    /// y, or latitude.
    pub y: f64,
}

/// A point in three dimensions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point3D {
    /// The coordinate reference system: 9157 Cartesian, 4979 WGS-84.
    pub srid: u32,
    /// x, or longitude.
    pub x: f64,
    /// y, or latitude.
    pub y: f64,
    /// z, or height.
    pub z: f64,
}

fn to_system_time(secs: i64, nanos: u32) -> SystemTime {
    let d = std::time::Duration::new(secs.unsigned_abs(), 0);
    let t = if secs >= 0 { UNIX_EPOCH.checked_add(d) } else { UNIX_EPOCH.checked_sub(d) };
    t.and_then(|t| t.checked_add(std::time::Duration::from_nanos(nanos as u64))).unwrap_or(UNIX_EPOCH)
}

fn from_system_time(t: SystemTime) -> Result<(i64, u32)> {
    let bad = || Error::conversion("DateTime", "SystemTime", "out of range");
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => Ok((i64::try_from(d.as_secs()).map_err(|_| bad())?, d.subsec_nanos())),
        Err(e) => {
            let d = e.duration();
            let mut secs = -i64::try_from(d.as_secs()).map_err(|_| bad())?;
            let mut nanos = d.subsec_nanos();
            if nanos > 0 {
                secs -= 1;
                nanos = 1_000_000_000 - nanos;
            }
            Ok((secs, nanos))
        }
    }
}

fn nanos_u32(v: Value<'_>, rust: &'static str) -> Result<u32> {
    let n = int(v)?;
    u32::try_from(n).ok().filter(|&n| n < 1_000_000_000).ok_or_else(|| Error::conversion(rust, rust, "bad nanoseconds"))
}

fn offset_i32(v: Value<'_>) -> Result<i32> {
    i32::try_from(int(v)?).map_err(|_| Error::conversion("DateTime", "offset", "out of range"))
}

impl ToBolt for Date {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(1, tag::DATE);
        w.int(self.0);
        Ok(())
    }
}

impl FromBolt<'_> for Date {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [d] = structure(v, tag::DATE, "Date")?.exactly::<1>("Date")?;
        Ok(Date(int(d)?))
    }
}

impl ToBolt for LocalTime {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(1, tag::LOCAL_TIME);
        w.int(self.0);
        Ok(())
    }
}

impl FromBolt<'_> for LocalTime {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [n] = structure(v, tag::LOCAL_TIME, "LocalTime")?.exactly::<1>("LocalTime")?;
        Ok(LocalTime(int(n)?))
    }
}

impl ToBolt for Time {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(2, tag::TIME);
        w.int(self.nanos);
        w.int(self.offset as i64);
        Ok(())
    }
}

impl FromBolt<'_> for Time {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [n, o] = structure(v, tag::TIME, "Time")?.exactly::<2>("Time")?;
        Ok(Time { nanos: int(n)?, offset: offset_i32(o)? })
    }
}

impl ToBolt for LocalDateTime {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(2, tag::LOCAL_DATE_TIME);
        w.int(self.secs);
        w.int(self.nanos as i64);
        Ok(())
    }
}

impl FromBolt<'_> for LocalDateTime {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [s, n] = structure(v, tag::LOCAL_DATE_TIME, "LocalDateTime")?.exactly::<2>("LocalDateTime")?;
        Ok(LocalDateTime { secs: int(s)?, nanos: nanos_u32(n, "LocalDateTime")? })
    }
}

impl ToBolt for DateTime {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        if w.utc {
            w.structure(3, tag::DATE_TIME);
            w.int(self.secs);
        } else {
            w.structure(3, tag::DATE_TIME_LEGACY);
            w.int(self.secs.saturating_add(self.offset as i64));
        }
        w.int(self.nanos as i64);
        w.int(self.offset as i64);
        Ok(())
    }
}

impl FromBolt<'_> for DateTime {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Struct(s) if s.tag == tag::DATE_TIME || s.tag == tag::DATE_TIME_LEGACY => {
                let [secs, n, o] = s.exactly::<3>("DateTime")?;
                let (mut secs, nanos, offset) = (int(secs)?, nanos_u32(n, "DateTime")?, offset_i32(o)?);
                if s.tag == tag::DATE_TIME_LEGACY {
                    secs = secs.saturating_sub(offset as i64);
                }
                Ok(DateTime { secs, nanos, offset })
            }
            v => wrong(&v, "DateTime"),
        }
    }
}

impl ToBolt for ZonedDateTime<'_> {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        if self.utc != w.utc {
            return Err(Error::conversion(
                "DateTimeZoneId",
                "ZonedDateTime",
                "a zoned time in the other encoding than the server's; only the server knows the zone's offset",
            ));
        }
        w.structure(3, if w.utc { tag::DATE_TIME_ZONE } else { tag::DATE_TIME_ZONE_LEGACY });
        w.int(self.secs);
        w.int(self.nanos as i64);
        w.string(self.zone)
    }
}

impl<'a> FromBolt<'a> for ZonedDateTime<'a> {
    fn from_bolt(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Struct(s) if s.tag == tag::DATE_TIME_ZONE || s.tag == tag::DATE_TIME_ZONE_LEGACY => {
                let [secs, n, z] = s.exactly::<3>("DateTimeZoneId")?;
                Ok(ZonedDateTime {
                    secs: int(secs)?,
                    nanos: nanos_u32(n, "DateTimeZoneId")?,
                    zone: <&str>::from_bolt(z)?,
                    utc: s.tag == tag::DATE_TIME_ZONE,
                })
            }
            v => wrong(&v, "ZonedDateTime"),
        }
    }
}

impl ToBolt for SystemTime {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        let (secs, nanos) = from_system_time(*self)?;
        DateTime { secs, nanos, offset: 0 }.to_bolt(w)
    }
}

impl FromBolt<'_> for SystemTime {
    /// From a `DateTime`, or a `DateTimeZoneId` in UTC.
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        if let Value::Struct(s) = v {
            if s.tag == tag::DATE_TIME_ZONE {
                let z = ZonedDateTime::from_bolt(v)?;
                return Ok(to_system_time(z.secs, z.nanos));
            }
        }
        DateTime::from_bolt(v).map(DateTime::to_system_time)
    }
}

impl ToBolt for Duration {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(4, tag::DURATION);
        w.int(self.months);
        w.int(self.days);
        w.int(self.secs);
        w.int(self.nanos as i64);
        Ok(())
    }
}

impl FromBolt<'_> for Duration {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [m, d, s, n] = structure(v, tag::DURATION, "Duration")?.exactly::<4>("Duration")?;
        let nanos = i32::try_from(int(n)?).map_err(|_| Error::conversion("Duration", "Duration", "bad nanoseconds"))?;
        Ok(Duration { months: int(m)?, days: int(d)?, secs: int(s)?, nanos })
    }
}

impl ToBolt for std::time::Duration {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        let secs =
            i64::try_from(self.as_secs()).map_err(|_| Error::conversion("Duration", "Duration", "out of range"))?;
        Duration { months: 0, days: 0, secs, nanos: self.subsec_nanos() as i32 }.to_bolt(w)
    }
}

impl FromBolt<'_> for std::time::Duration {
    /// From a duration of seconds only: no months or days, which have no
    /// fixed length, and not negative.
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let d = Duration::from_bolt(v)?;
        if d.months != 0 || d.days != 0 || d.secs < 0 || d.nanos < 0 || d.nanos >= 1_000_000_000 {
            return Err(Error::conversion("Duration", "std::time::Duration", "months, days or a negative span"));
        }
        Ok(std::time::Duration::new(d.secs as u64, d.nanos as u32))
    }
}

impl ToBolt for Point2D {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(3, tag::POINT_2D);
        w.int(self.srid as i64);
        w.float(self.x);
        w.float(self.y);
        Ok(())
    }
}

impl FromBolt<'_> for Point2D {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [s, x, y] = structure(v, tag::POINT_2D, "Point2D")?.exactly::<3>("Point2D")?;
        Ok(Point2D { srid: u32::from_bolt(s)?, x: f64::from_bolt(x)?, y: f64::from_bolt(y)? })
    }
}

impl ToBolt for Point3D {
    fn to_bolt(&self, w: &mut Writer<'_>) -> Result<()> {
        w.structure(4, tag::POINT_3D);
        w.int(self.srid as i64);
        w.float(self.x);
        w.float(self.y);
        w.float(self.z);
        Ok(())
    }
}

impl FromBolt<'_> for Point3D {
    fn from_bolt(v: Value<'_>) -> Result<Self> {
        let [s, x, y, z] = structure(v, tag::POINT_3D, "Point3D")?.exactly::<4>("Point3D")?;
        Ok(Point3D { srid: u32::from_bolt(s)?, x: f64::from_bolt(x)?, y: f64::from_bolt(y)?, z: f64::from_bolt(z)? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packstream::Reader;

    fn round<T: ToBolt + for<'a> FromBolt<'a> + PartialEq + fmt::Debug>(v: T) {
        let mut buf = Vec::new();
        v.to_bolt(&mut Writer { buf: &mut buf, utc: true }).unwrap();
        let got = T::from_bolt(Reader::new(&buf).value().unwrap()).unwrap();
        assert_eq!(got, v);
    }

    #[test]
    fn round_trips() {
        round(true);
        round(-5i64);
        round(70_000i32);
        round(1.25f64);
        round("text".to_string());
        round(vec![1i64, 2, 3]);
        round(vec![0u8, 255]);
        round(Some(3i64));
        round(None::<i64>);
        round(Date::from_ymd(2024, 2, 29).unwrap());
        round(Date::from_ymd(-44, 3, 15).unwrap());
        round(LocalTime::new(13, 5, 9, 7).unwrap());
        round(Time { nanos: 1, offset: -3600 });
        round(LocalDateTime { secs: -1, nanos: 999 });
        round(DateTime { secs: 1_700_000_000, nanos: 5, offset: 7200 });
        round(Duration { months: 14, days: -3, secs: 7, nanos: 9 });
        round(std::time::Duration::new(90, 5));
        round(Point2D { srid: 4326, x: 2.35, y: 48.85 });
        round(Point3D { srid: 9157, x: 1.0, y: 2.0, z: 3.0 });
        round(UNIX_EPOCH + std::time::Duration::new(1_700_000_000, 123));
        round(UNIX_EPOCH - std::time::Duration::new(10, 1));
        let m: HashMap<String, i64> = [("a".to_string(), 1)].into();
        round(m);
        assert_eq!(Date::from_ymd(2024, 2, 29).unwrap().to_string(), "2024-02-29");
        assert!(Date::from_ymd(2023, 2, 29).is_none());
    }

    #[test]
    fn legacy_date_times() {
        let mut buf = Vec::new();
        let dt = DateTime { secs: 1_000, nanos: 0, offset: 3600 };
        dt.to_bolt(&mut Writer { buf: &mut buf, utc: false }).unwrap();
        assert_eq!(buf[1], tag::DATE_TIME_LEGACY);
        assert_eq!(DateTime::from_bolt(Reader::new(&buf).value().unwrap()).unwrap(), dt);
    }

    #[test]
    fn conversions_are_checked() {
        let v = |b: &'static [u8]| Reader::new(b).value().unwrap();
        assert!(i8::from_bolt(v(&[0xC9, 1, 0])).is_err());
        assert!(u32::from_bolt(v(&[0xFF])).is_err());
        assert!(f64::from_bolt(v(&[0xCB, 0x7F, 0, 0, 0, 0, 0, 0, 0])).is_err());
        assert!(matches!(i64::from_bolt(Value::Null), Err(Error::Conversion(_))));
        assert!(<&str>::from_bolt(v(&[0x81, 0xFF])).is_err());
        assert!(Date::from_bolt(v(&[0xB2, b'D', 1, 2])).is_err());
        assert!(Node::from_bolt(v(&[0xB0, b'N'])).is_err());
    }
}
