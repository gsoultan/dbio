//! NebulaGraph's values, read in place from a reply, and written from Rust
//! values for parameters.
//!
//! A [`Value`] is a view of the reply's bytes: a string is a slice of them,
//! and a list, a map, a vertex, an edge or a path is read item by item as it
//! is walked. Every value was checked once when the reply came, so walking
//! one cannot run past its bytes.

use crate::error::{Error, Result};
use crate::thrift::{
    BAD, BOOL, BYTE, DOUBLE, I16, I32, I64, LIST, MAP, MAX_DEPTH, Reader, SET, STRING, STRUCT, Writer,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// The reason for a NULL other than plain NULL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NullKind {
    /// Plain NULL.
    Null,
    /// Not a number.
    NaN,
    /// Bad data.
    BadData,
    /// A value of the wrong type.
    BadType,
    /// An overflow.
    Overflow,
    /// A property that does not exist.
    UnknownProp,
    /// A division by zero.
    DivByZero,
    /// A value out of range.
    OutOfRange,
    /// A reason this driver does not know.
    Other(i32),
}

impl NullKind {
    fn from_i32(n: i32) -> Self {
        match n {
            0 => NullKind::Null,
            1 => NullKind::NaN,
            2 => NullKind::BadData,
            3 => NullKind::BadType,
            4 => NullKind::Overflow,
            5 => NullKind::UnknownProp,
            6 => NullKind::DivByZero,
            7 => NullKind::OutOfRange,
            n => NullKind::Other(n),
        }
    }

    fn to_i32(self) -> i32 {
        match self {
            NullKind::Null => 0,
            NullKind::NaN => 1,
            NullKind::BadData => 2,
            NullKind::BadType => 3,
            NullKind::Overflow => 4,
            NullKind::UnknownProp => 5,
            NullKind::DivByZero => 6,
            NullKind::OutOfRange => 7,
            NullKind::Other(n) => n,
        }
    }
}

/// A DATE.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    /// The year.
    pub year: i16,
    /// The month, 1 to 12.
    pub month: i8,
    /// The day, 1 to 31.
    pub day: i8,
}

/// A TIME, in UTC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time {
    /// The hour.
    pub hour: i8,
    /// The minute.
    pub minute: i8,
    /// The second.
    pub second: i8,
    /// The microsecond.
    pub microsecond: i32,
}

/// A DATETIME, in UTC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    /// The date.
    pub date: Date,
    /// The time of day.
    pub time: Time,
}

impl DateTime {
    /// The instant, as a `SystemTime`; `None` for a date out of its range.
    pub fn to_system_time(self) -> Option<SystemTime> {
        let days = days_from_civil(self.date.year as i64, self.date.month as i64, self.date.day as i64);
        let secs =
            days * 86_400 + self.time.hour as i64 * 3600 + self.time.minute as i64 * 60 + self.time.second as i64;
        let micros = u64::try_from(self.time.microsecond).ok()?;
        let base = if secs >= 0 {
            UNIX_EPOCH.checked_add(std::time::Duration::from_secs(secs as u64))?
        } else {
            UNIX_EPOCH.checked_sub(std::time::Duration::from_secs(secs.unsigned_abs()))?
        };
        base.checked_add(std::time::Duration::from_micros(micros))
    }

    /// The date-time of an instant, to the microsecond.
    pub fn from_system_time(t: SystemTime) -> Option<Self> {
        let (secs, micros) = match t.duration_since(UNIX_EPOCH) {
            Ok(d) => (i64::try_from(d.as_secs()).ok()?, d.subsec_micros()),
            Err(e) => {
                let d = e.duration();
                let mut s = -i64::try_from(d.as_secs()).ok()?;
                let mut us = d.subsec_nanos().div_ceil(1000);
                if us > 0 {
                    s -= 1;
                    us = 1_000_000 - us;
                }
                (s, us)
            }
        };
        let days = secs.div_euclid(86_400);
        let rem = secs.rem_euclid(86_400);
        let (y, m, d) = civil_from_days(days);
        Some(DateTime {
            date: Date { year: i16::try_from(y).ok()?, month: m as i8, day: d as i8 },
            time: Time {
                hour: (rem / 3600) as i8,
                minute: (rem / 60 % 60) as i8,
                second: (rem % 60) as i8,
                microsecond: micros as i32,
            },
        })
    }
}

// Howard Hinnant's days_from_civil and civil_from_days.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// A DURATION: months, which vary in length, then seconds and microseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Duration {
    /// Months.
    pub months: i32,
    /// Seconds.
    pub seconds: i64,
    /// Microseconds.
    pub microseconds: i32,
}

/// A point's longitude (x) and latitude (y).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Coordinate {
    /// x, or longitude.
    pub x: f64,
    /// y, or latitude.
    pub y: f64,
}

/// A value, read in place. See the module's description.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// NULL, with its reason.
    Null(NullKind),
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A float.
    Float(f64),
    /// A string, as its bytes.
    String(&'a [u8]),
    /// A DATE.
    Date(Date),
    /// A TIME.
    Time(Time),
    /// A DATETIME.
    DateTime(DateTime),
    /// A vertex.
    Vertex(Vertex<'a>),
    /// An edge.
    Edge(Edge<'a>),
    /// A path.
    Path(Path<'a>),
    /// A list.
    List(List<'a>),
    /// A map.
    Map(Map<'a>),
    /// A set, its items as a list.
    Set(List<'a>),
    /// A nested data set.
    DataSet(DataSet<'a>),
    /// A GEOGRAPHY.
    Geography(Geography<'a>),
    /// A DURATION.
    Duration(Duration),
}

impl Value<'_> {
    /// The value's NebulaGraph type, for errors.
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null(_) => "null",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::String(_) => "string",
            Value::Date(_) => "date",
            Value::Time(_) => "time",
            Value::DateTime(_) => "datetime",
            Value::Vertex(_) => "vertex",
            Value::Edge(_) => "edge",
            Value::Path(_) => "path",
            Value::List(_) => "list",
            Value::Map(_) => "map",
            Value::Set(_) => "set",
            Value::DataSet(_) => "dataset",
            Value::Geography(_) => "geography",
            Value::Duration(_) => "duration",
        }
    }

    /// Whether the value is NULL, for any reason.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null(_))
    }
}

/// Values of one Thrift type in a row: a list's, a set's or a map's.
#[derive(Clone, Copy, PartialEq)]
pub struct List<'a> {
    pub(crate) n: usize,
    pub(crate) body: &'a [u8],
}

impl fmt::Debug for List<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut l = f.debug_list();
        for v in self.iter() {
            match v {
                Ok(v) => l.entry(&v),
                Err(e) => l.entry(&e),
            };
        }
        l.finish()
    }
}

impl<'a> List<'a> {
    /// The number of items.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The items.
    pub fn iter(&self) -> ListIter<'a> {
        ListIter { r: Reader::new(self.body), left: self.n }
    }

    /// The items, converted to `T`.
    pub fn iter_as<T: FromValue<'a>>(&self) -> impl Iterator<Item = Result<T>> + 'a {
        self.iter().map(|v| v.and_then(T::from_value))
    }
}

/// The items of a [`List`].
pub struct ListIter<'a> {
    r: Reader<'a>,
    left: usize,
}

impl<'a> Iterator for ListIter<'a> {
    type Item = Result<Value<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let v = value(&mut self.r, 0);
        if v.is_err() {
            self.left = 0;
        }
        Some(v)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.left))
    }
}

/// A map of names to values: a map value's, or a vertex's or an edge's
/// properties.
#[derive(Clone, Copy, PartialEq)]
pub struct Map<'a> {
    pub(crate) n: usize,
    pub(crate) body: &'a [u8],
}

impl fmt::Debug for Map<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut m = f.debug_map();
        for e in self.iter() {
            match e {
                Ok((k, v)) => m.entry(&String::from_utf8_lossy(k), &v),
                Err(e) => m.entry(&"?", &e),
            };
        }
        m.finish()
    }
}

impl<'a> Map<'a> {
    pub(crate) const EMPTY: Map<'static> = Map { n: 0, body: &[] };

    /// The number of entries.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The entries, each name as its bytes.
    pub fn iter(&self) -> MapIter<'a> {
        MapIter { r: Reader::new(self.body), left: self.n }
    }

    /// The value of `key`, if there is one.
    pub fn value(&self, key: &str) -> Result<Option<Value<'a>>> {
        for e in self.iter() {
            let (k, v) = e?;
            if k == key.as_bytes() {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }

    /// The value of `key` converted to `T`; a missing one converts as NULL.
    pub fn get<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        T::from_value(self.value(key)?.unwrap_or(Value::Null(NullKind::Null)))
    }
}

/// The entries of a [`Map`].
pub struct MapIter<'a> {
    r: Reader<'a>,
    left: usize,
}

impl<'a> Iterator for MapIter<'a> {
    type Item = Result<(&'a [u8], Value<'a>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let e = self.r.bytes().and_then(|k| Ok((k, value(&mut self.r, 0)?)));
        if e.is_err() {
            self.left = 0;
        }
        Some(e)
    }
}

/// A vertex: its id, a string or an integer as its space has them, and its
/// tags.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Vertex<'a> {
    vid: &'a [u8],
    tags: List<'a>,
}

/// One of a vertex's tags, with its properties.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tag<'a> {
    /// The tag's name.
    pub name: &'a str,
    /// Its properties.
    pub props: Map<'a>,
}

impl<'a> Vertex<'a> {
    /// The vertex's id.
    pub fn id(&self) -> Result<Value<'a>> {
        value(&mut Reader::new(self.vid), 0)
    }

    /// The number of tags.
    pub fn tag_count(&self) -> usize {
        self.tags.n
    }

    /// The tags.
    pub fn tags(&self) -> impl Iterator<Item = Result<Tag<'a>>> + 'a {
        let mut r = Reader::new(self.tags.body);
        (0..self.tags.n).map(move |_| tag(&mut r))
    }

    /// The tag named `name`, if the vertex has it.
    pub fn tag(&self, name: &str) -> Result<Option<Tag<'a>>> {
        for t in self.tags() {
            let t = t?;
            if t.name == name {
                return Ok(Some(t));
            }
        }
        Ok(None)
    }
}

fn tag<'a>(r: &mut Reader<'a>) -> Result<Tag<'a>> {
    let mut t = Tag { name: "", props: Map::EMPTY };
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRING) => t.name = utf8(r.bytes()?)?,
            (2, MAP) => t.props = map(r)?,
            _ => r.skip(kind, 1)?,
        }
    }
    Ok(t)
}

/// An edge. `edge_type` is positive for an outgoing edge and negative for
/// an incoming one, as the traversal met it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Edge<'a> {
    src: &'a [u8],
    dst: &'a [u8],
    /// The edge type's number.
    pub edge_type: i32,
    /// The edge type's name.
    pub name: &'a str,
    /// The rank.
    pub ranking: i64,
    /// The properties.
    pub props: Map<'a>,
}

impl<'a> Edge<'a> {
    /// The source vertex's id.
    pub fn src(&self) -> Result<Value<'a>> {
        value(&mut Reader::new(self.src), 0)
    }

    /// The destination vertex's id.
    pub fn dst(&self) -> Result<Value<'a>> {
        value(&mut Reader::new(self.dst), 0)
    }
}

/// A path: where it starts, and its steps.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Path<'a> {
    /// The first vertex.
    pub src: Vertex<'a>,
    steps: List<'a>,
}

/// One step of a path: the edge taken and the vertex it reached.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Step<'a> {
    /// The vertex the step reached.
    pub dst: Vertex<'a>,
    /// The edge type's number, negative for an edge walked backwards.
    pub edge_type: i32,
    /// The edge type's name.
    pub name: &'a str,
    /// The rank.
    pub ranking: i64,
    /// The edge's properties.
    pub props: Map<'a>,
}

impl<'a> Path<'a> {
    /// The number of steps.
    pub fn len(&self) -> usize {
        self.steps.n
    }

    /// Whether the path has no steps.
    pub fn is_empty(&self) -> bool {
        self.steps.n == 0
    }

    /// The steps.
    pub fn steps(&self) -> impl Iterator<Item = Result<Step<'a>>> + 'a {
        let mut r = Reader::new(self.steps.body);
        (0..self.steps.n).map(move |_| step(&mut r))
    }
}

fn step<'a>(r: &mut Reader<'a>) -> Result<Step<'a>> {
    let mut s = Step { dst: EMPTY_VERTEX, edge_type: 0, name: "", ranking: 0, props: Map::EMPTY };
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRUCT) => s.dst = vertex(r)?,
            (2, I32) => s.edge_type = r.i32()?,
            (3, STRING) => s.name = utf8(r.bytes()?)?,
            (4, I64) => s.ranking = r.i64()?,
            (5, MAP) => s.props = map(r)?,
            _ => r.skip(kind, 1)?,
        }
    }
    Ok(s)
}

/// A NULL vertex id: an empty Value union.
const EMPTY_VERTEX: Vertex<'static> = Vertex { vid: &[0], tags: List { n: 0, body: &[] } };

/// A data set: columns and rows, as a nested value.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DataSet<'a> {
    columns: List<'a>,
    rows: List<'a>,
}

impl<'a> DataSet<'a> {
    /// The columns' names.
    pub fn columns(&self) -> impl Iterator<Item = Result<&'a str>> + 'a {
        let mut r = Reader::new(self.columns.body);
        (0..self.columns.n).map(move |_| r.bytes().and_then(utf8))
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        self.rows.n
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.rows.n == 0
    }

    /// The rows, each as the list of its values.
    pub fn rows(&self) -> impl Iterator<Item = Result<List<'a>>> + 'a {
        let mut r = Reader::new(self.rows.body);
        (0..self.rows.n).map(move |_| {
            let mut values = List { n: 0, body: &[] };
            while let Some((kind, id)) = r.field()? {
                match (id, kind) {
                    (1, LIST) => values = list(&mut r, 1)?,
                    _ => r.skip(kind, 1)?,
                }
            }
            Ok(values)
        })
    }
}

/// A GEOGRAPHY value.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Geography<'a> {
    /// A point.
    Point(Coordinate),
    /// A line string's points.
    LineString(Coordinates<'a>),
    /// A polygon's rings, each a list of points.
    Polygon(Rings<'a>),
}

/// Points, read in place.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Coordinates<'a> {
    n: usize,
    body: &'a [u8],
}

impl<'a> Coordinates<'a> {
    /// The number of points.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The points.
    pub fn iter(&self) -> impl Iterator<Item = Result<Coordinate>> + 'a {
        let mut r = Reader::new(self.body);
        (0..self.n).map(move |_| coordinate(&mut r))
    }
}

/// A polygon's rings, read in place.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rings<'a> {
    n: usize,
    body: &'a [u8],
}

impl<'a> Rings<'a> {
    /// The number of rings.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The rings.
    pub fn iter(&self) -> impl Iterator<Item = Result<Coordinates<'a>>> + 'a {
        let mut r = Reader::new(self.body);
        (0..self.n).map(move |_| coordinates(&mut r))
    }
}

fn coordinate(r: &mut Reader<'_>) -> Result<Coordinate> {
    let mut c = Coordinate::default();
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, DOUBLE) => c.x = r.double()?,
            (2, DOUBLE) => c.y = r.double()?,
            _ => r.skip(kind, 1)?,
        }
    }
    Ok(c)
}

/// A list of Coordinate structs, its header included.
fn coordinates<'a>(r: &mut Reader<'a>) -> Result<Coordinates<'a>> {
    let l = list(r, 1)?;
    Ok(Coordinates { n: l.n, body: l.body })
}

/// One field of a struct whose field 1 is a list: a LineString's or a
/// Polygon's.
fn first_list<'a>(r: &mut Reader<'a>, want: u8) -> Result<List<'a>> {
    let mut out = List { n: 0, body: &[] };
    while let Some((kind, id)) = r.field()? {
        if id == 1 && kind == want {
            out = list(r, 1)?;
        } else {
            r.skip(kind, 1)?;
        }
    }
    Ok(out)
}

/// A Polygon{1: list<list<Coordinate>>}. The server marks the outer list's
/// items as structs (type 12), though each is a list: the items are read
/// as lists whatever their mark.
fn rings<'a>(r: &mut Reader<'a>) -> Result<Rings<'a>> {
    let mut out = Rings { n: 0, body: &[] };
    while let Some((kind, id)) = r.field()? {
        if id == 1 && kind == LIST {
            let (_, n) = r.list()?;
            let body = r.buf;
            for _ in 0..n {
                let (_, m) = r.list()?;
                for _ in 0..m {
                    r.skip(STRUCT, 2)?;
                }
            }
            let used = body.len() - r.buf.len();
            out = Rings { n, body: body.get(..used).ok_or(BAD)? };
        } else {
            r.skip(kind, 1)?;
        }
    }
    Ok(out)
}

fn geography<'a>(r: &mut Reader<'a>) -> Result<Geography<'a>> {
    let mut g = None;
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRUCT) => {
                let mut c = Coordinate::default();
                while let Some((k, i)) = r.field()? {
                    if i == 1 && k == STRUCT {
                        c = coordinate(r)?;
                    } else {
                        r.skip(k, 1)?;
                    }
                }
                g = Some(Geography::Point(c));
            }
            (2, STRUCT) => {
                let l = first_list(r, LIST)?;
                g = Some(Geography::LineString(Coordinates { n: l.n, body: l.body }));
            }
            (3, STRUCT) => g = Some(Geography::Polygon(rings(r)?)),
            _ => r.skip(kind, 1)?,
        }
    }
    g.ok_or(Error::Protocol("an empty geography"))
}

/// A list's or set's header and items, checked; the items' bytes kept.
fn list<'a>(r: &mut Reader<'a>, depth: u32) -> Result<List<'a>> {
    let (elem, n) = r.list()?;
    let body = r.buf;
    for _ in 0..n {
        r.skip(elem, depth + 1)?;
    }
    let used = body.len() - r.buf.len();
    Ok(List { n, body: body.get(..used).ok_or(BAD)? })
}

/// A map<binary, Value>, checked; its entries' bytes kept.
fn map<'a>(r: &mut Reader<'a>) -> Result<Map<'a>> {
    let (k, v, n) = r.map()?;
    if n > 0 && (k != STRING || v != STRUCT) {
        return Err(Error::Protocol("a map of other types than names and values"));
    }
    let body = r.buf;
    for _ in 0..n {
        r.skip(k, 1)?;
        r.skip(v, 1)?;
    }
    let used = body.len() - r.buf.len();
    Ok(Map { n, body: body.get(..used).ok_or(BAD)? })
}

fn vertex<'a>(r: &mut Reader<'a>) -> Result<Vertex<'a>> {
    let mut v = EMPTY_VERTEX;
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRUCT) => v.vid = r.struct_bytes(1)?,
            (2, LIST) => v.tags = list(r, 1)?,
            _ => r.skip(kind, 1)?,
        }
    }
    Ok(v)
}

fn utf8(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| Error::conversion("string", "&str", "not UTF-8"))
}

/// Reads one Value union. Values were checked when the reply came; this
/// reads a union's first field and skips any others. A union of no field
/// that this driver knows is NULL.
pub(crate) fn value<'a>(r: &mut Reader<'a>, depth: u32) -> Result<Value<'a>> {
    if depth > MAX_DEPTH {
        return Err(Error::Protocol("values nested too deep"));
    }
    let mut out = None;
    while let Some((kind, id)) = r.field()? {
        if out.is_some() {
            r.skip(kind, depth + 1)?;
            continue;
        }
        out = Some(match (id, kind) {
            (1, I32) => Value::Null(NullKind::from_i32(r.i32()?)),
            (2, BOOL) => Value::Bool(r.u8()? != 0),
            (3, I64) => Value::Int(r.i64()?),
            (4, DOUBLE) => Value::Float(r.double()?),
            (5, STRING) => Value::String(r.bytes()?),
            (6, STRUCT) => {
                let mut d = Date::default();
                while let Some((k, i)) = r.field()? {
                    match (i, k) {
                        (1, I16) => d.year = r.i16()?,
                        (2, BYTE) => d.month = r.u8()? as i8,
                        (3, BYTE) => d.day = r.u8()? as i8,
                        _ => r.skip(k, depth + 2)?,
                    }
                }
                Value::Date(d)
            }
            (7, STRUCT) => Value::Time(time(r, depth)?),
            (8, STRUCT) => {
                let mut dt = DateTime::default();
                while let Some((k, i)) = r.field()? {
                    match (i, k) {
                        (1, I16) => dt.date.year = r.i16()?,
                        (2, BYTE) => dt.date.month = r.u8()? as i8,
                        (3, BYTE) => dt.date.day = r.u8()? as i8,
                        (4, BYTE) => dt.time.hour = r.u8()? as i8,
                        (5, BYTE) => dt.time.minute = r.u8()? as i8,
                        (6, BYTE) => dt.time.second = r.u8()? as i8,
                        (7, I32) => dt.time.microsecond = r.i32()?,
                        _ => r.skip(k, depth + 2)?,
                    }
                }
                Value::DateTime(dt)
            }
            (9, STRUCT) => Value::Vertex(vertex(r)?),
            (10, STRUCT) => {
                let mut e = Edge { src: &[0], dst: &[0], edge_type: 0, name: "", ranking: 0, props: Map::EMPTY };
                while let Some((k, i)) = r.field()? {
                    match (i, k) {
                        (1, STRUCT) => e.src = r.struct_bytes(depth + 2)?,
                        (2, STRUCT) => e.dst = r.struct_bytes(depth + 2)?,
                        (3, I32) => e.edge_type = r.i32()?,
                        (4, STRING) => e.name = utf8(r.bytes()?)?,
                        (5, I64) => e.ranking = r.i64()?,
                        (6, MAP) => e.props = map(r)?,
                        _ => r.skip(k, depth + 2)?,
                    }
                }
                Value::Edge(e)
            }
            (11, STRUCT) => {
                let mut p = Path { src: EMPTY_VERTEX, steps: List { n: 0, body: &[] } };
                while let Some((k, i)) = r.field()? {
                    match (i, k) {
                        (1, STRUCT) => p.src = vertex(r)?,
                        (2, LIST) => p.steps = list(r, depth + 2)?,
                        _ => r.skip(k, depth + 2)?,
                    }
                }
                Value::Path(p)
            }
            (12, STRUCT) => Value::List(first_list(r, LIST)?),
            (14, STRUCT) => Value::Set(first_list(r, SET)?),
            (13, STRUCT) => {
                let mut m = Map::EMPTY;
                while let Some((k, i)) = r.field()? {
                    if i == 1 && k == MAP {
                        m = map(r)?;
                    } else {
                        r.skip(k, depth + 2)?;
                    }
                }
                Value::Map(m)
            }
            (15, STRUCT) => {
                let mut d = DataSet { columns: List { n: 0, body: &[] }, rows: List { n: 0, body: &[] } };
                while let Some((k, i)) = r.field()? {
                    match (i, k) {
                        (1, LIST) => d.columns = list(r, depth + 2)?,
                        (2, LIST) => d.rows = list(r, depth + 2)?,
                        _ => r.skip(k, depth + 2)?,
                    }
                }
                Value::DataSet(d)
            }
            (16, STRUCT) => Value::Geography(geography(r)?),
            (17, STRUCT) => {
                let mut d = Duration::default();
                while let Some((k, i)) = r.field()? {
                    match (i, k) {
                        (1, I64) => d.seconds = r.i64()?,
                        (2, I32) => d.microseconds = r.i32()?,
                        (3, I32) => d.months = r.i32()?,
                        _ => r.skip(k, depth + 2)?,
                    }
                }
                Value::Duration(d)
            }
            _ => {
                r.skip(kind, depth + 1)?;
                continue;
            }
        });
    }
    Ok(out.unwrap_or(Value::Null(NullKind::Null)))
}

fn time(r: &mut Reader<'_>, depth: u32) -> Result<Time> {
    let mut t = Time::default();
    while let Some((k, i)) = r.field()? {
        match (i, k) {
            (1, BYTE) => t.hour = r.u8()? as i8,
            (2, BYTE) => t.minute = r.u8()? as i8,
            (3, BYTE) => t.second = r.u8()? as i8,
            (4, I32) => t.microsecond = r.i32()?,
            _ => r.skip(k, depth + 2)?,
        }
    }
    Ok(t)
}

// ---- Conversions out ----

/// A type a value converts to.
pub trait FromValue<'a>: Sized {
    /// Converts the value.
    fn from_value(v: Value<'a>) -> Result<Self>;
}

fn wrong(v: &Value<'_>, rust: &'static str) -> Error {
    Error::conversion(v.type_name(), rust, "another type")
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
            Value::Null(_) => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

impl FromValue<'_> for bool {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Bool(b) => Ok(b),
            v => Err(wrong(&v, "bool")),
        }
    }
}

macro_rules! int_from_value {
    ($($t:ty),*) => {$(
        impl FromValue<'_> for $t {
            #[inline]
            fn from_value(v: Value<'_>) -> Result<Self> {
                match v {
                    Value::Int(n) => <$t>::try_from(n)
                        .map_err(|_| Error::conversion("int", stringify!($t), "out of range")),
                    v => Err(wrong(&v, stringify!($t))),
                }
            }
        }
    )*};
}
int_from_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl FromValue<'_> for f64 {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Float(f) => Ok(f),
            Value::Int(n) if (n as f64) as i64 == n && n.unsigned_abs() <= 1 << 53 => Ok(n as f64),
            v => Err(wrong(&v, "f64")),
        }
    }
}

impl FromValue<'_> for f32 {
    fn from_value(v: Value<'_>) -> Result<Self> {
        let f = f64::from_value(v)?;
        if f.is_finite() && f as f32 as f64 != f {
            return Err(Error::conversion("float", "f32", "not exact"));
        }
        Ok(f as f32)
    }
}

impl<'a> FromValue<'a> for &'a str {
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::String(b) => utf8(b),
            v => Err(wrong(&v, "&str")),
        }
    }
}

impl FromValue<'_> for String {
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&str>::from_value(v).map(str::to_owned)
    }
}

impl<'a> FromValue<'a> for &'a [u8] {
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::String(b) => Ok(b),
            v => Err(wrong(&v, "&[u8]")),
        }
    }
}

macro_rules! simple_from_value {
    ($($t:ident => $variant:ident),*) => {$(
        impl<'a> FromValue<'a> for $t {
            #[inline]
            fn from_value(v: Value<'a>) -> Result<Self> {
                match v {
                    Value::$variant(x) => Ok(x),
                    v => Err(wrong(&v, stringify!($t))),
                }
            }
        }
    )*};
}
simple_from_value!(Date => Date, Time => Time, DateTime => DateTime, Duration => Duration);

macro_rules! view_from_value {
    ($($t:ident => $variant:ident),*) => {$(
        impl<'a> FromValue<'a> for $t<'a> {
            #[inline]
            fn from_value(v: Value<'a>) -> Result<Self> {
                match v {
                    Value::$variant(x) => Ok(x),
                    v => Err(wrong(&v, stringify!($t))),
                }
            }
        }
    )*};
}
view_from_value!(Vertex => Vertex, Edge => Edge, Path => Path, Map => Map, DataSet => DataSet, Geography => Geography);

impl<'a> FromValue<'a> for List<'a> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::List(l) | Value::Set(l) => Ok(l),
            v => Err(wrong(&v, "List")),
        }
    }
}

impl FromValue<'_> for SystemTime {
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::DateTime(dt) => {
                dt.to_system_time().ok_or_else(|| Error::conversion("datetime", "SystemTime", "out of range"))
            }
            v => Err(wrong(&v, "SystemTime")),
        }
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Vec<T> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        List::from_value(v)?.iter_as().collect()
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for HashMap<String, T> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        Map::from_value(v)?.iter().map(|e| e.and_then(|(k, v)| Ok((utf8(k)?.to_owned(), T::from_value(v)?)))).collect()
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for BTreeMap<String, T> {
    fn from_value(v: Value<'a>) -> Result<Self> {
        Map::from_value(v)?.iter().map(|e| e.and_then(|(k, v)| Ok((utf8(k)?.to_owned(), T::from_value(v)?)))).collect()
    }
}

// ---- Conversions in ----

/// A type that is written as a value, for parameters.
pub trait ToValue {
    /// Writes the value: a Value union.
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()>;
}

/// Writes a union of one field.
#[inline]
fn union(w: &mut Writer<'_>, kind: u8, id: i16, f: impl FnOnce(&mut Writer<'_>) -> Result<()>) -> Result<()> {
    w.field(kind, id);
    f(w)?;
    w.stop();
    Ok(())
}

impl<T: ToValue + ?Sized> ToValue for &T {
    #[inline]
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        (**self).to_value(w)
    }
}

impl<T: ToValue + ?Sized> ToValue for Box<T> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        (**self).to_value(w)
    }
}

impl<T: ToValue> ToValue for Option<T> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        match self {
            Some(v) => v.to_value(w),
            None => NullKind::Null.to_value(w),
        }
    }
}

impl ToValue for NullKind {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, I32, 1, |w| {
            w.i32(self.to_i32());
            Ok(())
        })
    }
}

impl ToValue for bool {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, BOOL, 2, |w| {
            w.bool(*self);
            Ok(())
        })
    }
}

macro_rules! int_to_value {
    ($($t:ty),*) => {$(
        impl ToValue for $t {
            #[inline]
            fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
                let n = i64::try_from(*self).map_err(|_| Error::conversion("int", stringify!($t), "out of range"))?;
                union(w, I64, 3, |w| { w.i64(n); Ok(()) })
            }
        }
    )*};
}
int_to_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl ToValue for f64 {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, DOUBLE, 4, |w| {
            w.double(*self);
            Ok(())
        })
    }
}

impl ToValue for f32 {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        (*self as f64).to_value(w)
    }
}

impl ToValue for str {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, STRING, 5, |w| w.bytes(self.as_bytes()))
    }
}

impl ToValue for String {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        self.as_str().to_value(w)
    }
}

impl ToValue for Date {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, STRUCT, 6, |w| {
            w.field(I16, 1);
            w.i16(self.year);
            w.field(BYTE, 2);
            w.byte(self.month);
            w.field(BYTE, 3);
            w.byte(self.day);
            w.stop();
            Ok(())
        })
    }
}

fn time_fields(w: &mut Writer<'_>, t: &Time, first: i16) {
    w.field(BYTE, first);
    w.byte(t.hour);
    w.field(BYTE, first + 1);
    w.byte(t.minute);
    w.field(BYTE, first + 2);
    w.byte(t.second);
    w.field(I32, first + 3);
    w.i32(t.microsecond);
}

impl ToValue for Time {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, STRUCT, 7, |w| {
            time_fields(w, self, 1);
            w.stop();
            Ok(())
        })
    }
}

impl ToValue for DateTime {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, STRUCT, 8, |w| {
            w.field(I16, 1);
            w.i16(self.date.year);
            w.field(BYTE, 2);
            w.byte(self.date.month);
            w.field(BYTE, 3);
            w.byte(self.date.day);
            time_fields(w, &self.time, 4);
            w.stop();
            Ok(())
        })
    }
}

impl ToValue for SystemTime {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        DateTime::from_system_time(*self)
            .ok_or_else(|| Error::conversion("datetime", "SystemTime", "out of range"))?
            .to_value(w)
    }
}

impl ToValue for Duration {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        union(w, STRUCT, 17, |w| {
            w.field(I64, 1);
            w.i64(self.seconds);
            w.field(I32, 2);
            w.i32(self.microseconds);
            w.field(I32, 3);
            w.i32(self.months);
            w.stop();
            Ok(())
        })
    }
}

/// Writes an NList of `items`.
fn write_list<T: ToValue>(w: &mut Writer<'_>, items: &[T]) -> Result<()> {
    union(w, STRUCT, 12, |w| {
        w.field(LIST, 1);
        w.list(STRUCT, items.len())?;
        for i in items {
            i.to_value(w)?;
        }
        w.stop();
        Ok(())
    })
}

impl<T: ToValue> ToValue for [T] {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        write_list(w, self)
    }
}

impl<T: ToValue> ToValue for Vec<T> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        write_list(w, self)
    }
}

impl<T: ToValue, const N: usize> ToValue for [T; N] {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        write_list(w, self)
    }
}

/// Writes an NMap of `entries`.
pub(crate) fn write_map<'k, V: ToValue + 'k>(
    w: &mut Writer<'_>,
    n: usize,
    entries: impl Iterator<Item = (&'k str, V)>,
) -> Result<()> {
    union(w, STRUCT, 13, |w| {
        w.field(MAP, 1);
        write_kvs(w, n, entries)?;
        w.stop();
        Ok(())
    })
}

/// Writes a map<binary, Value> of `n` entries.
pub(crate) fn write_kvs<'k, V: ToValue + 'k>(
    w: &mut Writer<'_>,
    n: usize,
    entries: impl Iterator<Item = (&'k str, V)>,
) -> Result<()> {
    w.map(STRING, STRUCT, n)?;
    let mut written = 0;
    for (k, v) in entries {
        w.bytes(k.as_bytes())?;
        v.to_value(w)?;
        written += 1;
    }
    if written != n {
        return Err(Error::Usage("a map whose length changed as it was written"));
    }
    Ok(())
}

impl<K: AsRef<str>, V: ToValue, S> ToValue for HashMap<K, V, S> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        write_map(w, self.len(), self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

impl<K: AsRef<str>, V: ToValue> ToValue for BTreeMap<K, V> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        write_map(w, self.len(), self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

/// Named values as an NMap, or as a statement's parameters:
/// `Props(&[("name", &"Ada"), ("age", &36)])`.
#[derive(Clone, Copy)]
pub struct Props<'a>(pub &'a [(&'a str, &'a dyn ToValue)]);

impl ToValue for Props<'_> {
    fn to_value(&self, w: &mut Writer<'_>) -> Result<()> {
        write_map(w, self.0.len(), self.0.iter().map(|(k, v)| (*k, *v)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round<T: ToValue + ?Sized>(v: &T) -> Vec<u8> {
        let mut b = Vec::new();
        v.to_value(&mut Writer { buf: &mut b }).unwrap();
        b
    }

    #[test]
    fn values_round_trip() {
        let b = round(&-7i64);
        assert_eq!(value(&mut Reader::new(&b), 0).unwrap(), Value::Int(-7));
        let b = round("héllo");
        assert_eq!(<&str>::from_value(value(&mut Reader::new(&b), 0).unwrap()).unwrap(), "héllo");
        let b = round(&[1i64, 2, 3]);
        let v: Vec<i64> = Vec::from_value(value(&mut Reader::new(&b), 0).unwrap()).unwrap();
        assert_eq!(v, [1, 2, 3]);
        let mut m = BTreeMap::new();
        m.insert("a", 1.5);
        let b = round(&m);
        let got: BTreeMap<String, f64> = BTreeMap::from_value(value(&mut Reader::new(&b), 0).unwrap()).unwrap();
        assert_eq!(got.get("a"), Some(&1.5));
        let dt = DateTime {
            date: Date { year: 2024, month: 2, day: 29 },
            time: Time { hour: 3, minute: 4, second: 5, microsecond: 6 },
        };
        let b = round(&dt);
        assert_eq!(value(&mut Reader::new(&b), 0).unwrap(), Value::DateTime(dt));
        let t = dt.to_system_time().unwrap();
        assert_eq!(DateTime::from_system_time(t), Some(dt));
        let before = UNIX_EPOCH - std::time::Duration::from_micros(1_500_001);
        let dt = DateTime::from_system_time(before).unwrap();
        assert_eq!(dt.to_system_time(), Some(before));
        assert_eq!((dt.date.year, dt.time.second, dt.time.microsecond), (1969, 58, 499_999));
        let b = round(&None::<i64>);
        assert!(value(&mut Reader::new(&b), 0).unwrap().is_null());
        assert!(i8::from_value(Value::Int(300)).is_err());
        assert!(<&str>::from_value(Value::Int(1)).is_err());
    }
}
