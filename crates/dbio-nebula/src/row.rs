//! Results, rows and parameters.

use crate::error::{Error, Result};
use crate::thrift::{Reader, Writer};
use crate::value::{FromValue, Props, ToValue, Value, value, write_kvs};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// Where a statement's results lie in its reply, kept and reused by the
/// connection.
#[derive(Debug, Default)]
pub(crate) struct Res {
    /// Each column name's bytes.
    pub(crate) columns: Vec<(u32, u32)>,
    /// Each value's bytes, row by row.
    pub(crate) cells: Vec<(u32, u32)>,
    pub(crate) rows: usize,
    pub(crate) latency_us: i64,
    pub(crate) partial: bool,
    /// The warning of a partial success.
    pub(crate) warning: (u32, u32),
    /// The plan's bytes, for EXPLAIN and PROFILE.
    pub(crate) plan: (u32, u32),
    /// The server's comment on the statement.
    pub(crate) comment: (u32, u32),
}

impl Res {
    pub(crate) fn clear(&mut self) {
        self.columns.clear();
        self.cells.clear();
        self.rows = 0;
        self.latency_us = 0;
        self.partial = false;
        self.warning = (0, 0);
        self.plan = (0, 0);
        self.comment = (0, 0);
    }
}

#[inline]
fn span(buf: &[u8], (s, e): (u32, u32)) -> &[u8] {
    buf.get(s as usize..e as usize).unwrap_or_default()
}

/// A statement's results, read whole and kept in the connection's buffer:
/// rows and values are views of it, valid until the connection's next call.
#[derive(Clone, Copy)]
pub struct ResultSet<'c> {
    pub(crate) buf: &'c [u8],
    pub(crate) res: &'c Res,
    pub(crate) space: &'c str,
}

impl<'c> ResultSet<'c> {
    /// The columns' names.
    #[inline]
    pub fn columns(&self) -> Columns<'c> {
        Columns { buf: self.buf, spans: &self.res.columns }
    }

    /// The number of rows.
    #[inline]
    pub fn len(&self) -> usize {
        self.res.rows
    }

    /// Whether there are no rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.res.rows == 0
    }

    /// Row `i`.
    #[inline]
    pub fn row(&self, i: usize) -> Option<Row<'c>> {
        let n = self.res.columns.len();
        let cells = self.res.cells.get(i.checked_mul(n)?..i.checked_add(1)?.checked_mul(n)?)?;
        if i >= self.res.rows {
            return None;
        }
        Some(Row { buf: self.buf, cells, columns: self.columns() })
    }

    /// The rows.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = Row<'c>> + 'c {
        let rs = *self;
        // Every row is there: the reply was checked as it came.
        (0..rs.len()).map(move |i| rs.row(i).unwrap_or(Row { buf: rs.buf, cells: &[], columns: rs.columns() }))
    }

    /// The session's graph space after the statement.
    #[inline]
    pub fn space(&self) -> &'c str {
        self.space
    }

    /// How long the server took.
    #[inline]
    pub fn latency(&self) -> Duration {
        Duration::from_micros(u64::try_from(self.res.latency_us).unwrap_or(0))
    }

    /// Whether the statement succeeded on some partitions only; the
    /// server's message is then [`ResultSet::warning`].
    #[inline]
    pub fn is_partial(&self) -> bool {
        self.res.partial
    }

    /// A partial success's message.
    pub fn warning(&self) -> &'c str {
        std::str::from_utf8(span(self.buf, self.res.warning)).unwrap_or_default()
    }

    /// Whether the reply has a plan: an EXPLAIN's or a PROFILE's.
    pub fn has_plan(&self) -> bool {
        self.res.plan.1 > self.res.plan.0
    }

    /// The plan of an EXPLAIN or a PROFILE, read from the reply now; `None`
    /// for other statements.
    pub fn plan(&self) -> Result<Option<crate::Plan>> {
        if !self.has_plan() {
            return Ok(None);
        }
        crate::Plan::parse(span(self.buf, self.res.plan)).map(Some)
    }

    /// What the server adds about the statement, such as a hint; empty if
    /// nothing.
    pub fn comment(&self) -> &'c str {
        std::str::from_utf8(span(self.buf, self.res.comment)).unwrap_or_default()
    }

    /// The rows converted to `R`.
    pub fn iter_as<R: FromRow>(&self) -> impl Iterator<Item = Result<R>> + 'c {
        self.rows().map(|r| R::from_row(&r))
    }
}

impl std::fmt::Debug for ResultSet<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultSet")
            .field("columns", &self.columns())
            .field("rows", &self.len())
            .field("space", &self.space)
            .field("latency", &self.latency())
            .finish()
    }
}

/// The columns' names.
#[derive(Clone, Copy)]
pub struct Columns<'a> {
    buf: &'a [u8],
    spans: &'a [(u32, u32)],
}

impl<'a> Columns<'a> {
    /// The number of columns.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// Column `i`'s name.
    pub fn get(&self, i: usize) -> Option<&'a str> {
        std::str::from_utf8(span(self.buf, *self.spans.get(i)?)).ok()
    }

    /// The names.
    pub fn iter(&self) -> impl Iterator<Item = &'a str> + 'a {
        let c = *self;
        (0..c.len()).filter_map(move |i| c.get(i))
    }

    /// The index of the column named `name`.
    pub fn position(&self, name: &str) -> Option<usize> {
        self.spans.iter().position(|&s| span(self.buf, s) == name.as_bytes())
    }
}

impl std::fmt::Debug for Columns<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// A row: its values are read from the reply as they are asked for.
#[derive(Clone, Copy)]
pub struct Row<'r> {
    buf: &'r [u8],
    cells: &'r [(u32, u32)],
    columns: Columns<'r>,
}

/// A column, by its index or by its name.
pub trait ColumnIndex {
    /// The column's index, if there is one.
    fn index(&self, columns: &Columns<'_>) -> Option<usize>;
}

impl ColumnIndex for usize {
    #[inline]
    fn index(&self, columns: &Columns<'_>) -> Option<usize> {
        (*self < columns.len()).then_some(*self)
    }
}

impl ColumnIndex for &str {
    #[inline]
    fn index(&self, columns: &Columns<'_>) -> Option<usize> {
        columns.position(self)
    }
}

impl ColumnIndex for String {
    #[inline]
    fn index(&self, columns: &Columns<'_>) -> Option<usize> {
        columns.position(self)
    }
}

impl<'r> Row<'r> {
    /// A value, converted to `T`: a `&str` or a [`crate::Vertex`] borrows
    /// the reply.
    #[inline]
    pub fn get<T: FromValue<'r>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        T::from_value(self.value(idx)?)
    }

    /// A value as it came.
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'r>> {
        let i = idx.index(&self.columns).ok_or(Error::ColumnNotFound)?;
        let s = *self.cells.get(i).ok_or(Error::ColumnNotFound)?;
        value(&mut Reader::new(span(self.buf, s)), 0)
    }

    /// The columns' names.
    pub fn columns(&self) -> Columns<'r> {
        self.columns
    }

    /// The number of values.
    pub fn len(&self) -> usize {
        self.cells.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }
}

impl std::fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut m = f.debug_map();
        for (i, name) in self.columns.iter().enumerate() {
            match self.value(i) {
                Ok(Value::String(b)) => m.entry(&name, &String::from_utf8_lossy(b)),
                Ok(v) => m.entry(&name, &v),
                Err(e) => m.entry(&name, &e),
            };
        }
        m.finish()
    }
}

/// A type a row converts to: a tuple of a value per column.
pub trait FromRow: Sized {
    /// Converts the row.
    fn from_row(row: &Row<'_>) -> Result<Self>;
}

macro_rules! tuple_from_row {
    ($($n:tt $t:ident),+) => {
        impl<$($t: for<'a> FromValue<'a>),+> FromRow for ($($t,)+) {
            #[inline]
            fn from_row(row: &Row<'_>) -> Result<Self> {
                Ok(($(row.get::<$t, usize>($n)?,)+))
            }
        }
    };
}
tuple_from_row!(0 A);
tuple_from_row!(0 A, 1 B);
tuple_from_row!(0 A, 1 B, 2 C);
tuple_from_row!(0 A, 1 B, 2 C, 3 D);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L);

/// A statement's parameters, for its `$names`: `&()` for none, or a tuple
/// of `(name, value)` pairs, a map, or [`Props`].
pub trait Params {
    /// How many there are; none sends the statement without parameters.
    fn count(&self) -> usize;
    /// Writes them as a `map<binary, Value>`, header included.
    fn encode(&self, w: &mut Writer<'_>) -> Result<()>;
}

impl Params for () {
    #[inline]
    fn count(&self) -> usize {
        0
    }
    #[inline]
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        write_kvs::<&dyn ToValue>(w, 0, std::iter::empty())
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline]
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        (**self).encode(w)
    }
}

macro_rules! tuple_params {
    ($n:expr; $($k:ident $v:ident),+) => {
        impl<$($k: AsRef<str>, $v: ToValue),+> Params for ($(($k, $v),)+) {
            #[inline]
            fn count(&self) -> usize {
                $n
            }
            #[inline]
            #[allow(non_snake_case)]
            fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
                let ($(($k, $v),)+) = self;
                w.map(crate::thrift::STRING, crate::thrift::STRUCT, $n)?;
                $(
                    w.bytes($k.as_ref().as_bytes())?;
                    $v.to_value(w)?;
                )+
                Ok(())
            }
        }
    };
}
tuple_params!(1; K1 V1);
tuple_params!(2; K1 V1, K2 V2);
tuple_params!(3; K1 V1, K2 V2, K3 V3);
tuple_params!(4; K1 V1, K2 V2, K3 V3, K4 V4);
tuple_params!(5; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5);
tuple_params!(6; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6);
tuple_params!(7; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7);
tuple_params!(8; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8);
tuple_params!(9; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9);
tuple_params!(10; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9, K10 V10);
tuple_params!(11; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9, K10 V10, K11 V11);
tuple_params!(12; K1 V1, K2 V2, K3 V3, K4 V4, K5 V5, K6 V6, K7 V7, K8 V8, K9 V9, K10 V10, K11 V11, K12 V12);

impl Params for [(&str, &dyn ToValue)] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        write_kvs(w, self.len(), self.iter().map(|(k, v)| (*k, *v)))
    }
}

impl<const N: usize> Params for [(&str, &dyn ToValue); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        self.as_slice().encode(w)
    }
}

impl Params for Vec<(&str, &dyn ToValue)> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        self.as_slice().encode(w)
    }
}

impl Params for Props<'_> {
    fn count(&self) -> usize {
        self.0.len()
    }
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        self.0.encode(w)
    }
}

impl<K: AsRef<str>, V: ToValue, S> Params for HashMap<K, V, S> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        write_kvs(w, self.len(), self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}

impl<K: AsRef<str>, V: ToValue> Params for BTreeMap<K, V> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        write_kvs(w, self.len(), self.iter().map(|(k, v)| (k.as_ref(), v)))
    }
}
