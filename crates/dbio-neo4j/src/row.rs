//! Records and parameters.

use crate::error::{Error, Result};
use crate::packstream::{Reader, Value, Writer};
use crate::types::{FromBolt, Props, ToBolt};
use std::collections::{BTreeMap, HashMap};

/// The field names of a result, in order.
#[derive(Clone, Copy)]
pub struct Columns<'a> {
    pub(crate) names: &'a [u8],
    pub(crate) spans: &'a [(u32, u32)],
}

impl<'a> Columns<'a> {
    /// The number of fields.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Whether there are none, as for a query that returns nothing.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// The name of field `i`.
    pub fn get(&self, i: usize) -> Option<&'a str> {
        let &(s, e) = self.spans.get(i)?;
        self.names.get(s as usize..e as usize).and_then(|b| std::str::from_utf8(b).ok())
    }

    /// The names.
    pub fn iter(&self) -> impl Iterator<Item = &'a str> + 'a {
        let c = *self;
        (0..c.len()).filter_map(move |i| c.get(i))
    }

    /// Where the field `name` is.
    pub fn position(&self, name: &str) -> Option<usize> {
        self.spans.iter().position(|&(s, e)| self.names.get(s as usize..e as usize) == Some(name.as_bytes()))
    }
}

impl std::fmt::Debug for Columns<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// A record: its values, read in place from the reply.
pub struct Row<'r> {
    pub(crate) body: &'r [u8],
    pub(crate) spans: &'r [(u32, u32)],
    pub(crate) columns: Columns<'r>,
}

/// A field's index or name.
pub trait ColumnIndex {
    /// Where the field is in `row`.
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
    /// The value of a field, converted to `T`: by index or by name.
    #[inline]
    pub fn get<T: FromBolt<'r>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        T::from_bolt(self.value(idx)?)
    }

    /// The value of a field as it came.
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'r>> {
        let i = idx.index(&self.columns).ok_or(Error::ColumnNotFound)?;
        let &(s, e) = self.spans.get(i).ok_or(Error::ColumnNotFound)?;
        let b = self.body.get(s as usize..e as usize).ok_or(Error::Protocol("a field outside its record"))?;
        Reader::new(b).value()
    }

    /// The field names.
    pub fn columns(&self) -> Columns<'r> {
        self.columns
    }

    /// The number of fields.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Whether the record has no fields.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }
}

impl std::fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut m = f.debug_map();
        for (i, name) in self.columns.iter().enumerate() {
            match self.value(i) {
                Ok(crate::packstream::Value::String(b)) => m.entry(&name, &String::from_utf8_lossy(b)),
                Ok(v) => m.entry(&name, &v),
                Err(e) => m.entry(&name, &e),
            };
        }
        m.finish()
    }
}

/// A type a whole record converts to: tuples, field by field in order.
pub trait FromRow: Sized {
    /// Converts the record.
    fn from_row(row: &Row<'_>) -> Result<Self>;
}

macro_rules! tuple_from_row {
    ($($n:tt $t:ident),+) => {
        impl<$($t: for<'a> FromBolt<'a>),+> FromRow for ($($t,)+) {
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

/// A query's parameters, a map of names to values: `()` for none, tuples of
/// `(name, value)` pairs, `&[(&str, &dyn ToBolt)]`, [`Props`], or a
/// `HashMap` or `BTreeMap`.
pub trait Params {
    /// Writes the map.
    fn encode(&self, w: &mut Writer<'_>) -> Result<()>;
}

impl Params for () {
    #[inline]
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        w.map(0)
    }
}

impl<P: Params + ?Sized> Params for &P {
    #[inline]
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        (**self).encode(w)
    }
}

macro_rules! tuple_params {
    ($n:expr; $($k:ident $v:ident),+) => {
        impl<$($k: AsRef<str>, $v: ToBolt),+> Params for ($(($k, $v),)+) {
            #[inline]
            #[allow(non_snake_case)]
            fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
                let ($(($k, $v),)+) = self;
                w.map($n)?;
                $(
                    w.key($k.as_ref())?;
                    $v.to_bolt(w)?;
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

impl Params for [(&str, &dyn ToBolt)] {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        Props(self).to_bolt(w)
    }
}

impl<const N: usize> Params for [(&str, &dyn ToBolt); N] {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        Props(self).to_bolt(w)
    }
}

impl Params for Vec<(&str, &dyn ToBolt)> {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        Props(self).to_bolt(w)
    }
}

impl Params for Props<'_> {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        self.to_bolt(w)
    }
}

impl<K: AsRef<str>, V: ToBolt, S> Params for HashMap<K, V, S> {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        self.to_bolt(w)
    }
}

impl<K: AsRef<str>, V: ToBolt> Params for BTreeMap<K, V> {
    fn encode(&self, w: &mut Writer<'_>) -> Result<()> {
        self.to_bolt(w)
    }
}
