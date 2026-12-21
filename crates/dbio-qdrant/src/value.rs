//! Payload values: written from borrowed Rust values, and read where they
//! lie in a response.

use crate::error::{Error, Result};
use crate::proto::{self, Fields, Val};

/// How deep values may nest, written or read.
const MAX_DEPTH: usize = 64;

/// A payload value to write: JSON's kinds, borrowed, so building one
/// allocates nothing.
///
/// ```
/// use dbio_qdrant::Value;
///
/// let tags = [Value::from("rust"), Value::from("db")];
/// let payload = [("title", Value::from("The Rust Book")), ("year", Value::from(2018)), ("tags", Value::List(&tags))];
/// # let _ = payload;
/// ```
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A floating-point number.
    Float(f64),
    /// A string.
    Str(&'a str),
    /// A list.
    List(&'a [Value<'a>]),
    /// An object: its keys and values.
    Map(&'a [(&'a str, Value<'a>)]),
    /// A value given as JSON text, written as the value it denotes: an
    /// object as a map, an integer that fits `i64` as an integer, any other
    /// number as a float. Written straight into the request, with nothing
    /// built between; text that is not JSON is an error.
    Json(&'a str),
}

impl<'a> From<&'a str> for Value<'a> {
    fn from(v: &'a str) -> Self {
        Value::Str(v)
    }
}

impl<'a> From<&'a String> for Value<'a> {
    fn from(v: &'a String) -> Self {
        Value::Str(v)
    }
}

impl From<bool> for Value<'_> {
    fn from(v: bool) -> Self {
        Value::Bool(v)
    }
}

macro_rules! from_int {
    ($($t:ty),*) => {$(
        impl From<$t> for Value<'_> {
            fn from(v: $t) -> Self {
                Value::Int(i64::from(v))
            }
        }
    )*};
}
from_int!(i8, i16, i32, i64, u8, u16, u32);

impl From<f64> for Value<'_> {
    fn from(v: f64) -> Self {
        Value::Float(v)
    }
}

impl From<f32> for Value<'_> {
    fn from(v: f32) -> Self {
        Value::Float(f64::from(v))
    }
}

impl<'a, T: Into<Value<'a>>> From<Option<T>> for Value<'a> {
    fn from(v: Option<T>) -> Self {
        v.map_or(Value::Null, Into::into)
    }
}

/// Writes the fields of a `qdrant.Value`.
fn write_value(b: &mut Vec<u8>, v: &Value<'_>, depth: usize) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(Error::Usage("a payload value nested more than 64 deep"));
    }
    match *v {
        Value::Null => proto::uint(b, 1, 0),
        Value::Float(f) => proto::double(b, 2, f),
        Value::Int(i) => proto::int(b, 3, i),
        Value::Str(s) => proto::bytes(b, 4, s.as_bytes()),
        Value::Bool(x) => proto::boolean(b, 5, x),
        Value::Map(m) => proto::message(b, 6, |b| write_map(b, 1, m, depth + 1))?,
        Value::Json(t) => crate::json::write_value(b, t, depth)?,
        Value::List(l) => proto::message(b, 7, |b| {
            for x in l {
                proto::message(b, 1, |b| write_value(b, x, depth + 1))?;
            }
            Ok(())
        })?,
    }
    Ok(())
}

/// Writes a `map<string, Value>` as field `field`: an entry per key.
pub(crate) fn write_map(b: &mut Vec<u8>, field: u32, m: &[(&str, Value<'_>)], depth: usize) -> Result<()> {
    for (k, v) in m {
        proto::message(b, field, |b| {
            proto::bytes(b, 1, k.as_bytes());
            proto::message(b, 2, |b| write_value(b, v, depth))
        })?;
    }
    Ok(())
}

/// A payload value read from a response, borrowed from it.
#[derive(Clone, Copy, Debug)]
pub enum ValueRef<'a> {
    /// `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A floating-point number.
    Float(f64),
    /// A string.
    Str(&'a str),
    /// A list.
    List(List<'a>),
    /// An object.
    Map(Map<'a>),
}

impl<'a> ValueRef<'a> {
    /// Reads a `qdrant.Value` message.
    pub(crate) fn read(b: &'a [u8], depth: usize) -> Result<Self> {
        if depth > MAX_DEPTH {
            return Err(Error::Protocol("a payload value nested more than 64 deep"));
        }
        let mut v = ValueRef::Null;
        let mut f = Fields::new(b);
        while let Some((n, x)) = f.next()? {
            v = match n {
                1 => ValueRef::Null,
                2 => ValueRef::Float(x.f64()?),
                3 => ValueRef::Int(x.i64()?),
                4 => ValueRef::Str(x.str()?),
                5 => ValueRef::Bool(x.boolean()?),
                6 => ValueRef::Map(Map { b: x.bytes()?, field: 1, depth: depth + 1 }),
                7 => ValueRef::List(List { b: x.bytes()?, depth: depth + 1 }),
                _ => v,
            };
        }
        Ok(v)
    }

    /// The kind's name, for errors.
    pub fn kind(&self) -> &'static str {
        match self {
            ValueRef::Null => "null",
            ValueRef::Bool(_) => "bool",
            ValueRef::Int(_) => "integer",
            ValueRef::Float(_) => "double",
            ValueRef::Str(_) => "string",
            ValueRef::List(_) => "list",
            ValueRef::Map(_) => "object",
        }
    }

    /// Converts the value to `T`.
    pub fn get<T: FromValue<'a>>(self) -> Result<T> {
        T::from_value(Some(self))
    }
}

/// An object: a payload, or a value that is one. Its fields are found by
/// key as they are wanted.
#[derive(Clone, Copy, Debug)]
pub struct Map<'a> {
    /// The message holding the entries, and their field.
    b: &'a [u8],
    field: u32,
    depth: usize,
}

impl<'a> Map<'a> {
    pub(crate) fn new(b: &'a [u8], field: u32) -> Self {
        Map { b, field, depth: 0 }
    }

    /// An entry's key, and its value's message.
    fn raw_entry(b: &'a [u8]) -> Result<(&'a [u8], &'a [u8])> {
        let mut key: &[u8] = &[];
        let mut value: &[u8] = &[];
        let mut f = Fields::new(b);
        while let Some((n, x)) = f.next()? {
            match n {
                1 => key = x.bytes()?,
                2 => value = x.bytes()?,
                _ => {}
            }
        }
        Ok((key, value))
    }

    /// An entry's key and value.
    fn entry(&self, b: &'a [u8]) -> Result<(&'a str, ValueRef<'a>)> {
        let (key, value) = Self::raw_entry(b)?;
        let key = std::str::from_utf8(key).map_err(|_| Error::Protocol("a string that is not UTF-8"))?;
        Ok((key, ValueRef::read(value, self.depth)?))
    }

    /// The value of `key`, if there is one.
    pub fn value(&self, key: &str) -> Result<Option<ValueRef<'a>>> {
        // The last entry of the key counts, and only its value is read.
        let mut found = None;
        let mut f = Fields::new(self.b);
        while let Some((n, x)) = f.next()? {
            if n == self.field {
                let (k, v) = Self::raw_entry(x.bytes()?)?;
                if k == key.as_bytes() {
                    found = Some(v);
                }
            }
        }
        found.map(|v| ValueRef::read(v, self.depth)).transpose()
    }

    /// The value of `key`, as `T`: a missing key is
    /// [`Error::FieldNotFound`], unless `T` is an `Option`.
    pub fn get<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        T::from_value(self.value(key)?)
    }

    /// The keys and values, in the order they came.
    pub fn iter(&self) -> impl Iterator<Item = Result<(&'a str, ValueRef<'a>)>> + 'a {
        let this = *self;
        let mut f = Fields::new(self.b);
        std::iter::from_fn(move || {
            loop {
                match f.next() {
                    Ok(Some((n, x))) if n == this.field => return Some(x.bytes().and_then(|b| this.entry(b))),
                    Ok(Some(_)) => {}
                    Ok(None) => return None,
                    Err(e) => {
                        f = Fields::new(&[]);
                        return Some(Err(e));
                    }
                }
            }
        })
    }

    /// How many keys there are.
    pub fn len(&self) -> usize {
        self.iter().count()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A list's values, read as they are wanted.
#[derive(Clone, Copy, Debug)]
pub struct List<'a> {
    b: &'a [u8],
    depth: usize,
}

impl<'a> List<'a> {
    /// The values.
    pub fn iter(&self) -> impl Iterator<Item = Result<ValueRef<'a>>> + 'a {
        let depth = self.depth;
        let mut f = Fields::new(self.b);
        std::iter::from_fn(move || {
            loop {
                match f.next() {
                    Ok(Some((1, x))) => return Some(x.bytes().and_then(|b| ValueRef::read(b, depth))),
                    Ok(Some(_)) => {}
                    Ok(None) => return None,
                    Err(e) => {
                        f = Fields::new(&[]);
                        return Some(Err(e));
                    }
                }
            }
        })
    }

    /// How many values there are.
    pub fn len(&self) -> usize {
        self.iter().count()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A Rust type a payload value converts to.
pub trait FromValue<'a>: Sized {
    /// Converts `v`; `None` is a missing field.
    fn from_value(v: Option<ValueRef<'a>>) -> Result<Self>;
}

fn mismatch<T>(v: &ValueRef<'_>, rust: &'static str) -> Result<T> {
    Err(Error::conversion(v.kind(), rust, "the value is of another kind"))
}

macro_rules! from_value {
    ($t:ty, $name:literal, |$v:ident| $body:expr) => {
        impl<'a> FromValue<'a> for $t {
            fn from_value(v: Option<ValueRef<'a>>) -> Result<Self> {
                let $v = v.ok_or(Error::FieldNotFound)?;
                #[allow(clippy::redundant_closure_call)]
                let r: Option<$t> = $body;
                r.map_or_else(|| mismatch(&$v, $name), Ok)
            }
        }
    };
}

from_value!(ValueRef<'a>, "ValueRef", |v| Some(v));
from_value!(&'a str, "&str", |v| if let ValueRef::Str(s) = v { Some(s) } else { None });
from_value!(String, "String", |v| if let ValueRef::Str(s) = v { Some(s.to_owned()) } else { None });
from_value!(bool, "bool", |v| if let ValueRef::Bool(b) = v { Some(b) } else { None });
from_value!(i64, "i64", |v| if let ValueRef::Int(i) = v { Some(i) } else { None });
from_value!(i32, "i32", |v| if let ValueRef::Int(i) = v { i32::try_from(i).ok() } else { None });
from_value!(u64, "u64", |v| if let ValueRef::Int(i) = v { u64::try_from(i).ok() } else { None });
from_value!(u32, "u32", |v| if let ValueRef::Int(i) = v { u32::try_from(i).ok() } else { None });
from_value!(f64, "f64", |v| match v {
    ValueRef::Float(f) => Some(f),
    ValueRef::Int(i) => Some(i as f64),
    _ => None,
});
from_value!(f32, "f32", |v| match v {
    ValueRef::Float(f) => Some(f as f32),
    ValueRef::Int(i) => Some(i as f32),
    _ => None,
});
from_value!(List<'a>, "List", |v| if let ValueRef::List(l) = v { Some(l) } else { None });
from_value!(Map<'a>, "Map", |v| if let ValueRef::Map(m) = v { Some(m) } else { None });

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    fn from_value(v: Option<ValueRef<'a>>) -> Result<Self> {
        match v {
            None | Some(ValueRef::Null) => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

/// The value of field `n` of a message, as bytes, or empty.
pub(crate) fn sub(b: &[u8], n: u32) -> Result<&[u8]> {
    match Fields::new(b).find(n)? {
        Some(Val::Len(b)) => Ok(b),
        Some(_) => Err(Error::Protocol("a malformed protobuf message")),
        None => Ok(&[]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let inner = [("a", Value::Int(1)), ("b", Value::Null)];
        let list = [Value::from("x"), Value::Float(2.5), Value::Map(&inner)];
        let payload = [
            ("s", Value::from("é\"")),
            ("i", Value::from(-7)),
            ("f", Value::from(1.5)),
            ("t", Value::from(true)),
            ("l", Value::List(&list)),
            ("n", Value::Null),
        ];
        let mut b = Vec::new();
        write_map(&mut b, 2, &payload, 0).unwrap();
        let m = Map::new(&b, 2);
        assert_eq!(m.len(), 6);
        assert_eq!(m.get::<&str>("s").unwrap(), "é\"");
        assert_eq!(m.get::<i64>("i").unwrap(), -7);
        assert_eq!(m.get::<f64>("i").unwrap(), -7.0);
        assert_eq!(m.get::<f64>("f").unwrap(), 1.5);
        assert!(m.get::<bool>("t").unwrap());
        assert_eq!(m.get::<Option<i64>>("n").unwrap(), None);
        assert_eq!(m.get::<Option<i64>>("missing").unwrap(), None);
        assert!(matches!(m.get::<i64>("missing"), Err(Error::FieldNotFound)));
        assert!(matches!(m.get::<i64>("s"), Err(Error::Conversion(_))));
        let l: List<'_> = m.get("l").unwrap();
        let items: Vec<_> = l.iter().map(Result::unwrap).collect();
        assert!(matches!(items[0], ValueRef::Str("x")));
        let ValueRef::Map(im) = items[2] else { panic!() };
        assert_eq!(im.get::<i64>("a").unwrap(), 1);
        // Too deep to read: lists in lists.
        let mut v = Vec::new();
        for _ in 0..70 {
            let mut outer = Vec::new();
            proto::message(&mut outer, 7, |b| {
                proto::message(b, 1, |b| {
                    b.extend_from_slice(&v);
                    Ok(())
                })
            })
            .unwrap();
            v = outer;
        }
        let mut r = ValueRef::read(&v, 0);
        for _ in 0..70 {
            match r {
                Ok(ValueRef::List(l)) => r = l.iter().next().unwrap(),
                _ => break,
            }
        }
        assert!(r.is_err());
    }
}
