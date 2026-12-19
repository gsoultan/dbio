//! PackStream, Bolt's encoding: written straight into the request, read in
//! place from the reply.

use crate::error::{Error, Result};

/// The deepest nesting of lists, maps and structures a value may have.
/// Deeper data is refused, so a hostile server cannot exhaust the stack.
pub(crate) const MAX_DEPTH: u32 = 64;

pub(crate) const NULL: u8 = 0xC0;
const FLOAT: u8 = 0xC1;
const FALSE: u8 = 0xC2;
const TRUE: u8 = 0xC3;
const INT8: u8 = 0xC8;
const INT16: u8 = 0xC9;
const INT32: u8 = 0xCA;
const INT64: u8 = 0xCB;
const BYTES8: u8 = 0xCC;
const BYTES16: u8 = 0xCD;
const BYTES32: u8 = 0xCE;
const STRING8: u8 = 0xD0;
const STRING16: u8 = 0xD1;
const STRING32: u8 = 0xD2;
const LIST8: u8 = 0xD4;
const LIST16: u8 = 0xD5;
const LIST32: u8 = 0xD6;
const MAP8: u8 = 0xD8;
const MAP16: u8 = 0xD9;
const MAP32: u8 = 0xDA;

/// Writes PackStream into a buffer.
pub struct Writer<'b> {
    pub(crate) buf: &'b mut Vec<u8>,
    /// Bolt 5's UTC date-times (or 4.4 with the `utc` patch); the legacy
    /// encoding otherwise.
    pub(crate) utc: bool,
}

impl Writer<'_> {
    /// Null.
    #[inline]
    pub fn null(&mut self) {
        self.buf.push(NULL);
    }

    /// A boolean.
    #[inline]
    pub fn bool(&mut self, v: bool) {
        self.buf.push(if v { TRUE } else { FALSE });
    }

    /// An integer, in the fewest bytes that hold it.
    #[inline]
    pub fn int(&mut self, v: i64) {
        if (-16..=127).contains(&v) {
            self.buf.push(v as u8);
        } else if v >= i8::MIN as i64 && v < -16 {
            self.buf.extend_from_slice(&[INT8, v as u8]);
        } else if v >= i16::MIN as i64 && v <= i16::MAX as i64 {
            self.buf.push(INT16);
            self.buf.extend_from_slice(&(v as i16).to_be_bytes());
        } else if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
            self.buf.push(INT32);
            self.buf.extend_from_slice(&(v as i32).to_be_bytes());
        } else {
            self.buf.push(INT64);
            self.buf.extend_from_slice(&v.to_be_bytes());
        }
    }

    /// A float.
    #[inline]
    pub fn float(&mut self, v: f64) {
        self.buf.push(FLOAT);
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn sized(&mut self, tiny: Option<u8>, m8: u8, m16: u8, m32: u8, n: usize) -> Result<()> {
        match tiny {
            Some(t) if n < 16 => self.buf.push(t | n as u8),
            _ if n <= u8::MAX as usize => self.buf.extend_from_slice(&[m8, n as u8]),
            _ if n <= u16::MAX as usize => {
                self.buf.push(m16);
                self.buf.extend_from_slice(&(n as u16).to_be_bytes());
            }
            _ if n <= i32::MAX as usize => {
                self.buf.push(m32);
                self.buf.extend_from_slice(&(n as u32).to_be_bytes());
            }
            _ => return Err(Error::Usage("a value too large for PackStream")),
        }
        Ok(())
    }

    /// A string.
    #[inline]
    pub fn string(&mut self, s: &str) -> Result<()> {
        self.sized(Some(0x80), STRING8, STRING16, STRING32, s.len())?;
        self.buf.extend_from_slice(s.as_bytes());
        Ok(())
    }

    /// A byte array.
    pub fn bytes(&mut self, b: &[u8]) -> Result<()> {
        self.sized(None, BYTES8, BYTES16, BYTES32, b.len())?;
        self.buf.extend_from_slice(b);
        Ok(())
    }

    /// The header of a list of `n` values, which follow.
    #[inline]
    pub fn list(&mut self, n: usize) -> Result<()> {
        self.sized(Some(0x90), LIST8, LIST16, LIST32, n)
    }

    /// The header of a map of `n` entries, each a string key and a value,
    /// which follow.
    #[inline]
    pub fn map(&mut self, n: usize) -> Result<()> {
        self.sized(Some(0xA0), MAP8, MAP16, MAP32, n)
    }

    /// The header of a structure of `n` fields, which follow.
    #[inline]
    pub fn structure(&mut self, n: u8, tag: u8) {
        self.buf.extend_from_slice(&[0xB0 | (n & 0x0F), tag]);
    }

    /// A map entry's key, a string.
    #[inline]
    pub fn key(&mut self, k: &str) -> Result<()> {
        self.string(k)
    }

    /// Whether date-times go in Bolt 5's UTC encoding.
    pub fn utc(&self) -> bool {
        self.utc
    }
}

/// A PackStream value, read in place: strings, byte arrays and the inside of
/// lists, maps and structures point into the reply.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// Null.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A float.
    Float(f64),
    /// A byte array.
    Bytes(&'a [u8]),
    /// A string, checked as UTF-8 when it is read as `&str`.
    String(&'a [u8]),
    /// A list.
    List(List<'a>),
    /// A map.
    Map(Map<'a>),
    /// A structure: a node, a relationship, a path, a temporal or spatial
    /// value.
    Struct(Struct<'a>),
}

/// A list's values, read one by one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct List<'a> {
    pub(crate) n: usize,
    pub(crate) body: &'a [u8],
}

/// A map's entries, read one by one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Map<'a> {
    pub(crate) n: usize,
    pub(crate) body: &'a [u8],
}

/// A structure's tag and fields.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Struct<'a> {
    /// The tag: `N` a node, `R` a relationship, `D` a date, and so on.
    pub tag: u8,
    pub(crate) n: usize,
    pub(crate) body: &'a [u8],
}

/// Reads values from bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reader<'a> {
    pub(crate) buf: &'a [u8],
}

const BAD: Error = Error::Protocol("malformed PackStream");

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }

    #[inline]
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.buf.len() {
            return Err(BAD);
        }
        let (a, b) = self.buf.split_at(n);
        self.buf = b;
        Ok(a)
    }

    #[inline]
    fn u8(&mut self) -> Result<u8> {
        let (&b, rest) = self.buf.split_first().ok_or(BAD)?;
        self.buf = rest;
        Ok(b)
    }

    #[inline]
    fn be<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut a = [0; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    /// A size after its marker: 1, 2 or 4 bytes.
    #[inline]
    fn size(&mut self, width: u8) -> Result<usize> {
        Ok(match width {
            0 => self.u8()? as usize,
            1 => u16::from_be_bytes(self.be()?) as usize,
            _ => u32::from_be_bytes(self.be()?) as usize,
        })
    }

    /// The marker of the next value, and its size for strings, byte arrays,
    /// lists, maps and structures.
    #[inline]
    fn head(&mut self) -> Result<(Kind, usize)> {
        let m = self.u8()?;
        Ok(match m {
            0x00..=0x7F => (Kind::Int(m as i64), 0),
            0xF0..=0xFF => (Kind::Int((m as i8) as i64), 0),
            0x80..=0x8F => (Kind::String, (m & 0x0F) as usize),
            0x90..=0x9F => (Kind::List, (m & 0x0F) as usize),
            0xA0..=0xAF => (Kind::Map, (m & 0x0F) as usize),
            0xB0..=0xBF => (Kind::Struct(self.u8()?), (m & 0x0F) as usize),
            NULL => (Kind::Null, 0),
            FLOAT => (Kind::Float(f64::from_be_bytes(self.be()?)), 0),
            FALSE => (Kind::Bool(false), 0),
            TRUE => (Kind::Bool(true), 0),
            INT8 => (Kind::Int(i8::from_be_bytes(self.be()?) as i64), 0),
            INT16 => (Kind::Int(i16::from_be_bytes(self.be()?) as i64), 0),
            INT32 => (Kind::Int(i32::from_be_bytes(self.be()?) as i64), 0),
            INT64 => (Kind::Int(i64::from_be_bytes(self.be()?)), 0),
            BYTES8 | BYTES16 | BYTES32 => (Kind::Bytes, self.size(m - BYTES8)?),
            STRING8 | STRING16 | STRING32 => (Kind::String, self.size(m - STRING8)?),
            LIST8 | LIST16 | LIST32 => (Kind::List, self.size(m - LIST8)?),
            MAP8 | MAP16 | MAP32 => (Kind::Map, self.size(m - MAP8)?),
            _ => return Err(Error::Protocol("an unknown PackStream marker")),
        })
    }

    /// Reads a list's header and returns its length; its values follow.
    pub(crate) fn list_head(&mut self) -> Result<usize> {
        match self.head()? {
            (Kind::List, n) if n <= self.buf.len() => Ok(n),
            (Kind::List, _) => Err(BAD),
            _ => Err(Error::Protocol("a list was expected")),
        }
    }

    /// Skips one value, checking it: its sizes against the bytes, its
    /// nesting against [`MAX_DEPTH`].
    pub(crate) fn skip(&mut self, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Protocol("PackStream nested too deep"));
        }
        let (k, n) = self.head()?;
        match k {
            Kind::Bytes | Kind::String => {
                self.take(n)?;
            }
            Kind::List | Kind::Struct(_) => {
                // Each value takes a byte at least: a count the bytes cannot
                // hold is refused before any is read.
                if n > self.buf.len() {
                    return Err(BAD);
                }
                for _ in 0..n {
                    self.skip(depth + 1)?;
                }
            }
            Kind::Map => {
                if n > self.buf.len() / 2 {
                    return Err(BAD);
                }
                for _ in 0..n {
                    self.skip(depth + 1)?;
                    self.skip(depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Reads the next value. The insides of lists, maps and structures are
    /// skipped over (and so checked) to find where they end.
    pub(crate) fn value(&mut self) -> Result<Value<'a>> {
        let start = self.buf;
        let (k, n) = self.head()?;
        Ok(match k {
            Kind::Null => Value::Null,
            Kind::Bool(b) => Value::Bool(b),
            Kind::Int(i) => Value::Int(i),
            Kind::Float(f) => Value::Float(f),
            Kind::Bytes => Value::Bytes(self.take(n)?),
            Kind::String => Value::String(self.take(n)?),
            Kind::List | Kind::Map | Kind::Struct(_) => {
                let inner = self.buf;
                *self = Reader { buf: start };
                self.skip(0)?;
                let body = inner.get(..inner.len() - self.buf.len()).ok_or(BAD)?;
                match k {
                    Kind::List => Value::List(List { n, body }),
                    Kind::Map => Value::Map(Map { n, body }),
                    Kind::Struct(tag) => Value::Struct(Struct { tag, n, body }),
                    _ => Value::Null,
                }
            }
        })
    }

    /// Reads a value already checked, as the items of a list or a map are:
    /// the same as [`Reader::value`], kept apart for clarity.
    #[inline]
    pub(crate) fn next_value(&mut self) -> Result<Value<'a>> {
        self.value()
    }

    /// Reads a string.
    pub(crate) fn str(&mut self) -> Result<&'a str> {
        match self.value()? {
            Value::String(s) => std::str::from_utf8(s).map_err(|_| Error::Protocol("a string that is not UTF-8")),
            _ => Err(Error::Protocol("a string was expected")),
        }
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Bytes,
    String,
    List,
    Map,
    Struct(u8),
}

impl<'a> List<'a> {
    /// The number of values.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether the list has no values.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The values, in order.
    pub fn iter(&self) -> ListIter<'a> {
        ListIter { r: Reader::new(self.body), left: self.n }
    }

    /// The values, each converted to `T`.
    pub fn iter_as<T: crate::types::FromBolt<'a>>(&self) -> impl Iterator<Item = Result<T>> + 'a {
        self.iter().map(|v| v.and_then(T::from_bolt))
    }

    /// The value at `i`.
    pub fn get(&self, i: usize) -> Option<Result<Value<'a>>> {
        self.iter().nth(i)
    }
}

/// The values of a [`List`].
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
        let v = self.r.next_value();
        if v.is_err() {
            self.left = 0;
        }
        Some(v)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.left))
    }
}

impl<'a> Map<'a> {
    /// The number of entries.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether the map has no entries.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The entries, in the order they came.
    pub fn iter(&self) -> MapIter<'a> {
        MapIter { r: Reader::new(self.body), left: self.n }
    }

    /// The value of `key`, if the map has it.
    pub fn value(&self, key: &str) -> Result<Option<Value<'a>>> {
        for e in self.iter() {
            let (k, v) = e?;
            if k == key {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }

    /// The value of `key` converted to `T`; a missing key converts as null.
    pub fn get<T: crate::types::FromBolt<'a>>(&self, key: &str) -> Result<T> {
        T::from_bolt(self.value(key)?.unwrap_or(Value::Null))
    }
}

/// The entries of a [`Map`].
pub struct MapIter<'a> {
    r: Reader<'a>,
    left: usize,
}

impl<'a> Iterator for MapIter<'a> {
    type Item = Result<(&'a str, Value<'a>)>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let e = self.r.str().and_then(|k| Ok((k, self.r.next_value()?)));
        if e.is_err() {
            self.left = 0;
        }
        Some(e)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.left))
    }
}

impl<'a> Struct<'a> {
    /// The number of fields.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether the structure has no fields.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The fields, in order.
    pub fn fields(&self) -> ListIter<'a> {
        ListIter { r: Reader::new(self.body), left: self.n }
    }

    /// The fields as an array, when there are exactly `N`.
    pub(crate) fn exactly<const N: usize>(&self, what: &'static str) -> Result<[Value<'a>; N]> {
        if self.n != N {
            return Err(Error::conversion(what, what, "a structure with another number of fields"));
        }
        let mut out = [Value::Null; N];
        let mut it = self.fields();
        for o in out.iter_mut() {
            *o = it.next().ok_or(BAD)??;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(f: impl FnOnce(&mut Writer<'_>)) -> Vec<u8> {
        let mut buf = Vec::new();
        f(&mut Writer { buf: &mut buf, utc: true });
        buf
    }

    #[test]
    fn integers_take_the_fewest_bytes() {
        for (v, n) in [
            (0i64, 1usize),
            (127, 1),
            (-16, 1),
            (-17, 2),
            (-128, 2),
            (128, 3),
            (-129, 3),
            (32767, 3),
            (32768, 5),
            (i32::MIN as i64, 5),
            (i32::MAX as i64 + 1, 9),
            (i64::MIN, 9),
            (i64::MAX, 9),
        ] {
            let b = w(|w| w.int(v));
            assert_eq!(b.len(), n, "{v}");
            assert_eq!(Reader::new(&b).value().unwrap(), Value::Int(v));
        }
    }

    #[test]
    fn values_round_trip() {
        let long = "x".repeat(300);
        let b = w(|w| {
            w.list(6).unwrap();
            w.null();
            w.bool(true);
            w.float(1.5);
            w.string(&long).unwrap();
            w.bytes(&[1, 2, 3]).unwrap();
            w.map(1).unwrap();
            w.key("k").unwrap();
            w.structure(1, b'D');
            w.int(19000);
        });
        let Value::List(l) = Reader::new(&b).value().unwrap() else { panic!() };
        let v: Vec<Value<'_>> = l.iter().map(|v| v.unwrap()).collect();
        assert_eq!(v[0], Value::Null);
        assert_eq!(v[1], Value::Bool(true));
        assert_eq!(v[2], Value::Float(1.5));
        assert_eq!(v[3], Value::String(long.as_bytes()));
        assert_eq!(v[4], Value::Bytes(&[1, 2, 3]));
        let Value::Map(m) = v[5] else { panic!() };
        let Some(Value::Struct(s)) = m.value("k").unwrap() else { panic!() };
        assert_eq!((s.tag, s.len()), (b'D', 1));
    }

    #[test]
    fn broken_input_is_an_error() {
        // Counts larger than the bytes, truncations, deep nesting.
        for b in [
            &[0x9F][..],
            &[0xD6, 0xFF, 0xFF, 0xFF, 0xFF],
            &[0xDA, 0x7F, 0xFF, 0xFF, 0xFF, 0x81],
            &[0xD2, 0, 0, 0, 9, b'a'],
            &[0xCB, 1, 2],
            &[0xC1],
            &[0xB1],
            &[0xC4],
        ] {
            assert!(Reader::new(b).value().is_err(), "{b:?}");
        }
        let deep = vec![0x91; 1000];
        assert!(Reader::new(&deep).value().is_err());
    }
}
