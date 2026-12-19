//! Protocol buffers: fields written into a buffer the client keeps, and
//! read where they lie in a response.

use crate::error::{Error, Result};

const MALFORMED: Error = Error::Protocol("a malformed protobuf message");

/// The wire types.
const VARINT: u32 = 0;
const I64: u32 = 1;
const LEN: u32 = 2;
const I32: u32 = 5;

/// Appends `v` as a varint.
#[inline]
pub(crate) fn varint(b: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        b.push((v as u8) | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

#[inline]
fn tag(b: &mut Vec<u8>, field: u32, wire: u32) {
    varint(b, u64::from(field << 3 | wire));
}

/// A varint field: an unsigned number, an enum or a bool.
#[inline]
pub(crate) fn uint(b: &mut Vec<u8>, field: u32, v: u64) {
    tag(b, field, VARINT);
    varint(b, v);
}

/// An `int64` field.
#[inline]
pub(crate) fn int(b: &mut Vec<u8>, field: u32, v: i64) {
    uint(b, field, v as u64);
}

#[inline]
pub(crate) fn boolean(b: &mut Vec<u8>, field: u32, v: bool) {
    uint(b, field, u64::from(v));
}

/// A `bytes` or `string` field.
#[inline]
pub(crate) fn bytes(b: &mut Vec<u8>, field: u32, v: &[u8]) {
    tag(b, field, LEN);
    varint(b, v.len() as u64);
    b.extend_from_slice(v);
}

#[cfg(test)]
#[inline]
pub(crate) fn double(b: &mut Vec<u8>, field: u32, v: f64) {
    tag(b, field, I64);
    b.extend_from_slice(&v.to_le_bytes());
}

#[cfg(test)]
#[inline]
pub(crate) fn float(b: &mut Vec<u8>, field: u32, v: f32) {
    tag(b, field, I32);
    b.extend_from_slice(&v.to_le_bytes());
}

/// A packed `repeated float` field.
pub(crate) fn floats(b: &mut Vec<u8>, field: u32, v: &[f32]) {
    tag(b, field, LEN);
    varint(b, (v.len() * 4) as u64);
    b.reserve(v.len() * 4);
    for x in v {
        b.extend_from_slice(&x.to_le_bytes());
    }
}

/// A packed `repeated double` field.
pub(crate) fn doubles(b: &mut Vec<u8>, field: u32, v: &[f64]) {
    tag(b, field, LEN);
    varint(b, (v.len() * 8) as u64);
    b.reserve(v.len() * 8);
    for x in v {
        b.extend_from_slice(&x.to_le_bytes());
    }
}

/// A packed repeated varint field.
pub(crate) fn varints(b: &mut Vec<u8>, field: u32, v: impl Iterator<Item = u64> + Clone) {
    tag(b, field, LEN);
    let len: usize = v.clone().map(varint_len).sum();
    varint(b, len as u64);
    for x in v {
        varint(b, x);
    }
}

fn varint_len(v: u64) -> usize {
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// A message field, its body written by `body`. Its length is written
/// before it once known, the body moved up if the length takes more than a
/// byte.
pub(crate) fn message(b: &mut Vec<u8>, field: u32, body: impl FnOnce(&mut Vec<u8>) -> Result<()>) -> Result<()> {
    tag(b, field, LEN);
    let at = b.len();
    b.push(0);
    let start = b.len();
    body(b)?;
    let n = b.len() - start;
    let extra = varint_len(n as u64) - 1;
    if extra > 0 {
        b.resize(b.len() + extra, 0);
        b.copy_within(start..start + n, start + extra);
    }
    let mut v = n as u64;
    for i in 0..=extra {
        let byte = (v as u8 & 0x7f) | if i < extra { 0x80 } else { 0 };
        if let Some(c) = b.get_mut(at + i) {
            *c = byte;
        }
        v >>= 7;
    }
    Ok(())
}

/// A `common.KeyValuePair` as field `field`.
pub(crate) fn kv(b: &mut Vec<u8>, field: u32, key: &str, value: &[u8]) -> Result<()> {
    message(b, field, |b| {
        bytes(b, 1, key.as_bytes());
        bytes(b, 2, value);
        Ok(())
    })
}

/// A number in decimal, written into `buf`.
pub(crate) fn decimal(buf: &mut [u8; 20], mut v: u64) -> &[u8] {
    let mut at = buf.len();
    loop {
        at -= 1;
        if let Some(c) = buf.get_mut(at) {
            *c = b'0' + (v % 10) as u8;
        }
        v /= 10;
        if v == 0 || at == 0 {
            break;
        }
    }
    buf.get(at..).unwrap_or_default()
}

/// A field's value as it came.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Val<'a> {
    Varint(u64),
    I64(u64),
    Len(&'a [u8]),
    I32(u32),
}

impl<'a> Val<'a> {
    pub(crate) fn u64(self) -> Result<u64> {
        match self {
            Val::Varint(v) => Ok(v),
            _ => Err(MALFORMED),
        }
    }

    pub(crate) fn i64(self) -> Result<i64> {
        self.u64().map(|v| v as i64)
    }

    pub(crate) fn boolean(self) -> Result<bool> {
        self.u64().map(|v| v != 0)
    }

    #[cfg(test)]
    pub(crate) fn f64(self) -> Result<f64> {
        match self {
            Val::I64(v) => Ok(f64::from_bits(v)),
            _ => Err(MALFORMED),
        }
    }

    #[cfg(test)]
    pub(crate) fn f32(self) -> Result<f32> {
        match self {
            Val::I32(v) => Ok(f32::from_bits(v)),
            _ => Err(MALFORMED),
        }
    }

    pub(crate) fn bytes(self) -> Result<&'a [u8]> {
        match self {
            Val::Len(b) => Ok(b),
            _ => Err(MALFORMED),
        }
    }

    pub(crate) fn str(self) -> Result<&'a str> {
        std::str::from_utf8(self.bytes()?).map_err(|_| Error::Protocol("a string that is not UTF-8"))
    }
}

/// The fields of a message, in order.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Fields<'a> {
    b: &'a [u8],
}

/// Reads a varint from the front of `b`.
fn read_varint(b: &mut &[u8]) -> Result<u64> {
    let mut v = 0u64;
    for i in 0..10 {
        let Some((&c, rest)) = b.split_first() else { return Err(MALFORMED) };
        *b = rest;
        if i == 9 && c > 1 {
            return Err(MALFORMED);
        }
        v |= u64::from(c & 0x7f) << (7 * i);
        if c < 0x80 {
            return Ok(v);
        }
    }
    Err(MALFORMED)
}

impl<'a> Fields<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Fields { b }
    }

    /// The next field's number and value.
    pub(crate) fn next(&mut self) -> Result<Option<(u32, Val<'a>)>> {
        if self.b.is_empty() {
            return Ok(None);
        }
        let key = read_varint(&mut self.b)?;
        let field = u32::try_from(key >> 3).map_err(|_| MALFORMED)?;
        if field == 0 {
            return Err(MALFORMED);
        }
        let v = match (key & 7) as u32 {
            VARINT => Val::Varint(read_varint(&mut self.b)?),
            I64 => {
                let (v, rest) = self.b.split_first_chunk::<8>().ok_or(MALFORMED)?;
                self.b = rest;
                Val::I64(u64::from_le_bytes(*v))
            }
            LEN => {
                let n = usize::try_from(read_varint(&mut self.b)?).map_err(|_| MALFORMED)?;
                if n > self.b.len() {
                    return Err(MALFORMED);
                }
                let (v, rest) = self.b.split_at(n);
                self.b = rest;
                Val::Len(v)
            }
            I32 => {
                let (v, rest) = self.b.split_first_chunk::<4>().ok_or(MALFORMED)?;
                self.b = rest;
                Val::I32(u32::from_le_bytes(*v))
            }
            _ => return Err(MALFORMED),
        };
        Ok(Some((field, v)))
    }

    /// The last value of field `n`, as proto3 takes it.
    pub(crate) fn find(mut self, n: u32) -> Result<Option<Val<'a>>> {
        let mut found = None;
        while let Some((f, v)) = self.next()? {
            if f == n {
                found = Some(v);
            }
        }
        Ok(found)
    }

    /// Checks that the message reads to its end.
    #[cfg(test)]
    pub(crate) fn check(mut self) -> Result<()> {
        while self.next()?.is_some() {}
        Ok(())
    }
}

/// The floats of a packed `repeated float` field, read as they are wanted.
#[derive(Clone, Copy, Debug, Default)]
pub struct Floats<'a> {
    b: &'a [u8],
}

impl<'a> Floats<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Result<Self> {
        if b.len() % 4 != 0 {
            return Err(MALFORMED);
        }
        Ok(Floats { b })
    }

    /// How many there are.
    pub fn len(&self) -> usize {
        self.b.len() / 4
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.b.is_empty()
    }

    /// The floats.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = f32> + 'a {
        self.b.chunks_exact(4).map(|c| c.first_chunk::<4>().map_or(0.0, |x| f32::from_le_bytes(*x)))
    }

    /// Appends the floats to `out`.
    pub fn read_into(&self, out: &mut Vec<f32>) {
        out.extend(self.iter());
    }
}

/// How the numbers of a repeated field are encoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Varints: bools, ints and longs.
    Varint,
    /// Four bytes: floats.
    Fixed32,
    /// Eight bytes: doubles.
    Fixed64,
}

/// The numbers of a repeated scalar field, packed or not, in the message
/// that holds it: read as they are wanted.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Repeated<'a> {
    msg: &'a [u8],
    field: u32,
    kind: Kind,
    len: usize,
    /// The one packed run of fixed-width numbers, if that is all there is,
    /// for reading any of them at once.
    flat: Option<&'a [u8]>,
}

impl<'a> Repeated<'a> {
    pub(crate) const EMPTY: Repeated<'static> =
        Repeated { msg: &[], field: 1, kind: Kind::Varint, len: 0, flat: Some(&[]) };

    /// Field `field` of `msg`, checked to the end.
    pub(crate) fn new(msg: &'a [u8], field: u32, kind: Kind) -> Result<Self> {
        let mut len = 0usize;
        let mut runs = 0usize;
        let mut flat = None;
        let mut f = Fields::new(msg);
        while let Some((n, v)) = f.next()? {
            if n != field {
                continue;
            }
            runs += 1;
            match (kind, v) {
                (Kind::Varint, Val::Varint(_)) | (Kind::Fixed32, Val::I32(_)) | (Kind::Fixed64, Val::I64(_)) => {
                    len += 1;
                    flat = None;
                }
                (Kind::Varint, Val::Len(b)) => {
                    let mut r = b;
                    while !r.is_empty() {
                        read_varint(&mut r)?;
                        len += 1;
                    }
                }
                (Kind::Fixed32 | Kind::Fixed64, Val::Len(b)) => {
                    let w = if kind == Kind::Fixed32 { 4 } else { 8 };
                    if b.len() % w != 0 {
                        return Err(MALFORMED);
                    }
                    len += b.len() / w;
                    flat = Some(b);
                }
                _ => return Err(MALFORMED),
            }
        }
        if runs != 1 || kind == Kind::Varint {
            flat = None;
        }
        if runs == 0 {
            flat = Some(&[]);
        }
        Ok(Repeated { msg, field, kind, len, flat })
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The numbers' bytes, if they are one packed run of fixed-width
    /// numbers.
    pub(crate) fn flat(&self) -> Option<&'a [u8]> {
        if self.kind == Kind::Varint { None } else { self.flat }
    }

    /// Number `i`, as its bits: a varint's value, or a float's or double's
    /// bits.
    pub(crate) fn get(&self, i: usize) -> Option<u64> {
        if i >= self.len {
            return None;
        }
        if let Some(b) = self.flat {
            return match self.kind {
                Kind::Fixed32 => {
                    b.get(i * 4..).and_then(|b| b.first_chunk::<4>()).map(|c| u64::from(u32::from_le_bytes(*c)))
                }
                Kind::Fixed64 => b.get(i * 8..).and_then(|b| b.first_chunk::<8>()).map(|c| u64::from_le_bytes(*c)),
                Kind::Varint => None,
            };
        }
        self.iter().nth(i)
    }

    /// The numbers, as [`get`](Self::get) gives them.
    pub(crate) fn iter(&self) -> RepeatedIter<'a> {
        RepeatedIter { fields: Fields::new(self.msg), run: &[], field: self.field, kind: self.kind }
    }
}

/// The numbers of a [`Repeated`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct RepeatedIter<'a> {
    fields: Fields<'a>,
    run: &'a [u8],
    field: u32,
    kind: Kind,
}

impl Iterator for RepeatedIter<'_> {
    type Item = u64;

    fn next(&mut self) -> Option<u64> {
        loop {
            if !self.run.is_empty() {
                return match self.kind {
                    Kind::Varint => read_varint(&mut self.run).ok(),
                    Kind::Fixed32 => {
                        let (c, rest) = self.run.split_first_chunk::<4>()?;
                        self.run = rest;
                        Some(u64::from(u32::from_le_bytes(*c)))
                    }
                    Kind::Fixed64 => {
                        let (c, rest) = self.run.split_first_chunk::<8>()?;
                        self.run = rest;
                        Some(u64::from_le_bytes(*c))
                    }
                };
            }
            let (n, v) = self.fields.next().ok()??;
            if n != self.field {
                continue;
            }
            match v {
                Val::Len(b) => self.run = b,
                Val::Varint(x) | Val::I64(x) => return Some(x),
                Val::I32(x) => return Some(u64::from(x)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let mut b = Vec::new();
        uint(&mut b, 1, 150);
        bytes(&mut b, 2, b"testing");
        message(&mut b, 3, |b| {
            bytes(b, 1, &[7; 200]);
            Ok(())
        })
        .unwrap();
        double(&mut b, 4, 1.5);
        float(&mut b, 5, -2.0);
        int(&mut b, 6, -1);
        floats(&mut b, 7, &[1.0, 2.0]);
        varints(&mut b, 8, [1u64, 300, u64::MAX].into_iter());
        assert_eq!(&b[..3], &[0x08, 0x96, 0x01]);
        let mut f = Fields::new(&b);
        assert_eq!(f.next().unwrap(), Some((1, Val::Varint(150))));
        assert_eq!(f.next().unwrap().unwrap().1.str().unwrap(), "testing");
        let (n, m) = f.next().unwrap().unwrap();
        assert_eq!(n, 3);
        let inner = Fields::new(m.bytes().unwrap()).find(1).unwrap().unwrap();
        assert_eq!(inner.bytes().unwrap(), &[7; 200]);
        assert_eq!(f.next().unwrap().unwrap().1.f64().unwrap(), 1.5);
        assert_eq!(f.next().unwrap().unwrap().1.f32().unwrap(), -2.0);
        assert_eq!(f.next().unwrap().unwrap().1.i64().unwrap(), -1);
        let fl = Floats::new(f.next().unwrap().unwrap().1.bytes().unwrap()).unwrap();
        assert_eq!(fl.iter().collect::<Vec<_>>(), [1.0, 2.0]);
        let v = Repeated::new(f.next().unwrap().unwrap().1.bytes().unwrap(), 1, Kind::Varint);
        assert!(v.is_err(), "a packed run's bytes are not a message");
        assert!(f.next().unwrap().is_none());
        let mut m = Vec::new();
        floats(&mut m, 1, &[1.0, 2.0, 3.0]);
        let r = Repeated::new(&m, 1, Kind::Fixed32).unwrap();
        assert_eq!((r.len(), r.get(2).map(|b| f32::from_bits(b as u32))), (3, Some(3.0)));
        float(&mut m, 1, 4.0);
        let r = Repeated::new(&m, 1, Kind::Fixed32).unwrap();
        assert_eq!(r.iter().map(|b| f32::from_bits(b as u32)).collect::<Vec<_>>(), [1.0, 2.0, 3.0, 4.0]);
        assert_eq!(r.get(3).map(|b| f32::from_bits(b as u32)), Some(4.0));
        assert!(Repeated::new(&m, 1, Kind::Fixed64).is_err());
        let mut m = Vec::new();
        varints(&mut m, 1, [5u64, 300].into_iter());
        uint(&mut m, 1, 7);
        let r = Repeated::new(&m, 1, Kind::Varint).unwrap();
        assert_eq!(r.iter().collect::<Vec<_>>(), [5, 300, 7]);
        assert_eq!((r.get(1), r.get(3)), (Some(300), None));
        let mut d = [0; 20];
        assert_eq!(decimal(&mut d, 0), b"0");
        assert_eq!(decimal(&mut d, u64::MAX), b"18446744073709551615");
        for bad in [
            &[0x08][..],
            &[0x0a, 5, 1],
            &[0x0b],
            &[0x00, 1],
            &[0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f],
        ] {
            assert!(Fields::new(bad).check().is_err(), "{bad:?}");
        }
    }
}
