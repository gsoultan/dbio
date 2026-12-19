//! Thrift's binary protocol: a writer that appends to a buffer, and a
//! reader over a message in place, every size checked against the bytes
//! there are and nesting bounded.

use crate::error::{Error, Result};

pub(crate) const STOP: u8 = 0;
pub(crate) const BOOL: u8 = 2;
pub(crate) const BYTE: u8 = 3;
pub(crate) const DOUBLE: u8 = 4;
pub(crate) const I16: u8 = 6;
pub(crate) const I32: u8 = 8;
pub(crate) const I64: u8 = 10;
pub(crate) const STRING: u8 = 11;
pub(crate) const STRUCT: u8 = 12;
pub(crate) const MAP: u8 = 13;
pub(crate) const SET: u8 = 14;
pub(crate) const LIST: u8 = 15;

pub(crate) const CALL: u8 = 1;
pub(crate) const REPLY: u8 = 2;
pub(crate) const EXCEPTION: u8 = 3;

pub(crate) const VERSION_1: u32 = 0x8001_0000;

/// How deep values may nest.
pub(crate) const MAX_DEPTH: u32 = 64;

pub(crate) const BAD: Error = Error::Protocol("malformed Thrift");
/// What a message that ends before its last value is reported as. On the
/// unframed transport, it means more of the message is still to come.
pub(crate) const SHORT_MSG: &str = "a short Thrift message";
pub(crate) const SHORT: Error = Error::Protocol(SHORT_MSG);

/// Whether `e` is [`SHORT`].
#[inline]
pub(crate) fn is_short(e: &Error) -> bool {
    matches!(e, Error::Protocol(m) if *m == SHORT_MSG)
}

/// Appends Thrift to a buffer.
pub struct Writer<'b> {
    pub(crate) buf: &'b mut Vec<u8>,
}

impl Writer<'_> {
    pub(crate) fn message(&mut self, name: &str, kind: u8, seq: i32) {
        self.i32((VERSION_1 | kind as u32) as i32);
        self.raw_str(name.as_bytes());
        self.i32(seq);
    }

    pub(crate) fn field(&mut self, kind: u8, id: i16) {
        self.buf.push(kind);
        self.buf.extend_from_slice(&id.to_be_bytes());
    }

    pub(crate) fn stop(&mut self) {
        self.buf.push(STOP);
    }

    pub(crate) fn bool(&mut self, v: bool) {
        self.buf.push(v as u8);
    }

    pub(crate) fn i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub(crate) fn i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub(crate) fn i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn raw_str(&mut self, b: &[u8]) {
        self.i32(b.len() as i32);
        self.buf.extend_from_slice(b);
    }

    /// A string or binary; one over 2 GiB is refused.
    pub(crate) fn bytes(&mut self, b: &[u8]) -> Result<()> {
        if b.len() > i32::MAX as usize {
            return Err(Error::conversion("string", "&[u8]", "over 2 GiB"));
        }
        self.raw_str(b);
        Ok(())
    }

    pub(crate) fn list(&mut self, elem: u8, n: usize) -> Result<()> {
        let n = i32::try_from(n).map_err(|_| Error::conversion("list", "slice", "too many items"))?;
        self.buf.push(elem);
        self.i32(n);
        Ok(())
    }

    pub(crate) fn map(&mut self, key: u8, value: u8, n: usize) -> Result<()> {
        let n = i32::try_from(n).map_err(|_| Error::conversion("map", "map", "too many entries"))?;
        self.buf.push(key);
        self.buf.push(value);
        self.i32(n);
        Ok(())
    }
}

/// Reads Thrift in place.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reader<'a> {
    pub(crate) buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }

    #[inline]
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.buf.len() {
            return Err(SHORT);
        }
        let (a, b) = self.buf.split_at(n);
        self.buf = b;
        Ok(a)
    }

    #[inline]
    fn be<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut a = [0; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    #[inline]
    pub(crate) fn u8(&mut self) -> Result<u8> {
        let (&b, rest) = self.buf.split_first().ok_or(SHORT)?;
        self.buf = rest;
        Ok(b)
    }

    #[inline]
    pub(crate) fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.be()?))
    }

    #[inline]
    pub(crate) fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.be()?))
    }

    #[inline]
    pub(crate) fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.be()?))
    }

    #[inline]
    pub(crate) fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_be_bytes(self.be()?))
    }

    /// A string or binary.
    #[inline]
    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.i32()?;
        let n = usize::try_from(n).map_err(|_| BAD)?;
        self.take(n)
    }

    /// A field's header: its type and id; `None` at the struct's end.
    #[inline]
    pub(crate) fn field(&mut self) -> Result<Option<(u8, i16)>> {
        let kind = self.u8()?;
        if kind == STOP {
            return Ok(None);
        }
        Ok(Some((kind, self.i16()?)))
    }

    /// A list's or set's header: its element type and count, the count
    /// checked against the bytes there are.
    #[inline]
    pub(crate) fn list(&mut self) -> Result<(u8, usize)> {
        let elem = self.u8()?;
        let n = usize::try_from(self.i32()?).map_err(|_| BAD)?;
        if n > self.buf.len() / min_size(elem) {
            return Err(SHORT);
        }
        Ok((elem, n))
    }

    /// A map's header: its key and value types and count, checked.
    #[inline]
    pub(crate) fn map(&mut self) -> Result<(u8, u8, usize)> {
        let k = self.u8()?;
        let v = self.u8()?;
        let n = usize::try_from(self.i32()?).map_err(|_| BAD)?;
        if n > self.buf.len() / (min_size(k) + min_size(v)) {
            return Err(SHORT);
        }
        Ok((k, v, n))
    }

    /// Skips a value of `kind`, checking it.
    pub(crate) fn skip(&mut self, kind: u8, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Protocol("Thrift nested too deep"));
        }
        match kind {
            BOOL | BYTE => {
                self.take(1)?;
            }
            I16 => {
                self.take(2)?;
            }
            I32 => {
                self.take(4)?;
            }
            DOUBLE | I64 => {
                self.take(8)?;
            }
            STRING => {
                self.bytes()?;
            }
            STRUCT => {
                while let Some((k, _)) = self.field()? {
                    self.skip(k, depth + 1)?;
                }
            }
            MAP => {
                let (k, v, n) = self.map()?;
                for _ in 0..n {
                    self.skip(k, depth + 1)?;
                    self.skip(v, depth + 1)?;
                }
            }
            SET | LIST => {
                let (e, n) = self.list()?;
                match fixed_size(e) {
                    // The count was checked against the bytes there are.
                    Some(size) => {
                        self.take(n * size)?;
                    }
                    None => {
                        for _ in 0..n {
                            self.skip(e, depth + 1)?;
                        }
                    }
                }
            }
            _ => return Err(Error::Protocol("an unknown Thrift type")),
        }
        Ok(())
    }

    /// Reads a struct of `kind` STRUCT whole: its bytes, from its first
    /// field to its STOP.
    pub(crate) fn struct_bytes(&mut self, depth: u32) -> Result<&'a [u8]> {
        let start = self.buf;
        self.skip(STRUCT, depth)?;
        let used = start.len() - self.buf.len();
        start.get(..used).ok_or(BAD)
    }
}

/// The size of a value of `kind`, if every one has the same.
#[inline]
pub(crate) fn fixed_size(kind: u8) -> Option<usize> {
    match kind {
        BOOL | BYTE => Some(1),
        I16 => Some(2),
        I32 => Some(4),
        DOUBLE | I64 => Some(8),
        _ => None,
    }
}

/// The fewest bytes a value of `kind` takes: an empty struct takes one, its
/// STOP; a count of more items than the bytes could hold is refused before
/// any is read.
fn min_size(kind: u8) -> usize {
    match kind {
        BOOL | BYTE | STRUCT => 1,
        I16 => 2,
        I32 | STRING => 4,
        DOUBLE | I64 => 8,
        MAP => 6,
        SET | LIST => 5,
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let mut b = Vec::new();
        let mut w = Writer { buf: &mut b };
        w.message("execute", CALL, 7);
        w.field(I64, 1);
        w.i64(-5);
        w.field(STRING, 2);
        w.bytes(b"YIELD 1").unwrap();
        w.field(LIST, 3);
        w.list(I32, 2).unwrap();
        w.i32(1);
        w.i32(2);
        w.field(MAP, 4);
        w.map(STRING, I64, 1).unwrap();
        w.bytes(b"k").unwrap();
        w.i64(15);
        w.stop();
        let mut r = Reader::new(&b);
        assert_eq!(r.i32().unwrap() as u32, VERSION_1 | CALL as u32);
        assert_eq!(r.bytes().unwrap(), b"execute");
        assert_eq!(r.i32().unwrap(), 7);
        let all = r.struct_bytes(0).unwrap();
        assert_eq!(all.len(), b.len() - 4 - 11 - 4);
        assert!(r.buf.is_empty());
    }

    #[test]
    fn hostile_counts_are_refused() {
        for b in [
            &[LIST, I64, 0x7f, 0xff, 0xff, 0xff][..],
            &[MAP, STRING, STRING, 0, 0, 0, 9, 0][..],
            &[STRING, 0xff, 0xff, 0xff, 0xff][..],
            &[STRING, 0, 0, 0, 9, 1][..],
            &[99][..],
        ] {
            let mut r = Reader::new(&b[1..]);
            assert!(r.skip(b[0], 0).is_err(), "{b:?}");
        }
        // Deep nesting.
        let deep: Vec<u8> = std::iter::repeat_n([LIST, 0, 0, 0, 1], 1000).flatten().collect();
        let mut r = Reader::new(&deep);
        assert!(r.skip(LIST, 0).is_err());
    }
}
