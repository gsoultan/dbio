//! Thrift's compact protocol, turned into the binary protocol: the form
//! of the result columns a server serializes in its tasks
//! (`hive.server2.thrift.resultset.serialize.in.tasks`), which come as one
//! binary field of TColumns written compactly. Written out again in the
//! binary protocol, they are read as the columns of any other batch.

use crate::error::{Error, Result};
use crate::thrift::{BOOL, BYTE, DOUBLE, I16, I32, I64, LIST, MAP, STRING, STRUCT};

const BAD: Error = Error::Protocol("malformed compact Thrift in a result");
const MAX_DEPTH: u32 = 16;
const SET: u8 = 14;

struct Compact<'a> {
    buf: &'a [u8],
    out: &'a mut Vec<u8>,
    /// The most bytes the binary form may take.
    limit: usize,
}

/// Writes the binary form of the structs `input` holds, one after another,
/// into `out` (cleared first). `limit` bounds what is written.
pub(crate) fn transcode(input: &[u8], out: &mut Vec<u8>, limit: usize) -> Result<()> {
    out.clear();
    let mut c = Compact { buf: input, out, limit };
    while !c.buf.is_empty() {
        c.structure(0)?;
    }
    Ok(())
}

impl Compact<'_> {
    fn byte(&mut self) -> Result<u8> {
        let (&b, rest) = self.buf.split_first().ok_or(BAD)?;
        self.buf = rest;
        Ok(b)
    }

    fn varint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for shift in (0..70).step_by(7) {
            let b = self.byte()?;
            if shift == 63 && b > 1 {
                return Err(BAD);
            }
            v |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(BAD)
    }

    fn zigzag(&mut self) -> Result<i64> {
        let v = self.varint()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    fn put(&mut self, b: &[u8]) -> Result<()> {
        if self.out.len() + b.len() > self.limit {
            return Err(Error::Protocol("a result larger than the limit"));
        }
        self.out.extend_from_slice(b);
        Ok(())
    }

    /// A compact type's binary one.
    fn kind(t: u8) -> Result<u8> {
        Ok(match t {
            1 | 2 => BOOL,
            3 => BYTE,
            4 => I16,
            5 => I32,
            6 => I64,
            7 => DOUBLE,
            8 => STRING,
            9 => LIST,
            10 => SET,
            11 => MAP,
            12 => STRUCT,
            _ => return Err(BAD),
        })
    }

    fn structure(&mut self, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(BAD);
        }
        let mut last: i16 = 0;
        loop {
            let h = self.byte()?;
            if h == 0 {
                return self.put(&[0]);
            }
            let t = h & 0x0F;
            let delta = h >> 4;
            let id = if delta == 0 {
                i16::try_from(self.zigzag()?).map_err(|_| BAD)?
            } else {
                last.checked_add(i16::from(delta)).ok_or(BAD)?
            };
            last = id;
            let k = Self::kind(t)?;
            self.put(&[k])?;
            self.put(&id.to_be_bytes())?;
            if k == BOOL {
                // A field's bool is in its type.
                self.put(&[u8::from(t == 1)])?;
            } else {
                self.value(k, depth + 1)?;
            }
        }
    }

    fn value(&mut self, k: u8, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(BAD);
        }
        match k {
            BOOL => {
                let b = self.byte()?;
                self.put(&[u8::from(b == 1)])
            }
            BYTE => {
                let b = self.byte()?;
                self.put(&[b])
            }
            I16 => {
                let v = i16::try_from(self.zigzag()?).map_err(|_| BAD)?;
                self.put(&v.to_be_bytes())
            }
            I32 => {
                let v = i32::try_from(self.zigzag()?).map_err(|_| BAD)?;
                self.put(&v.to_be_bytes())
            }
            I64 => {
                let v = self.zigzag()?;
                self.put(&v.to_be_bytes())
            }
            DOUBLE => {
                let b: [u8; 8] = self.buf.get(..8).and_then(|b| b.try_into().ok()).ok_or(BAD)?;
                self.buf = self.buf.get(8..).unwrap_or_default();
                self.put(&f64::from_le_bytes(b).to_be_bytes())
            }
            STRING => {
                let n = usize::try_from(self.varint()?).map_err(|_| BAD)?;
                let n32 = i32::try_from(n).map_err(|_| BAD)?;
                let b = self.buf.get(..n).ok_or(BAD)?;
                self.buf = self.buf.get(n..).unwrap_or_default();
                self.put(&n32.to_be_bytes())?;
                self.put(b)
            }
            STRUCT => self.structure(depth),
            LIST | SET => {
                let h = self.byte()?;
                let n = match h >> 4 {
                    15 => usize::try_from(self.varint()?).map_err(|_| BAD)?,
                    n => usize::from(n),
                };
                // Each element takes a byte at least.
                if n > self.buf.len() {
                    return Err(BAD);
                }
                let e = Self::kind(h & 0x0F)?;
                self.put(&[e])?;
                self.put(&i32::try_from(n).map_err(|_| BAD)?.to_be_bytes())?;
                for _ in 0..n {
                    self.value(e, depth + 1)?;
                }
                Ok(())
            }
            MAP => {
                let n = usize::try_from(self.varint()?).map_err(|_| BAD)?;
                if n == 0 {
                    return self.put(&[STRING, STRING, 0, 0, 0, 0]);
                }
                if n > self.buf.len() {
                    return Err(BAD);
                }
                let kv = self.byte()?;
                let (kk, vk) = (Self::kind(kv >> 4)?, Self::kind(kv & 0x0F)?);
                self.put(&[kk, vk])?;
                self.put(&i32::try_from(n).map_err(|_| BAD)?.to_be_bytes())?;
                for _ in 0..n {
                    self.value(kk, depth + 1)?;
                    self.value(vk, depth + 1)?;
                }
                Ok(())
            }
            _ => Err(BAD),
        }
    }
}

/// The compact form of TColumns, for tests: a writer.
#[cfg(test)]
pub(crate) mod write {
    pub(crate) fn varint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    pub(crate) fn zigzag(out: &mut Vec<u8>, v: i64) {
        varint(out, ((v << 1) ^ (v >> 63)) as u64);
    }

    /// A field header with its id as a delta from the last.
    pub(crate) fn field(out: &mut Vec<u8>, delta: u8, t: u8) {
        out.push(delta << 4 | t);
    }

    pub(crate) fn list(out: &mut Vec<u8>, elem: u8, n: usize) {
        if n < 15 {
            out.push((n as u8) << 4 | elem);
        } else {
            out.push(0xF0 | elem);
            varint(out, n as u64);
        }
    }

    pub(crate) fn binary(out: &mut Vec<u8>, b: &[u8]) {
        varint(out, b.len() as u64);
        out.extend_from_slice(b);
    }
}

#[cfg(test)]
mod tests {
    use super::write::*;
    use super::*;
    use crate::thrift::Reader;

    #[test]
    fn transcodes_columns() {
        // TColumn{6: TI64Column{1: [5, -7], 2: nulls}} then
        // TColumn{7: TStringColumn{1: ["ab"], 2: ""}} then
        // TColumn{5: TDoubleColumn{1: [1.5]}} with a long field delta.
        let mut c = Vec::new();
        field(&mut c, 5, 12);
        field(&mut c, 1, 9);
        list(&mut c, 6, 2);
        zigzag(&mut c, 5);
        zigzag(&mut c, -7);
        field(&mut c, 1, 8);
        binary(&mut c, &[2]);
        c.push(0);
        c.push(0);
        field(&mut c, 7, 12);
        field(&mut c, 1, 9);
        list(&mut c, 8, 1);
        binary(&mut c, b"ab");
        c.push(0);
        c.push(0);
        // Field 6 by its id, not a delta.
        c.push(12);
        zigzag(&mut c, 6);
        field(&mut c, 1, 9);
        list(&mut c, 7, 1);
        c.extend_from_slice(&1.5f64.to_le_bytes());
        field(&mut c, 1, 1); // a bool field: true
        c.push(0);
        c.push(0);
        let mut out = Vec::new();
        transcode(&c, &mut out, 1 << 20).unwrap();
        let mut r = Reader::new(&out);
        assert_eq!(r.field().unwrap(), Some((STRUCT, 5)));
        assert_eq!(r.field().unwrap(), Some((LIST, 1)));
        assert_eq!(r.list().unwrap(), (I64, 2));
        assert_eq!(r.i64().unwrap(), 5);
        assert_eq!(r.i64().unwrap(), -7);
        assert_eq!(r.field().unwrap(), Some((STRING, 2)));
        assert_eq!(r.bytes().unwrap(), [2]);
        assert_eq!(r.field().unwrap(), None);
        assert_eq!(r.field().unwrap(), None);
        assert_eq!(r.field().unwrap(), Some((STRUCT, 7)));
        r.skip(STRUCT, 1).unwrap();
        assert_eq!(r.field().unwrap(), None);
        assert_eq!(r.field().unwrap(), Some((STRUCT, 6)));
        assert_eq!(r.field().unwrap(), Some((LIST, 1)));
        assert_eq!(r.list().unwrap(), (DOUBLE, 1));
        assert_eq!(r.f64().unwrap(), 1.5);
        assert_eq!(r.field().unwrap(), Some((BOOL, 2)));
        assert_eq!(r.u8().unwrap(), 1);
        assert!(r.buf.len() == 2);
        // Every cut and every flipped byte is an error or a value, never a
        // panic; the limit holds.
        for cut in 0..c.len() {
            let _ = transcode(&c[..cut], &mut out, 1 << 20);
        }
        for i in 0..c.len() {
            for b in [0u8, 0x0F, 0xF0, 0xFF, 0x7F] {
                let mut x = c.clone();
                x[i] = b;
                let _ = transcode(&x, &mut out, 1 << 20);
            }
        }
        assert!(transcode(&c, &mut out, 10).is_err());
        // Nesting past the bound.
        let deep = vec![0x1C; 64];
        assert!(transcode(&deep, &mut out, 1 << 20).is_err());
    }
}
