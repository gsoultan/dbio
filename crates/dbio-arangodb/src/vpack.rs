//! VelocyPack, ArangoDB's binary JSON: read where it lies, and written out
//! as JSON text for what this crate hands out as JSON.
//!
//! Every length is checked against the buffer before it is used, nesting
//! is bounded, and the types ArangoDB does not send to clients (external
//! pointers, BCD numbers, custom types, min and max keys) are errors.

use crate::error::{Error, Result};
use crate::value::json_bytes;
use std::io::Write as _;

const BAD: Error = Error::Protocol("malformed VelocyPack");
/// The deepest nesting written out as JSON.
const MAX_DEPTH: u32 = 64;

#[inline]
fn byte(b: &[u8], i: usize) -> Result<u8> {
    b.get(i).copied().ok_or(BAD)
}

/// `n` bytes at `i`, little-endian.
#[inline]
fn le(b: &[u8], i: usize, n: usize) -> Result<u64> {
    let s = b.get(i..i.checked_add(n).ok_or(BAD)?).ok_or(BAD)?;
    let mut v = 0u64;
    for (k, &c) in s.iter().enumerate().take(8) {
        v |= u64::from(c) << (8 * k);
    }
    Ok(v)
}

#[inline]
fn to_usize(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| BAD)
}

/// A length written 7 bits a byte, low first, from `i` forwards; returns it
/// and the bytes it took.
fn varint(b: &[u8], i: usize) -> Result<(usize, usize)> {
    let mut v = 0u64;
    for k in 0..10 {
        let c = byte(b, i.checked_add(k).ok_or(BAD)?)?;
        v |= u64::from(c & 0x7f).checked_shl(7 * k as u32).ok_or(BAD)?;
        if c & 0x80 == 0 {
            return Ok((to_usize(v)?, k + 1));
        }
    }
    Err(BAD)
}

/// A length written 7 bits a byte, low first, backwards from `i`; returns
/// it and the bytes it took.
fn varint_back(b: &[u8], i: usize) -> Result<(usize, usize)> {
    let mut v = 0u64;
    for k in 0..10 {
        let c = byte(b, i.checked_sub(k).ok_or(BAD)?)?;
        v |= u64::from(c & 0x7f).checked_shl(7 * k as u32).ok_or(BAD)?;
        if c & 0x80 == 0 {
            return Ok((to_usize(v)?, k + 1));
        }
    }
    Err(BAD)
}

/// The width of an array's or object's lengths and offsets.
#[inline]
fn width(h: u8) -> usize {
    match h {
        0x02 | 0x06 | 0x0b | 0x0f => 1,
        0x03 | 0x07 | 0x0c | 0x10 => 2,
        0x04 | 0x08 | 0x0d | 0x11 => 4,
        _ => 8,
    }
}

/// The size in bytes of the value at `i`, checked to lie within `b`.
#[inline]
pub(crate) fn size(b: &[u8], i: usize) -> Result<usize> {
    let h = byte(b, i)?;
    let n = match h {
        0x01 | 0x0a | 0x18..=0x1a | 0x30..=0x3f => 1,
        0x02..=0x09 | 0x0b..=0x12 => {
            let w = width(h);
            let n = to_usize(le(b, i + 1, w)?)?;
            if n < 1 + w {
                return Err(BAD);
            }
            n
        }
        0x13 | 0x14 => {
            // The head, the length and the count take a byte each at least.
            let (n, k) = varint(b, i + 1)?;
            if n < 2 + k {
                return Err(BAD);
            }
            n
        }
        0x1b | 0x1c => 9,
        0x20..=0x27 => 1 + usize::from(h - 0x1f),
        0x28..=0x2f => 1 + usize::from(h - 0x27),
        0x40..=0xbe => 1 + usize::from(h - 0x40),
        0xbf => to_usize(le(b, i + 1, 8)?)?.checked_add(9).ok_or(BAD)?,
        0xc0..=0xc7 => {
            let w = usize::from(h - 0xbf);
            to_usize(le(b, i + 1, w)?)?.checked_add(1 + w).ok_or(BAD)?
        }
        _ => return Err(Error::Protocol("a VelocyPack type ArangoDB does not send")),
    };
    if i.checked_add(n).is_none_or(|e| e > b.len()) {
        return Err(BAD);
    }
    Ok(n)
}

/// Whether the value at `i` is an object.
#[inline]
pub(crate) fn is_object(b: &[u8], i: usize) -> bool {
    matches!(b.get(i), Some(0x0a..=0x12 | 0x14))
}

/// The members of the array or object at `i`, in the order they were
/// written: an object's keys and values in turn.
pub(crate) struct Items<'a> {
    b: &'a [u8],
    p: usize,
    end: usize,
}

impl Iterator for Items<'_> {
    type Item = Result<(usize, usize)>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.p >= self.end {
            return None;
        }
        let at = self.p;
        Some(match size(self.b, at) {
            Ok(n) if at + n <= self.end => {
                self.p = at + n;
                Ok((at, at + n))
            }
            Ok(_) | Err(_) => {
                self.p = self.end;
                Err(BAD)
            }
        })
    }
}

/// The members of the array or object at `i`; an error if it is neither.
pub(crate) fn items(b: &[u8], i: usize) -> Result<Items<'_>> {
    let h = byte(b, i)?;
    let len = size(b, i)?;
    let end = i + len;
    let (mut start, stop) = match h {
        0x01 | 0x0a => (end, end),
        0x02..=0x05 => (i + 1 + width(h), end),
        0x06..=0x09 | 0x0b..=0x12 => {
            let w = width(h);
            let (n, head, tail) = if w == 8 {
                (to_usize(le(b, end.checked_sub(8).ok_or(BAD)?, 8)?)?, 9, 8)
            } else {
                (to_usize(le(b, i + 1 + w, w)?)?, 1 + 2 * w, 0)
            };
            let table = n.checked_mul(w).and_then(|t| t.checked_add(tail)).ok_or(BAD)?;
            let stop = end.checked_sub(table).ok_or(BAD)?;
            (i + head, stop)
        }
        0x13 | 0x14 => {
            let (_, k) = varint(b, i + 1)?;
            let (_, m) = varint_back(b, end - 1)?;
            (i + 1 + k, end.checked_sub(m).ok_or(BAD)?)
        }
        _ => return Err(Error::Protocol("a value that is not an array or object")),
    };
    // Zero bytes may pad the head: no value starts with one.
    while start < stop && b.get(start) == Some(&0) {
        start += 1;
    }
    if start > stop {
        return Err(BAD);
    }
    Ok(Items { b, p: start, end: stop })
}

/// A scalar read where it lies.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Scalar<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Double(f64),
    Str(&'a [u8]),
    /// An array or object.
    Nested,
}

/// A whole number in `i64`'s range, as the server's JSON writes it.
#[inline]
fn whole(f: f64) -> Option<i64> {
    (f.fract() == 0.0 && (-9.223_372_036_854_776e18..9.223_372_036_854_776e18).contains(&f)).then_some(f as i64)
}

/// The value at `i`, read as the same value its JSON would be: a double
/// that is a whole number is an integer, as the server writes it, and
/// NaN and the infinities are null.
#[inline]
pub(crate) fn scalar(b: &[u8], i: usize) -> Result<Scalar<'_>> {
    let h = byte(b, i)?;
    Ok(match h {
        0x18 => Scalar::Null,
        0x19 => Scalar::Bool(false),
        0x1a => Scalar::Bool(true),
        0x1b => {
            let f = f64::from_bits(le(b, i + 1, 8)?);
            if !f.is_finite() {
                Scalar::Null
            } else if let Some(n) = whole(f) {
                Scalar::Int(n)
            } else {
                Scalar::Double(f)
            }
        }
        0x1c => Scalar::Int(le(b, i + 1, 8)? as i64),
        0x20..=0x27 => {
            let n = usize::from(h - 0x1f);
            let shift = 64 - 8 * n as u32;
            Scalar::Int(((le(b, i + 1, n)? << shift) as i64) >> shift)
        }
        0x28..=0x2f => {
            let v = le(b, i + 1, usize::from(h - 0x27))?;
            match i64::try_from(v) {
                Ok(n) => Scalar::Int(n),
                Err(_) => Scalar::Double(v as f64),
            }
        }
        0x30..=0x39 => Scalar::Int(i64::from(h - 0x30)),
        0x3a..=0x3f => Scalar::Int(i64::from(h) - 0x40),
        0x40..=0xbe => {
            let n = usize::from(h - 0x40);
            Scalar::Str(b.get(i + 1..i + 1 + n).ok_or(BAD)?)
        }
        0xbf => {
            let n = to_usize(le(b, i + 1, 8)?)?;
            Scalar::Str(b.get(i + 9..(i + 9).checked_add(n).ok_or(BAD)?).ok_or(BAD)?)
        }
        0x01..=0x14 => Scalar::Nested,
        _ => return Err(Error::Protocol("a VelocyPack type ArangoDB does not send")),
    })
}

/// The string at `i`.
#[inline]
pub(crate) fn str_at(b: &[u8], i: usize) -> Result<&[u8]> {
    match scalar(b, i)? {
        Scalar::Str(s) => Ok(s),
        _ => Err(Error::Protocol("a key that is not a string")),
    }
}

/// Writes the value at `i` as JSON. Its strings are copied as they are:
/// the caller checks the whole is UTF-8.
pub(crate) fn json(b: &[u8], i: usize, out: &mut Vec<u8>) -> Result<()> {
    write(b, i, out, 0)
}

fn write(b: &[u8], i: usize, out: &mut Vec<u8>, depth: u32) -> Result<()> {
    match scalar(b, i)? {
        Scalar::Null => out.extend_from_slice(b"null"),
        Scalar::Bool(true) => out.extend_from_slice(b"true"),
        Scalar::Bool(false) => out.extend_from_slice(b"false"),
        Scalar::Int(n) => {
            let _ = write!(out, "{n}");
        }
        Scalar::Double(f) => {
            let _ = write!(out, "{f:?}");
        }
        Scalar::Str(s) => json_bytes(out, s),
        Scalar::Nested => {
            if depth >= MAX_DEPTH {
                return Err(Error::Protocol("VelocyPack nested too deep"));
            }
            let object = is_object(b, i);
            out.push(if object { b'{' } else { b'[' });
            let mut it = items(b, i)?;
            let mut first = true;
            while let Some(r) = it.next() {
                let (at, _) = r?;
                if !std::mem::replace(&mut first, false) {
                    out.push(b',');
                }
                if object {
                    json_bytes(out, str_at(b, at)?);
                    out.push(b':');
                    let (v, _) = it.next().ok_or(BAD)??;
                    write(b, v, out, depth + 1)?;
                } else {
                    write(b, at, out, depth + 1)?;
                }
            }
            out.push(if object { b'}' } else { b']' });
        }
    }
    Ok(())
}

/// Writes the result at `i` as JSON, and where each of its values went: an
/// object's attribute values, or the result itself.
pub(crate) fn row_json(b: &[u8], i: usize, out: &mut Vec<u8>, at: &mut Vec<(u32, u32)>) -> Result<()> {
    if !is_object(b, i) {
        json(b, i, out)?;
        at.push((0, out.len() as u32));
        return Ok(());
    }
    out.push(b'{');
    let mut it = items(b, i)?;
    while let Some(r) = it.next() {
        let (k, _) = r?;
        if !at.is_empty() {
            out.push(b',');
        }
        json_bytes(out, str_at(b, k)?);
        out.push(b':');
        let (v, _) = it.next().ok_or(BAD)??;
        let s = out.len();
        write(b, v, out, 1)?;
        at.push((s as u32, out.len() as u32));
    }
    out.push(b'}');
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(b: &[u8]) -> String {
        let mut out = Vec::new();
        json(b, 0, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn from_the_server() {
        // A document as ArangoDB 3.12 sends it.
        let doc = [
            0x0b, 0x6b, 0x09, 0x44, 0x5f, 0x6b, 0x65, 0x79, 0x42, 0x6b, 0x31, 0x43, 0x5f, 0x69, 0x64, 0x45, 0x76, 0x74,
            0x2f, 0x6b, 0x31, 0x44, 0x5f, 0x72, 0x65, 0x76, 0x4b, 0x5f, 0x6d, 0x6f, 0x52, 0x6c, 0x35, 0x49, 0x36, 0x2d,
            0x2d, 0x2d, 0x41, 0x61, 0x31, 0x41, 0x73, 0x43, 0x68, 0x22, 0x69, 0x41, 0x6e, 0x14, 0x14, 0x41, 0x78, 0x06,
            0x0f, 0x02, 0x1b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf8, 0x3f, 0x18, 0x03, 0x0c, 0x01, 0x43, 0x62, 0x69,
            0x67, 0x2f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x43, 0x6e, 0x65, 0x67, 0x3b, 0x41, 0x64, 0x1b,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x40, 0x0b, 0x03, 0x15, 0x26, 0x45, 0x57, 0x2f, 0x52, 0x29,
        ];
        assert_eq!(size(&doc, 0).unwrap(), doc.len());
        assert_eq!(
            j(&doc),
            r#"{"_key":"k1","_id":"vt/k1","_rev":"_moRl5I6---","a":1,"s":"h\"i","n":{"x":[1.5,null]},"big":1.8446744073709552e19,"neg":-5,"d":3}"#
        );
        let (mut out, mut at) = (Vec::new(), Vec::new());
        row_json(&doc, 0, &mut out, &mut at).unwrap();
        assert_eq!(at.len(), 9);
        let (s, e) = at[5];
        assert_eq!(&out[s as usize..e as usize], br#"{"x":[1.5,null]}"#);
        // An error, with a two-byte integer.
        let err = [
            0x0b, 0x40, 0x04, 0x44, 0x63, 0x6f, 0x64, 0x65, 0x21, 0x94, 0x01, 0x45, 0x65, 0x72, 0x72, 0x6f, 0x72, 0x1a,
            0x4c, 0x65, 0x72, 0x72, 0x6f, 0x72, 0x4d, 0x65, 0x73, 0x73, 0x61, 0x67, 0x65, 0x50, 0x63, 0x75, 0x72, 0x73,
            0x6f, 0x72, 0x20, 0x6e, 0x6f, 0x74, 0x20, 0x66, 0x6f, 0x75, 0x6e, 0x64, 0x48, 0x65, 0x72, 0x72, 0x6f, 0x72,
            0x4e, 0x75, 0x6d, 0x21, 0x40, 0x06, 0x03, 0x0b, 0x12, 0x30,
        ];
        assert_eq!(j(&err), r#"{"code":404,"error":true,"errorMessage":"cursor not found","errorNum":1600}"#);
    }

    #[test]
    fn layouts() {
        // Empty ones, equal-size items, padding, 8-byte heads.
        assert_eq!(j(&[0x01]), "[]");
        assert_eq!(j(&[0x0a]), "{}");
        assert_eq!(j(&[0x02, 0x05, 0x31, 0x32, 0x33]), "[1,2,3]");
        assert_eq!(j(&[0x03, 0x06, 0x00, 0x00, 0x31, 0x3f]), "[1,-1]");
        let mut big = vec![0x09];
        big.extend_from_slice(&(1u64 + 8 + 2 + 16 + 8).to_le_bytes());
        big.extend_from_slice(&[0x31, 0x18]);
        big.extend_from_slice(&9u64.to_le_bytes());
        big.extend_from_slice(&10u64.to_le_bytes());
        big.extend_from_slice(&2u64.to_le_bytes());
        assert_eq!(j(&big), "[1,null]");
        // Compact ones.
        assert_eq!(j(&[0x13, 0x06, 0x31, 0x41, 0x61, 0x02]), r#"[1,"a"]"#);
        assert_eq!(j(&[0x14, 0x06, 0x41, 0x61, 0x1a, 0x01]), r#"{"a":true}"#);
        // Integers and strings of every width.
        assert_eq!(j(&[0x20, 0x80]), "-128");
        assert_eq!(j(&[0x21, 0x00, 0x80]), "-32768");
        assert_eq!(j(&[0x28, 0xff]), "255");
        assert_eq!(j(&[0x27, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]), "9223372036854775807");
        let mut s = vec![0xbf];
        s.extend_from_slice(&2u64.to_le_bytes());
        s.extend_from_slice(b"\n\x01");
        assert_eq!(j(&s), r#""\n\u0001""#);
        let mut d = vec![0x1b];
        d.extend_from_slice(&0.25f64.to_le_bytes());
        assert_eq!(j(&d), "0.25");
        d[1..].copy_from_slice(&f64::NAN.to_le_bytes());
        assert_eq!(j(&d), "null");
    }

    #[test]
    fn broken() {
        let mut out = Vec::new();
        for b in [
            &[][..],
            &[0x00],
            &[0x02, 0x09, 0x31],
            &[0x06, 0x05, 0x09, 0x31, 0x03],
            &[0x0b, 0x05, 0x01, 0x31, 0x03],
            &[0x0b, 0x06, 0x01, 0x31, 0x31, 0x03],
            &[0x13, 0x80],
            &[0x13, 0x00, 0x13, 0x00],
            &[0x14, 0x01],
            &[0x41],
            &[0xbf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            &[0xc8, 0x01],
            &[0xf0, 0x00],
            &[0x1e],
            &[0x1d, 0, 0, 0, 0, 0, 0, 0, 0],
        ] {
            out.clear();
            assert!(json(b, 0, &mut out).is_err(), "{b:02x?}");
        }
        // Text that is not UTF-8 is copied, for the caller's check to find.
        out.clear();
        json(&[0x42, 0xff, 0xfe], 0, &mut out).unwrap();
        assert!(std::str::from_utf8(&out).is_err());
        // Nested past the bound.
        let n = 100;
        let mut v = Vec::new();
        for k in 0..n {
            v.push(0x02);
            v.push((2 * (n - k) + 1) as u8);
        }
        v.push(0x31);
        assert!(json(&v, 0, &mut out).is_err());
    }
}
