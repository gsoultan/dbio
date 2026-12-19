//! OSON, the binary form of Oracle's native `JSON` type, written out as JSON
//! text.
//!
//! An OSON image is a header, a dictionary of field names and a tree of
//! nodes that point at each other by offset. Every offset and length is
//! checked before use, the tree is walked at most as many nodes deep as
//! Oracle allows, and no more nodes are visited than the tree has bytes, so
//! an image that points into itself cannot make the walk run away.

use crate::types::{Number, Timestamp};

const MAGIC: [u8; 3] = [0xff, b'J', b'Z'];
const VERSION_FNAME_255: u8 = 1;
const VERSION_FNAME_65535: u8 = 3;

const FLAG_REL_OFFSETS: u16 = 0x0001;
const FLAG_NUM_FNAMES_U32: u16 = 0x0008;
const FLAG_IS_SCALAR: u16 = 0x0010;
const FLAG_FNAMES_SEG_U32: u16 = 0x0080;
const FLAG_NUM_FNAMES_U16: u16 = 0x0400;
const FLAG_TREE_SEG_U32: u16 = 0x1000;
const SEC_FLAG_FNAMES_SEG_U16: u16 = 0x0100;

const T_NULL: u8 = 0x30;
const T_TRUE: u8 = 0x31;
const T_FALSE: u8 = 0x32;
const T_STRING_U8: u8 = 0x33;
const T_NUMBER_U8: u8 = 0x34;
const T_DECIMAL_U8: u8 = 0x35;
const T_DOUBLE: u8 = 0x36;
const T_STRING_U16: u8 = 0x37;
const T_STRING_U32: u8 = 0x38;
const T_TIMESTAMP: u8 = 0x39;
const T_BINARY_U16: u8 = 0x3a;
const T_BINARY_U32: u8 = 0x3b;
const T_DATE: u8 = 0x3c;
const T_INTERVAL_YM: u8 = 0x3d;
const T_INTERVAL_DS: u8 = 0x3e;
const T_EXTENDED: u8 = 0x7b;
const T_TIMESTAMP_TZ: u8 = 0x7c;
const T_TIMESTAMP7: u8 = 0x7d;
const T_ID: u8 = 0x7e;
const T_FLOAT: u8 = 0x7f;
const EXT_VECTOR: u8 = 0x01;

/// How deep Oracle lets JSON nest.
const MAX_DEPTH: u32 = 1000;

type R<T> = Result<T, &'static str>;

/// A field-name dictionary: where its offsets and its names lie.
#[derive(Clone, Copy, Default)]
struct Names {
    count: usize,
    offsets: usize,
    offset_size: usize,
    seg: usize,
    seg_len: usize,
    /// Long names carry a two-byte length, short ones one.
    len_size: usize,
}

struct Dec<'a> {
    b: &'a [u8],
    tree: usize,
    tree_len: usize,
    rel: bool,
    id_size: usize,
    short: Names,
    long: Names,
    budget: usize,
}

fn get(b: &[u8], at: usize, n: usize) -> R<&[u8]> {
    b.get(at..at.checked_add(n).ok_or("an OSON length past its end")?).ok_or("an OSON length past its end")
}

fn be(b: &[u8], at: usize, n: usize) -> R<usize> {
    Ok(get(b, at, n)?.iter().fold(0usize, |v, &c| v << 8 | c as usize))
}

/// Writes the OSON image `b` as JSON text to `out`.
pub(crate) fn to_json(b: &[u8], out: &mut Vec<u8>) -> R<()> {
    if get(b, 0, 3)? != MAGIC {
        return Err("not an OSON image");
    }
    let version = be(b, 3, 1)? as u8;
    if version != VERSION_FNAME_255 && version != VERSION_FNAME_65535 {
        return Err("an OSON version the driver does not read");
    }
    let flags = be(b, 4, 2)? as u16;
    let mut p = 6;
    let rel = flags & FLAG_REL_OFFSETS != 0;
    if flags & FLAG_IS_SCALAR != 0 {
        let n = if flags & FLAG_TREE_SEG_U32 != 0 { 4 } else { 2 };
        let tree_len = be(b, p, n)?;
        p += n;
        let mut d = Dec {
            b,
            tree: p,
            tree_len,
            rel,
            id_size: 1,
            short: Names::default(),
            long: Names::default(),
            budget: b.len(),
        };
        return d.node(p, 0, out);
    }
    let (count, id_size) = if flags & FLAG_NUM_FNAMES_U32 != 0 {
        (be(b, p, 4)?, 4)
    } else if flags & FLAG_NUM_FNAMES_U16 != 0 {
        (be(b, p, 2)?, 2)
    } else {
        (be(b, p, 1)?, 1)
    };
    p += id_size;
    let (seg_len, offset_size) = if flags & FLAG_FNAMES_SEG_U32 != 0 { (be(b, p, 4)?, 4) } else { (be(b, p, 2)?, 2) };
    p += offset_size;
    let mut long = Names { len_size: 2, ..Names::default() };
    if version == VERSION_FNAME_65535 {
        let sec = be(b, p, 2)? as u16;
        p += 2;
        long.offset_size = if sec & SEC_FLAG_FNAMES_SEG_U16 != 0 { 2 } else { 4 };
        long.count = be(b, p, 4)?;
        long.seg_len = be(b, p + 4, 4)?;
        p += 8;
    }
    let tree_n = if flags & FLAG_TREE_SEG_U32 != 0 { 4 } else { 2 };
    let tree_len = be(b, p, tree_n)?;
    p += tree_n;
    p += 2; // the number of tiny nodes
    let mut short = Names { count, offset_size, seg_len, len_size: 1, ..Names::default() };
    // Short names: hash ids (one byte each), offsets, then the names.
    if count > 0 {
        p = p.checked_add(count).ok_or("an OSON length past its end")?;
        short.offsets = p;
        p = p.checked_add(count.checked_mul(offset_size).ok_or("too many OSON names")?).ok_or("too many OSON names")?;
        short.seg = p;
        get(b, p, seg_len)?;
        p += seg_len;
    }
    // Long names: hash ids (two bytes each), offsets, then the names.
    if long.count > 0 {
        p = p.checked_add(long.count.checked_mul(2).ok_or("too many OSON names")?).ok_or("too many OSON names")?;
        long.offsets = p;
        p = p
            .checked_add(long.count.checked_mul(long.offset_size).ok_or("too many OSON names")?)
            .ok_or("too many OSON names")?;
        long.seg = p;
        get(b, p, long.seg_len)?;
        p += long.seg_len;
    }
    get(b, p, tree_len)?;
    let id_size = if version == VERSION_FNAME_65535 && long.count > 0 { id_size.max(2) } else { id_size };
    let mut d = Dec { b, tree: p, tree_len, rel, id_size, short, long, budget: tree_len.max(1) };
    d.node(p, 0, out)
}

impl Dec<'_> {
    /// The name of field `id`, counted from 1: short names first, then
    /// long ones.
    fn name(&self, id: usize) -> R<&[u8]> {
        let i = id.checked_sub(1).ok_or("an OSON field id of 0")?;
        let (n, i) = if i < self.short.count { (self.short, i) } else { (self.long, i - self.short.count) };
        if i >= n.count {
            return Err("an OSON field id past the names");
        }
        let off = be(self.b, n.offsets + i * n.offset_size, n.offset_size)?;
        if off >= n.seg_len {
            return Err("an OSON field name past its segment");
        }
        let len = be(self.b, n.seg + off, n.len_size)?;
        if off + n.len_size + len > n.seg_len {
            return Err("an OSON field name past its segment");
        }
        get(self.b, n.seg + off + n.len_size, len)
    }

    /// Where the node at `off` (from the tree's start) lies.
    fn at(&self, off: usize) -> R<usize> {
        if off >= self.tree_len {
            return Err("an OSON offset past the tree");
        }
        Ok(self.tree + off)
    }

    fn node(&mut self, p: usize, depth: u32, out: &mut Vec<u8>) -> R<()> {
        self.budget = self.budget.checked_sub(1).ok_or("an OSON tree that loops")?;
        let t = be(self.b, p, 1)? as u8;
        let p = p + 1;
        if t & 0x80 != 0 {
            if depth >= MAX_DEPTH {
                return Err("OSON nested too deep");
            }
            return self.container(t, p, depth + 1, out);
        }
        match t {
            T_NULL => out.extend_from_slice(b"null"),
            T_TRUE => out.extend_from_slice(b"true"),
            T_FALSE => out.extend_from_slice(b"false"),
            T_STRING_U8 => self.string(p + 1, be(self.b, p, 1)?, out)?,
            T_STRING_U16 => self.string(p + 2, be(self.b, p, 2)?, out)?,
            T_STRING_U32 => self.string(p + 4, be(self.b, p, 4)?, out)?,
            T_NUMBER_U8 | T_DECIMAL_U8 => number(get(self.b, p + 1, be(self.b, p, 1)?)?, out)?,
            T_DOUBLE => {
                let raw = get(self.b, p, 8)?;
                let v = crate::types::binary_double(raw).ok_or("a malformed OSON double")?;
                float(v, out);
            }
            T_FLOAT => {
                let raw = get(self.b, p, 4)?;
                let v = crate::types::binary_float(raw).ok_or("a malformed OSON float")?;
                float(f64::from(v), out);
            }
            T_DATE | T_TIMESTAMP7 => timestamp(get(self.b, p, 7)?, out)?,
            T_TIMESTAMP => timestamp(get(self.b, p, 11)?, out)?,
            T_TIMESTAMP_TZ => timestamp(get(self.b, p, 13)?, out)?,
            T_INTERVAL_YM => interval_ym(get(self.b, p, 5)?, out)?,
            T_INTERVAL_DS => interval_ds(get(self.b, p, 11)?, out)?,
            T_BINARY_U16 => hex(get(self.b, p + 2, be(self.b, p, 2)?)?, out),
            T_BINARY_U32 => hex(get(self.b, p + 4, be(self.b, p, 4)?)?, out),
            T_ID => hex(get(self.b, p + 1, be(self.b, p, 1)?)?, out),
            T_EXTENDED => {
                if be(self.b, p, 1)? as u8 != EXT_VECTOR {
                    return Err("an OSON extended type the driver does not read");
                }
                let n = be(self.b, p + 1, 4)?;
                vector(get(self.b, p + 5, n)?, out)?;
            }
            _ => match t & 0xf0 {
                // A number whose length is in the node: low four bits + 1.
                0x20 | 0x60 => number(get(self.b, p, (t & 0x0f) as usize + 1)?, out)?,
                // An integer, as a NUMBER of up to 31 bytes.
                0x40 | 0x50 => number(get(self.b, p, (t & 0x1f) as usize)?, out)?,
                // A string of up to 31 bytes, its length the node itself.
                _ if t & 0xe0 == 0 => self.string(p, t as usize, out)?,
                _ => return Err("an OSON node type the driver does not read"),
            },
        }
        Ok(())
    }

    fn string(&self, p: usize, n: usize, out: &mut Vec<u8>) -> R<()> {
        let s = get(self.b, p, n)?;
        let s = std::str::from_utf8(s).map_err(|_| "an OSON string that is not UTF-8")?;
        quote(s, out);
        Ok(())
    }

    fn count(&self, t: u8, p: usize) -> R<(usize, usize)> {
        Ok(match t & 0x18 {
            0x00 => (be(self.b, p, 1)?, 1),
            0x08 => (be(self.b, p, 2)?, 2),
            0x10 => (be(self.b, p, 4)?, 4),
            _ => return Err("an OSON container with no count"),
        })
    }

    fn container(&mut self, t: u8, p: usize, depth: u32, out: &mut Vec<u8>) -> R<()> {
        let object = t & 0x40 == 0;
        let off_size = if t & 0x20 != 0 { 4 } else { 2 };
        let start = p - 1 - self.tree;
        let (n, mut p, ids) = if object && t & 0x18 == 0x18 {
            // Field ids shared with another object, which `p` points at.
            let mut o = be(self.b, p, off_size)?;
            if self.rel {
                o = o.checked_add(start).ok_or("an OSON offset past the tree")?;
            }
            let q = self.at(o)?;
            let st = be(self.b, q, 1)? as u8;
            let (n, w) = self.count(st, q + 1)?;
            (n, p + off_size, q + 1 + w)
        } else {
            let (n, w) = self.count(t, p)?;
            let ids = p + w;
            let p = if object { ids + n.checked_mul(self.id_size).ok_or("an OSON count too large")? } else { ids };
            (n, p, ids)
        };
        // Each child costs at least its offset: a count larger than the
        // image is bad.
        get(self.b, p, n.checked_mul(off_size).ok_or("an OSON count too large")?)?;
        out.push(if object { b'{' } else { b'[' });
        for i in 0..n {
            if i > 0 {
                out.push(b',');
            }
            if object {
                let id = be(self.b, ids + i * self.id_size, self.id_size)?;
                let name = std::str::from_utf8(self.name(id)?).map_err(|_| "an OSON field name that is not UTF-8")?;
                quote(name, out);
                out.push(b':');
            }
            let mut o = be(self.b, p, off_size)?;
            if self.rel {
                o = o.checked_add(start).ok_or("an OSON offset past the tree")?;
            }
            p += off_size;
            let q = self.at(o)?;
            self.node(q, depth, out)?;
        }
        out.push(if object { b'}' } else { b']' });
        Ok(())
    }
}

/// A hex digit, `a` the letter for 10.
fn nibble(n: u8, a: u8) -> u8 {
    if n < 10 { b'0' + n } else { a + (n & 15) - 10 }
}

/// `s` as a JSON string.
fn quote(s: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    let mut last = 0;
    for (i, c) in s.bytes().enumerate() {
        let esc: &[u8] = match c {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x08 => b"\\b",
            0x0c => b"\\f",
            0..=0x1f => b"",
            _ => continue,
        };
        out.extend_from_slice(s.as_bytes().get(last..i).unwrap_or_default());
        if esc.is_empty() {
            out.extend_from_slice(b"\\u00");
            out.push(nibble(c >> 4, b'a'));
            out.push(nibble(c & 15, b'a'));
        } else {
            out.extend_from_slice(esc);
        }
        last = i + 1;
    }
    out.extend_from_slice(s.as_bytes().get(last..).unwrap_or_default());
    out.push(b'"');
}

fn number(b: &[u8], out: &mut Vec<u8>) -> R<()> {
    use std::io::Write;
    let n = Number::from_bytes(b).ok_or("a malformed OSON number")?;
    write!(out, "{n}").map_err(|_| "a malformed OSON number")
}

fn float(v: f64, out: &mut Vec<u8>) {
    use std::io::Write;
    if v.is_finite() {
        let _ = write!(out, "{v:?}");
    } else {
        // JSON has no infinities: Oracle writes them as strings.
        let _ = write!(out, "\"{v}\"");
    }
}

fn timestamp(b: &[u8], out: &mut Vec<u8>) -> R<()> {
    use std::io::Write;
    let mut t = Timestamp::decode(b.get(..b.len().min(11)).unwrap_or_default()).ok_or("a malformed OSON date")?;
    // A time zone's value is stored in UTC: write the wall-clock time.
    let tz = match (b.get(11), b.get(12)) {
        // A region id (high bit set) is written as UTC.
        (Some(&h), Some(_)) if h & 0x80 != 0 => Some((0, 0)),
        (Some(&h), Some(&m)) => Some((h as i32 - 20, m as i32 - 60)),
        _ => None,
    };
    if let Some((h, m)) = tz {
        let secs = t.unix_seconds() + i64::from(h * 3600 + m * 60);
        t = Timestamp::from_unix_seconds(secs, t.nanosecond);
    }
    let _ = write!(out, "\"{:04}-{:02}-{:02}T{:02}:{:02}:{:02}", t.year, t.month, t.day, t.hour, t.minute, t.second);
    if t.nanosecond != 0 {
        let mut ns = t.nanosecond;
        let mut w = 9;
        while ns % 10 == 0 {
            ns /= 10;
            w -= 1;
        }
        let _ = write!(out, ".{ns:0w$}");
    }
    if let Some((h, m)) = tz {
        if h == 0 && m == 0 {
            out.push(b'Z');
        } else {
            let sign = if h < 0 || m < 0 { '-' } else { '+' };
            let _ = write!(out, "{sign}{:02}:{:02}", h.abs(), m.abs());
        }
    }
    out.push(b'"');
    Ok(())
}

fn interval_ym(b: &[u8], out: &mut Vec<u8>) -> R<()> {
    use std::io::Write;
    let &[y0, y1, y2, y3, m] = b else { return Err("a malformed OSON interval") };
    let y = u32::from_be_bytes([y0, y1, y2, y3]) as i64 - 0x8000_0000;
    let m = m as i64 - 60;
    let neg = y < 0 || m < 0;
    let _ = write!(out, "\"{}P{}Y{}M\"", if neg { "-" } else { "" }, y.abs(), m.abs());
    Ok(())
}

fn interval_ds(b: &[u8], out: &mut Vec<u8>) -> R<()> {
    use std::io::Write;
    let &[d0, d1, d2, d3, h, mi, s, f0, f1, f2, f3] = b else { return Err("a malformed OSON interval") };
    let d = u32::from_be_bytes([d0, d1, d2, d3]) as i64 - 0x8000_0000;
    let (h, mi, s) = (h as i64 - 60, mi as i64 - 60, s as i64 - 60);
    let f = u32::from_be_bytes([f0, f1, f2, f3]) as i64 - 0x8000_0000;
    let neg = d < 0 || h < 0 || mi < 0 || s < 0 || f < 0;
    let _ = write!(out, "\"{}P{}DT{}H{}M{}", if neg { "-" } else { "" }, d.abs(), h.abs(), mi.abs(), s.abs());
    if f != 0 {
        let mut f = f.abs();
        let mut w = 9;
        while f % 10 == 0 {
            f /= 10;
            w -= 1;
        }
        let _ = write!(out, ".{f:0w$}");
    }
    out.extend_from_slice(b"S\"");
    Ok(())
}

fn hex(b: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    for &c in b {
        out.push(nibble(c >> 4, b'A'));
        out.push(nibble(c & 15, b'A'));
    }
    out.push(b'"');
}

/// A vector image: magic, version, flags, element format, count, then the
/// elements, written as a JSON array.
fn vector(b: &[u8], out: &mut Vec<u8>) -> R<()> {
    use std::io::Write;
    let &[0xdb, _version, f0, f1, format, c0, c1, c2, c3, ref rest @ ..] = b else {
        return Err("a malformed OSON vector");
    };
    let flags = u16::from_be_bytes([f0, f1]);
    let n = u32::from_be_bytes([c0, c1, c2, c3]) as usize;
    // A norm (8 bytes) precedes FLOAT32 and FLOAT64 elements when flagged.
    let rest = if flags & 0x0002 != 0 { rest.get(8..).ok_or("a malformed OSON vector")? } else { rest };
    out.push(b'[');
    for i in 0..n {
        if i > 0 {
            out.push(b',');
        }
        match format {
            2 => {
                let &[a, b, c, d] = get(rest, i * 4, 4)? else { return Err("a malformed OSON vector") };
                float(f64::from(f32::from_be_bytes([a, b, c, d])), out);
            }
            3 => {
                let x = get(rest, i * 8, 8)?;
                let mut a = [0u8; 8];
                a.copy_from_slice(x);
                float(f64::from_be_bytes(a), out);
            }
            4 => {
                let _ = write!(out, "{}", be(rest, i, 1)? as u8 as i8);
            }
            5 => {
                let _ = write!(out, "{}", be(rest, i, 1)?);
            }
            _ => return Err("a vector format the driver does not read"),
        }
    }
    out.push(b']');
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broken_images_are_errors() {
        let mut out = Vec::new();
        assert!(to_json(&[], &mut out).is_err());
        assert!(to_json(&[0xff, b'J', b'Z', 9], &mut out).is_err());
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        for len in 0..400 {
            for _ in 0..50 {
                let mut b = vec![0xff, b'J', b'Z', if len % 2 == 0 { 1 } else { 3 }];
                for _ in 0..len {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    b.push(seed as u8);
                }
                out.clear();
                let _ = to_json(&b, &mut out);
            }
        }
    }

    #[test]
    fn strings_are_escaped() {
        let mut out = Vec::new();
        quote("a\"b\\c\nd\u{1}é", &mut out);
        assert_eq!(std::str::from_utf8(&out).unwrap(), "\"a\\\"b\\\\c\\nd\\u0001é\"");
    }
}
