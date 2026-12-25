//! Snappy raw blocks: written with a greedy match search over a hash table
//! the caller keeps, read into a buffer never past the length they state.
//! MongoDB's wire compression uses them.

/// The largest table: 2^14 entries.
const MAX_BITS: u32 = 14;
/// Inputs shorter than this go as one literal: no match could pay.
const MIN_INPUT: usize = 17;

#[inline]
fn load32(b: &[u8], i: usize) -> u32 {
    b.get(i..i + 4).and_then(|s| s.try_into().ok()).map(u32::from_le_bytes).unwrap_or(0)
}

#[inline]
fn hash(x: u32, bits: u32) -> usize {
    (x.wrapping_mul(0x1e35_a7bd) >> (32 - bits)) as usize
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn literal(out: &mut Vec<u8>, lit: &[u8]) {
    if lit.is_empty() {
        return;
    }
    let n = lit.len() - 1;
    if n < 60 {
        out.push((n as u8) << 2);
    } else {
        let bytes = (usize::BITS - n.leading_zeros()).div_ceil(8) as usize;
        out.push(((59 + bytes) as u8) << 2);
        out.extend_from_slice(n.to_le_bytes().get(..bytes).unwrap_or_default());
    }
    out.extend_from_slice(lit);
}

fn copy(out: &mut Vec<u8>, off: usize, mut len: usize) {
    // Offsets are kept below 65536: two-byte copies, or one-byte ones for
    // the short and near.
    while len >= 68 {
        out.push(2 | 63 << 2);
        out.extend_from_slice(&(off as u16).to_le_bytes());
        len -= 64;
    }
    if len > 64 {
        out.push(2 | 59 << 2);
        out.extend_from_slice(&(off as u16).to_le_bytes());
        len -= 60;
    }
    if len >= 12 || off >= 2048 {
        out.push(2 | ((len - 1) as u8) << 2);
        out.extend_from_slice(&(off as u16).to_le_bytes());
    } else {
        out.push(1 | ((len - 4) as u8) << 2 | ((off >> 8) as u8) << 5);
        out.push(off as u8);
    }
}

/// Appends `src` to `out` as a Snappy block. `table` is scratch space
/// kept between calls, so a warm caller allocates nothing.
pub fn compress(src: &[u8], out: &mut Vec<u8>, table: &mut Vec<u32>) {
    out.reserve(32 + src.len() + src.len() / 6);
    varint(out, src.len() as u64);
    if src.len() < MIN_INPUT {
        literal(out, src);
        return;
    }
    // A table no larger than the input needs: clearing it is the cost of a
    // small message.
    let bits = (usize::BITS - src.len().leading_zeros()).clamp(8, MAX_BITS);
    table.clear();
    table.resize(1 << bits, 0);
    // The last bytes are always a literal: a match is read four at a time.
    let limit = src.len() - 4;
    let mut lit = 0usize;
    let mut i = 1usize;
    while i < limit {
        let x = load32(src, i);
        let h = hash(x, bits);
        let Some(slot) = table.get_mut(h) else { break };
        // Positions are stored plus one: 0 is an empty slot.
        let cand = *slot as usize;
        *slot = (i + 1) as u32;
        if cand != 0 && i - (cand - 1) < 65536 && load32(src, cand - 1) == x {
            let c = cand - 1;
            literal(out, src.get(lit..i).unwrap_or_default());
            let mut m = 4;
            while i + m < src.len() && src.get(c + m) == src.get(i + m) {
                m += 1;
            }
            copy(out, i - c, m);
            i += m;
            lit = i;
            if i < limit {
                // The position just behind, so a run continues.
                let h = hash(load32(src, i - 1), bits);
                if let Some(s) = table.get_mut(h) {
                    *s = i as u32;
                }
            }
        } else {
            // Skips ahead faster the longer nothing has matched.
            i += 1 + ((i - lit) >> 5);
        }
    }
    literal(out, src.get(lit..).unwrap_or_default());
}

/// A Snappy block that is malformed or does not come to the length it was
/// said to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Corrupt;

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a corrupt snappy block")
    }
}

impl std::error::Error for Corrupt {}

/// The length a block says it comes to.
pub fn decompressed_len(src: &[u8]) -> Result<usize, Corrupt> {
    let mut v = 0u64;
    for (k, &c) in src.iter().take(5).enumerate() {
        v |= u64::from(c & 0x7f) << (7 * k);
        if c < 0x80 {
            return usize::try_from(v).map_err(|_| Corrupt);
        }
    }
    Err(Corrupt)
}

/// Appends a Snappy block to `out`; it must come to `n` bytes, no more.
pub fn decompress(src: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), Corrupt> {
    decompress_inner(src, n, out).map_err(|()| Corrupt)
}

fn decompress_inner(src: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    if decompressed_len(src).map_err(|_| ())? != n {
        return Err(());
    }
    let skip = src.iter().position(|&c| c < 0x80).ok_or(())? + 1;
    let mut r = src.get(skip..).ok_or(())?;
    let base = out.len();
    let end = base.checked_add(n).ok_or(())?;
    crate::buf::room(out, n);
    while let Some((&tag, rest)) = r.split_first() {
        r = rest;
        let (len, off) = match tag & 3 {
            0 => {
                let mut len = usize::from(tag >> 2);
                if len >= 60 {
                    let k = len - 59;
                    let b = r.get(..k).ok_or(())?;
                    len = b.iter().rev().fold(0usize, |a, &x| a << 8 | usize::from(x));
                    r = r.get(k..).ok_or(())?;
                }
                let len = len.checked_add(1).ok_or(())?;
                if len > end - out.len() {
                    return Err(());
                }
                out.extend_from_slice(r.get(..len).ok_or(())?);
                r = r.get(len..).ok_or(())?;
                continue;
            }
            1 => {
                let (&b, rest) = r.split_first().ok_or(())?;
                r = rest;
                (4 + usize::from(tag >> 2 & 7), usize::from(tag >> 5) << 8 | usize::from(b))
            }
            2 => {
                let b = r.get(..2).ok_or(())?;
                r = r.get(2..).ok_or(())?;
                (1 + usize::from(tag >> 2), usize::from(u16::from_le_bytes(b.try_into().map_err(|_| ())?)))
            }
            _ => {
                let b = r.get(..4).ok_or(())?;
                r = r.get(4..).ok_or(())?;
                (1 + usize::from(tag >> 2), u32::from_le_bytes(b.try_into().map_err(|_| ())?) as usize)
            }
        };
        if off == 0 || off > out.len() - base || len > end - out.len() {
            return Err(());
        }
        let start = out.len() - off;
        if off >= len {
            out.extend_from_within(start..start + len);
        } else {
            for k in 0..len {
                let b = out.get(start + k).copied().ok_or(())?;
                out.push(b);
            }
        }
    }
    if out.len() != end { Err(()) } else { Ok(()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round(data: &[u8]) {
        let (mut z, mut t, mut out) = (Vec::new(), Vec::new(), vec![9u8; 3]);
        compress(data, &mut z, &mut t);
        assert_eq!(decompressed_len(&z), Ok(data.len()));
        decompress(&z, data.len(), &mut out).unwrap();
        assert_eq!(&out[..3], &[9, 9, 9]);
        assert!(out[3..] == *data);
        // Broken blocks fail, never panic.
        for i in 0..z.len().min(300) {
            let mut b = z.clone();
            b[i] ^= 0x41;
            let mut o = Vec::new();
            let _ = decompress(&b, data.len(), &mut o);
            let _ = decompress(&z[..i], data.len(), &mut o);
        }
        let mut o = Vec::new();
        assert!(data.is_empty() || decompress(&z, data.len() - 1, &mut o).is_err());
    }

    #[test]
    fn round_trips() {
        round(b"");
        round(b"a");
        round(b"hello hello hello hello hello hello");
        let text: Vec<u8> = (0..200_000).map(|i| b"the quick brown fox "[i % 20]).collect();
        round(&text);
        let mut z = Vec::new();
        compress(&text, &mut z, &mut Vec::new());
        assert!(z.len() < text.len() / 10, "{}", z.len());
        let noise: Vec<u8> = (0..100_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
        round(&noise);
        let mixed: Vec<u8> =
            (0..150_000u32).map(|i| if i % 1000 < 500 { (i % 7) as u8 } else { (i >> 3) as u8 }).collect();
        round(&mixed);
        let long_lit: Vec<u8> = (0..70_000u32).map(|i| (i.wrapping_mul(40503) >> 7) as u8).collect();
        round(&long_lit);
    }

    #[test]
    fn known_blocks() {
        // A six-byte literal, then a copy of 17 from 6 back.
        let b = [0x17, 0x14, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x20, 0x42, 0x06, 0x00];
        let mut out = Vec::new();
        decompress(&b, 23, &mut out).unwrap();
        assert_eq!(out, b"hello hello hello hello");
        assert!(decompress(&[0x05, 0x01, 0x00], 5, &mut Vec::new()).is_err());
        assert!(decompress(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01], 0, &mut Vec::new()).is_err());
    }
}
