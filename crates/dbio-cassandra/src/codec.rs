//! What reading commit log segments needs besides LZ4: CRC-32 (IEEE), raw
//! Snappy blocks, and zlib (inflate), each decoding into a buffer of the
//! length the segment states, never past it.

/// The CRC-32 (IEEE) table.
static CRC_TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { 0xedb8_8320 ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        #[allow(clippy::indexing_slicing)]
        {
            // i < 256: the table's length.
            t[i] = c;
        }
        i += 1;
    }
    t
};

/// Continues a CRC-32 (IEEE) over `b`.
pub(crate) fn crc32(crc: u32, b: &[u8]) -> u32 {
    let mut c = !crc;
    for &x in b {
        c = CRC_TABLE.get(((c ^ u32::from(x)) & 0xff) as usize).copied().unwrap_or(0) ^ (c >> 8);
    }
    !c
}

/// The CRC Cassandra keeps of ints: each one's big-endian bytes.
pub(crate) fn crc_ints(crc: u32, vs: &[u32]) -> u32 {
    vs.iter().fold(crc, |c, v| crc32(c, &v.to_be_bytes()))
}

/// Decodes a raw Snappy block into `out`, which must come to `n` bytes.
pub(crate) fn snappy(src: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    let mut r = src;
    let mut size = 0u64;
    let mut shift = 0;
    loop {
        let (&c, rest) = r.split_first().ok_or(())?;
        r = rest;
        if shift > 35 {
            return Err(());
        }
        size |= u64::from(c & 0x7f) << shift;
        shift += 7;
        if c < 0x80 {
            break;
        }
    }
    if size != n as u64 {
        return Err(());
    }
    out.clear();
    out.reserve(n);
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
                let len = len + 1;
                if out.len() + len > n {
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
                (1 + usize::from(tag >> 2), usize::from(u16::from_le_bytes(arr2(b))))
            }
            _ => {
                let b = r.get(..4).ok_or(())?;
                r = r.get(4..).ok_or(())?;
                (1 + usize::from(tag >> 2), u32::from_le_bytes(arr4(b)) as usize)
            }
        };
        copy_back(out, off, len, n)?;
    }
    if out.len() != n { Err(()) } else { Ok(()) }
}

/// Appends `len` bytes from `off` back in `out`, which may overlap what
/// they append.
fn copy_back(out: &mut Vec<u8>, off: usize, len: usize, n: usize) -> Result<(), ()> {
    if off == 0 || off > out.len() || out.len() + len > n {
        return Err(());
    }
    let start = out.len() - off;
    for k in 0..len {
        let b = out.get(start + k).copied().ok_or(())?;
        out.push(b);
    }
    Ok(())
}

// ---- inflate --------------------------------------------------------------------

/// Reads bits, least significant first.
struct Bits<'a> {
    b: &'a [u8],
    at: usize,
    acc: u64,
    n: u32,
}

impl Bits<'_> {
    fn need(&mut self, k: u32) -> Result<(), ()> {
        while self.n < k {
            let &x = self.b.get(self.at).ok_or(())?;
            self.at += 1;
            self.acc |= u64::from(x) << self.n;
            self.n += 8;
        }
        Ok(())
    }

    fn bits(&mut self, k: u32) -> Result<u32, ()> {
        if k == 0 {
            return Ok(0);
        }
        self.need(k)?;
        let v = (self.acc & ((1u64 << k) - 1)) as u32;
        self.acc >>= k;
        self.n -= k;
        Ok(v)
    }

    /// Drops the bits left of the byte under way.
    fn align(&mut self) {
        let k = self.n % 8;
        self.acc >>= k;
        self.n -= k;
    }
}

/// A canonical Huffman code: how many codes of each length, and the
/// symbols in code order.
struct Huffman<const N: usize> {
    count: [u16; 16],
    symbol: [u16; N],
}

impl<const N: usize> Huffman<N> {
    fn new(lengths: &[u8]) -> Result<Self, ()> {
        let mut h = Huffman { count: [0; 16], symbol: [0; N] };
        for &l in lengths {
            *h.count.get_mut(usize::from(l)).ok_or(())? += 1;
        }
        if usize::from(h.count[0]) == lengths.len() {
            // No codes: decoding with it fails.
            return Ok(h);
        }
        // Over-subscribed lengths are refused; incomplete ones are allowed,
        // as zlib allows a single distance code.
        let mut left = 1i32;
        for &c in h.count.iter().skip(1) {
            left = (left << 1) - i32::from(c);
            if left < 0 {
                return Err(());
            }
        }
        let mut offs = [0u16; 16];
        for len in 1..15 {
            let next = offs.get(len).copied().unwrap_or(0) + h.count.get(len).copied().unwrap_or(0);
            if let Some(o) = offs.get_mut(len + 1) {
                *o = next;
            }
        }
        for (sym, &l) in lengths.iter().enumerate() {
            if l != 0 {
                let o = offs.get_mut(usize::from(l)).ok_or(())?;
                *h.symbol.get_mut(usize::from(*o)).ok_or(())? = sym as u16;
                *o += 1;
            }
        }
        Ok(h)
    }

    fn decode(&self, b: &mut Bits<'_>) -> Result<u16, ()> {
        let (mut code, mut first, mut index) = (0i32, 0i32, 0i32);
        for &count in self.count.iter().skip(1) {
            code |= b.bits(1)? as i32;
            let count = i32::from(count);
            if code - count < first {
                return self.symbol.get((index + (code - first)) as usize).copied().ok_or(());
            }
            index += count;
            first += count;
            first <<= 1;
            code <<= 1;
        }
        Err(())
    }
}

const LEN_BASE: [u16; 29] =
    [3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258];
const LEN_EXTRA: [u8; 29] = [0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0];
const DIST_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145,
    8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u8; 30] =
    [0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13];

/// Decodes a zlib stream into `out`, which must come to `n` bytes; its
/// Adler-32 is checked.
pub(crate) fn inflate_zlib(src: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    let (&cmf, rest) = src.split_first().ok_or(())?;
    let (&flg, body) = rest.split_first().ok_or(())?;
    if cmf & 0x0f != 8 || (u16::from(cmf) << 8 | u16::from(flg)) % 31 != 0 || flg & 0x20 != 0 {
        return Err(());
    }
    out.clear();
    out.reserve(n);
    let mut b = Bits { b: body, at: 0, acc: 0, n: 0 };
    loop {
        let last = b.bits(1)?;
        match b.bits(2)? {
            0 => {
                b.align();
                let len = b.bits(16)?;
                let nlen = b.bits(16)?;
                if len != !nlen & 0xffff {
                    return Err(());
                }
                // The accumulator is empty after a whole number of bytes.
                if b.n != 0 {
                    return Err(());
                }
                let len = len as usize;
                if out.len() + len > n {
                    return Err(());
                }
                out.extend_from_slice(b.b.get(b.at..b.at + len).ok_or(())?);
                b.at += len;
            }
            1 => {
                let mut l = [0u8; 288];
                for (i, x) in l.iter_mut().enumerate() {
                    *x = match i {
                        0..=143 => 8,
                        144..=255 => 9,
                        256..=279 => 7,
                        _ => 8,
                    };
                }
                let lit = Huffman::<288>::new(&l)?;
                let dist = Huffman::<30>::new(&[5u8; 30])?;
                codes(&mut b, &lit, &dist, out, n)?;
            }
            2 => {
                let nlen = b.bits(5)? as usize + 257;
                let ndist = b.bits(5)? as usize + 1;
                let ncode = b.bits(4)? as usize + 4;
                if nlen > 286 || ndist > 30 {
                    return Err(());
                }
                const ORDER: [usize; 19] = [16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15];
                let mut cl = [0u8; 19];
                for &o in ORDER.iter().take(ncode) {
                    *cl.get_mut(o).ok_or(())? = b.bits(3)? as u8;
                }
                let lencode = Huffman::<19>::new(&cl)?;
                let mut lengths = [0u8; 316];
                let mut i = 0;
                while i < nlen + ndist {
                    let sym = lencode.decode(&mut b)?;
                    if sym < 16 {
                        *lengths.get_mut(i).ok_or(())? = sym as u8;
                        i += 1;
                        continue;
                    }
                    let (v, k) = match sym {
                        16 => (*lengths.get(i.checked_sub(1).ok_or(())?).ok_or(())?, 3 + b.bits(2)? as usize),
                        17 => (0, 3 + b.bits(3)? as usize),
                        _ => (0, 11 + b.bits(7)? as usize),
                    };
                    if i + k > nlen + ndist {
                        return Err(());
                    }
                    for x in lengths.get_mut(i..i + k).ok_or(())? {
                        *x = v;
                    }
                    i += k;
                }
                if lengths.get(256) == Some(&0) {
                    return Err(());
                }
                let lit = Huffman::<288>::new(lengths.get(..nlen).ok_or(())?)?;
                let dist = Huffman::<30>::new(lengths.get(nlen..nlen + ndist).ok_or(())?)?;
                codes(&mut b, &lit, &dist, out, n)?;
            }
            _ => return Err(()),
        }
        if last == 1 {
            break;
        }
    }
    b.align();
    // Bytes the accumulator holds are the Adler-32's first.
    let mut adler = [0u8; 4];
    for x in &mut adler {
        *x = b.bits(8)? as u8;
    }
    if out.len() != n || u32::from_be_bytes(adler) != adler32(out) {
        return Err(());
    }
    Ok(())
}

fn codes(b: &mut Bits<'_>, lit: &Huffman<288>, dist: &Huffman<30>, out: &mut Vec<u8>, n: usize) -> Result<(), ()> {
    loop {
        let sym = lit.decode(b)?;
        match sym {
            0..=255 => {
                if out.len() >= n {
                    return Err(());
                }
                out.push(sym as u8);
            }
            256 => return Ok(()),
            _ => {
                let i = usize::from(sym - 257);
                let len = usize::from(*LEN_BASE.get(i).ok_or(())?)
                    + b.bits(u32::from(*LEN_EXTRA.get(i).ok_or(())?))? as usize;
                let d = usize::from(dist.decode(b)?);
                let off = usize::from(*DIST_BASE.get(d).ok_or(())?)
                    + b.bits(u32::from(*DIST_EXTRA.get(d).ok_or(())?))? as usize;
                copy_back(out, off, len, n)?;
            }
        }
    }
}

fn adler32(b: &[u8]) -> u32 {
    let (mut a, mut s) = (1u32, 0u32);
    for chunk in b.chunks(5552) {
        for &x in chunk {
            a += u32::from(x);
            s += a;
        }
        a %= 65521;
        s %= 65521;
    }
    s << 16 | a
}

/// The first four bytes of `b`, zero if it is shorter.
pub(crate) fn arr4(b: &[u8]) -> [u8; 4] {
    b.get(..4).and_then(|s| s.try_into().ok()).unwrap_or_default()
}

/// The first two bytes of `b`, zero if it is shorter.
pub(crate) fn arr2(b: &[u8]) -> [u8; 2] {
    b.get(..2).and_then(|s| s.try_into().ok()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc() {
        assert_eq!(crc32(0, b"123456789"), 0xcbf4_3926);
        assert_eq!(crc32(crc32(0, b"1234"), b"56789"), 0xcbf4_3926);
    }

    #[test]
    fn snappy_blocks() {
        // "abcabcabcXYZ": a literal, a copy of 6 from 3 back, a literal.
        let src = [12, 0x08, b'a', b'b', b'c', 0x09, 3, 0x08, b'X', b'Y', b'Z'];
        let mut out = Vec::new();
        snappy(&src, 12, &mut out).unwrap();
        assert_eq!(out, b"abcabcabcXYZ");
        for bad in [&src[..5], &[13, 0][..], &[12, 0x09, 3][..]] {
            assert!(snappy(bad, 12, &mut out).is_err());
        }
    }

    #[test]
    fn zlib_streams() {
        let mut out = Vec::new();
        // zlib.compress(b"hello hello hello hello", 9): fixed codes, a back
        // reference.
        let fixed = [0x78, 0xda, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x57, 0xc8, 0x40, 0x27, 0x01, 0x68, 0x03, 0x08, 0xb1];
        inflate_zlib(&fixed, 23, &mut out).unwrap();
        assert_eq!(out, b"hello hello hello hello");
        // zlib.compress(b"", 0): a stored block.
        inflate_zlib(&[0x78, 0x01, 0x01, 0x00, 0x00, 0xff, 0xff, 0x00, 0x00, 0x00, 0x01], 0, &mut out).unwrap();
        assert!(out.is_empty());
        // A wrong length, a bad checksum, and broken streams fail.
        assert!(inflate_zlib(&fixed, 22, &mut out).is_err());
        let mut bad = fixed;
        bad[15] ^= 1;
        assert!(inflate_zlib(&bad, 23, &mut out).is_err());
        for i in 0..fixed.len() {
            let _ = inflate_zlib(&fixed[..i], 23, &mut out);
        }
        // Dynamic codes: zlib.compress(text, 9) of 300 words.
        let hex = "78daedccc109c0400805d1566c4d8c2cc2ba0635a4fdc05e425a08ff3030a7275cc5eb4826d13929e3de9d9c6d6db1c8afe6ef940ed7d53463ec24dcad495e09264c983061c284f937f30194b21e1a";
        let z: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
        let words = ["cassandra", "commit", "log", "segment", "mutation", "partition", "row", "cell"];
        let text = (0..300).map(|i| words[(i * 7 + i / 3) % 8]).collect::<Vec<_>>().join(" ");
        inflate_zlib(&z, text.len(), &mut out).unwrap();
        assert_eq!(out, text.as_bytes());
        for i in 0..z.len() {
            let mut z = z.clone();
            z[i] ^= 0x5a;
            let _ = inflate_zlib(&z, text.len(), &mut out);
        }
    }
}
