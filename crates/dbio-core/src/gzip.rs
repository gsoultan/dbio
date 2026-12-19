//! gzip (RFC 1952): unpacking a response, and packing a request body with
//! a fast DEFLATE of fixed Huffman codes over a single-probe LZ77, which
//! shrinks JSON several times over at little CPU. HTTP drivers use it.

use crate::zlib::{Corrupt, DIST_BASE, DIST_EXTRA, LEN_BASE, LEN_EXTRA, blocks};

#[allow(clippy::indexing_slicing)] // Built at compile time: a bad index fails the build.
const fn crc_table() -> [u32; 256] {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { 0xEDB8_8320 ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
}

static CRC: [u32; 256] = crc_table();

/// The CRC-32 of `b`, as gzip's trailer holds it.
pub fn crc32(b: &[u8]) -> u32 {
    let mut c = !0u32;
    for &x in b {
        c = CRC.get(((c ^ u32::from(x)) & 0xff) as usize).copied().unwrap_or(0) ^ (c >> 8);
    }
    !c
}

/// Unpacks the gzip member `src` into `out`. Its size, from the trailer,
/// may be at most `max`: a body that claims more is refused before
/// anything is unpacked. The CRC-32 is checked.
pub fn gunzip(src: &[u8], max: usize, out: &mut Vec<u8>) -> Result<(), Corrupt> {
    gunzip_inner(src, max, out).map_err(|()| Corrupt)
}

fn gunzip_inner(src: &[u8], max: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    let head = src.get(..10).ok_or(())?;
    if head.get(..3) != Some(&[0x1f, 0x8b, 8][..]) {
        return Err(());
    }
    let flg = head.get(3).copied().ok_or(())?;
    if flg & 0xe0 != 0 {
        return Err(());
    }
    let mut at = 10usize;
    if flg & 4 != 0 {
        let &[a, b] = src.get(at..at + 2).ok_or(())? else { return Err(()) };
        at += 2 + usize::from(u16::from_le_bytes([a, b]));
    }
    for bit in [8u8, 16] {
        if flg & bit != 0 {
            let z = src.get(at..).ok_or(())?.iter().position(|&c| c == 0).ok_or(())?;
            at += z + 1;
        }
    }
    if flg & 2 != 0 {
        at += 2;
    }
    let tail = src.len().checked_sub(8).ok_or(())?;
    if at > tail {
        return Err(());
    }
    let &[c0, c1, c2, c3, n0, n1, n2, n3] = src.get(tail..).ok_or(())? else { return Err(()) };
    let crc = u32::from_le_bytes([c0, c1, c2, c3]);
    let n = u32::from_le_bytes([n0, n1, n2, n3]) as usize;
    if n > max {
        return Err(());
    }
    blocks(src.get(at..tail).ok_or(())?, n, out)?;
    if out.len() != n || crc32(out) != crc {
        return Err(());
    }
    Ok(())
}

/// Writes bits, least significant first.
struct BitOut<'a> {
    out: &'a mut Vec<u8>,
    acc: u64,
    n: u32,
}

impl BitOut<'_> {
    #[inline]
    fn put(&mut self, v: u32, k: u32) {
        self.acc |= u64::from(v) << self.n;
        self.n += k;
        if self.n >= 32 {
            self.out.extend_from_slice(&(self.acc as u32).to_le_bytes());
            self.acc >>= 32;
            self.n -= 32;
        }
    }

    fn finish(&mut self) {
        while self.n > 0 {
            self.out.push(self.acc as u8);
            self.acc >>= 8;
            self.n = self.n.saturating_sub(8);
        }
    }
}

const fn reverse(mut v: u32, k: u32) -> u32 {
    let mut r = 0;
    let mut i = 0;
    while i < k {
        r = (r << 1) | (v & 1);
        v >>= 1;
        i += 1;
    }
    r
}

/// The fixed literal/length codes, bit-reversed for writing: (code, bits).
#[allow(clippy::indexing_slicing)] // Built at compile time: a bad index fails the build.
const fn fixed_lit() -> [(u16, u8); 288] {
    let mut t = [(0u16, 0u8); 288];
    let mut s = 0;
    while s < 288 {
        let (code, k) = match s {
            0..=143 => (0x30 + s as u32, 8),
            144..=255 => (0x190 + (s as u32 - 144), 9),
            256..=279 => (s as u32 - 256, 7),
            _ => (0xc0 + (s as u32 - 280), 8),
        };
        t[s] = (reverse(code, k) as u16, k as u8);
        s += 1;
    }
    t
}

static LIT: [(u16, u8); 288] = fixed_lit();

/// The length code for each match length 3 to 258: (symbol index, extra).
#[allow(clippy::indexing_slicing)] // Built at compile time: a bad index fails the build.
const fn len_codes() -> [(u8, u8); 259] {
    let mut t = [(0u8, 0u8); 259];
    let mut len = 3;
    while len <= 258 {
        let mut i = 28;
        while LEN_BASE[i] as usize > len {
            i -= 1;
        }
        t[len] = (i as u8, (len - LEN_BASE[i] as usize) as u8);
        len += 1;
    }
    t
}

static LEN: [(u8, u8); 259] = len_codes();

const HASH_BITS: u32 = 15;
const WINDOW: usize = 32 * 1024;
const MAX_MATCH: usize = 258;

/// A gzip packer. Its hash table is kept between calls, so packing
/// allocates nothing once it has run.
#[derive(Default)]
pub struct Gzip {
    table: Vec<u32>,
}

impl std::fmt::Debug for Gzip {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Gzip")
    }
}

impl Gzip {
    /// A packer.
    pub fn new() -> Self {
        Gzip::default()
    }

    /// Appends `src`, packed as one gzip member, to `out`.
    pub fn pack(&mut self, src: &[u8], out: &mut Vec<u8>) {
        if self.table.is_empty() {
            self.table.resize(1 << HASH_BITS, 0);
        }
        out.reserve(src.len() / 2 + 64);
        out.extend_from_slice(&[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff]);
        let mut w = BitOut { out, acc: 0, n: 0 };
        // One final block of fixed codes.
        w.put(1, 1);
        w.put(1, 2);
        let table = &mut self.table;
        let mut i = 0;
        // Entries left by an earlier call point anywhere: a candidate is
        // used only if it is behind, in the window, and its bytes match.
        while i < src.len() {
            let mut matched = 0;
            let mut dist = 0;
            if let Some(q) = src.get(i..).and_then(<[u8]>::first_chunk::<4>) {
                let key = u32::from_le_bytes(*q);
                let h = (key.wrapping_mul(0x9E37_79B1) >> (32 - HASH_BITS)) as usize;
                if let Some(slot) = table.get_mut(h) {
                    let cand = *slot as usize;
                    *slot = i as u32;
                    if cand < i && i - cand <= WINDOW && src.get(cand..cand + 4) == Some(q.as_slice()) {
                        let limit = (src.len() - i).min(MAX_MATCH);
                        let mut l = 4;
                        while l < limit && src.get(cand + l) == src.get(i + l) {
                            l += 1;
                        }
                        matched = l;
                        dist = i - cand;
                    }
                }
            }
            if matched >= 4 {
                let (li, extra) = LEN.get(matched).copied().unwrap_or((0, 0));
                let (code, k) = LIT.get(257 + usize::from(li)).copied().unwrap_or((0, 0));
                w.put(u32::from(code), u32::from(k));
                w.put(u32::from(extra), u32::from(LEN_EXTRA.get(usize::from(li)).copied().unwrap_or(0)));
                let mut d = 29;
                while d > 0 && usize::from(DIST_BASE.get(d).copied().unwrap_or(0)) > dist {
                    d -= 1;
                }
                w.put(reverse(d as u32, 5), 5);
                let dx = dist - usize::from(DIST_BASE.get(d).copied().unwrap_or(0));
                w.put(dx as u32, u32::from(DIST_EXTRA.get(d).copied().unwrap_or(0)));
                // The positions skipped go in the table too, sparsely: every
                // other one keeps matches long without the cost of all.
                let end = i + matched;
                let mut j = i + 1;
                while j + 4 <= end.min(src.len()) {
                    if let Some(q) = src.get(j..).and_then(<[u8]>::first_chunk::<4>) {
                        let key = u32::from_le_bytes(*q);
                        let h = (key.wrapping_mul(0x9E37_79B1) >> (32 - HASH_BITS)) as usize;
                        if let Some(slot) = table.get_mut(h) {
                            *slot = j as u32;
                        }
                    }
                    j += 2;
                }
                i = end;
            } else {
                let (code, k) = LIT.get(usize::from(src.get(i).copied().unwrap_or(0))).copied().unwrap_or((0, 0));
                w.put(u32::from(code), u32::from(k));
                i += 1;
            }
        }
        let (code, k) = LIT.get(256).copied().unwrap_or((0, 0));
        w.put(u32::from(code), u32::from(k));
        w.finish();
        out.extend_from_slice(&crc32(src).to_le_bytes());
        out.extend_from_slice(&(src.len() as u32).to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packs_and_unpacks() {
        let mut g = Gzip::new();
        let mut packed = Vec::new();
        let mut back = Vec::new();
        let json: Vec<u8> = (0..2000)
            .flat_map(|i| {
                format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"name\":\"customer {i}\",\"n\":{}}}\n", i * 7)
                    .into_bytes()
            })
            .collect();
        let samples: Vec<Vec<u8>> = vec![
            Vec::new(),
            b"a".to_vec(),
            b"abcabcabcabcabcabcabcabc".to_vec(),
            vec![0u8; 100_000],
            (0..70_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8).collect(),
            json.clone(),
        ];
        for s in &samples {
            packed.clear();
            g.pack(s, &mut packed);
            gunzip(&packed, s.len(), &mut back).unwrap();
            assert_eq!(&back, s);
        }
        packed.clear();
        g.pack(&json, &mut packed);
        assert!(packed.len() * 4 < json.len(), "{} of {}", packed.len(), json.len());
        // Too big for the limit, a flipped bit, a cut: refused.
        assert!(gunzip(&packed, json.len() - 1, &mut back).is_err());
        let mut bad = packed.clone();
        let mid = bad.len() / 2;
        bad[mid] ^= 0x10;
        assert!(gunzip(&bad, json.len(), &mut back).is_err());
        assert!(gunzip(&packed[..packed.len() - 3], json.len(), &mut back).is_err());
        // Python's gzip.compress(b"hello hello hello hello", mtime=0): a
        // name-less member of another packer.
        let py = [
            0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xff, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x57, 0xc8, 0x40,
            0x27, 0x01, 0xe3, 0x51, 0x3d, 0x8d, 0x17, 0x00, 0x00, 0x00,
        ];
        gunzip(&py, 100, &mut back).unwrap();
        assert_eq!(back, b"hello hello hello hello");
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }
}
