//! zstd (RFC 8878): reading frames whose content size is known, into a
//! buffer that is never written past it, and writing one in raw blocks,
//! which every reader takes and which costs no CPU to make. MongoDB's and
//! MySQL's compressed protocols use it.
//!
//! The reader keeps its tables and its literals buffer from one frame to
//! the next, so a warm connection allocates nothing. Dictionaries are not
//! read: no wire protocol sends a frame that needs one.

const MAGIC: u32 = 0xFD2F_B528;
/// The largest block a frame may carry.
const BLOCK_MAX: usize = 128 * 1024;

// ---- writing --------------------------------------------------------------------

/// Appends `data` to `out` as one zstd frame of raw blocks.
pub fn store(data: &[u8], out: &mut Vec<u8>) {
    out.reserve(data.len() + data.len() / BLOCK_MAX * 3 + 16);
    out.extend_from_slice(&MAGIC.to_le_bytes());
    let n = data.len();
    // Single segment, the content size in the smallest field that holds it,
    // no checksum, no dictionary.
    if n < 256 {
        out.push(0x20);
        out.push(n as u8);
    } else if n < 65536 + 256 {
        out.push(0x60);
        out.extend_from_slice(&((n - 256) as u16).to_le_bytes());
    } else if let Ok(n) = u32::try_from(n) {
        out.push(0xA0);
        out.extend_from_slice(&n.to_le_bytes());
    } else {
        out.push(0xE0);
        out.extend_from_slice(&(n as u64).to_le_bytes());
    }
    let mut chunks = data.chunks(BLOCK_MAX).peekable();
    if chunks.peek().is_none() {
        out.extend_from_slice(&[1, 0, 0]);
        return;
    }
    while let Some(c) = chunks.next() {
        let last = u32::from(chunks.peek().is_none());
        // A raw block (type 0); its size fits 21 bits.
        let h = ((c.len() as u32) << 3) | last;
        out.extend_from_slice(&h.to_le_bytes()[..3]);
        out.extend_from_slice(c);
    }
}

// ---- bit readers ----------------------------------------------------------------

/// Reads bits forward, least significant first (FSE table descriptions).
struct Forward<'a> {
    b: &'a [u8],
    bit: usize,
}

impl Forward<'_> {
    fn peek(&self, n: u32) -> u32 {
        let byte = self.bit / 8;
        let mut v = 0u64;
        for k in 0..5 {
            v |= u64::from(self.b.get(byte + k).copied().unwrap_or(0)) << (8 * k);
        }
        ((v >> (self.bit % 8)) & ((1u64 << n) - 1)) as u32
    }

    fn skip(&mut self, n: u32) {
        self.bit += n as usize;
    }

    fn read(&mut self, n: u32) -> u32 {
        let v = self.peek(n);
        self.skip(n);
        v
    }

    /// The bytes read, the last one in part counted whole.
    fn bytes(&self) -> usize {
        self.bit.div_ceil(8)
    }
}

/// Reads a zstd bit stream backward: from the bit under the last byte's
/// highest set bit toward the first byte. Reading past the start gives
/// zeros and is seen as overflow.
struct Backward<'a> {
    b: &'a [u8],
    /// Bits not yet read; negative once read past the start.
    left: i64,
}

impl<'a> Backward<'a> {
    fn new(b: &'a [u8]) -> Result<Self, ()> {
        let &last = b.last().ok_or(())?;
        if last == 0 {
            return Err(());
        }
        let pad = last.leading_zeros() as i64 + 1;
        Ok(Backward { b, left: b.len() as i64 * 8 - pad })
    }

    /// The next `n` bits (up to 56), the first read the highest.
    fn peek(&self, n: u32) -> u64 {
        if n == 0 {
            return 0;
        }
        let n64 = i64::from(n);
        // The bits wanted are [left - n, left); below 0 they are zeros.
        let lo = self.left - n64;
        let (start, shift_up) = if lo >= 0 { (lo as usize, 0) } else { (0, (-lo) as u32) };
        let have = n.saturating_sub(shift_up);
        if have == 0 {
            return 0;
        }
        let byte = start / 8;
        let mut v = 0u64;
        for k in 0..8 {
            v |= u64::from(self.b.get(byte + k).copied().unwrap_or(0)) << (8 * k);
        }
        let bits = (v >> (start % 8)) & ((1u64 << have) - 1);
        bits << shift_up
    }

    fn skip(&mut self, n: u32) {
        self.left -= i64::from(n);
    }

    fn read(&mut self, n: u32) -> u64 {
        let v = self.peek(n);
        self.skip(n);
        v
    }

    fn overflow(&self) -> bool {
        self.left < 0
    }
}

// ---- FSE ------------------------------------------------------------------------

#[derive(Clone, Copy, Default)]
struct Entry {
    symbol: u8,
    bits: u8,
    base: u16,
}

/// An FSE decoding table, up to 2^9 states.
struct Fse {
    log: u32,
    t: [Entry; 512],
}

impl Fse {
    fn new() -> Self {
        Fse { log: 0, t: [Entry::default(); 512] }
    }

    /// A table of one symbol, read with no bits (RLE mode).
    fn rle(&mut self, symbol: u8) {
        self.log = 0;
        if let Some(e) = self.t.get_mut(0) {
            *e = Entry { symbol, bits: 0, base: 0 };
        }
    }

    /// Builds the table from normalized counts (-1: less than one).
    fn build(&mut self, log: u32, counts: &[i16]) -> Result<(), ()> {
        let size = 1usize << log;
        if size > self.t.len() || counts.len() > 256 {
            return Err(());
        }
        let mut next = [0u16; 256];
        let mut high = size - 1;
        for (s, &c) in counts.iter().enumerate() {
            let slot = next.get_mut(s).ok_or(())?;
            if c == -1 {
                self.t.get_mut(high).ok_or(())?.symbol = s as u8;
                high = high.checked_sub(1).ok_or(())?;
                *slot = 1;
            } else {
                *slot = u16::try_from(c).map_err(|_| ())?;
            }
        }
        let step = (size >> 1) + (size >> 3) + 3;
        let mask = size - 1;
        let mut pos = 0usize;
        for (s, &c) in counts.iter().enumerate() {
            for _ in 0..c.max(0) {
                self.t.get_mut(pos).ok_or(())?.symbol = s as u8;
                pos = (pos + step) & mask;
                while pos > high {
                    pos = (pos + step) & mask;
                }
            }
        }
        if pos != 0 {
            return Err(());
        }
        for u in 0..size {
            let e = self.t.get_mut(u).ok_or(())?;
            let n = next.get_mut(usize::from(e.symbol)).ok_or(())?;
            let x = u32::from(*n);
            *n = n.checked_add(1).ok_or(())?;
            if x == 0 {
                return Err(());
            }
            let bits = log - (31 - x.leading_zeros());
            e.bits = bits as u8;
            e.base = ((x << bits) as usize).wrapping_sub(size) as u16;
        }
        self.log = log;
        Ok(())
    }

    /// Reads a table description at the start of `src`, of at most
    /// `max_log` accuracy and `max_symbol + 1` symbols; returns its length.
    fn read(&mut self, src: &[u8], max_log: u32, max_symbol: usize) -> Result<usize, ()> {
        let mut r = Forward { b: src, bit: 0 };
        let log = r.read(4) + 5;
        if log > max_log {
            return Err(());
        }
        let mut counts = [0i16; 256];
        let mut remaining = (1i32 << log) + 1;
        let mut threshold = 1i32 << log;
        let mut bits = log + 1;
        let mut s = 0usize;
        while remaining > 1 {
            if s > max_symbol {
                return Err(());
            }
            let max = (2 * threshold - 1) - remaining;
            let v = r.peek(bits) as i32;
            let count = if (v & (threshold - 1)) < max {
                r.skip(bits - 1);
                v & (threshold - 1)
            } else {
                r.skip(bits);
                let c = v & (2 * threshold - 1);
                if c >= threshold { c - max } else { c }
            };
            let p = count - 1;
            remaining -= p.abs();
            *counts.get_mut(s).ok_or(())? = p as i16;
            s += 1;
            if p == 0 {
                loop {
                    let rep = r.read(2) as usize;
                    s += rep;
                    if rep != 3 {
                        break;
                    }
                }
                if s > max_symbol + 1 {
                    return Err(());
                }
            }
            while remaining < threshold && threshold > 1 {
                bits -= 1;
                threshold >>= 1;
            }
            if r.bytes() > src.len() {
                return Err(());
            }
        }
        if remaining != 1 {
            return Err(());
        }
        self.build(log, counts.get(..s).ok_or(())?)?;
        Ok(r.bytes())
    }

    fn entry(&self, state: usize) -> Entry {
        self.t.get(state).copied().unwrap_or_default()
    }
}

// ---- tables of the format ---------------------------------------------------

const LL_DEFAULT: [i16; 36] =
    [4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1, -1, -1, -1, -1];
const ML_DEFAULT: [i16; 53] = [
    1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1,
];
const OF_DEFAULT: [i16; 29] =
    [1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1];

/// Literal length codes 16 to 35: baseline and extra bits.
const LL_CODES: [(u32, u32); 20] = [
    (16, 1),
    (18, 1),
    (20, 1),
    (22, 1),
    (24, 2),
    (28, 2),
    (32, 3),
    (40, 3),
    (48, 4),
    (64, 6),
    (128, 7),
    (256, 8),
    (512, 9),
    (1024, 10),
    (2048, 11),
    (4096, 12),
    (8192, 13),
    (16384, 14),
    (32768, 15),
    (65536, 16),
];
/// Match length codes 32 to 52: baseline and extra bits.
const ML_CODES: [(u32, u32); 21] = [
    (35, 1),
    (37, 1),
    (39, 1),
    (41, 1),
    (43, 2),
    (47, 2),
    (51, 3),
    (59, 3),
    (67, 4),
    (83, 4),
    (99, 5),
    (131, 7),
    (259, 8),
    (515, 9),
    (1027, 10),
    (2051, 11),
    (4099, 12),
    (8195, 13),
    (16387, 14),
    (32771, 15),
    (65539, 16),
];

fn ll_code(c: u8) -> Result<(u32, u32), ()> {
    if c < 16 { Ok((u32::from(c), 0)) } else { LL_CODES.get(usize::from(c) - 16).copied().ok_or(()) }
}

fn ml_code(c: u8) -> Result<(u32, u32), ()> {
    if c < 32 { Ok((u32::from(c) + 3, 0)) } else { ML_CODES.get(usize::from(c) - 32).copied().ok_or(()) }
}

// ---- Huffman --------------------------------------------------------------------

/// A Huffman decoding table, up to 11 bits.
struct Huffman {
    bits: u32,
    /// Symbol and code length for each `bits`-bit prefix.
    t: [(u8, u8); 2048],
}

impl Huffman {
    fn new() -> Self {
        Huffman { bits: 0, t: [(0, 0); 2048] }
    }

    /// Reads a tree description at the start of `src`; returns its length.
    fn read(&mut self, src: &[u8], fse: &mut Fse) -> Result<usize, ()> {
        let (&h, rest) = src.split_first().ok_or(())?;
        let mut w = [0u8; 256];
        let (n, used) = if h < 128 {
            // FSE-compressed weights, in `h` bytes.
            let body = rest.get(..usize::from(h)).ok_or(())?;
            let head = fse.read(body, 6, 255)?;
            let mut r = Backward::new(body.get(head..).ok_or(())?)?;
            let log = fse.log;
            let mut s1 = r.read(log) as usize;
            let mut s2 = r.read(log) as usize;
            let mut n = 0usize;
            loop {
                let e = fse.entry(s1);
                *w.get_mut(n).ok_or(())? = e.symbol;
                n += 1;
                s1 = usize::from(e.base) + r.read(u32::from(e.bits)) as usize;
                if r.overflow() {
                    *w.get_mut(n).ok_or(())? = fse.entry(s2).symbol;
                    n += 1;
                    break;
                }
                let e = fse.entry(s2);
                *w.get_mut(n).ok_or(())? = e.symbol;
                n += 1;
                s2 = usize::from(e.base) + r.read(u32::from(e.bits)) as usize;
                if r.overflow() {
                    *w.get_mut(n).ok_or(())? = fse.entry(s1).symbol;
                    n += 1;
                    break;
                }
            }
            (n, 1 + usize::from(h))
        } else {
            // Weights in 4 bits each.
            let n = usize::from(h) - 127;
            let body = rest.get(..n.div_ceil(2)).ok_or(())?;
            for (k, &b) in body.iter().enumerate() {
                if let Some(x) = w.get_mut(2 * k) {
                    *x = b >> 4;
                }
                if let Some(x) = w.get_mut(2 * k + 1) {
                    *x = b & 15;
                }
            }
            (n, 1 + body.len())
        };
        if n == 0 || n > 255 {
            return Err(());
        }
        // The last weight is what makes the total a power of two.
        let mut total = 0u32;
        for &x in w.get(..n).ok_or(())? {
            if x > 11 {
                return Err(());
            }
            if x > 0 {
                total += 1 << (x - 1);
            }
        }
        if total == 0 {
            return Err(());
        }
        let max = 32 - total.leading_zeros();
        let rest = (1u32 << max) - total;
        if !rest.is_power_of_two() || max > 11 {
            return Err(());
        }
        *w.get_mut(n).ok_or(())? = (rest.trailing_zeros() + 1) as u8;
        let symbols = n + 1;
        self.bits = max;
        // Codes in order of weight, then symbol; each weight w fills
        // 2^(w-1) entries of the table.
        let mut pos = 0usize;
        for weight in 1..=max {
            let len = (max + 1 - weight) as u8;
            let span = 1usize << (weight - 1);
            for (s, &x) in w.get(..symbols).ok_or(())?.iter().enumerate() {
                if u32::from(x) == weight {
                    for e in self.t.get_mut(pos..pos + span).ok_or(())? {
                        *e = (s as u8, len);
                    }
                    pos += span;
                }
            }
        }
        if pos != 1 << max {
            return Err(());
        }
        Ok(used)
    }

    /// Appends the `n` symbols of one stream to `out`.
    fn stream(&self, src: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), ()> {
        if self.bits == 0 {
            return Err(());
        }
        let mut r = Backward::new(src)?;
        for _ in 0..n {
            let (s, len) = self.t.get(r.peek(self.bits) as usize).copied().ok_or(())?;
            r.skip(u32::from(len));
            out.push(s);
        }
        if r.left != 0 {
            return Err(());
        }
        Ok(())
    }
}

// ---- xxHash64, for the content checksum -----------------------------------------

const P1: u64 = 0x9E37_79B1_85EB_CA87;
const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const P3: u64 = 0x1656_67B1_9E37_79F9;
const P4: u64 = 0x85EB_CA77_C2B2_AE63;
const P5: u64 = 0x27D4_EB2F_1656_67C5;

fn round(acc: u64, v: u64) -> u64 {
    acc.wrapping_add(v.wrapping_mul(P2)).rotate_left(31).wrapping_mul(P1)
}

fn merge(acc: u64, v: u64) -> u64 {
    (acc ^ round(0, v)).wrapping_mul(P1).wrapping_add(P4)
}

fn le64(b: &[u8]) -> u64 {
    b.get(..8).and_then(|x| x.try_into().ok()).map(u64::from_le_bytes).unwrap_or(0)
}

/// xxHash64 of `b`, seed 0.
fn xxh64(b: &[u8]) -> u64 {
    let mut rest = b;
    let mut h = if b.len() >= 32 {
        let mut v = [P1.wrapping_add(P2), P2, 0, 0u64.wrapping_sub(P1)];
        while rest.len() >= 32 {
            for (k, x) in v.iter_mut().enumerate() {
                *x = round(*x, le64(rest.get(8 * k..).unwrap_or_default()));
            }
            rest = rest.get(32..).unwrap_or_default();
        }
        let [a, b2, c, d] = v;
        let mut h = a
            .rotate_left(1)
            .wrapping_add(b2.rotate_left(7))
            .wrapping_add(c.rotate_left(12))
            .wrapping_add(d.rotate_left(18));
        for x in v {
            h = merge(h, x);
        }
        h
    } else {
        P5
    };
    h = h.wrapping_add(b.len() as u64);
    while rest.len() >= 8 {
        h = (h ^ round(0, le64(rest))).rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        rest = rest.get(8..).unwrap_or_default();
    }
    if rest.len() >= 4 {
        let v = rest.get(..4).and_then(|x| x.try_into().ok()).map(u32::from_le_bytes).unwrap_or(0);
        h = (h ^ u64::from(v).wrapping_mul(P1)).rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
        rest = rest.get(4..).unwrap_or_default();
    }
    for &x in rest {
        h = (h ^ u64::from(x).wrapping_mul(P5)).rotate_left(11).wrapping_mul(P1);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^ (h >> 32)
}

// ---- the reader ---------------------------------------------------------------

/// What a reader keeps between blocks and frames.
struct Tables {
    ll: Fse,
    of: Fse,
    ml: Fse,
    /// For reading Huffman weights.
    weights: Fse,
    huffman: Huffman,
}

/// A zstd reader, kept with a connection: its tables and literals buffer
/// are reused from one frame to the next.
#[derive(Default)]
pub struct Decoder {
    tables: Option<Box<Tables>>,
    literals: Vec<u8>,
}

impl std::fmt::Debug for Decoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("zstd::Decoder")
    }
}

/// The state of a frame being read.
struct Frame {
    /// Where the frame's output starts in `out`.
    start: usize,
    /// Where it must end.
    end: usize,
    rep: [usize; 3],
    /// Whether a Huffman tree and sequence tables have been read in this
    /// frame, for the modes that repeat them.
    huffman: bool,
    ll: bool,
    of: bool,
    ml: bool,
}

impl Decoder {
    /// A reader; its tables are made on its first frame.
    pub fn new() -> Self {
        Decoder::default()
    }

    /// Appends to `out` the `n` bytes `data` holds, as one or more zstd
    /// frames (skippable frames passed over). Any other length, a broken
    /// frame and a wrong checksum are refused, `out` left as it was.
    pub fn decompress(&mut self, data: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), Corrupt> {
        let start = out.len();
        let end = start.checked_add(n).ok_or(Corrupt)?;
        crate::buf::room(out, n);
        let tables = self.tables.get_or_insert_with(|| {
            Box::new(Tables {
                ll: Fse::new(),
                of: Fse::new(),
                ml: Fse::new(),
                weights: Fse::new(),
                huffman: Huffman::new(),
            })
        });
        let r = frames(tables, &mut self.literals, data, end, out);
        if self.literals.capacity() > BLOCK_MAX * 2 {
            self.literals = Vec::new();
        }
        match r {
            Ok(()) if out.len() == end => Ok(()),
            _ => {
                out.truncate(start);
                Err(Corrupt)
            }
        }
    }
}

/// A zstd frame that could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Corrupt;

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a corrupt zstd frame")
    }
}

impl std::error::Error for Corrupt {}

fn frames(t: &mut Tables, lit: &mut Vec<u8>, mut data: &[u8], end: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    if data.is_empty() {
        return Err(());
    }
    while !data.is_empty() {
        let magic = data.get(..4).and_then(|b| b.try_into().ok()).map(u32::from_le_bytes).ok_or(())?;
        if magic & 0xFFFF_FFF0 == 0x184D_2A50 {
            let len = data.get(4..8).and_then(|b| b.try_into().ok()).map(u32::from_le_bytes).ok_or(())?;
            data = data.get(8 + len as usize..).ok_or(())?;
            continue;
        }
        if magic != MAGIC {
            return Err(());
        }
        data = frame(t, lit, data.get(4..).ok_or(())?, end, out)?;
    }
    Ok(())
}

/// Reads one frame after its magic number; returns what follows it.
fn frame<'a>(t: &mut Tables, lit: &mut Vec<u8>, src: &'a [u8], end: usize, out: &mut Vec<u8>) -> Result<&'a [u8], ()> {
    let (&fhd, mut r) = src.split_first().ok_or(())?;
    if fhd & 0x08 != 0 {
        return Err(());
    }
    let single = fhd & 0x20 != 0;
    let checksum = fhd & 0x04 != 0;
    if !single {
        r = r.get(1..).ok_or(())?;
    }
    let did = match fhd & 3 {
        0 => 0,
        1 => 1,
        2 => 2,
        _ => 4,
    };
    let dict = r.get(..did).ok_or(())?;
    if dict.iter().any(|&b| b != 0) {
        return Err(());
    }
    r = r.get(did..).ok_or(())?;
    let fcs_len = match fhd >> 6 {
        0 if single => 1,
        0 => 0,
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let mut size = None;
    if fcs_len > 0 {
        let mut v = [0u8; 8];
        v.get_mut(..fcs_len).ok_or(())?.copy_from_slice(r.get(..fcs_len).ok_or(())?);
        let mut s = u64::from_le_bytes(v);
        if fcs_len == 2 {
            s += 256;
        }
        size = Some(s);
        r = r.get(fcs_len..).ok_or(())?;
    }
    let mut f = Frame { start: out.len(), end, rep: [1, 4, 8], huffman: false, ll: false, of: false, ml: false };
    if let Some(s) = size {
        // The frame may not claim more than is left to fill.
        let s = usize::try_from(s).map_err(|_| ())?;
        f.end = f.start.checked_add(s).ok_or(())?;
        if f.end > end {
            return Err(());
        }
    }
    loop {
        let h = match r.get(..3).ok_or(())? {
            &[a, b, c] => u32::from(a) | u32::from(b) << 8 | u32::from(c) << 16,
            _ => return Err(()),
        };
        r = r.get(3..).ok_or(())?;
        let last = h & 1 != 0;
        let size = (h >> 3) as usize;
        if size > BLOCK_MAX {
            return Err(());
        }
        match (h >> 1) & 3 {
            0 => {
                let b = r.get(..size).ok_or(())?;
                if size > f.end - out.len() {
                    return Err(());
                }
                out.extend_from_slice(b);
                r = r.get(size..).ok_or(())?;
            }
            1 => {
                let &b = r.first().ok_or(())?;
                if size > f.end - out.len() {
                    return Err(());
                }
                out.resize(out.len() + size, b);
                r = r.get(1..).ok_or(())?;
            }
            2 => {
                block(t, lit, &mut f, r.get(..size).ok_or(())?, out)?;
                r = r.get(size..).ok_or(())?;
            }
            _ => return Err(()),
        }
        if last {
            break;
        }
    }
    if size.is_some() && out.len() != f.end {
        return Err(());
    }
    if checksum {
        let want = r.get(..4).and_then(|b| b.try_into().ok()).map(u32::from_le_bytes).ok_or(())?;
        if xxh64(out.get(f.start..).ok_or(())?) as u32 != want {
            return Err(());
        }
        r = r.get(4..).ok_or(())?;
    }
    Ok(r)
}

/// Reads a compressed block.
fn block(t: &mut Tables, lit: &mut Vec<u8>, f: &mut Frame, src: &[u8], out: &mut Vec<u8>) -> Result<(), ()> {
    let used = literals(t, lit, f, src)?;
    let src = src.get(used..).ok_or(())?;
    sequences(t, lit, f, src, out)
}

/// Reads the literals section into `lit`; returns its length.
fn literals(t: &mut Tables, lit: &mut Vec<u8>, f: &mut Frame, src: &[u8]) -> Result<usize, ()> {
    let &b0 = src.first().ok_or(())?;
    let kind = b0 & 3;
    let sf = (b0 >> 2) & 3;
    let byte = |k: usize| src.get(k).copied().map(u32::from).ok_or(());
    lit.clear();
    if kind < 2 {
        let (regen, head) = match sf {
            0 | 2 => (u32::from(b0 >> 3), 1),
            1 => (u32::from(b0 >> 4) | byte(1)? << 4, 2),
            _ => (u32::from(b0 >> 4) | byte(1)? << 4 | byte(2)? << 12, 3),
        };
        let regen = regen as usize;
        if regen > BLOCK_MAX {
            return Err(());
        }
        if kind == 0 {
            lit.extend_from_slice(src.get(head..head + regen).ok_or(())?);
            return Ok(head + regen);
        }
        lit.resize(regen, byte(head)? as u8);
        return Ok(head + 1);
    }
    let (regen, size, head, streams) = match sf {
        0 | 1 => {
            let v = u32::from(b0) | byte(1)? << 8 | byte(2)? << 16;
            ((v >> 4) & 0x3FF, (v >> 14) & 0x3FF, 3, if sf == 0 { 1 } else { 4 })
        }
        2 => {
            let v = u32::from(b0) | byte(1)? << 8 | byte(2)? << 16 | byte(3)? << 24;
            ((v >> 4) & 0x3FFF, v >> 18, 4, 4)
        }
        _ => {
            let v = u64::from(b0)
                | u64::from(byte(1)?) << 8
                | u64::from(byte(2)?) << 16
                | u64::from(byte(3)?) << 24
                | u64::from(byte(4)?) << 32;
            (((v >> 4) & 0x3FFFF) as u32, ((v >> 22) & 0x3FFFF) as u32, 5, 4)
        }
    };
    let (regen, size) = (regen as usize, size as usize);
    if regen > BLOCK_MAX {
        return Err(());
    }
    let mut body = src.get(head..head + size).ok_or(())?;
    if kind == 2 {
        let used = t.huffman.read(body, &mut t.weights)?;
        body = body.get(used..).ok_or(())?;
        f.huffman = true;
    } else if !f.huffman {
        return Err(());
    }
    lit.reserve(regen);
    if streams == 1 {
        t.huffman.stream(body, regen, lit)?;
    } else {
        let j = |k: usize| body.get(k..k + 2).and_then(|b| b.try_into().ok()).map(u16::from_le_bytes).ok_or(());
        let (a, b, c) = (usize::from(j(0)?), usize::from(j(2)?), usize::from(j(4)?));
        let rest = body.get(6..).ok_or(())?;
        let d = rest.len().checked_sub(a + b + c).ok_or(())?;
        let each = regen.div_ceil(4);
        let last = regen.checked_sub(3 * each).ok_or(())?;
        let mut at = 0;
        for (len, n) in [(a, each), (b, each), (c, each), (d, last)] {
            t.huffman.stream(rest.get(at..at + len).ok_or(())?, n, lit)?;
            at += len;
        }
    }
    Ok(head + size)
}

/// What the format says of one of the three sequence tables.
struct Spec {
    default: &'static [i16],
    default_log: u32,
    max_log: u32,
    max_symbol: usize,
}

const LL: Spec = Spec { default: &LL_DEFAULT, default_log: 6, max_log: 9, max_symbol: 35 };
const OF: Spec = Spec { default: &OF_DEFAULT, default_log: 5, max_log: 8, max_symbol: 31 };
const ML: Spec = Spec { default: &ML_DEFAULT, default_log: 6, max_log: 9, max_symbol: 52 };

/// Reads one table of the sequences section for `mode`; returns its length.
fn seq_table(fse: &mut Fse, seen: &mut bool, mode: u8, src: &[u8], spec: &Spec) -> Result<usize, ()> {
    let Spec { default, default_log, max_log, max_symbol } = *spec;
    let used = match mode {
        0 => {
            fse.build(default_log, default)?;
            0
        }
        1 => {
            let &s = src.first().ok_or(())?;
            if usize::from(s) > max_symbol {
                return Err(());
            }
            fse.rle(s);
            1
        }
        2 => fse.read(src, max_log, max_symbol)?,
        _ => {
            if !*seen {
                return Err(());
            }
            0
        }
    };
    *seen = true;
    Ok(used)
}

/// Reads the sequences section and writes the block's output.
fn sequences(t: &mut Tables, lit: &[u8], f: &mut Frame, src: &[u8], out: &mut Vec<u8>) -> Result<(), ()> {
    let &b0 = src.first().ok_or(())?;
    let byte = |k: usize| src.get(k).copied().map(usize::from).ok_or(());
    let (count, mut at) = match b0 {
        0 => (0, 1),
        1..=127 => (usize::from(b0), 1),
        128..=254 => (((usize::from(b0) - 128) << 8) + byte(1)?, 2),
        255 => (byte(1)? + (byte(2)? << 8) + 0x7F00, 3),
    };
    if count == 0 {
        if lit.len() > f.end - out.len() {
            return Err(());
        }
        out.extend_from_slice(lit);
        return Ok(());
    }
    let modes = byte(at)? as u8;
    at += 1;
    if modes & 3 != 0 {
        return Err(());
    }
    at += seq_table(&mut t.ll, &mut f.ll, modes >> 6, src.get(at..).ok_or(())?, &LL)?;
    at += seq_table(&mut t.of, &mut f.of, (modes >> 4) & 3, src.get(at..).ok_or(())?, &OF)?;
    at += seq_table(&mut t.ml, &mut f.ml, (modes >> 2) & 3, src.get(at..).ok_or(())?, &ML)?;
    let mut r = Backward::new(src.get(at..).ok_or(())?)?;
    let mut ll_state = r.read(t.ll.log) as usize;
    let mut of_state = r.read(t.of.log) as usize;
    let mut ml_state = r.read(t.ml.log) as usize;
    let mut lit_at = 0usize;
    for k in 0..count {
        let lle = t.ll.entry(ll_state);
        let ofe = t.of.entry(of_state);
        let mle = t.ml.entry(ml_state);
        let of_code = u32::from(ofe.symbol);
        if of_code > 31 {
            return Err(());
        }
        let of_value = (1u64 << of_code) + r.read(of_code);
        let (ml_base, ml_bits) = ml_code(mle.symbol)?;
        let ml = (ml_base as usize) + r.read(ml_bits) as usize;
        let (ll_base, ll_bits) = ll_code(lle.symbol)?;
        let ll = (ll_base as usize) + r.read(ll_bits) as usize;
        let offset = if of_value > 3 {
            let o = usize::try_from(of_value - 3).map_err(|_| ())?;
            f.rep = [o, f.rep[0], f.rep[1]];
            o
        } else {
            let idx = of_value as usize - 1 + usize::from(ll == 0);
            match idx {
                0 => f.rep[0],
                1 => {
                    let o = f.rep[1];
                    f.rep = [o, f.rep[0], f.rep[2]];
                    o
                }
                2 => {
                    let o = f.rep[2];
                    f.rep = [o, f.rep[0], f.rep[1]];
                    o
                }
                _ => {
                    let o = f.rep[0].checked_sub(1).ok_or(())?;
                    if o == 0 {
                        return Err(());
                    }
                    f.rep = [o, f.rep[0], f.rep[1]];
                    o
                }
            }
        };
        if k + 1 < count {
            ll_state = usize::from(lle.base) + r.read(u32::from(lle.bits)) as usize;
            ml_state = usize::from(mle.base) + r.read(u32::from(mle.bits)) as usize;
            of_state = usize::from(ofe.base) + r.read(u32::from(ofe.bits)) as usize;
        }
        if r.overflow() {
            return Err(());
        }
        // The literals, then the match.
        let l = lit.get(lit_at..lit_at.checked_add(ll).ok_or(())?).ok_or(())?;
        if ll.checked_add(ml).ok_or(())? > f.end - out.len() {
            return Err(());
        }
        out.extend_from_slice(l);
        lit_at += ll;
        let have = out.len() - f.start;
        if offset == 0 || offset > have {
            return Err(());
        }
        let from = out.len() - offset;
        if offset >= ml {
            out.extend_from_within(from..from + ml);
        } else {
            for i in 0..ml {
                let b = out.get(from + i).copied().ok_or(())?;
                out.push(b);
            }
        }
    }
    if r.left != 0 {
        return Err(());
    }
    let tail = lit.get(lit_at..).ok_or(())?;
    if tail.len() > f.end - out.len() {
        return Err(());
    }
    out.extend_from_slice(tail);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_frames_read_back() {
        let mut d = Decoder::new();
        for n in [0usize, 1, 255, 256, 300, 65791, 65792, 200_000, 300_000] {
            let data: Vec<u8> = (0..n).map(|i| (i * 7 % 251) as u8).collect();
            let mut z = Vec::new();
            store(&data, &mut z);
            let mut out = vec![9];
            d.decompress(&z, n, &mut out).map_err(|_| n).unwrap();
            assert_eq!(out.get(1..).unwrap(), &data[..], "{n}");
            // A wrong length is refused, and nothing is left behind.
            let mut out = Vec::new();
            assert!(d.decompress(&z, n + 1, &mut out).is_err());
            assert!(out.is_empty());
        }
    }

    #[test]
    fn xxh64_matches() {
        // Reference values of XXH64 with seed 0.
        assert_eq!(xxh64(b""), 0xEF46_DB37_51D8_E999);
        assert_eq!(xxh64(b"a"), 0xD24E_C4F1_A98C_6E5B);
        assert_eq!(xxh64(b"abc"), 0x44BC_2CF5_AD77_0999);
        assert_eq!(xxh64(b"Nobody inspects the spammish repetition"), 0xFBCE_A83C_8A37_8BF1);
    }

    #[test]
    fn compressed_frames_read() {
        // "hello hello hello hello\n" compressed by zstd, level 3, with a
        // checksum.
        let z = [
            0x28, 0xb5, 0x2f, 0xfd, 0x24, 0x18, 0x6d, 0x00, 0x00, 0x38, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x20, 0x0a, 0x01,
            0x00, 0x99, 0x4b, 0x11, 0xa8, 0x7c, 0x2e, 0xa8,
        ];
        let mut out = Vec::new();
        let mut d = Decoder::new();
        d.decompress(&z, 24, &mut out).unwrap();
        assert_eq!(out, b"hello hello hello hello\n");
        // A changed checksum is refused.
        let mut bad = z;
        bad[25] ^= 1;
        assert!(d.decompress(&bad, 24, &mut Vec::new()).is_err());
    }

    /// Frames the reference zstd wrote, at levels -5 to 19, with and
    /// without a checksum and a content size, read back.
    #[test]
    fn reference_corpus() {
        let z = include_bytes!("../tests/data/corpus.zst.bin");
        let raw = include_bytes!("../tests/data/corpus.raw.zlib");
        let n = u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize;
        let mut blob = Vec::new();
        crate::zlib::inflate(&raw[4..], n, &mut blob).unwrap();
        let (mut zs, mut rs) = (&z[..], &blob[..]);
        let mut d = Decoder::new();
        let mut count = 0;
        while !zs.is_empty() {
            let len = u32::from_le_bytes(zs[..4].try_into().unwrap()) as usize;
            let zlen = u32::from_le_bytes(zs[4..8].try_into().unwrap()) as usize;
            let frame = &zs[8..8 + zlen];
            zs = &zs[8 + zlen..];
            let rlen = u32::from_le_bytes(rs[..4].try_into().unwrap()) as usize;
            assert_eq!(rlen, len);
            let want = &rs[4..4 + len];
            rs = &rs[4 + len..];
            let mut out = vec![7u8; 3];
            d.decompress(frame, len, &mut out).unwrap_or_else(|_| panic!("case {count}, {len} bytes"));
            assert!(&out[3..] == want, "case {count}");
            count += 1;
        }
        assert_eq!(count, 60);
        let huff = include_bytes!("../tests/data/huff.zst");
        let mut out = Vec::new();
        d.decompress(huff, 4100, &mut out).unwrap();
        assert_eq!(&out[..], &include_bytes!("../tests/data/huff.raw")[..]);
    }

    #[test]
    fn broken_frames_are_errors() {
        let mut d = Decoder::new();
        let samples: [&[u8]; 3] = [
            include_bytes!("../tests/data/small.zst"),
            include_bytes!("../tests/data/big.zst"),
            include_bytes!("../tests/data/huff.zst"),
        ];
        let cases: usize = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(3000);
        let mut seed = 1u64;
        for z in samples {
            for _ in 0..cases {
                let mut b = z.to_vec();
                for _ in 0..3 {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    let i = (seed % b.len() as u64) as usize;
                    if let Some(x) = b.get_mut(i) {
                        *x ^= (seed >> 32) as u8 | 1;
                    }
                }
                if seed.is_multiple_of(4) {
                    b.truncate((seed >> 40) as usize % (b.len() + 1));
                }
                let mut out = Vec::new();
                let _ = d.decompress(&b, 4100, &mut out);
                assert!(out.len() <= 4100);
            }
        }
    }
}
