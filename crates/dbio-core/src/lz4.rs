//! The LZ4 block format: sequences of literals and matches, with no frame
//! around them, as Trino's spooled segments and ClickHouse's frames hold.

/// An LZ4 block that could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Corrupt;

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a corrupt LZ4 block")
    }
}

impl std::error::Error for Corrupt {}

/// Decodes `src` into `dst`, which must be exactly as long as the block
/// decodes to. Every length and offset is checked: a broken block is an
/// error, never a read or write out of bounds.
///
/// # Errors
///
/// [`Corrupt`] when the block is broken or decodes to another length.
pub fn decode(dst: &mut [u8], src: &[u8]) -> Result<(), Corrupt> {
    let mut d = 0usize;
    let mut i = 0usize;
    while i < src.len() {
        let token = *src.get(i).ok_or(Corrupt)?;
        i += 1;
        let mut lit = (token >> 4) as usize;
        if lit == 15 {
            loop {
                let c = *src.get(i).ok_or(Corrupt)?;
                i += 1;
                lit += c as usize;
                if c != 255 {
                    break;
                }
            }
        }
        let from = src.get(i..i.checked_add(lit).ok_or(Corrupt)?).ok_or(Corrupt)?;
        dst.get_mut(d..d + lit).ok_or(Corrupt)?.copy_from_slice(from);
        d += lit;
        i += lit;
        if i == src.len() {
            break; // the last sequence has literals only
        }
        let off = match src.get(i..i + 2) {
            Some(&[a, b]) => u16::from_le_bytes([a, b]) as usize,
            _ => return Err(Corrupt),
        };
        i += 2;
        let mut ml = (token & 15) as usize;
        if ml == 15 {
            loop {
                let c = *src.get(i).ok_or(Corrupt)?;
                i += 1;
                ml += c as usize;
                if c != 255 {
                    break;
                }
            }
        }
        ml += 4;
        if off == 0 || off > d || ml > dst.len() - d {
            return Err(Corrupt);
        }
        let start = d - off;
        if off >= ml {
            dst.copy_within(start..start + ml, d);
        } else {
            // Overlapping: a run that repeats the last `off` bytes.
            for k in 0..ml {
                let b = *dst.get(start + k).ok_or(Corrupt)?;
                *dst.get_mut(d + k).ok_or(Corrupt)? = b;
            }
        }
        d += ml;
    }
    if d == dst.len() { Ok(()) } else { Err(Corrupt) }
}

/// The size of the match finder's hash table.
pub const TABLE: usize = 1 << HASH_LOG;
const HASH_LOG: u32 = 14;
const MIN_MATCH: usize = 4;
/// The last bytes of a block are always literals.
const LAST_LITS: usize = 5;
/// No match starts closer to the end than this.
const MATCH_STOP: usize = 12;
const MAX_OFFSET: usize = 65535;

#[inline(always)]
fn word(s: &[u8], i: usize) -> u32 {
    match s.get(i..i + 4) {
        Some(&[a, b, c, d]) => u32::from_le_bytes([a, b, c, d]),
        _ => 0,
    }
}

/// Appends the LZ4 block of `src` to `dst`: a greedy match finder over a
/// hash table of 4-byte sequences, as LZ4's fast mode is. `table` is
/// scratch of [`TABLE`] entries, kept by the caller so nothing is
/// allocated.
pub fn encode(dst: &mut Vec<u8>, src: &[u8], table: &mut [u32]) {
    let n = src.len();
    let mut anchor = 0;
    if n > MATCH_STOP {
        table.fill(0);
        let limit = n - MATCH_STOP;
        let mut i = 0;
        while i < limit {
            let seq = word(src, i);
            let h = (seq.wrapping_mul(2_654_435_761) >> (32 - HASH_LOG)) as usize;
            let Some(slot) = table.get_mut(h) else {
                return sequence(dst, src.get(anchor..).unwrap_or_default(), 0, 0);
            };
            let r = *slot as usize;
            *slot = (i + 1) as u32;
            if r == 0 || i - (r - 1) > MAX_OFFSET || word(src, r - 1) != seq {
                i += 1;
                continue;
            }
            let mut rf = r - 1;
            // Back over what precedes both, then on as far as they agree.
            while i > anchor && rf > 0 && src.get(i - 1) == src.get(rf - 1) {
                i -= 1;
                rf -= 1;
            }
            let mut ml = MIN_MATCH;
            while i + ml < n - LAST_LITS && src.get(i + ml) == src.get(rf + ml) {
                ml += 1;
            }
            sequence(dst, src.get(anchor..i).unwrap_or_default(), i - rf, ml);
            i += ml;
            anchor = i;
        }
    }
    sequence(dst, src.get(anchor..).unwrap_or_default(), 0, 0);
}

/// Appends literals and a match; a match length of 0 is the last
/// sequence, which has none.
fn sequence(dst: &mut Vec<u8>, lits: &[u8], off: usize, ml: usize) {
    let mut token = (lits.len().min(15) as u8) << 4;
    if ml > 0 {
        token |= (ml - MIN_MATCH).min(15) as u8;
    }
    dst.push(token);
    if lits.len() >= 15 {
        length(dst, lits.len() - 15);
    }
    dst.extend_from_slice(lits);
    if ml == 0 {
        return;
    }
    dst.extend_from_slice(&(off as u16).to_le_bytes());
    if ml - MIN_MATCH >= 15 {
        length(dst, ml - MIN_MATCH - 15);
    }
}

fn length(dst: &mut Vec<u8>, mut n: usize) {
    while n >= 255 {
        dst.push(255);
        n -= 255;
    }
    dst.push(n as u8);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let mut x = 1u32;
        let random: Vec<u8> = (0..100_000)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x as u8
            })
            .collect();
        let words = b"the quick brown fox jumps over the lazy dog ".repeat(3000);
        let mut mixed = words[..1000].to_vec();
        mixed.extend_from_slice(&random[..5000]);
        let mut table = vec![0u32; TABLE];
        for src in [&[][..], &[1], b"short", &[0; 100_000], &random, &words, &mixed] {
            let mut enc = Vec::new();
            encode(&mut enc, src, &mut table);
            assert!(enc.len() <= src.len() + src.len() / 255 + 16);
            let mut dec = vec![0; src.len()];
            decode(&mut dec, &enc).unwrap();
            assert_eq!(&dec, src);
        }
        let mut enc = Vec::new();
        encode(&mut enc, &words, &mut table);
        assert!(enc.len() < words.len() / 10);
    }

    #[test]
    fn broken_blocks_are_errors() {
        let mut table = vec![0u32; TABLE];
        let mut enc = Vec::new();
        encode(&mut enc, &b"hello hello hello hello hello".repeat(4), &mut table);
        for cut in 0..enc.len() {
            for n in [0, 1, 50, 116, 117, 500] {
                let _ = decode(&mut vec![0; n], &enc[..cut]);
                let mut bad = enc.clone();
                bad[cut] ^= 0xff;
                let _ = decode(&mut vec![0; n], &bad);
            }
        }
    }
}
