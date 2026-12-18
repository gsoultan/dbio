//! CityHash128 as of CityHash 1.0.2, the version ClickHouse checksums its
//! compressed frames with. Later versions of CityHash give other hashes.

const K0: u64 = 0xc3a5_c85c_97cb_3127;
const K1: u64 = 0xb492_b66f_be98_f273;
const K2: u64 = 0x9ae1_6a3b_2f90_404f;
const K3: u64 = 0xc949_d7c7_509e_6557;

/// Eight bytes at `i`, little-endian; reads past the end are zero, which
/// the callers' lengths never ask for.
#[inline(always)]
fn fetch64(s: &[u8], i: usize) -> u64 {
    let mut a = [0u8; 8];
    if let Some(b) = s.get(i..i.wrapping_add(8)) {
        a.copy_from_slice(b);
    }
    u64::from_le_bytes(a)
}

#[inline(always)]
fn fetch32(s: &[u8], i: usize) -> u64 {
    let mut a = [0u8; 4];
    if let Some(b) = s.get(i..i.wrapping_add(4)) {
        a.copy_from_slice(b);
    }
    u32::from_le_bytes(a) as u64
}

#[inline(always)]
fn byte(s: &[u8], i: usize) -> u64 {
    s.get(i).copied().unwrap_or(0) as u64
}

#[inline(always)]
fn rotate(v: u64, shift: u32) -> u64 {
    if shift == 0 { v } else { v.rotate_right(shift) }
}

#[inline(always)]
fn shift_mix(v: u64) -> u64 {
    v ^ (v >> 47)
}

#[inline(always)]
fn hash_len16(u: u64, v: u64) -> u64 {
    const MUL: u64 = 0x9ddf_ea08_eb38_2d69;
    let mut a = (u ^ v).wrapping_mul(MUL);
    a ^= a >> 47;
    let mut b = (v ^ a).wrapping_mul(MUL);
    b ^= b >> 47;
    b.wrapping_mul(MUL)
}

fn hash_len0to16(s: &[u8]) -> u64 {
    let n = s.len();
    let len = n as u64;
    if n > 8 {
        let a = fetch64(s, 0);
        let b = fetch64(s, n - 8);
        return hash_len16(a, b.wrapping_add(len).rotate_right((n % 64) as u32)) ^ b;
    }
    if n >= 4 {
        let a = fetch32(s, 0);
        return hash_len16(len.wrapping_add(a << 3), fetch32(s, n - 4));
    }
    if n > 0 {
        let a = byte(s, 0);
        let b = byte(s, n >> 1);
        let c = byte(s, n - 1);
        let y = a.wrapping_add(b << 8);
        let z = len.wrapping_add(c << 2);
        return shift_mix(y.wrapping_mul(K2) ^ z.wrapping_mul(K3)).wrapping_mul(K2);
    }
    K2
}

fn city_murmur(s: &[u8], seed: (u64, u64)) -> (u64, u64) {
    let n = s.len();
    let (mut a, mut b) = seed;
    let (mut c, mut d);
    if n <= 16 {
        a = shift_mix(a.wrapping_mul(K1)).wrapping_mul(K1);
        c = b.wrapping_mul(K1).wrapping_add(hash_len0to16(s));
        d = if n >= 8 { shift_mix(a.wrapping_add(fetch64(s, 0))) } else { shift_mix(a.wrapping_add(c)) };
    } else {
        c = hash_len16(fetch64(s, n - 8).wrapping_add(K1), a);
        d = hash_len16(b.wrapping_add(n as u64), c.wrapping_add(fetch64(s, n - 16)));
        a = a.wrapping_add(d);
        let mut p = 0;
        let mut l = n as i64 - 16;
        loop {
            a ^= shift_mix(fetch64(s, p).wrapping_mul(K1)).wrapping_mul(K1);
            a = a.wrapping_mul(K1);
            b ^= a;
            c ^= shift_mix(fetch64(s, p + 8).wrapping_mul(K1)).wrapping_mul(K1);
            c = c.wrapping_mul(K1);
            d ^= c;
            p += 16;
            l -= 16;
            if l <= 0 {
                break;
            }
        }
    }
    a = hash_len16(a, c);
    b = hash_len16(d, b);
    (a ^ b, hash_len16(b, a))
}

#[inline(always)]
fn weak32(s: &[u8], p: usize, mut a: u64, mut b: u64) -> (u64, u64) {
    let (w, x, y, z) = (fetch64(s, p), fetch64(s, p + 8), fetch64(s, p + 16), fetch64(s, p + 24));
    a = a.wrapping_add(w);
    b = rotate(b.wrapping_add(a).wrapping_add(z), 21);
    let c = a;
    a = a.wrapping_add(x).wrapping_add(y);
    b = b.wrapping_add(rotate(a, 44));
    (a.wrapping_add(z), b.wrapping_add(c))
}

fn hash128_with_seed(s: &[u8], seed: (u64, u64)) -> (u64, u64) {
    if s.len() < 128 {
        return city_murmur(s, seed);
    }
    let mut n = s.len();
    let mut p = 0;
    let (mut x, mut y) = seed;
    let mut z = (n as u64).wrapping_mul(K1);
    let mut v0 = rotate(y ^ K1, 49).wrapping_mul(K1).wrapping_add(fetch64(s, 0));
    let mut v1 = rotate(v0, 42).wrapping_mul(K1).wrapping_add(fetch64(s, 8));
    let mut w0 = rotate(y.wrapping_add(z), 35).wrapping_mul(K1).wrapping_add(x);
    let mut w1 = rotate(x.wrapping_add(fetch64(s, 88)), 53).wrapping_mul(K1);
    loop {
        for _ in 0..2 {
            x = rotate(x.wrapping_add(y).wrapping_add(v0).wrapping_add(fetch64(s, p + 16)), 37).wrapping_mul(K1);
            y = rotate(y.wrapping_add(v1).wrapping_add(fetch64(s, p + 48)), 42).wrapping_mul(K1);
            x ^= w1;
            y ^= v0;
            z = rotate(z ^ w0, 33);
            (v0, v1) = weak32(s, p, v1.wrapping_mul(K1), x.wrapping_add(w0));
            (w0, w1) = weak32(s, p + 32, z.wrapping_add(w1), y);
            std::mem::swap(&mut z, &mut x);
            p += 64;
        }
        n -= 128;
        if n < 128 {
            break;
        }
    }
    y = y.wrapping_add(rotate(w0, 37).wrapping_mul(K0)).wrapping_add(z);
    x = x.wrapping_add(rotate(v0.wrapping_add(z), 49).wrapping_mul(K0));
    let mut done = 0;
    while done < n {
        done += 32;
        y = rotate(y.wrapping_sub(x), 42).wrapping_mul(K0).wrapping_add(v1);
        w0 = w0.wrapping_add(fetch64(s, p + n - done + 16));
        x = rotate(x, 49).wrapping_mul(K0).wrapping_add(w0);
        w0 = w0.wrapping_add(v0);
        (v0, v1) = weak32(s, p + n - done, v0, v1);
    }
    x = hash_len16(x, v0);
    y = hash_len16(y, w0);
    (hash_len16(x.wrapping_add(v1), w1).wrapping_add(y), hash_len16(x.wrapping_add(w1), y.wrapping_add(v1)))
}

/// CityHash128 of `s`: the low half, then the high, as ClickHouse writes
/// them.
pub(crate) fn hash128(s: &[u8]) -> (u64, u64) {
    let n = s.len();
    if n >= 16 {
        hash128_with_seed(s.get(16..).unwrap_or_default(), (fetch64(s, 0) ^ K3, fetch64(s, 8)))
    } else if n >= 8 {
        hash128_with_seed(&[], (fetch64(s, 0) ^ (n as u64).wrapping_mul(K0), fetch64(s, n - 8) ^ K1))
    } else {
        hash128_with_seed(s, (K0, K1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    /// Frames ClickHouse compressed: each is its checksum, then what the
    /// checksum covers, short and long, to cover every path.
    #[test]
    fn clickhouse_frames() {
        for frame in [
            "a2b32a54d93184a1b8d5110d4ec1e0cb82150000000b000000b0010101310555496e743801",
            "c5e153f337c398c0632dd21368205fbc82bf00000050010000f3020128066e756d6265720655496e743634000100130108001302080013030800130408001305080013060800130708001308080013090800130a0800130b0800130c0800130d0800130e0800130f080013100800131108001312080013130800131408001315080013160800131708001318080013190800131a0800131b0800131c0800131d0800131e0800131f080013200800132108001322080013230800132408001325080013260800802700000000000000",
        ] {
            let b = unhex(frame);
            let (lo, hi) = hash128(&b[16..]);
            assert_eq!(lo, u64::from_le_bytes(b[..8].try_into().unwrap()));
            assert_eq!(hi, u64::from_le_bytes(b[8..16].try_into().unwrap()));
        }
        for n in 0..300 {
            let _ = hash128(&vec![7u8; n]);
        }
    }
}
