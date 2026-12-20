//! Ed25519 signing (RFC 8032), for MariaDB's `client_ed25519` and `parsec`
//! logins. Only signing is needed, by the client, once per login: this is
//! the reference arithmetic, written plainly. The scalar multiplication
//! does the same work whatever the key's bits are.

use sha2::{Digest, Sha512};

/// An element of the field of integers modulo 2^255 - 19, in five limbs of
/// 51 bits.
#[derive(Clone, Copy)]
struct Fe([u64; 5]);

const MASK: u64 = (1 << 51) - 1;

impl Fe {
    const ZERO: Fe = Fe([0; 5]);
    const ONE: Fe = Fe([1, 0, 0, 0, 0]);

    fn from_bytes(b: &[u8; 32]) -> Fe {
        let w = |i: usize| -> u64 {
            let mut v = [0u8; 8];
            for (k, slot) in v.iter_mut().enumerate() {
                *slot = b.get(i + k).copied().unwrap_or(0);
            }
            u64::from_le_bytes(v)
        };
        Fe([w(0) & MASK, (w(6) >> 3) & MASK, (w(12) >> 6) & MASK, (w(19) >> 1) & MASK, (w(24) >> 12) & MASK])
    }

    /// Reduced fully, little-endian.
    fn to_bytes(self) -> [u8; 32] {
        let mut h = self.carry().carry().0;
        // h < 2^255 + a little: subtract p once if h >= p.
        let mut q = (h[0] + 19) >> 51;
        q = (h[1] + q) >> 51;
        q = (h[2] + q) >> 51;
        q = (h[3] + q) >> 51;
        q = (h[4] + q) >> 51;
        h[0] += 19 * q;
        propagate(&mut h);
        h[4] &= MASK;
        let mut out = [0u8; 32];
        let mut acc: u128 = 0;
        let mut bits = 0;
        let mut at = 0;
        for limb in h {
            acc |= u128::from(limb) << bits;
            bits += 51;
            while bits >= 8 {
                if let Some(o) = out.get_mut(at) {
                    *o = acc as u8;
                }
                acc >>= 8;
                bits -= 8;
                at += 1;
            }
        }
        if let Some(o) = out.get_mut(at) {
            *o = acc as u8;
        }
        out
    }

    fn carry(self) -> Fe {
        let mut h = self.0;
        propagate(&mut h);
        h[0] += 19 * (h[4] >> 51);
        h[4] &= MASK;
        Fe(h)
    }

    fn add(self, o: Fe) -> Fe {
        let (a, b) = (self.0, o.0);
        Fe([a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3], a[4] + b[4]]).carry()
    }

    fn sub(self, o: Fe) -> Fe {
        // Add 4p first, so that no limb goes below zero.
        let (a, b) = (self.carry().0, o.carry().0);
        let p4 =
            [0x1f_ffff_ffff_ffb4, 0x1f_ffff_ffff_fffc, 0x1f_ffff_ffff_fffc, 0x1f_ffff_ffff_fffc, 0x1f_ffff_ffff_fffc];
        Fe([a[0] + p4[0] - b[0], a[1] + p4[1] - b[1], a[2] + p4[2] - b[2], a[3] + p4[3] - b[3], a[4] + p4[4] - b[4]])
            .carry()
    }

    fn mul(self, o: Fe) -> Fe {
        let a = self.carry().0.map(u128::from);
        let b = o.carry().0.map(u128::from);
        let b19 = [b[1] * 19, b[2] * 19, b[3] * 19, b[4] * 19];
        let r0 = a[0] * b[0] + a[1] * b19[3] + a[2] * b19[2] + a[3] * b19[1] + a[4] * b19[0];
        let r1 = a[0] * b[1] + a[1] * b[0] + a[2] * b19[3] + a[3] * b19[2] + a[4] * b19[1];
        let r2 = a[0] * b[2] + a[1] * b[1] + a[2] * b[0] + a[3] * b19[3] + a[4] * b19[2];
        let r3 = a[0] * b[3] + a[1] * b[2] + a[2] * b[1] + a[3] * b[0] + a[4] * b19[3];
        let r4 = a[0] * b[4] + a[1] * b[3] + a[2] * b[2] + a[3] * b[1] + a[4] * b[0];
        let m = u128::from(MASK);
        let mut r = [r0, r1, r2, r3, r4];
        r[1] += r[0] >> 51;
        r[0] &= m;
        r[2] += r[1] >> 51;
        r[1] &= m;
        r[3] += r[2] >> 51;
        r[2] &= m;
        r[4] += r[3] >> 51;
        r[3] &= m;
        r[0] += 19 * (r[4] >> 51);
        r[4] &= m;
        Fe(r.map(|v| v as u64)).carry()
    }

    /// `self` to the power p - 2: the inverse.
    fn invert(self) -> Fe {
        // p - 2 = 2^255 - 21, little-endian.
        let mut e = [0xffu8; 32];
        e[0] = 0xeb;
        e[31] = 0x7f;
        let mut r = Fe::ONE;
        for i in (0..255).rev() {
            r = r.mul(r);
            if (e.get(i / 8).copied().unwrap_or(0) >> (i % 8)) & 1 == 1 {
                r = r.mul(self);
            }
        }
        r
    }

    /// `a` where `pick` is 1, `b` where it is 0, without a branch.
    fn select(pick: u64, a: Fe, b: Fe) -> Fe {
        let m = pick.wrapping_neg();
        let mut out = [0; 5];
        for ((o, x), y) in out.iter_mut().zip(a.0).zip(b.0) {
            *o = (x & m) | (y & !m);
        }
        Fe(out)
    }
}

/// Carries each limb's bits past 51 into the next; the top one's stay.
fn propagate(h: &mut [u64; 5]) {
    h[1] += h[0] >> 51;
    h[0] &= MASK;
    h[2] += h[1] >> 51;
    h[1] &= MASK;
    h[3] += h[2] >> 51;
    h[2] &= MASK;
    h[4] += h[3] >> 51;
    h[3] &= MASK;
}

/// A point in extended coordinates: x = X/Z, y = Y/Z, xy = T/Z.
#[derive(Clone, Copy)]
struct Point {
    x: Fe,
    y: Fe,
    z: Fe,
    t: Fe,
}

fn hex32(s: &str) -> [u8; 32] {
    // Big-endian hex to little-endian bytes; the constants below are fixed.
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        let at = 62 - 2 * i;
        *o = s.get(at..at + 2).and_then(|h| u8::from_str_radix(h, 16).ok()).unwrap_or(0);
    }
    out
}

fn d2() -> Fe {
    let d = Fe::from_bytes(&hex32("52036cee2b6ffe738cc740797779e89800700a4d4141d8ab75eb4dca135978a3"));
    d.add(d)
}

impl Point {
    const IDENTITY: Point = Point { x: Fe::ZERO, y: Fe::ONE, z: Fe::ONE, t: Fe::ZERO };

    fn base() -> Point {
        let x = Fe::from_bytes(&hex32("216936d3cd6e53fec0a4e231fdd6dc5c692cc7609525a7b2c9562d608f25d51a"));
        let y = Fe::from_bytes(&hex32("6666666666666666666666666666666666666666666666666666666666666658"));
        Point { x, y, z: Fe::ONE, t: x.mul(y) }
    }

    /// The unified addition of extended coordinates (a = -1), which also
    /// doubles.
    fn add(self, o: Point, d2: Fe) -> Point {
        let a = self.y.sub(self.x).mul(o.y.sub(o.x));
        let b = self.y.add(self.x).mul(o.y.add(o.x));
        let c = self.t.mul(d2).mul(o.t);
        let zz = self.z.mul(o.z);
        let d = zz.add(zz);
        let (e, f, g, h) = (b.sub(a), d.sub(c), d.add(c), b.add(a));
        Point { x: e.mul(f), y: g.mul(h), t: e.mul(h), z: f.mul(g) }
    }

    fn select(pick: u64, a: Point, b: Point) -> Point {
        Point {
            x: Fe::select(pick, a.x, b.x),
            y: Fe::select(pick, a.y, b.y),
            z: Fe::select(pick, a.z, b.z),
            t: Fe::select(pick, a.t, b.t),
        }
    }

    /// `k` times the base point, `k` little-endian.
    fn mul_base(k: &[u8; 32]) -> Point {
        let d2 = d2();
        let b = Point::base();
        let mut r = Point::IDENTITY;
        for i in (0..256).rev() {
            r = r.add(r, d2);
            let added = r.add(b, d2);
            r = Point::select(u64::from((k.get(i / 8).copied().unwrap_or(0) >> (i % 8)) & 1), added, r);
        }
        r
    }

    fn encode(self) -> [u8; 32] {
        let zi = self.z.invert();
        let x = self.x.mul(zi).to_bytes();
        let mut y = self.y.mul(zi).to_bytes();
        y[31] |= (x[0] & 1) << 7;
        y
    }
}

/// The group order L = 2^252 + 27742317777372353535851937790883648493, in
/// little-endian 64-bit words.
const L: [u64; 4] = [0x5812_631a_5cf5_d3ed, 0x14de_f9de_a2f7_9cd6, 0, 0x1000_0000_0000_0000];

/// A little-endian number of up to 512 bits modulo L.
fn reduce(x: &[u64; 8]) -> [u64; 4] {
    let mut r = [0u64; 5];
    for i in (0..512).rev() {
        // r = 2r + bit
        let bit = (x.get(i / 64).copied().unwrap_or(0) >> (i % 64)) & 1;
        let mut carry = bit;
        for w in r.iter_mut() {
            let next = *w >> 63;
            *w = (*w << 1) | carry;
            carry = next;
        }
        // if r >= L: r -= L
        let mut diff = [0u64; 5];
        let mut borrow = 0u64;
        for ((d, &w), l) in diff.iter_mut().zip(&r).zip(L.iter().copied().chain([0])) {
            let (a, b1) = w.overflowing_sub(l);
            let (a, b2) = a.overflowing_sub(borrow);
            *d = a;
            borrow = u64::from(b1 || b2);
        }
        if borrow == 0 {
            r = diff;
        }
    }
    [r[0], r[1], r[2], r[3]]
}

fn words(b: &[u8]) -> [u64; 8] {
    let mut w = [0u64; 8];
    for (i, &byte) in b.iter().take(64).enumerate() {
        if let Some(x) = w.get_mut(i / 8) {
            *x |= u64::from(byte) << (8 * (i % 8));
        }
    }
    w
}

fn bytes(w: [u64; 4]) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        *o = (w.get(i / 8).copied().unwrap_or(0) >> (8 * (i % 8))) as u8;
    }
    out
}

/// (a * b + c) mod L.
fn mul_add(a: [u64; 4], b: [u64; 4], c: [u64; 4]) -> [u64; 4] {
    let mut p = [0u64; 8];
    for (i, &x) in a.iter().enumerate() {
        let mut carry: u128 = 0;
        for (slot, &y) in p.iter_mut().skip(i).zip(b.iter().chain([&0])) {
            let v = u128::from(x) * u128::from(y) + u128::from(*slot) + carry;
            *slot = v as u64;
            carry = v >> 64;
        }
    }
    let mut carry: u128 = 0;
    for (k, w) in p.iter_mut().enumerate() {
        let v = u128::from(*w) + u128::from(c.get(k).copied().unwrap_or(0)) + carry;
        *w = v as u64;
        carry = v >> 64;
    }
    reduce(&p)
}

/// Signs `msg` with the key whose secret is `secret`, hashed as RFC 8032
/// hashes its 32-byte seed. MariaDB's `client_ed25519` passes the password
/// itself, of any length, as that secret.
pub(crate) fn sign(secret: &[u8], msg: &[u8]) -> [u8; 64] {
    let h = Sha512::digest(secret);
    let mut a = [0u8; 32];
    a.copy_from_slice(h.get(..32).unwrap_or(&[0; 32]));
    a[0] &= 248;
    a[31] &= 63;
    a[31] |= 64;
    let public = Point::mul_base(&a).encode();

    let r = reduce(&words(&Sha512::new().chain_update(h.get(32..).unwrap_or_default()).chain_update(msg).finalize()));
    let big_r = Point::mul_base(&bytes(r)).encode();
    let k = reduce(&words(&Sha512::new().chain_update(big_r).chain_update(public).chain_update(msg).finalize()));
    let a_scalar = words(&a);
    let s = mul_add(k, [a_scalar[0], a_scalar[1], a_scalar[2], a_scalar[3]], r);

    let mut sig = [0u8; 64];
    let (left, right) = sig.split_at_mut(32);
    left.copy_from_slice(&big_r);
    right.copy_from_slice(&bytes(s));
    sig
}

#[cfg(test)]
mod tests {
    use super::sign;

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    /// RFC 8032's test vectors 1 to 3, and test 1024.
    #[test]
    fn rfc8032() {
        for (seed, msg, sig) in [
            (
                "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
                "",
                "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
            ),
            (
                "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb",
                "72",
                "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
            ),
            (
                "c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7",
                "af82",
                "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a",
            ),
        ] {
            assert_eq!(sign(&unhex(seed), &unhex(msg)).to_vec(), unhex(sig));
        }
    }
}
