//! Oracle native network encryption and data integrity: the keys agreed
//! by Diffie-Hellman in the advanced negotiation, AES-CBC over each data
//! packet, and a keyed SHA-2 checksum on it.
//!
//! Each data packet's payload (after its two flag bytes) becomes
//! `encrypt(payload ‖ checksum) ‖ pad ‖ 0`: the checksum is the hash of
//! the payload and a running AES-CBC keystream, the payload and checksum
//! are encrypted with AES-CBC from a zero IV, padded with zeros to the
//! block, `pad` is the padding's length plus one, and the last byte is the
//! folding key, always 0.

use crate::auth::Aes;
use crate::error::{Error, Result};
use sha2::Digest;

/// The encryption algorithms the driver offers, by the ids of the advanced
/// negotiation, strongest first.
pub(crate) const AES256: u8 = 17;
pub(crate) const AES192: u8 = 16;
pub(crate) const AES128: u8 = 15;
/// The checksums offered.
pub(crate) const SHA256: u8 = 5;
pub(crate) const SHA384: u8 = 6;
pub(crate) const SHA512: u8 = 4;

/// The largest Diffie-Hellman group accepted, in bits.
const MAX_DH_BITS: usize = 8192;

#[cold]
fn bad(m: &'static str) -> Error {
    Error::Protocol(m)
}

/// A running AES-CBC encrypter: each call continues the chain.
struct CbcStream {
    aes: Aes,
    iv: [u8; 16],
}

impl CbcStream {
    fn new(key: &[u8], iv: &[u8]) -> Result<Self> {
        let mut v = [0u8; 16];
        v.copy_from_slice(iv.get(..16).ok_or_else(|| bad("a checksum IV too short"))?);
        Ok(CbcStream { aes: Aes::new(key)?, iv: v })
    }

    /// Starts over with a new key and IV, in place.
    fn rekey(&mut self, key: &[u8], iv: &[u8]) -> Result<()> {
        self.iv.copy_from_slice(iv.get(..16).ok_or_else(|| bad("a checksum IV too short"))?);
        self.aes.rekey(key)
    }

    fn crypt(&mut self, data: &mut [u8]) {
        for block in data.chunks_exact_mut(16) {
            for (b, v) in block.iter_mut().zip(self.iv) {
                *b ^= v;
            }
            self.aes.encrypt(block);
            self.iv.copy_from_slice(block);
        }
    }
}

#[derive(Clone, Copy)]
enum HashKind {
    Sha256,
    Sha384,
    Sha512,
}

impl HashKind {
    fn len(self) -> usize {
        match self {
            HashKind::Sha256 => 32,
            HashKind::Sha384 => 48,
            HashKind::Sha512 => 64,
        }
    }

    fn digest(self, data: &[u8], tail: &[u8], out: &mut [u8; 64]) {
        fn run<D: Digest>(data: &[u8], tail: &[u8], out: &mut [u8; 64]) {
            let mut h = D::new();
            h.update(data);
            h.update(tail);
            let d = h.finalize();
            if let Some(o) = out.get_mut(..d.len()) {
                o.copy_from_slice(&d);
            }
        }
        match self {
            HashKind::Sha256 => run::<sha2::Sha256>(data, tail, out),
            HashKind::Sha384 => run::<sha2::Sha384>(data, tail, out),
            HashKind::Sha512 => run::<sha2::Sha512>(data, tail, out),
        }
    }
}

/// The keyed checksum: its key stream is regenerated after each break.
struct Integrity {
    kind: HashKind,
    keygen: CbcStream,
    seed: [u8; 32],
    send: CbcStream,
    recv: CbcStream,
    send_tail: [u8; 64],
    recv_tail: [u8; 64],
}

impl Integrity {
    fn new(kind: HashKind, shared: &[u8], iv: &[u8]) -> Result<Self> {
        let mut key = [0u8; 16];
        let head = shared.get(..5).ok_or_else(|| bad("a shared key too short"))?;
        if let Some(k) = key.get_mut(..5) {
            k.copy_from_slice(head);
        }
        key[5] = 0xff;
        let keygen = CbcStream::new(&key, iv)?;
        let zero = CbcStream::new(&[0; 16], &[0; 16])?;
        let mut me = Integrity {
            kind,
            keygen,
            seed: [0; 32],
            send: zero,
            recv: CbcStream::new(&[0; 16], &[0; 16])?,
            send_tail: [0; 64],
            recv_tail: [0; 64],
        };
        me.init()?;
        Ok(me)
    }

    /// Derives the sending and receiving key streams from the generator.
    fn init(&mut self) -> Result<()> {
        self.keygen.crypt(&mut self.seed);
        let (k, iv) = self.seed.split_at(16);
        let mut key = [0u8; 16];
        key.copy_from_slice(k);
        let mut v = [0u8; 16];
        v.copy_from_slice(iv);
        self.keygen.rekey(&key, &v)?;
        key[5] = 90;
        self.send.rekey(&key, &v)?;
        key[5] = 180;
        self.recv.rekey(&key, &v)
    }

    fn compute(&mut self, data: &[u8], out: &mut [u8; 64]) {
        let n = self.kind.len();
        if let Some(t) = self.send_tail.get_mut(..n) {
            self.send.crypt(t);
        }
        self.kind.digest(data, self.send_tail.get(..n).unwrap_or_default(), out);
    }

    fn check(&mut self, data: &[u8], sum: &[u8]) -> bool {
        let n = self.kind.len();
        if let Some(t) = self.recv_tail.get_mut(..n) {
            self.recv.crypt(t);
        }
        let mut out = [0u8; 64];
        self.kind.digest(data, self.recv_tail.get(..n).unwrap_or_default(), &mut out);
        out.get(..n).is_some_and(|o| o == sum)
    }
}

/// What the advanced negotiation turned on for the connection.
pub(crate) struct Security {
    enc: Option<Aes>,
    integrity: Option<Integrity>,
}

impl std::fmt::Debug for Security {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Security")
            .field("encryption", &self.enc.is_some())
            .field("integrity", &self.integrity.as_ref().map(|i| i.kind.len()))
            .finish()
    }
}

impl Security {
    /// The services for the chosen algorithms, keyed by the shared secret
    /// and the server's IV; `None` if neither is on.
    pub(crate) fn new(enc: u8, sum: u8, shared: &[u8], iv: &[u8]) -> Result<Option<Self>> {
        let key_len = match enc {
            0 => 0,
            AES128 => 16,
            AES192 => 24,
            AES256 => 32,
            _ => return Err(Error::Auth("the server chose an encryption algorithm the driver did not offer")),
        };
        let kind = match sum {
            0 => None,
            SHA256 => Some(HashKind::Sha256),
            SHA384 => Some(HashKind::Sha384),
            SHA512 => Some(HashKind::Sha512),
            _ => return Err(Error::Auth("the server chose a checksum the driver did not offer")),
        };
        if key_len == 0 && kind.is_none() {
            return Ok(None);
        }
        let enc = match key_len {
            0 => None,
            n => Some(Aes::new(shared.get(..n).ok_or_else(|| bad("a shared key too short for the cipher"))?)?),
        };
        let integrity = match kind {
            Some(k) => Some(Integrity::new(k, shared, iv)?),
            None => None,
        };
        Ok(Some(Security { enc, integrity }))
    }

    /// The most a payload grows by when sealed, for a packet of its
    /// largest size.
    pub(crate) fn overhead(&self) -> usize {
        let h = self.integrity.as_ref().map_or(0, |i| i.kind.len());
        h + if self.enc.is_some() { 16 + 1 } else { 0 } + 1
    }

    /// Seals the payload at `buf[from..]` in place.
    pub(crate) fn seal(&mut self, buf: &mut Vec<u8>, from: usize) {
        if let Some(i) = &mut self.integrity {
            let mut sum = [0u8; 64];
            i.compute(buf.get(from..).unwrap_or_default(), &mut sum);
            buf.extend_from_slice(sum.get(..i.kind.len()).unwrap_or_default());
        }
        if let Some(aes) = &self.enc {
            let len = buf.len() - from;
            let pad = (16 - len % 16) % 16;
            buf.resize(buf.len() + pad, 0);
            let mut prev = [0u8; 16];
            for block in buf.get_mut(from..).unwrap_or_default().chunks_exact_mut(16) {
                for (b, p) in block.iter_mut().zip(prev) {
                    *b ^= p;
                }
                aes.encrypt(block);
                prev.copy_from_slice(block);
            }
            buf.push(pad as u8 + 1);
        }
        buf.push(0);
    }

    /// Opens the sealed payload `data` in place, returning the length of
    /// what it held.
    pub(crate) fn open(&mut self, data: &mut [u8]) -> Result<usize> {
        let failed = || Error::Protocol("a data packet that fails its integrity check");
        // The folding key.
        let mut n = data.len().checked_sub(1).ok_or_else(failed)?;
        if let Some(aes) = &self.enc {
            let pad = *data.get(n.checked_sub(1).ok_or_else(failed)?).ok_or_else(failed)? as usize;
            n -= 1;
            if n % 16 != 0 || pad == 0 || pad > 16 {
                return Err(failed());
            }
            let mut prev = [0u8; 16];
            for block in data.get_mut(..n).unwrap_or_default().chunks_exact_mut(16) {
                let mut this = [0u8; 16];
                this.copy_from_slice(block);
                aes.decrypt(block);
                for (b, p) in block.iter_mut().zip(prev) {
                    *b ^= p;
                }
                prev = this;
            }
            n = n.checked_sub(pad - 1).ok_or_else(failed)?;
        }
        if let Some(i) = &mut self.integrity {
            let h = i.kind.len();
            let body = n.checked_sub(h).ok_or_else(failed)?;
            let (payload, rest) = data.split_at(body);
            if !i.check(payload, rest.get(..h).ok_or_else(failed)?) {
                return Err(failed());
            }
            n = body;
        }
        Ok(n)
    }

    /// After a break and its reset, the checksum's key streams start anew.
    pub(crate) fn reset(&mut self) -> Result<()> {
        match &mut self.integrity {
            Some(i) => i.init(),
            None => Ok(()),
        }
    }
}

// ---- Diffie-Hellman ---------------------------------------------------------

/// The client's public key and the shared secret, from the server's group
/// (generator, prime) and public key, all big-endian of the same length.
pub(crate) fn diffie_hellman(
    generator: &[u8],
    prime: &[u8],
    server: &[u8],
    bytes: usize,
) -> Result<(Vec<u8>, Vec<u8>)> {
    if bytes == 0 || bytes * 8 > MAX_DH_BITS || prime.len() != bytes || server.len() != bytes || generator.len() > bytes
    {
        return Err(bad("Diffie-Hellman parameters out of step"));
    }
    let p = Nat::from_be(prime);
    if p.is_even() || p.limbs.iter().all(|&l| l == 0) {
        return Err(bad("a Diffie-Hellman prime that is not odd"));
    }
    let mut private = vec![0u8; bytes];
    dbio_core::random::fill_random(&mut private).map_err(|_| Error::Auth("no randomness for the key exchange"))?;
    let m = Mont::new(&p);
    let public = m.pow(&Nat::from_be(generator), &private).to_be(bytes);
    let shared = m.pow(&Nat::from_be(server), &private).to_be(bytes);
    Ok((public, shared))
}

/// A natural number in 64-bit limbs, least significant first.
#[derive(Clone)]
struct Nat {
    limbs: Vec<u64>,
}

impl Nat {
    fn from_be(b: &[u8]) -> Nat {
        let mut limbs = vec![0u64; b.len().div_ceil(8).max(1)];
        for (i, &byte) in b.iter().rev().enumerate() {
            if let Some(l) = limbs.get_mut(i / 8) {
                *l |= u64::from(byte) << (8 * (i % 8));
            }
        }
        Nat { limbs }
    }

    fn to_be(&self, bytes: usize) -> Vec<u8> {
        let mut out = vec![0u8; bytes];
        for (i, o) in out.iter_mut().rev().enumerate() {
            *o = self.limbs.get(i / 8).map_or(0, |l| (l >> (8 * (i % 8))) as u8);
        }
        out
    }

    fn is_even(&self) -> bool {
        self.limbs.first().is_none_or(|l| l & 1 == 0)
    }
}

/// Montgomery arithmetic modulo an odd `n`.
struct Mont {
    n: Vec<u64>,
    /// -n⁻¹ mod 2⁶⁴.
    ninv: u64,
    /// R² mod n, R = 2^(64·len).
    r2: Vec<u64>,
}

impl Mont {
    fn new(n: &Nat) -> Mont {
        let n = n.limbs.clone();
        let n0 = n.first().copied().unwrap_or(1);
        // Newton's iteration for n0⁻¹ mod 2⁶⁴.
        let mut inv: u64 = 1;
        for _ in 0..6 {
            inv = inv.wrapping_mul(2u64.wrapping_sub(n0.wrapping_mul(inv)));
        }
        let len = n.len();
        // R² mod n by doubling 1 (2·64·len) times, reducing as it goes.
        let mut r = vec![0u64; len];
        if let Some(f) = r.first_mut() {
            *f = 1;
        }
        let mut m = Mont { n, ninv: inv.wrapping_neg(), r2: Vec::new() };
        m.reduce_full(&mut r);
        for _ in 0..2 * 64 * len {
            let carry = shl1(&mut r);
            if carry || !less(&r, &m.n) {
                sub_in(&mut r, &m.n);
            }
        }
        m.r2 = r;
        m
    }

    /// Brings `a` (one limb longer at most than n) below n.
    fn reduce_full(&self, a: &mut [u64]) {
        while !less(a, &self.n) {
            sub_in(a, &self.n);
        }
    }

    /// a·b·R⁻¹ mod n (CIOS).
    fn mul(&self, a: &[u64], b: &[u64]) -> Vec<u64> {
        let len = self.n.len();
        let mut t = vec![0u64; len + 2];
        for i in 0..len {
            let ai = a.get(i).copied().unwrap_or(0);
            let mut carry: u128 = 0;
            for j in 0..len {
                let tj = t.get(j).copied().unwrap_or(0);
                let v = u128::from(tj) + u128::from(ai) * u128::from(b.get(j).copied().unwrap_or(0)) + carry;
                if let Some(x) = t.get_mut(j) {
                    *x = v as u64;
                }
                carry = v >> 64;
            }
            let v = u128::from(t.get(len).copied().unwrap_or(0)) + carry;
            if let Some(x) = t.get_mut(len) {
                *x = v as u64;
            }
            if let Some(x) = t.get_mut(len + 1) {
                *x = (v >> 64) as u64;
            }
            let m = t.first().copied().unwrap_or(0).wrapping_mul(self.ninv);
            let v = u128::from(t.first().copied().unwrap_or(0))
                + u128::from(m) * u128::from(self.n.first().copied().unwrap_or(0));
            let mut carry = v >> 64;
            for j in 1..len {
                let v = u128::from(t.get(j).copied().unwrap_or(0))
                    + u128::from(m) * u128::from(self.n.get(j).copied().unwrap_or(0))
                    + carry;
                if let Some(x) = t.get_mut(j - 1) {
                    *x = v as u64;
                }
                carry = v >> 64;
            }
            let v = u128::from(t.get(len).copied().unwrap_or(0)) + carry;
            if let Some(x) = t.get_mut(len - 1) {
                *x = v as u64;
            }
            let v2 = u128::from(t.get(len + 1).copied().unwrap_or(0)) + (v >> 64);
            if let Some(x) = t.get_mut(len) {
                *x = v2 as u64;
            }
        }
        t.truncate(len + 1);
        if !less(&t, &self.n) {
            sub_in(&mut t, &self.n);
        }
        t.truncate(len);
        t
    }

    /// base^exp mod n, `exp` big-endian.
    fn pow(&self, base: &Nat, exp: &[u8]) -> Nat {
        let len = self.n.len();
        let mut b = base.limbs.clone();
        b.resize(len.max(b.len()), 0);
        // Reduce the base below n first.
        let mut wide = b.clone();
        wide.push(0);
        while !less(&wide, &self.n) {
            sub_in(&mut wide, &self.n);
        }
        wide.truncate(len);
        let bm = self.mul(&wide, &self.r2);
        let mut one = vec![0u64; len];
        if let Some(f) = one.first_mut() {
            *f = 1;
        }
        let mut acc = self.mul(&one, &self.r2);
        for byte in exp {
            for k in (0..8).rev() {
                acc = self.mul(&acc, &acc);
                if byte >> k & 1 == 1 {
                    acc = self.mul(&acc, &bm);
                }
            }
        }
        Nat { limbs: self.mul(&acc, &one) }
    }
}

/// Whether a < b, as numbers of any limb counts.
fn less(a: &[u64], b: &[u64]) -> bool {
    let n = a.len().max(b.len());
    for i in (0..n).rev() {
        let (x, y) = (a.get(i).copied().unwrap_or(0), b.get(i).copied().unwrap_or(0));
        if x != y {
            return x < y;
        }
    }
    false
}

/// a -= b, for a ≥ b.
fn sub_in(a: &mut [u64], b: &[u64]) {
    let mut borrow = 0u64;
    for (i, x) in a.iter_mut().enumerate() {
        let y = b.get(i).copied().unwrap_or(0);
        let (d, o1) = x.overflowing_sub(y);
        let (d, o2) = d.overflowing_sub(borrow);
        *x = d;
        borrow = u64::from(o1 || o2);
    }
}

/// a <<= 1, returning the bit shifted out.
fn shl1(a: &mut [u64]) -> bool {
    let mut carry = 0u64;
    for x in a.iter_mut() {
        let c = *x >> 63;
        *x = (*x << 1) | carry;
        carry = c;
    }
    carry == 1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pow_small(b: u128, e: u128, m: u128) -> u128 {
        let (mut r, mut b, mut e) = (1u128, b % m, e);
        while e > 0 {
            if e & 1 == 1 {
                r = r * b % m;
            }
            b = b * b % m;
            e >>= 1;
        }
        r
    }

    #[test]
    fn montgomery_matches_plain_arithmetic() {
        for &(b, e, m) in &[
            (5u128, 117u128, 19u128),
            (2, 1_000_003, 4_294_967_291),
            (123_456_789, 987_654_321, 18_446_744_073_709_551_557),
            (3, 0, 7),
            (0, 5, 11),
        ] {
            let p = Nat::from_be(&m.to_be_bytes());
            let mont = Mont::new(&p);
            let r = mont.pow(&Nat::from_be(&b.to_be_bytes()), &e.to_be_bytes());
            let got = u128::from_be_bytes(r.to_be(16).try_into().unwrap());
            assert_eq!(got, pow_small(b, e, m), "{b}^{e} mod {m}");
        }
    }

    #[test]
    fn both_sides_agree() {
        // The 768-bit MODP group of RFC 2409, as a server might send it.
        let p = "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A3620FFFFFFFFFFFFFFFF";
        let prime: Vec<u8> = (0..p.len() / 2).map(|i| u8::from_str_radix(&p[2 * i..2 * i + 2], 16).unwrap()).collect();
        let n = prime.len();
        let mut g = vec![0u8; n];
        *g.last_mut().unwrap() = 2;
        // The server's key pair.
        let mut x = vec![0u8; n];
        dbio_core::random::fill_random(&mut x).unwrap();
        let mont = Mont::new(&Nat::from_be(&prime));
        let server_pub = mont.pow(&Nat::from_be(&g), &x).to_be(n);
        let (client_pub, shared) = diffie_hellman(&g, &prime, &server_pub, n).unwrap();
        let server_shared = mont.pow(&Nat::from_be(&client_pub), &x).to_be(n);
        assert_eq!(shared, server_shared);
        assert!(diffie_hellman(&g, &prime, &server_pub[1..], n).is_err());
    }

    #[test]
    fn sealed_packets_open_on_the_other_side() {
        let shared = [7u8; 96];
        let iv = [9u8; 16];
        for (enc, sum) in [(AES256, SHA256), (AES128, 0), (0, SHA512), (AES192, SHA384)] {
            let mut a = Security::new(enc, sum, &shared, &iv).unwrap().unwrap();
            let mut b = Security::new(enc, sum, &shared, &iv).unwrap().unwrap();
            // The other side receives with the keys this side sends with.
            if let Some(y) = &mut b.integrity {
                std::mem::swap(&mut y.recv, &mut y.send);
            }
            for len in [0usize, 1, 15, 16, 17, 100, 4000] {
                let mut buf = vec![0xaa; 3];
                buf.extend((0..len).map(|i| i as u8));
                a.seal(&mut buf, 3);
                assert!(buf.len() - 3 <= len + a.overhead() + 16);
                let n = b.open(&mut buf[3..]).unwrap();
                assert_eq!(n, len);
                assert!(buf[3..3 + n].iter().enumerate().all(|(i, &v)| v == i as u8));
            }
        }
    }
}
