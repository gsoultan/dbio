//! Authentication plugins' answers to the server's nonce.

use crate::error::{Error, Result};
use sha1::{Digest, Sha1};
use sha2::Sha256;

pub(crate) const NATIVE: &str = "mysql_native_password";
pub(crate) const CACHING_SHA2: &str = "caching_sha2_password";
pub(crate) const SHA256: &str = "sha256_password";
pub(crate) const CLEARTEXT: &str = "mysql_clear_password";

/// mysql_native_password: SHA1(password) XOR SHA1(nonce + SHA1(SHA1(password))).
pub(crate) fn scramble_native(nonce: &[u8], password: &str, out: &mut Vec<u8>) {
    if password.is_empty() {
        return;
    }
    let stage1 = Sha1::digest(password.as_bytes());
    let stage2 = Sha1::digest(stage1);
    let mut h = Sha1::new();
    h.update(nonce20(nonce));
    h.update(stage2);
    let r = h.finalize();
    out.extend(r.iter().zip(stage1.iter()).map(|(a, b)| a ^ b));
}

/// caching_sha2_password's fast answer:
/// SHA256(password) XOR SHA256(SHA256(SHA256(password)) + nonce).
pub(crate) fn scramble_sha256(nonce: &[u8], password: &str, out: &mut Vec<u8>) {
    if password.is_empty() {
        return;
    }
    let stage1 = Sha256::digest(password.as_bytes());
    let stage2 = Sha256::digest(stage1);
    let mut h = Sha256::new();
    h.update(stage2);
    h.update(nonce20(nonce));
    let r = h.finalize();
    out.extend(r.iter().zip(stage1.iter()).map(|(a, b)| a ^ b));
}

/// The password, NUL-terminated and XORed with the nonce, encrypted with
/// RSA-OAEP (SHA-1) under the server's PEM public key.
#[cfg(feature = "rsa")]
pub(crate) fn encrypt_password(nonce: &[u8], password: &str, pem: &[u8]) -> Result<Vec<u8>> {
    use rsa::pkcs1::DecodeRsaPublicKey;
    use rsa::pkcs8::DecodePublicKey;
    let pem = std::str::from_utf8(pem).map_err(|_| Error::Auth("the server's public key is not PEM"))?.trim();
    let key = rsa::RsaPublicKey::from_public_key_pem(pem)
        .or_else(|_| rsa::RsaPublicKey::from_pkcs1_pem(pem))
        .map_err(|_| Error::Auth("the server's public key is not an RSA key in PEM"))?;
    let nonce = nonce20(nonce);
    if nonce.is_empty() {
        return Err(Error::Auth("the server sent an empty nonce"));
    }
    let mut plain: Vec<u8> = password.bytes().chain(std::iter::once(0)).collect();
    for (b, n) in plain.iter_mut().zip(nonce.iter().cycle()) {
        *b ^= n;
    }
    let mut rng = OsRandom::new().map_err(|_| Error::Auth("the operating system's random source failed"))?;
    key.encrypt(&mut rng, rsa::Oaep::new::<sha1_10::Sha1>(), &plain)
        .map_err(|_| Error::Auth("encrypting the password under the server's key failed"))
}

/// The first 20 bytes of a nonce, which is all the scrambles use.
fn nonce20(nonce: &[u8]) -> &[u8] {
    nonce.get(..20).unwrap_or(nonce)
}

/// The RNG the `rsa` crate takes, with no crate beyond the cryptography:
/// a 256-bit seed from the operating system, expanded by SHA-256 in counter
/// mode (a hash DRBG). Seeding is where it can fail, and it fails as an
/// error; drawing bytes then never fails.
#[cfg(feature = "rsa")]
struct OsRandom {
    seed: [u8; 32],
    counter: u64,
}

#[cfg(feature = "rsa")]
impl OsRandom {
    fn new() -> std::io::Result<Self> {
        let mut seed = [0; 32];
        dbio_core::random::fill_random(&mut seed)?;
        Ok(Self { seed, counter: 0 })
    }
}

#[cfg(feature = "rsa")]
impl rand_core::RngCore for OsRandom {
    fn next_u32(&mut self) -> u32 {
        let mut b = [0; 4];
        self.fill_bytes(&mut b);
        u32::from_ne_bytes(b)
    }
    fn next_u64(&mut self) -> u64 {
        let mut b = [0; 8];
        self.fill_bytes(&mut b);
        u64::from_ne_bytes(b)
    }
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(32) {
            let mut h = Sha256::new();
            h.update(self.seed);
            h.update(self.counter.to_le_bytes());
            self.counter += 1;
            let block = h.finalize();
            for (d, b) in chunk.iter_mut().zip(block.iter()) {
                *d = *b;
            }
        }
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> std::result::Result<(), rand_core::Error> {
        self.fill_bytes(dest);
        Ok(())
    }
}

#[cfg(feature = "rsa")]
impl rand_core::CryptoRng for OsRandom {}

#[cfg(not(feature = "rsa"))]
pub(crate) fn encrypt_password(_: &[u8], _: &str, _: &[u8]) -> Result<Vec<u8>> {
    Err(Error::Auth(
        "the server wants the whole password without TLS, which needs this crate's rsa feature; or use TLS",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn scrambles() {
        // Computed with Python's hashlib from the formulas above.
        let nonce = b"0123456789abcdefghij";
        let mut out = Vec::new();
        scramble_native(nonce, "secret", &mut out);
        assert_eq!(hex(&out), "f5cac3f3b3df2133feb57db682c71e6ed433a988");
        out.clear();
        scramble_sha256(nonce, "secret", &mut out);
        assert_eq!(hex(&out), "7e4adda2f2d5ef09b4147518becb0cee2939376203650a8c2bb2815959364bd0");
        out.clear();
        scramble_native(nonce, "", &mut out);
        assert!(out.is_empty());
    }
}
