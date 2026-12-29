//! Authentication plugins' answers to the server's nonce.

use crate::error::{Error, Result};
use sha1::{Digest, Sha1};
use sha2::Sha256;

pub(crate) const NATIVE: &str = "mysql_native_password";
pub(crate) const CACHING_SHA2: &str = "caching_sha2_password";
pub(crate) const SHA256: &str = "sha256_password";
pub(crate) const CLEARTEXT: &str = "mysql_clear_password";
pub(crate) const ED25519: &str = "client_ed25519";
pub(crate) const PARSEC: &str = "parsec";

/// MariaDB's client_ed25519: the nonce signed with Ed25519, under a key
/// whose secret is the password.
pub(crate) fn sign_ed25519(nonce: &[u8], password: &str, out: &mut Vec<u8>) -> Result<()> {
    let nonce = nonce.get(..32).ok_or(Error::Protocol("client_ed25519 needs a 32-byte nonce"))?;
    out.extend_from_slice(&crate::ed25519::sign(password.as_bytes(), nonce));
    Ok(())
}

/// MariaDB's parsec, once the server has sent its salt (`P`, the iteration
/// factor, the salt): a client scramble and the Ed25519 signature of both
/// scrambles under the key PBKDF2-SHA512 derives from the password.
pub(crate) fn parsec(server_scramble: &[u8], ext_salt: &[u8], password: &str) -> Result<Vec<u8>> {
    use hmac::{Hmac, KeyInit, Mac};
    let server_scramble = server_scramble.get(..32).ok_or(Error::Protocol("parsec needs a 32-byte scramble"))?;
    let (&[kind, factor], salt) = ext_salt.split_first_chunk::<2>().ok_or(Error::Protocol("malformed parsec salt"))?;
    if kind != b'P' || factor > 3 || salt.is_empty() {
        return Err(Error::Auth("parsec salt of an unknown kind"));
    }
    let iterations = 1024u32 << factor;
    // PBKDF2-HMAC-SHA512, one block, of which 32 bytes are the key.
    let prf = <Hmac<sha2::Sha512> as KeyInit>::new_from_slice(password.as_bytes())
        .map_err(|_| Error::Auth("cannot key HMAC"))?;
    let mut u = prf.clone().chain_update(salt).chain_update(1u32.to_be_bytes()).finalize().into_bytes();
    let mut key = u;
    for _ in 1..iterations {
        u = prf.clone().chain_update(u).finalize().into_bytes();
        key.iter_mut().zip(u.iter()).for_each(|(k, x)| *k ^= x);
    }
    let mut client = [0u8; 32];
    dbio_core::random::fill_random(&mut client).map_err(|_| Error::Auth("no random source for the client scramble"))?;
    let mut msg = [0u8; 64];
    let (a, b) = msg.split_at_mut(32);
    a.copy_from_slice(server_scramble);
    b.copy_from_slice(&client);
    let sig = crate::ed25519::sign(key.get(..32).unwrap_or_default(), &msg);
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(&client);
    out.extend_from_slice(&sig);
    Ok(out)
}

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
    let key = rsa::PublicKey::from_public_key_pem(pem)
        .or_else(|_| rsa::PublicKey::from_pkcs1_pem(pem))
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
    key.encrypt(&mut rng, rsa::Oaep::<sha1::Sha1>::new(), &plain)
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
impl rsa::rand_core::TryRng for OsRandom {
    type Error = std::convert::Infallible;
    fn try_next_u32(&mut self) -> std::result::Result<u32, Self::Error> {
        let mut b = [0; 4];
        self.try_fill_bytes(&mut b)?;
        Ok(u32::from_ne_bytes(b))
    }
    fn try_next_u64(&mut self) -> std::result::Result<u64, Self::Error> {
        let mut b = [0; 8];
        self.try_fill_bytes(&mut b)?;
        Ok(u64::from_ne_bytes(b))
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> std::result::Result<(), Self::Error> {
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
        Ok(())
    }
}

#[cfg(feature = "rsa")]
impl rsa::rand_core::TryCryptoRng for OsRandom {}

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
