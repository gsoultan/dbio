//! SCRAM (RFC 5802) with SHA-1 or SHA-256, as MongoDB runs it.

use crate::error::{Error, Result};
use dbio_core::{base64, random};
use hmac::{Hmac, KeyInit, Mac};
use sha1::Sha1;
use sha2::{Digest, Sha256};

/// The hash a SCRAM login uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hash {
    Sha1,
    Sha256,
}

/// A digest of either hash: SHA-1's is the first 20 bytes.
#[derive(Clone, Copy)]
struct Out {
    b: [u8; 32],
    n: usize,
}

impl Out {
    fn new(s: &[u8]) -> Out {
        let mut b = [0u8; 32];
        let n = s.len().min(32);
        if let (Some(d), Some(s)) = (b.get_mut(..n), s.get(..n)) {
            d.copy_from_slice(s);
        }
        Out { b, n }
    }

    fn as_slice(&self) -> &[u8] {
        self.b.get(..self.n).unwrap_or_default()
    }
}

/// The fewest and the most PBKDF2 iterations a server may ask for: fewer
/// is weak, and more is a server making the client burn CPU.
const MIN_ITERATIONS: u32 = 4096;
const MAX_ITERATIONS: u32 = 1_000_000;

fn hmac(h: Hash, key: &[u8], msg: &[u8]) -> Result<Out> {
    let refused = |_| Error::Auth("SCRAM: HMAC refused the key");
    Ok(match h {
        Hash::Sha1 => {
            let mut m = <Hmac<Sha1> as KeyInit>::new_from_slice(key).map_err(refused)?;
            m.update(msg);
            Out::new(&m.finalize().into_bytes())
        }
        Hash::Sha256 => {
            let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).map_err(refused)?;
            m.update(msg);
            Out::new(&m.finalize().into_bytes())
        }
    })
}

fn digest(h: Hash, data: &[u8]) -> Out {
    match h {
        Hash::Sha1 => Out::new(&Sha1::digest(data)),
        Hash::Sha256 => Out::new(&Sha256::digest(data)),
    }
}

/// PBKDF2 with HMAC of `h`, one block: the salted password.
fn pbkdf2(h: Hash, password: &[u8], salt: &[u8], iterations: u32) -> Result<Out> {
    let mut first = Vec::with_capacity(salt.len() + 4);
    first.extend_from_slice(salt);
    first.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac(h, password, &first)?;
    let mut out = u;
    match h {
        Hash::Sha1 => {
            let prf = <Hmac<Sha1> as KeyInit>::new_from_slice(password)
                .map_err(|_| Error::Auth("SCRAM: HMAC refused the key"))?;
            for _ in 1..iterations {
                let mut m = prf.clone();
                m.update(u.as_slice());
                u = Out::new(&m.finalize().into_bytes());
                for (o, x) in out.b.iter_mut().zip(u.b) {
                    *o ^= x;
                }
            }
        }
        Hash::Sha256 => {
            let prf = <Hmac<Sha256> as KeyInit>::new_from_slice(password)
                .map_err(|_| Error::Auth("SCRAM: HMAC refused the key"))?;
            for _ in 1..iterations {
                let mut m = prf.clone();
                m.update(u.as_slice());
                u = Out::new(&m.finalize().into_bytes());
                for (o, x) in out.b.iter_mut().zip(u.b) {
                    *o ^= x;
                }
            }
        }
    }
    Ok(out)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The password SCRAM-SHA-1 hashes: MongoDB's `md5(user:mongo:password)`,
/// in hex.
pub(crate) fn mongo_sha1_password(user: &str, password: &str) -> String {
    use md5::Md5;
    let mut h = Md5::new();
    h.update(user.as_bytes());
    h.update(b":mongo:");
    h.update(password.as_bytes());
    let d = h.finalize();
    let mut s = String::with_capacity(32);
    for b in d.iter() {
        s.push(char::from(b"0123456789abcdef".get((b >> 4) as usize).copied().unwrap_or(b'0')));
        s.push(char::from(b"0123456789abcdef".get((b & 15) as usize).copied().unwrap_or(b'0')));
    }
    s
}

/// A user name as SCRAM writes it: `=` and `,` escaped.
fn escape_user(user: &str) -> String {
    let mut s = String::with_capacity(user.len());
    for c in user.chars() {
        match c {
            '=' => s.push_str("=3D"),
            ',' => s.push_str("=2C"),
            c => s.push(c),
        }
    }
    s
}

/// One SCRAM conversation.
pub(crate) struct Scram {
    hash: Hash,
    nonce: String,
    client_first_bare: String,
    server_signature: Option<Out>,
}

impl Scram {
    /// Starts a conversation: the state and the client's first message.
    pub(crate) fn start(hash: Hash, user: &str) -> Result<(Self, String)> {
        let mut raw = [0u8; 24];
        random::fill_random(&mut raw).map_err(Error::Io)?;
        let mut nonce = String::new();
        base64::encode(&raw, &mut nonce);
        Ok(Self::with_nonce(hash, user, nonce))
    }

    fn with_nonce(hash: Hash, user: &str, nonce: String) -> (Self, String) {
        let client_first_bare = format!("n={},r={nonce}", escape_user(user));
        let first = format!("n,,{client_first_bare}");
        (Scram { hash, nonce, client_first_bare, server_signature: None }, first)
    }

    /// Answers the server's first message with the client's proof.
    pub(crate) fn finish(&mut self, password: &[u8], server_first: &[u8]) -> Result<String> {
        let text =
            std::str::from_utf8(server_first).map_err(|_| Error::Auth("SCRAM: the server's message is not UTF-8"))?;
        let (mut nonce, mut salt, mut iterations) = (None, None, None);
        for attr in text.split(',') {
            match attr.split_once('=') {
                Some(("r", v)) => nonce = Some(v),
                Some(("s", v)) => salt = Some(v),
                Some(("i", v)) => iterations = v.parse::<u32>().ok(),
                Some(("m", _)) => return Err(Error::Auth("SCRAM: the server asks for an extension")),
                _ => {}
            }
        }
        let nonce = nonce.ok_or_else(|| Error::Auth("SCRAM: the server sent no nonce"))?;
        if !nonce.starts_with(&self.nonce) || nonce.len() <= self.nonce.len() {
            return Err(Error::Auth("SCRAM: the server's nonce does not extend the client's"));
        }
        let salt = salt
            .and_then(|s| base64::decode(s.as_bytes()))
            .ok_or_else(|| Error::Auth("SCRAM: the server sent no salt or a bad one"))?;
        let iterations = iterations.ok_or_else(|| Error::Auth("SCRAM: the server sent no iteration count"))?;
        if !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations) {
            return Err(Error::Auth("SCRAM: an iteration count out of bounds"));
        }
        let h = self.hash;
        let salted = pbkdf2(h, password, &salt, iterations)?;
        let client_key = hmac(h, salted.as_slice(), b"Client Key")?;
        let stored_key = digest(h, client_key.as_slice());
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{},{text},{without_proof}", self.client_first_bare);
        let signature = hmac(h, stored_key.as_slice(), auth_message.as_bytes())?;
        let mut proof = client_key;
        for (p, s) in proof.b.iter_mut().zip(signature.b) {
            *p ^= s;
        }
        let server_key = hmac(h, salted.as_slice(), b"Server Key")?;
        self.server_signature = Some(hmac(h, server_key.as_slice(), auth_message.as_bytes())?);
        let mut out = without_proof;
        out.push_str(",p=");
        base64::encode(proof.as_slice(), &mut out);
        Ok(out)
    }

    /// Checks the server's final message: its signature proves it knows
    /// the password too.
    pub(crate) fn verify(&self, server_final: &[u8]) -> Result<()> {
        let text =
            std::str::from_utf8(server_final).map_err(|_| Error::Auth("SCRAM: the server's message is not UTF-8"))?;
        if text.starts_with("e=") {
            return Err(Error::Auth("SCRAM: the server refused the proof"));
        }
        let v = text
            .split(',')
            .find_map(|a| a.strip_prefix("v="))
            .and_then(|v| base64::decode(v.as_bytes()))
            .ok_or_else(|| Error::Auth("SCRAM: the server sent no signature"))?;
        match &self.server_signature {
            Some(sig) if constant_time_eq(sig.as_slice(), &v) => Ok(()),
            _ => Err(Error::Auth("SCRAM: the server's signature is wrong")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 5802's example, SCRAM-SHA-1.
    #[test]
    fn rfc5802() {
        let (mut s, first) = Scram::with_nonce(Hash::Sha1, "user", "fyko+d2lbbFgONRv9qkxdawL".into());
        assert_eq!(first, "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL");
        let fin =
            s.finish(b"pencil", b"r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096").unwrap();
        assert_eq!(fin, "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts=");
        s.verify(b"v=rmF9pqV8S7suAoZWja4dJRkFsKQ=").unwrap();
        assert!(s.verify(b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAA=").is_err());
    }

    /// RFC 7677's example, SCRAM-SHA-256.
    #[test]
    fn rfc7677() {
        let (mut s, _) = Scram::with_nonce(Hash::Sha256, "user", "rOprNGfwEbeRWgbNEkqO".into());
        let fin = s
            .finish(
                b"pencil",
                b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
            )
            .unwrap();
        assert_eq!(
            fin,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        s.verify(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=").unwrap();
    }

    #[test]
    fn refusals() {
        let (mut s, _) = Scram::with_nonce(Hash::Sha256, "u", "abc".into());
        assert!(s.finish(b"p", b"r=xyz,s=QSXCR+Q6sek8bf92,i=4096").is_err());
        assert!(s.finish(b"p", b"r=abc,s=QSXCR+Q6sek8bf92,i=4096").is_err());
        assert!(s.finish(b"p", b"r=abcd,s=QSXCR+Q6sek8bf92,i=1").is_err());
        assert!(s.finish(b"p", b"r=abcd,s=QSXCR+Q6sek8bf92,i=99999999").is_err());
        assert!(s.finish(b"p", b"m=ext,r=abcd,s=QSXCR+Q6sek8bf92,i=4096").is_err());
        assert_eq!(escape_user("a=b,c"), "a=3Db=2Cc");
        // The SCRAM-SHA-1 password of the MongoDB auth specification's example.
        assert_eq!(mongo_sha1_password("user", "pencil"), "1c33006ec1ffd90f9cadcbcc0e118200");
    }
}
