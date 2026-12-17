//! SCRAM-SHA-256 and MD5 password authentication.

use crate::error::{Error, Result};
use dbio_core::{base64, random};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// The ceiling on the PBKDF2 iterations a server may ask for. The count
/// arrives before the server has proved anything, so without one whoever
/// answers on the server's address decides how much CPU each connect burns.
/// PostgreSQL's default is 4096.
const MAX_ITERATIONS: u32 = 1_000_000;

/// The client half of a SCRAM-SHA-256 exchange (RFC 5802, RFC 7677), without
/// channel binding.
pub(crate) struct Scram {
    client_first_bare: String,
    auth_message: String,
    server_signature: [u8; 32],
}

impl Scram {
    /// The client-first message, and the state to finish the exchange.
    pub(crate) fn start() -> Result<(Self, String)> {
        let mut nonce = [0u8; 18];
        random::fill_random(&mut nonce).map_err(|_| Error::Auth("no randomness for the SCRAM nonce"))?;
        // The user name is left empty: PostgreSQL takes it from the startup message.
        let mut bare = String::from("n=,r=");
        base64::encode(&nonce, &mut bare);
        let first = format!("n,,{bare}");
        Ok((Self { client_first_bare: bare, auth_message: String::new(), server_signature: [0; 32] }, first))
    }

    /// Answers the server-first message with the client-final one.
    pub(crate) fn finish(&mut self, password: &[u8], server_first: &[u8]) -> Result<String> {
        let server_first =
            std::str::from_utf8(server_first).map_err(|_| Error::Auth("SCRAM: server-first is not UTF-8"))?;
        let (mut nonce, mut salt, mut iterations) = (None, None, None);
        for attr in server_first.split(',') {
            match attr.split_at_checked(2) {
                Some(("r=", v)) => nonce = Some(v),
                Some(("s=", v)) => salt = Some(v),
                Some(("i=", v)) => iterations = Some(v),
                Some(("m=", _)) => return Err(Error::Auth("SCRAM: unsupported mandatory extension")),
                _ => {}
            }
        }
        let nonce = nonce.ok_or_else(|| Error::Auth("SCRAM: no nonce"))?;
        // A nonce that does not extend ours answers somebody else's exchange.
        let ours = self.client_first_bare.get(5..).unwrap_or_default();
        if ours.is_empty() || !nonce.starts_with(ours) || nonce.len() == ours.len() {
            return Err(Error::Auth("SCRAM: the server's nonce does not extend the client's"));
        }
        let salt = base64::decode(salt.ok_or_else(|| Error::Auth("SCRAM: no salt"))?.as_bytes())
            .ok_or_else(|| Error::Auth("SCRAM: bad salt"))?;
        let iterations: u32 = iterations
            .and_then(|i| i.parse().ok())
            .filter(|&i| (1..=MAX_ITERATIONS).contains(&i))
            .ok_or_else(|| Error::Auth("SCRAM: iteration count missing or out of range"))?;

        let salted = pbkdf2_sha256(password, &salt, iterations)?;
        let client_key = hmac(&salted, b"Client Key")?;
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let without_proof = format!("c=biws,r={nonce}");
        self.auth_message = format!("{},{server_first},{without_proof}", self.client_first_bare);
        let signature = hmac(&stored_key, self.auth_message.as_bytes())?;
        let mut proof = client_key;
        for (p, s) in proof.iter_mut().zip(signature) {
            *p ^= s;
        }
        let server_key = hmac(&salted, b"Server Key")?;
        self.server_signature = hmac(&server_key, self.auth_message.as_bytes())?;
        let mut out = format!("{without_proof},p=");
        base64::encode(&proof, &mut out);
        Ok(out)
    }

    /// Checks the server's signature, which proves the server knew the
    /// password too. Without this check anyone could accept the login.
    pub(crate) fn verify(&self, server_final: &[u8]) -> Result<()> {
        let text = std::str::from_utf8(server_final).map_err(|_| Error::Auth("SCRAM: server-final is not UTF-8"))?;
        if text.starts_with("e=") {
            return Err(Error::Auth("SCRAM: the server reported an error"));
        }
        let v = text
            .split(',')
            .find_map(|a| a.strip_prefix("v="))
            .ok_or_else(|| Error::Auth("SCRAM: no server signature"))?;
        let v = base64::decode(v.as_bytes()).ok_or_else(|| Error::Auth("SCRAM: bad server signature"))?;
        if v.len() != 32 || !constant_time_eq(&v, &self.server_signature) {
            return Err(Error::Auth("SCRAM: the server's signature does not verify"));
        }
        Ok(())
    }
}

/// HMAC takes a key of any length, so this never fails in practice.
fn hmac_key(key: &[u8]) -> Result<HmacSha256> {
    <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| Error::Auth("SCRAM: HMAC refused the key"))
}

fn hmac(key: &[u8], msg: &[u8]) -> Result<[u8; 32]> {
    let mut m = hmac_key(key)?;
    m.update(msg);
    Ok(m.finalize().into_bytes().into())
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> Result<[u8; 32]> {
    let prf = hmac_key(password)?;
    let mut m = prf.clone();
    m.update(salt);
    m.update(&1u32.to_be_bytes());
    let mut u: [u8; 32] = m.finalize().into_bytes().into();
    let mut out = u;
    for _ in 1..iterations {
        let mut m = prf.clone();
        m.update(&u);
        u = m.finalize().into_bytes().into();
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    Ok(out)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The MD5 response: `"md5" + md5(md5(password + user) + salt)` in hex.
pub(crate) fn md5_password(user: &[u8], password: &[u8], salt: [u8; 4]) -> String {
    let hex = |d: &[u8]| d.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let mut h = md5::Md5::new();
    h.update(password);
    h.update(user);
    let inner = hex(&h.finalize());
    let mut h = md5::Md5::new();
    h.update(inner.as_bytes());
    h.update(salt);
    format!("md5{}", hex(&h.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_matches_postgres() {
        // SELECT 'md5' || md5(md5('secret' || 'alice') || E'\\x01020304')
        let expect = "md598a0412b9c31436fc53776e863350083";
        assert_eq!(md5_password(b"alice", b"secret", [1, 2, 3, 4]), expect);
    }

    #[test]
    fn pbkdf2_rfc7914_vector() {
        // RFC 7914 section 11, PBKDF2-HMAC-SHA256, c = 1, first 32 bytes.
        let got = pbkdf2_sha256(b"passwd", b"salt", 1).unwrap();
        let want = [
            0x55, 0xac, 0x04, 0x6e, 0x56, 0xe3, 0x08, 0x9f, 0xec, 0x16, 0x91, 0xc2, 0x25, 0x44, 0xb6, 0x05, 0xf9, 0x41,
            0x85, 0x21, 0x6d, 0xde, 0x04, 0x65, 0xe6, 0x8b, 0x9d, 0x57, 0xc2, 0x0d, 0xac, 0xbc,
        ];
        assert_eq!(got, want);
    }

    #[test]
    fn scram_refuses_foreign_nonce_and_huge_count() {
        let (mut s, _) = Scram::start().unwrap();
        assert!(s.finish(b"pw", b"r=someoneelse,s=c2FsdA==,i=4096").is_err());
        let ours = s.client_first_bare[5..].to_string();
        let msg = format!("r={ours}x,s=c2FsdA==,i=100000000");
        assert!(s.finish(b"pw", msg.as_bytes()).is_err());
        let msg = format!("r={ours}x,s=c2FsdA==,i=4096");
        assert!(s.finish(b"pw", msg.as_bytes()).is_ok());
        assert!(s.verify(b"v=AAAA").is_err());
    }
}
