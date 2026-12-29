//! O5LOGON: the password exchange.
//!
//! The first call names the user and gets back the server's session key,
//! encrypted under the password's verifier, and the verifier's salt; the
//! second sends the client's own session key and the password, encrypted
//! under a key derived from both session keys. The password never crosses
//! the network, in the clear or hashed.

use crate::config::Role;
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::proto::*;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit as _};
use dbio_core::connect::Connect;
use hmac::{Hmac, KeyInit, Mac};
use sha1::Sha1;
use sha2::{Digest, Sha512};

/// The verifier types: 11g's SHA-1 and 12c's PBKDF2 with SHA-512. The 10g
/// DES verifier is refused: a server that still keeps one also keeps a
/// newer one unless it is set to allow nothing else.
const VERIFIER_11G: i64 = 6949;
const VERIFIER_12C: i64 = 18453;

const MODE_USER_AND_PASS: u64 = 0x100;
const MODE_NO_NEW_PASS: u64 = 0x1;
const MODE_SYSDBA: u64 = 0x20;
const MODE_SYSOPER: u64 = 0x40;

/// The dictionary a logon reply carries.
pub(crate) type Dict = Vec<(String, String, i64)>;

fn get<'a>(d: &'a Dict, key: &str) -> Option<&'a (String, String, i64)> {
    d.iter().find(|(k, _, _)| k == key)
}

/// What identifies the client to the server: its machine, OS user and
/// process.
struct Client {
    machine: String,
    user: String,
    pid: String,
}

impl Client {
    fn new() -> Self {
        let env = |keys: &[&str]| keys.iter().find_map(|k| std::env::var(k).ok().filter(|v| !v.is_empty()));
        Self {
            machine: env(&["HOSTNAME", "COMPUTERNAME"]).unwrap_or_else(|| "localhost".into()),
            user: env(&["USER", "USERNAME"]).unwrap_or_else(|| "dbio".into()),
            pid: std::process::id().to_string(),
        }
    }
}

impl<S: Connect> Core<S> {
    pub(crate) async fn authenticate(
        &mut self,
        config: &crate::Config,
        descriptor: &str,
        drcp: Option<(&str, crate::config::Purity)>,
    ) -> Result<()> {
        let (user, password, program) = (config.user.as_str(), config.password.as_str(), config.program.as_str());
        let external = config.kerberos;
        let mode = match config.role {
            Role::None => 0,
            Role::SysDba => MODE_SYSDBA,
            Role::SysOper => MODE_SYSOPER,
        };
        let client = Client::new();
        let big = self.caps.big_chunks;
        // External (Kerberos) logons skip the password exchange.
        let (e_client_key, e_password, e_speedy) = if external {
            (String::new(), String::new(), None)
        } else {
            self.password_keys(user, password, mode, program, &client).await?
        };
        let charset = self.caps.charset.to_string();
        let mut pairs: Vec<(&str, &str, u32)> = Vec::with_capacity(20);
        if !external {
            pairs.extend_from_slice(&[("AUTH_SESSKEY", &e_client_key, 1), ("AUTH_PASSWORD", &e_password, 0)]);
        }
        if let Some(s) = &e_speedy {
            pairs.push(("AUTH_PBKDF2_SPEEDY_KEY", s, 0));
        }
        pairs.extend_from_slice(&[
            ("AUTH_TERMINAL", &client.machine, 0),
            ("AUTH_PROGRAM_NM", program, 0),
            ("AUTH_MACHINE", &client.machine, 0),
            ("AUTH_PID", &client.pid, 0),
            ("AUTH_SID", &client.user, 0),
            ("AUTH_CONNECT_STRING", descriptor, 0),
            ("SESSION_CLIENT_CHARSET", &charset, 0),
            ("SESSION_CLIENT_LIB_TYPE", "0", 0),
            ("SESSION_CLIENT_DRIVER_NAME", "dbio", 0),
            ("SESSION_CLIENT_VERSION", "1.0.0.0", 0),
            ("SESSION_CLIENT_LOBATTR", "1", 0),
            ("AUTH_ALTER_SESSION", "ALTER SESSION SET TIME_ZONE='+00:00'\0", 1),
        ]);
        if let Some((cclass, purity)) = drcp {
            if !cclass.is_empty() {
                pairs.push(("AUTH_KPPL_CONN_CLASS", cclass, 0));
            }
            let p = if purity == crate::config::Purity::Reuse { "2" } else { "1" };
            pairs.push(("AUTH_KPPL_PURITY", p, 1));
        }
        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        let user = if external { "" } else { user };
        o.extend_from_slice(&[MSG_FUNCTION, FN_AUTH_PHASE_TWO, 0, u8::from(!user.is_empty())]);
        put_ub(o, user.len() as u64);
        put_ub(o, mode | MODE_NO_NEW_PASS | if external { 0 } else { MODE_USER_AND_PASS });
        o.push(1);
        put_ub(o, pairs.len() as u64);
        o.extend_from_slice(&[1, 1]);
        if !user.is_empty() {
            put_clr(o, user.as_bytes(), big);
        }
        for (k, v, f) in &pairs {
            put_key_val(o, k.as_bytes(), v.as_bytes(), *f, big);
        }
        let mut session = Dict::new();
        self.call_dict(&mut session).await?;
        if let Some((_, v, _)) = get(&session, "AUTH_VERSION_NO") {
            self.version = v.parse().unwrap_or(0);
        }
        if let Some((_, v, _)) = get(&session, "AUTH_SESSION_ID") {
            self.sid = v.parse().unwrap_or(0);
        }
        if let Some((_, v, _)) = get(&session, "AUTH_SERIAL_NUM") {
            self.serial = v.parse().unwrap_or(0);
        }
        Ok(())
    }
    /// The first phase of a password logon, and what the second sends:
    /// the client's session key and the password, encrypted.
    async fn password_keys(
        &mut self,
        user: &str,
        password: &str,
        mode: u64,
        program: &str,
        client: &Client,
    ) -> Result<(String, String, Option<String>)> {
        let big = self.caps.big_chunks;

        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        o.extend_from_slice(&[MSG_FUNCTION, FN_AUTH_PHASE_ONE, 0, 1]);
        put_ub(o, user.len() as u64);
        put_ub(o, mode | MODE_NO_NEW_PASS);
        o.extend_from_slice(&[1, 1, 5, 1, 1]);
        put_clr(o, user.as_bytes(), big);
        put_key_val(o, b"AUTH_TERMINAL", client.machine.as_bytes(), 0, big);
        put_key_val(o, b"AUTH_PROGRAM_NM", program.as_bytes(), 0, big);
        put_key_val(o, b"AUTH_MACHINE", client.machine.as_bytes(), 0, big);
        put_key_val(o, b"AUTH_PID", client.pid.as_bytes(), 0, big);
        put_key_val(o, b"AUTH_SID", client.user.as_bytes(), 0, big);
        let mut params = Dict::new();
        self.call_dict(&mut params).await?;

        let compat = self.caps.compile.get(4).copied().unwrap_or(0);
        let e_server_key = get(&params, "AUTH_SESSKEY").map(|p| p.1.as_str()).unwrap_or_default();
        if e_server_key.len() != 64 && e_server_key.len() != 96 {
            return Err(Error::Auth("the server sent no session key"));
        }
        let Some((_, vfr, vfr_type)) = get(&params, "AUTH_VFR_DATA") else {
            return Err(Error::Auth("the server sent no verifier"));
        };
        let salt = unhex(vfr).ok_or_else(|| Error::Auth("an invalid verifier salt"))?;
        let mut speedy = Vec::new();
        let (key, padding) = match *vfr_type {
            VERIFIER_11G => {
                let mut h = Sha1::new();
                h.update(password.as_bytes());
                h.update(&salt);
                let mut key = h.finalize().to_vec();
                key.extend_from_slice(&[0, 0, 0, 0]);
                (key, compat & 2 == 0)
            }
            VERIFIER_12C => {
                let count = get(&params, "AUTH_PBKDF2_VGEN_COUNT")
                    .and_then(|p| p.1.parse::<u32>().ok())
                    .filter(|n| (4096..=100_000_000).contains(n))
                    .unwrap_or(4096);
                let mut s = salt.clone();
                s.extend_from_slice(b"AUTH_PBKDF2_SPEEDY_KEY");
                speedy = pbkdf2_sha512(password.as_bytes(), &s, count)?;
                let mut h = Sha512::new();
                h.update(&speedy);
                h.update(&salt);
                let key = h.finalize().get(..32).unwrap_or_default().to_vec();
                (key, false)
            }
            _ => return Err(Error::Auth("an unsupported password verifier (the 10g verifier is not supported)")),
        };
        let server_key = aes_cbc_decrypt(&key, e_server_key, padding)?;
        let mut client_key = vec![0u8; server_key.len()];
        loop {
            dbio_core::random::fill_random(&mut client_key)?;
            if client_key != server_key {
                break;
            }
        }
        let e_client_key = aes_cbc_encrypt(&key, &client_key, padding)?;
        let pass_key = if compat & 32 != 0 {
            let (mut buf, n) = match *vfr_type {
                VERIFIER_11G => {
                    let mut b = client_key.get(..24).unwrap_or_default().to_vec();
                    b.extend_from_slice(server_key.get(..24).unwrap_or_default());
                    (b, 24)
                }
                _ => {
                    let mut b = client_key.clone();
                    b.extend_from_slice(&server_key);
                    (b, 32)
                }
            };
            let csk_salt = get(&params, "AUTH_PBKDF2_CSK_SALT")
                .and_then(|p| unhex(&p.1))
                .filter(|s| s.len() == 16)
                .ok_or_else(|| Error::Auth("an invalid AUTH_PBKDF2_CSK_SALT"))?;
            let sder = get(&params, "AUTH_PBKDF2_SDER_COUNT")
                .and_then(|p| p.1.parse::<u32>().ok())
                .filter(|n| (3..=100_000_000).contains(n))
                .unwrap_or(3);
            let hexed = hex_upper(&buf);
            buf.clear();
            let k = pbkdf2_sha512(hexed.as_bytes(), &csk_salt, sder)?;
            k.get(..n).unwrap_or_default().to_vec()
        } else {
            if *vfr_type != VERIFIER_11G {
                return Err(Error::Auth("an unsupported key derivation"));
            }
            let mut x = [0u8; 24];
            for (i, b) in x.iter_mut().enumerate() {
                *b = server_key.get(16 + i).copied().unwrap_or(0) ^ client_key.get(16 + i).copied().unwrap_or(0);
            }
            let a = md5::Md5::digest(&x[..16]);
            let b = md5::Md5::digest(&x[16..]);
            let mut k = a.to_vec();
            k.extend_from_slice(&b);
            k.truncate(24);
            k
        };
        let mut prefix = [0u8; 16];
        dbio_core::random::fill_random(&mut prefix)?;
        let mut plain = prefix.to_vec();
        plain.extend_from_slice(password.as_bytes());
        let e_password = aes_cbc_encrypt(&pass_key, &plain, true)?;
        let e_speedy = if *vfr_type == VERIFIER_12C {
            dbio_core::random::fill_random(&mut prefix)?;
            let mut plain = prefix.to_vec();
            plain.extend_from_slice(&speedy);
            Some(aes_cbc_encrypt(&pass_key, &plain, false)?)
        } else {
            None
        };

        Ok((e_client_key, e_password, e_speedy))
    }
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let b = s.as_bytes();
    if !b.len().is_multiple_of(2) {
        return None;
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    b.chunks_exact(2).map(|p| Some(digit(*p.first()?)? << 4 | digit(*p.get(1)?)?)).collect()
}

fn hex_upper(b: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut s = String::with_capacity(2 * b.len());
    for &c in b {
        for d in [c >> 4, c & 15] {
            s.push(HEX.get(d as usize).copied().unwrap_or(b'0') as char);
        }
    }
    s
}

/// PBKDF2 with HMAC-SHA-512, one block.
fn pbkdf2_sha512(password: &[u8], salt: &[u8], iterations: u32) -> Result<Vec<u8>> {
    let prf = <Hmac<Sha512> as KeyInit>::new_from_slice(password).map_err(|_| Error::Auth("HMAC refused the key"))?;
    let mut m = prf.clone();
    m.update(salt);
    m.update(&1u32.to_be_bytes());
    let mut u: [u8; 64] = m.finalize().into_bytes().into();
    let mut out = u;
    for _ in 1..iterations {
        let mut m = prf.clone();
        m.update(&u);
        u = m.finalize().into_bytes().into();
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    Ok(out.to_vec())
}

/// The AES cipher of a key's length.
pub(crate) enum Aes {
    A128(Box<aes::Aes128>),
    A192(Box<aes::Aes192>),
    A256(Box<aes::Aes256>),
}

impl Aes {
    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        let bad = |_| Error::Auth("an AES key of the wrong length");
        Ok(match key.len() {
            16 => Aes::A128(Box::new(aes::Aes128::new_from_slice(key).map_err(bad)?)),
            24 => Aes::A192(Box::new(aes::Aes192::new_from_slice(key).map_err(bad)?)),
            32 => Aes::A256(Box::new(aes::Aes256::new_from_slice(key).map_err(bad)?)),
            _ => return Err(Error::Auth("an AES key of the wrong length")),
        })
    }

    /// Takes a new key in place, with no allocation when its length is
    /// the same.
    pub(crate) fn rekey(&mut self, key: &[u8]) -> Result<()> {
        let bad = |_| Error::Auth("an AES key of the wrong length");
        match (self, key.len()) {
            (Aes::A128(c), 16) => **c = aes::Aes128::new_from_slice(key).map_err(bad)?,
            (Aes::A192(c), 24) => **c = aes::Aes192::new_from_slice(key).map_err(bad)?,
            (Aes::A256(c), 32) => **c = aes::Aes256::new_from_slice(key).map_err(bad)?,
            (me, _) => *me = Aes::new(key)?,
        }
        Ok(())
    }

    pub(crate) fn encrypt(&self, block: &mut [u8]) {
        let b = GenericArray::from_mut_slice(block);
        match self {
            Aes::A128(c) => c.encrypt_block(b),
            Aes::A192(c) => c.encrypt_block(b),
            Aes::A256(c) => c.encrypt_block(b),
        }
    }

    pub(crate) fn decrypt(&self, block: &mut [u8]) {
        let b = GenericArray::from_mut_slice(block);
        match self {
            Aes::A128(c) => c.decrypt_block(b),
            Aes::A192(c) => c.decrypt_block(b),
            Aes::A256(c) => c.decrypt_block(b),
        }
    }
}

/// Decrypts hex text, CBC with a zero IV; with `padding`, PKCS#5 padding
/// is taken off if it is there.
fn aes_cbc_decrypt(key: &[u8], text: &str, padding: bool) -> Result<Vec<u8>> {
    let mut data = unhex(text).ok_or_else(|| Error::Auth("an invalid encrypted session key"))?;
    if data.is_empty() || data.len() % 16 != 0 {
        return Err(Error::Auth("an invalid encrypted session key"));
    }
    let c = Aes::new(key)?;
    let mut prev = [0u8; 16];
    for block in data.chunks_exact_mut(16) {
        let mut this = [0u8; 16];
        this.copy_from_slice(block);
        c.decrypt(block);
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        prev = this;
    }
    if padding {
        if let Some(&n) = data.last() {
            let n = n as usize;
            if (1..16).contains(&n) && data.len() >= n && data.iter().rev().take(n).all(|&b| b as usize == n) {
                data.truncate(data.len() - n);
            }
        }
    }
    Ok(data)
}

/// Encrypts after PKCS#5 padding, CBC with a zero IV, returning upper-case
/// hex; without `padding` the ciphertext is cut to the input's length.
fn aes_cbc_encrypt(key: &[u8], data: &[u8], padding: bool) -> Result<String> {
    let c = Aes::new(key)?;
    let n = 16 - data.len() % 16;
    let mut out = data.to_vec();
    out.resize(data.len() + n, n as u8);
    let mut prev = [0u8; 16];
    for block in out.chunks_exact_mut(16) {
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        c.encrypt(block);
        prev.copy_from_slice(block);
    }
    if !padding {
        out.truncate(data.len());
    }
    Ok(hex_upper(&out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cbc_round_trips() {
        for key_len in [16, 24, 32] {
            let key: Vec<u8> = (0..key_len as u8).collect();
            for len in [0, 1, 15, 16, 17, 48] {
                let data: Vec<u8> = (0..len as u8).map(|b| b.wrapping_mul(7)).collect();
                let hex = aes_cbc_encrypt(&key, &data, true).unwrap();
                let back = aes_cbc_decrypt(&key, &hex, true).unwrap();
                // As Oracle's own clients do, a whole block of padding is
                // left in place.
                assert_eq!(&back[..len], &data[..], "{key_len} {len}");
            }
        }
        // FIPS-197's AES-128 example, one block with a zero IV.
        let key = unhex("000102030405060708090a0b0c0d0e0f").unwrap();
        let plain = unhex("00112233445566778899aabbccddeeff").unwrap();
        let hex = aes_cbc_encrypt(&key, &plain, false).unwrap();
        assert_eq!(hex, "69C4E0D86A7B0430D8CDB78070B4C55A");
    }

    #[test]
    fn pbkdf2_matches_rfc_vectors() {
        // PBKDF2-HMAC-SHA512, "password"/"salt", 1 and 2 iterations.
        let one = pbkdf2_sha512(b"password", b"salt", 1).unwrap();
        assert_eq!(hex_upper(&one[..8]), "867F70CF1ADE02CF");
        let two = pbkdf2_sha512(b"password", b"salt", 2).unwrap();
        assert_eq!(hex_upper(&two[..8]), "E1D9C16AA681708A");
    }

    #[test]
    fn hex() {
        assert_eq!(unhex("0aFf"), Some(vec![10, 255]));
        assert_eq!(unhex("0"), None);
        assert_eq!(unhex("zz"), None);
        assert_eq!(hex_upper(&[0xab, 1]), "AB01");
    }
}
