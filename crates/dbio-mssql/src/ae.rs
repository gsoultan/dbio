//! Always Encrypted: columns the client encrypts with keys the server never
//! sees.
//!
//! A column encryption key (CEK) is stored on the server wrapped by a column
//! master key (CMK) that only the client holds, in a key store a
//! [`KeyStoreProvider`] opens. Each cell is sealed with
//! AEAD_AES_256_CBC_HMAC_SHA256: AES-256-CBC under a key derived from the
//! CEK, then an HMAC-SHA256 tag; deterministic encryption derives the IV
//! from the value, so that equal values compare equal on the server.
//!
//! Values are encrypted in their *normalized* form, which is the same for
//! every client: integers as eight bytes, times in units of 100 ns, and so
//! on. Rows are decrypted in place, into the connection's own buffers, and
//! parameters sealed into reused ones: nothing is allocated per row or per
//! statement once the keys are unwrapped and the statement described.

use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::types::TypeInfo;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit as _};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::sync::Arc;

type HmacSha256 = Hmac<Sha256>;

/// Opens column master keys: unwraps a column encryption key, as SQL Server
/// stores it, with the master key at `master_key_path`.
///
/// Register one per key store name with
/// [`Config::key_store_provider`](crate::Config::key_store_provider); the
/// name is the `KEY_STORE_PROVIDER_NAME` of `CREATE COLUMN MASTER KEY`.
pub trait KeyStoreProvider: Send + Sync {
    /// The column encryption key, unwrapped from `encrypted_key`, which was
    /// wrapped with `algorithm` (`RSA_OAEP` for the stores SQL Server
    /// documents).
    fn decrypt_column_encryption_key(
        &self,
        master_key_path: &str,
        algorithm: &str,
        encrypted_key: &[u8],
    ) -> std::result::Result<Vec<u8>, String>;
}

/// A key store of RSA private keys held in memory, each under the path a
/// column master key names: the format SQL Server's certificate and key
/// vault stores share (RSA-OAEP with SHA-1, signed with PKCS#1 v1.5 and
/// SHA-256), whatever the store's name.
#[derive(Default)]
pub struct RsaKeyStore {
    keys: Vec<(String, rsa::PrivateKey)>,
}

impl std::fmt::Debug for RsaKeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RsaKeyStore").field("paths", &self.keys.iter().map(|k| &k.0).collect::<Vec<_>>()).finish()
    }
}

impl RsaKeyStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the private key in `pem` (PKCS#8 or PKCS#1) under
    /// `master_key_path`, matched without regard to case.
    pub fn add_pem(&mut self, master_key_path: &str, pem: &str) -> Result<&mut Self> {
        use rsa::pkcs1::DecodeRsaPrivateKey;
        use rsa::pkcs8::DecodePrivateKey;
        let key = rsa::PrivateKey::from_pkcs8_pem(pem)
            .or_else(|_| rsa::PrivateKey::from_pkcs1_pem(pem))
            .map_err(|_| Error::Config("not an RSA private key in PEM"))?;
        Ok(self.add_key(master_key_path, key))
    }

    /// Adds `key` under `master_key_path`.
    pub fn add_key(&mut self, master_key_path: &str, key: rsa::PrivateKey) -> &mut Self {
        self.keys.push((master_key_path.to_lowercase(), key));
        self
    }

    fn key(&self, path: &str) -> Option<&rsa::PrivateKey> {
        let path = path.to_lowercase();
        self.keys.iter().find(|k| k.0 == path).map(|k| &k.1)
    }

    /// Wraps a new column encryption key `cek` with the master key at
    /// `master_key_path`: the `ENCRYPTED_VALUE` of `CREATE COLUMN
    /// ENCRYPTION KEY`.
    pub fn encrypt_column_encryption_key(&self, master_key_path: &str, cek: &[u8]) -> Result<Vec<u8>> {
        use rsa::signature::{RandomizedSigner, SignatureEncoding};
        let key = self.key(master_key_path).ok_or(Error::Config("no key under that master key path"))?;
        let path = utf16le(&master_key_path.to_lowercase());
        let mut rng = OsRng;
        let ct = key
            .to_public_key()
            .encrypt(&mut rng, rsa::Oaep::<sha1::Sha1>::new(), cek)
            .map_err(|_| Error::Encryption("RSA-OAEP refused the key".into()))?;
        let mut out = vec![1u8];
        out.extend_from_slice(&(path.len() as u16).to_le_bytes());
        out.extend_from_slice(&(ct.len() as u16).to_le_bytes());
        out.extend_from_slice(&path);
        out.extend_from_slice(&ct);
        let signer = rsa::pkcs1v15::SigningKey::<sha2::Sha256>::new(key.clone());
        let sig =
            signer.try_sign_with_rng(&mut rng, &out).map_err(|_| Error::Encryption("RSA refused to sign".into()))?;
        out.extend_from_slice(&sig.to_vec());
        Ok(out)
    }
}

impl KeyStoreProvider for RsaKeyStore {
    fn decrypt_column_encryption_key(
        &self,
        master_key_path: &str,
        algorithm: &str,
        encrypted_key: &[u8],
    ) -> std::result::Result<Vec<u8>, String> {
        use rsa::signature::Verifier;
        if !algorithm.eq_ignore_ascii_case("RSA_OAEP") {
            return Err(format!("the key encryption algorithm {algorithm}, not RSA_OAEP"));
        }
        let key =
            self.key(master_key_path).ok_or_else(|| format!("no key for the master key path {master_key_path}"))?;
        // Version, the key path's and the ciphertext's lengths, the path
        // (UTF-16), the ciphertext, then the signature of all that.
        let bad = || "a malformed column encryption key".to_string();
        let (&version, rest) = encrypted_key.split_first().ok_or_else(bad)?;
        if version != 1 {
            return Err(bad());
        }
        let (lens, rest) = rest.split_first_chunk::<4>().ok_or_else(bad)?;
        let path_len = u16::from_le_bytes([lens[0], lens[1]]) as usize;
        let ct_len = u16::from_le_bytes([lens[2], lens[3]]) as usize;
        let (_, rest) = rest.split_at_checked(path_len).ok_or_else(bad)?;
        let (ct, sig) = rest.split_at_checked(ct_len).ok_or_else(bad)?;
        let signed = encrypted_key.get(..encrypted_key.len() - sig.len()).ok_or_else(bad)?;
        let verifier = rsa::pkcs1v15::VerifyingKey::<sha2::Sha256>::new(key.to_public_key());
        let sig = rsa::pkcs1v15::Signature::try_from(sig).map_err(|_| bad())?;
        verifier
            .verify(signed, &sig)
            .map_err(|_| "the column encryption key's signature does not match".to_string())?;
        // Blinded, so the time it takes says nothing of the key.
        key.decrypt_blinded(&mut OsRng, rsa::Oaep::<sha1::Sha1>::new(), ct)
            .map_err(|_| "RSA-OAEP could not unwrap the key".to_string())
    }
}

/// The operating system's random numbers, for RSA.
struct OsRng;

impl rsa::rand_core::TryRng for OsRng {
    type Error = RngError;
    fn try_next_u32(&mut self) -> std::result::Result<u32, RngError> {
        let mut b = [0; 4];
        self.try_fill_bytes(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }
    fn try_next_u64(&mut self) -> std::result::Result<u64, RngError> {
        let mut b = [0; 8];
        self.try_fill_bytes(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> std::result::Result<(), RngError> {
        getrandom::getrandom(dest).map_err(|_| RngError)
    }
}

impl rsa::rand_core::TryCryptoRng for OsRng {}

/// The operating system had no random numbers to give.
#[derive(Debug)]
struct RngError;

impl std::fmt::Display for RngError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the operating system's random source failed")
    }
}

impl std::error::Error for RngError {}

fn utf16le(s: &str) -> Vec<u8> {
    s.encode_utf16().flat_map(u16::to_le_bytes).collect()
}

// ---- cell encryption -----------------------------------------------------------

/// The keys a column encryption key gives a cell.
pub(crate) struct CellKey {
    enc: aes::Aes256,
    mac: [u8; 32],
    iv: [u8; 32],
}

impl CellKey {
    /// Derives the cell keys from a 32-byte column encryption key.
    pub(crate) fn new(root: &[u8]) -> Result<Self> {
        if root.len() != 32 {
            return Err(Error::Encryption("a column encryption key that is not 256 bits".into()));
        }
        let derive = |what: &str| -> Result<[u8; 32]> {
            let label = format!(
                "Microsoft SQL Server cell {what} key with encryption algorithm:AEAD_AES_256_CBC_HMAC_SHA256 and key length:256"
            );
            let mut m = hmac_key(root)?;
            m.update(&utf16le(&label));
            Ok(m.finalize().into_bytes().into())
        };
        let enc = derive("encryption")?;
        Ok(Self {
            enc: aes::Aes256::new_from_slice(&enc).map_err(|_| Error::Encryption("AES refused the key".into()))?,
            mac: derive("MAC")?,
            iv: derive("IV")?,
        })
    }
}

fn hmac_key(key: &[u8]) -> Result<HmacSha256> {
    <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| Error::Encryption("HMAC refused the key".into()))
}

const VERSION: u8 = 1;
const BLOCK: usize = 16;

/// The tag over a cell: version, IV, ciphertext, and the version's length.
fn tag(key: &CellKey, iv: &[u8], ct: &[u8]) -> Result<[u8; 32]> {
    let mut m = hmac_key(&key.mac)?;
    m.update(&[VERSION]);
    m.update(iv);
    m.update(ct);
    m.update(&[1]);
    Ok(m.finalize().into_bytes().into())
}

/// Decrypts the cell `buf[at..]` in place, leaving the plaintext there.
pub(crate) fn open(key: &CellKey, buf: &mut Vec<u8>, at: usize) -> Result<()> {
    let bad = || Error::Encryption("a cell that does not decrypt: a wrong key, or tampered with".into());
    let cell = buf.get(at..).ok_or_else(bad)?;
    if cell.len() < 1 + 32 + 2 * BLOCK || cell.first() != Some(&VERSION) || (cell.len() - 49) % BLOCK != 0 {
        return Err(bad());
    }
    let (head, ct) = cell.split_at(1 + 32 + BLOCK);
    let (want, iv) = head.get(1..).ok_or_else(bad)?.split_at(32);
    let got = tag(key, iv, ct)?;
    if want.iter().zip(got.iter()).fold(0u8, |a, (x, y)| a | (x ^ y)) != 0 {
        return Err(bad());
    }
    let mut prev = [0u8; BLOCK];
    prev.copy_from_slice(iv);
    // The plaintext is written over the header as it is found.
    let n = ct.len();
    let start = at + 1 + 32 + BLOCK;
    for i in 0..n / BLOCK {
        let from = start + i * BLOCK;
        let mut block = [0u8; BLOCK];
        block.copy_from_slice(buf.get(from..from + BLOCK).ok_or_else(bad)?);
        let c = block;
        key.enc.decrypt_block(GenericArray::from_mut_slice(&mut block));
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        prev = c;
        buf.get_mut(at + i * BLOCK..at + (i + 1) * BLOCK).ok_or_else(bad)?.copy_from_slice(&block);
    }
    // PKCS#7 padding.
    let pad = *buf.get(at + n - 1).ok_or_else(bad)? as usize;
    if pad == 0 || pad > BLOCK || buf.get(at + n - pad..at + n).is_none_or(|p| p.iter().any(|&b| b as usize != pad)) {
        return Err(bad());
    }
    buf.truncate(at + n - pad);
    Ok(())
}

/// Encrypts `plain` into `out`, appended.
pub(crate) fn seal(key: &CellKey, deterministic: bool, plain: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut iv = [0u8; BLOCK];
    if deterministic {
        let mut m = hmac_key(&key.iv)?;
        m.update(plain);
        let h: [u8; 32] = m.finalize().into_bytes().into();
        iv.copy_from_slice(h.get(..BLOCK).unwrap_or(&[0; BLOCK]));
    } else {
        getrandom::getrandom(&mut iv).map_err(|_| Error::Encryption("no random numbers for an IV".into()))?;
    }
    let at = out.len();
    out.push(VERSION);
    out.extend_from_slice(&[0; 32]);
    out.extend_from_slice(&iv);
    let ct_at = out.len();
    let mut prev = iv;
    let pad = BLOCK - plain.len() % BLOCK;
    let blocks = plain.len() / BLOCK + 1;
    for i in 0..blocks {
        let mut block = [pad as u8; BLOCK];
        let src = plain.get(i * BLOCK..).unwrap_or_default();
        let take = src.len().min(BLOCK);
        block.get_mut(..take).unwrap_or_default().copy_from_slice(src.get(..take).unwrap_or_default());
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        key.enc.encrypt_block(GenericArray::from_mut_slice(&mut block));
        out.extend_from_slice(&block);
        prev = block;
    }
    let t = tag(key, &iv, out.get(ct_at..).unwrap_or_default())?;
    out.get_mut(at + 1..at + 33).unwrap_or_default().copy_from_slice(&t);
    Ok(())
}

// ---- normalization -------------------------------------------------------------

/// The bytes a `time` of `scale` takes on the wire.
fn time_len(scale: u8) -> usize {
    match scale {
        0..=2 => 3,
        3..=4 => 4,
        _ => 5,
    }
}

fn pow10(n: u8) -> u64 {
    10u64.pow(n.min(7) as u32)
}

fn le(b: &[u8]) -> u64 {
    b.iter().rev().fold(0, |a, &x| a << 8 | x as u64)
}

/// Turns the normalized plaintext at `buf[at..]` into the base type's value
/// as the protocol sends it, in place.
pub(crate) fn denormalize(base: &TypeInfo, buf: &mut Vec<u8>, at: usize) -> Result<()> {
    let bad = || Error::Encryption("a decrypted value that does not fit its column's type".into());
    let n = buf.len().checked_sub(at).ok_or_else(bad)?;
    match base.ty {
        ty::INTN | ty::BITN | ty::INT1 | ty::INT2 | ty::INT4 | ty::INT8 | ty::BIT => {
            if n != 8 {
                return Err(bad());
            }
            buf.truncate(at + (base.size as usize).clamp(1, 8));
        }
        ty::MONEYN | ty::MONEY | ty::MONEY4 if base.size == 4 => {
            // Small money: the low half of the eight bytes.
            if n != 8 {
                return Err(bad());
            }
            buf.copy_within(at + 4..at + 8, at);
            buf.truncate(at + 4);
        }
        ty::DECIMALN | ty::NUMERICN | ty::DECIMAL | ty::NUMERIC => {
            let want = (base.size as usize).max(1);
            if n < want {
                return Err(bad());
            }
            if buf.get(at + want..).is_some_and(|rest| rest.iter().any(|&b| b != 0)) {
                return Err(bad());
            }
            buf.truncate(at + want);
        }
        ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => {
            // The time in 100 ns units, in five bytes; then the date and
            // offset as they are.
            let rest = match base.ty {
                ty::TIMEN => 0,
                ty::DATETIME2N => 3,
                _ => 5,
            };
            if n != 5 + rest {
                return Err(bad());
            }
            let ticks = le(buf.get(at..at + 5).ok_or_else(bad)?) / pow10(7 - base.scale.min(7));
            let w = time_len(base.scale);
            let tb = ticks.to_le_bytes();
            buf.get_mut(at..at + w).ok_or_else(bad)?.copy_from_slice(tb.get(..w).ok_or_else(bad)?);
            buf.copy_within(at + 5..at + 5 + rest, at + w);
            buf.truncate(at + w + rest);
        }
        ty::BIGCHAR | ty::NCHAR => {
            // Fixed-length text comes back padded, as the server pads it.
            let size = base.size as usize;
            if n < size {
                if base.ty == ty::NCHAR {
                    for _ in 0..(size - n) / 2 {
                        buf.extend_from_slice(&[b' ', 0]);
                    }
                } else {
                    buf.resize(at + size, b' ');
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// The normalized form of `wire`, a value of `base` as the protocol sends
/// it, appended to `out`.
pub(crate) fn normalize(base: &TypeInfo, wire: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let bad = || Error::Encryption("a parameter that does not fit its type".into());
    match base.ty {
        ty::INTN | ty::INT1 | ty::INT2 | ty::INT4 | ty::INT8 => {
            let v: i64 = match wire.len() {
                1 => i64::from(*wire.first().ok_or_else(bad)?),
                2 | 4 | 8 => {
                    let neg = wire.last().is_some_and(|&b| b & 0x80 != 0);
                    let mut b = [if neg { 0xff } else { 0 }; 8];
                    b.get_mut(..wire.len()).ok_or_else(bad)?.copy_from_slice(wire);
                    i64::from_le_bytes(b)
                }
                _ => return Err(bad()),
            };
            out.extend_from_slice(&v.to_le_bytes());
        }
        ty::BITN | ty::BIT => out.extend_from_slice(&u64::from(wire.first().is_some_and(|&b| b != 0)).to_le_bytes()),
        ty::MONEYN | ty::MONEY | ty::MONEY4 if wire.len() == 4 => {
            let v = i64::from(i32::from_le_bytes(wire.try_into().map_err(|_| bad())?));
            out.extend_from_slice(&((v >> 32) as i32).to_le_bytes());
            out.extend_from_slice(&(v as u32).to_le_bytes());
        }
        ty::DECIMALN | ty::NUMERICN | ty::DECIMAL | ty::NUMERIC => {
            // The sign, then the magnitude in sixteen bytes.
            let (&sign, m) = wire.split_first().ok_or_else(bad)?;
            if m.len() > 16 {
                return Err(bad());
            }
            out.push(sign);
            out.extend_from_slice(m);
            out.resize(out.len() + 16 - m.len(), 0);
        }
        ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => {
            let w = time_len(base.scale);
            let t = wire.get(..w).ok_or_else(bad)?;
            let ticks = le(t).checked_mul(pow10(7 - base.scale.min(7))).ok_or_else(bad)?;
            out.extend_from_slice(ticks.to_le_bytes().get(..5).ok_or_else(bad)?);
            out.extend_from_slice(wire.get(w..).unwrap_or_default());
        }
        _ => out.extend_from_slice(wire),
    }
    Ok(())
}

// ---- keys ----------------------------------------------------------------------

/// A column encryption key as the server identifies it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CekId {
    pub(crate) db: u32,
    pub(crate) id: u32,
    pub(crate) version: u32,
    pub(crate) md: [u8; 8],
}

/// One wrapping of a column encryption key.
pub(crate) struct CekValue {
    pub(crate) encrypted: Vec<u8>,
    pub(crate) store: String,
    pub(crate) path: String,
    pub(crate) algorithm: String,
}

/// The connection's key store providers, and the keys they unwrapped.
#[derive(Default)]
pub(crate) struct Keys {
    pub(crate) providers: Vec<(String, Arc<dyn KeyStoreProvider>)>,
    cache: Vec<(CekId, Arc<CellKey>)>,
}

impl Keys {
    /// The cell keys of a column encryption key, unwrapped once.
    pub(crate) fn resolve(&mut self, id: CekId, values: &[CekValue]) -> Result<Arc<CellKey>> {
        if let Some((_, k)) = self.cache.iter().find(|(i, _)| *i == id) {
            return Ok(k.clone());
        }
        let mut why = String::new();
        for v in values {
            let Some((_, p)) = self.providers.iter().find(|(n, _)| n.eq_ignore_ascii_case(&v.store)) else {
                why = format!("no key store provider named {}", v.store);
                continue;
            };
            match p.decrypt_column_encryption_key(&v.path, &v.algorithm, &v.encrypted) {
                Ok(root) => {
                    let k = Arc::new(CellKey::new(&root)?);
                    if self.cache.len() >= 1024 {
                        self.cache.remove(0);
                    }
                    self.cache.push((id, k.clone()));
                    return Ok(k);
                }
                Err(e) => why = e,
            }
        }
        Err(Error::Encryption(format!("the column encryption key could not be unwrapped: {why}").into()))
    }
}

/// A column encryption key, or why it could not be had.
pub(crate) type KeyOrWhy = std::result::Result<Arc<CellKey>, Box<str>>;

/// How a column's or a parameter's values are encrypted.
#[derive(Clone)]
pub(crate) struct Crypto {
    /// The plaintext's type.
    pub(crate) base: TypeInfo,
    /// The key, or why it could not be had: told when a value is read,
    /// so the reply can still be read to its end.
    pub(crate) key: KeyOrWhy,
    pub(crate) deterministic: bool,
}

impl std::fmt::Debug for Crypto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Crypto").field("base", &self.base).field("deterministic", &self.deterministic).finish()
    }
}

/// How one parameter of a statement is encrypted, as the server described
/// it: the key, and what goes after the value.
pub(crate) struct ParamCrypto {
    pub(crate) key: Arc<CellKey>,
    pub(crate) deterministic: bool,
    /// Algorithm, encryption type, database, key id, version, metadata
    /// version and normalization rule: the ParamCipherInfo after the type.
    pub(crate) cipher_info: [u8; 23],
}

/// A statement's parameters, described: `None` for those sent in the clear.
pub(crate) struct Plan {
    pub(crate) sql: Box<str>,
    pub(crate) decl: Box<[u8]>,
    pub(crate) params: Vec<Option<ParamCrypto>>,
}

/// A connection's Always Encrypted state.
#[derive(Default)]
pub(crate) struct State {
    pub(crate) keys: Keys,
    /// Statements described, most recent last.
    pub(crate) plans: Vec<Plan>,
    /// Set while a statement is described, which runs one of its own.
    pub(crate) describing: bool,
    /// The server acknowledged the feature at login.
    pub(crate) acked: bool,
    /// A plaintext being normalized, and the parameters being rewritten.
    pub(crate) plain: Vec<u8>,
    pub(crate) out: Vec<u8>,
    /// A long value's chunks, gathered.
    pub(crate) gather: Vec<u8>,
}

/// The most statements whose description is kept.
pub(crate) const MAX_PLANS: usize = 256;

/// One parameter of the connection's own encoding, `[name][status][TYPE_INFO][value]`.
pub(crate) struct ParamParts {
    /// Where the TYPE_INFO starts and ends, and the value (its length or
    /// PLP framing included).
    pub(crate) ti: (usize, usize),
    pub(crate) end: usize,
    pub(crate) info: TypeInfo,
    /// The value's bytes, `None` for NULL, gathered if sent in chunks.
    pub(crate) value: Option<(usize, usize)>,
    pub(crate) plp: bool,
}

/// Where the parameter `name` (`@p1`) is in a declaration such as
/// `@p1 int,@p2 decimal(10,2)`, case ignored.
pub(crate) fn decl_index(decl: &[u8], name: &str) -> Option<usize> {
    let mut depth = 0u32;
    let mut start = 0;
    let mut i = 0;
    for (at, &b) in decl.iter().chain(std::iter::once(&b',')).enumerate() {
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                let item = decl.get(start..at)?.trim_ascii_start();
                let end = item.iter().position(|c| c.is_ascii_whitespace()).unwrap_or(item.len());
                if item.get(..end)?.eq_ignore_ascii_case(name.as_bytes()) {
                    return Some(i);
                }
                i += 1;
                start = at + 1;
            }
            _ => {}
        }
    }
    None
}

/// Finds the parts of the parameter at `buf[at..]`.
pub(crate) fn param_parts(buf: &[u8], at: usize) -> Result<ParamParts> {
    let bad = || Error::Encryption("a parameter of a type Always Encrypted does not take".into());
    let get = |i: usize| buf.get(i).copied().ok_or_else(bad);
    let u16at = |i: usize| -> Result<usize> { Ok(u16::from_le_bytes([get(i)?, get(i + 1)?]) as usize) };
    // An unnamed parameter: a zero-length name, then the status.
    let name_len = get(at)? as usize;
    let ti0 = at + 1 + 2 * name_len + 1;
    let code = get(ti0)?;
    let mut info = TypeInfo { ty: code, ..TypeInfo::default() };
    let (ti_end, prefix): (usize, u8) = match code {
        ty::INTN | ty::BITN | ty::FLTN | ty::MONEYN | ty::DATETIMEN | ty::GUID => {
            info.size = u32::from(get(ti0 + 1)?);
            (ti0 + 2, 1)
        }
        ty::DECIMALN | ty::NUMERICN => {
            info.size = u32::from(get(ti0 + 1)?);
            info.precision = get(ti0 + 2)?;
            info.scale = get(ti0 + 3)?;
            (ti0 + 4, 1)
        }
        ty::DATEN => {
            info.size = 3;
            (ti0 + 1, 1)
        }
        ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => {
            info.scale = get(ti0 + 1)?;
            (ti0 + 2, 1)
        }
        ty::NVARCHAR | ty::NCHAR | ty::BIGVARCHAR | ty::BIGCHAR => {
            let n = u16at(ti0 + 1)?;
            info.size = n as u32;
            info.plp = n == 0xffff;
            let mut c = [0u8; 5];
            c.copy_from_slice(buf.get(ti0 + 3..ti0 + 8).ok_or_else(bad)?);
            info.collation = crate::types::Collation(c);
            (ti0 + 8, 2)
        }
        ty::BIGVARBINARY | ty::BIGBINARY => {
            let n = u16at(ti0 + 1)?;
            info.size = n as u32;
            info.plp = n == 0xffff;
            (ti0 + 3, 2)
        }
        _ => return Err(bad()),
    };
    info.set_kind();
    let (value, end) = if info.plp {
        let total = buf.get(ti_end..ti_end + 8).ok_or_else(bad)?;
        if total == [0xff; 8] {
            (None, ti_end + 8)
        } else {
            // Chunks, each its length then its bytes, to a zero length.
            let mut p = ti_end + 8;
            let first = p;
            loop {
                let n: [u8; 4] = buf.get(p..p + 4).and_then(|b| b.try_into().ok()).ok_or_else(bad)?;
                let n = u32::from_le_bytes(n) as usize;
                p += 4;
                if n == 0 {
                    break;
                }
                p = p.checked_add(n).filter(|&e| e <= buf.len()).ok_or_else(bad)?;
            }
            (Some((first, p)), p)
        }
    } else if prefix == 2 {
        match u16at(ti_end)? {
            0xffff => (None, ti_end + 2),
            n => (Some((ti_end + 2, ti_end + 2 + n)), ti_end + 2 + n),
        }
    } else {
        match get(ti_end)? as usize {
            0 => (None, ti_end + 1),
            n => (Some((ti_end + 1, ti_end + 1 + n)), ti_end + 1 + n),
        }
    };
    if end > buf.len() {
        return Err(bad());
    }
    Ok(ParamParts { ti: (ti0, ti_end), end, info, value, plp: info.plp })
}

/// The bytes of a PLP value's chunks, gathered into `out`.
pub(crate) fn gather_plp(chunks: &[u8], out: &mut Vec<u8>) {
    let mut p = 0;
    while let Some(n) = chunks.get(p..p + 4).and_then(|b| <[u8; 4]>::try_from(b).ok()) {
        let n = u32::from_le_bytes(n) as usize;
        p += 4;
        if n == 0 {
            break;
        }
        out.extend_from_slice(chunks.get(p..p + n).unwrap_or_default());
        p += n;
    }
}

/// Rewrites the parameters in `pbuf` into `out`, those `plan` says go
/// encrypted sealed: sent as `varbinary`, their own type and the key's
/// identity after the value.
pub(crate) fn seal_params(
    plan: &[Option<ParamCrypto>],
    pbuf: &[u8],
    plain: &mut Vec<u8>,
    out: &mut Vec<u8>,
    gather: &mut Vec<u8>,
) -> Result<()> {
    out.clear();
    let mut at = 0;
    let mut i = 0;
    while at < pbuf.len() {
        let parts = param_parts(pbuf, at)?;
        match plan.get(i).and_then(Option::as_ref) {
            None => out.extend_from_slice(pbuf.get(at..parts.end).unwrap_or_default()),
            Some(pc) => {
                let status_at = parts.ti.0 - 1;
                out.extend_from_slice(pbuf.get(at..status_at).unwrap_or_default());
                out.push(pbuf.get(status_at).copied().unwrap_or(0) | 0x08);
                plain.clear();
                let sealed_at = out.len();
                match parts.value {
                    None => out.extend_from_slice(&[ty::BIGVARBINARY, 0x40, 0x1f, 0xff, 0xff]),
                    Some((s, e)) => {
                        let wire = pbuf.get(s..e).unwrap_or_default();
                        if parts.plp {
                            gather.clear();
                            gather_plp(wire, gather);
                            normalize(&parts.info, gather, plain)?;
                        } else {
                            normalize(&parts.info, wire, plain)?;
                        }
                        // The ciphertext, then its framing put in front.
                        let ct_at = out.len();
                        seal(&pc.key, pc.deterministic, plain, out)?;
                        let n = out.len() - ct_at;
                        if n <= 8000 {
                            let head = [ty::BIGVARBINARY, 0x40, 0x1f, n as u8, (n >> 8) as u8];
                            out.splice(sealed_at..sealed_at, head);
                        } else {
                            let mut head = [0u8; 15];
                            head[..3].copy_from_slice(&[ty::BIGVARBINARY, 0xff, 0xff]);
                            head[3..11].copy_from_slice(&(n as u64).to_le_bytes());
                            head[11..].copy_from_slice(&(n as u32).to_le_bytes());
                            out.splice(sealed_at..sealed_at, head);
                            out.extend_from_slice(&[0, 0, 0, 0]);
                        }
                    }
                }
                out.extend_from_slice(pbuf.get(parts.ti.0..parts.ti.1).unwrap_or_default());
                out.extend_from_slice(&pc.cipher_info);
            }
        }
        at = parts.end;
        i += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Random and cut bytes are an error or a value, never a panic.
    #[test]
    fn broken_input_never_panics() {
        let key = CellKey::new(&[7; 32]).unwrap();
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let mut good = Vec::new();
        seal(&key, true, b"a value of some length", &mut good).unwrap();
        let types = [
            ty::INTN,
            ty::BITN,
            ty::DECIMALN,
            ty::TIMEN,
            ty::DATETIME2N,
            ty::DATETIMEOFFSETN,
            ty::MONEYN,
            ty::NVARCHAR,
        ];
        for round in 0..20_000 {
            let n = (next() % 120) as usize;
            let mut buf: Vec<u8> = if round % 2 == 0 {
                (0..n).map(|_| next() as u8).collect()
            } else {
                let mut b = good.clone();
                b.truncate(n.min(b.len()));
                let at = n % b.len().max(1);
                if let Some(v) = b.get_mut(at) {
                    *v ^= next() as u8 | 1;
                }
                b
            };
            let _ = open(&key, &mut buf, 0);
            let info = TypeInfo {
                ty: types[(next() % types.len() as u64) as usize],
                scale: (next() % 9) as u8,
                size: (next() % 20) as u32,
                ..TypeInfo::default()
            };
            let mut b2 = buf.clone();
            let _ = denormalize(&info, &mut b2, 0);
            let mut out = Vec::new();
            let _ = normalize(&info, &buf, &mut out);
            let _ = param_parts(&buf, 0);
            let mut g = Vec::new();
            gather_plp(&buf, &mut g);
            let _ = decl_index(&buf, "@p1");
        }
    }

    #[test]
    fn declarations_name_their_parameters() {
        let d = b"@p1 int,@p2 decimal(10,2), @P3 nvarchar(50) OUTPUT";
        assert_eq!(decl_index(d, "@p1"), Some(0));
        assert_eq!(decl_index(d, "@p2"), Some(1));
        assert_eq!(decl_index(d, "@p3"), Some(2));
        assert_eq!(decl_index(d, "@p4"), None);
        assert_eq!(decl_index(b"", "@p1"), None);
    }

    #[test]
    fn cells_round_trip_and_refuse_tampering() {
        let key = CellKey::new(&[7u8; 32]).unwrap();
        for det in [true, false] {
            for n in [0usize, 1, 15, 16, 17, 100] {
                let plain: Vec<u8> = (0..n).map(|i| i as u8).collect();
                let mut out = vec![9, 9];
                seal(&key, det, &plain, &mut out).unwrap();
                let mut again = vec![9, 9];
                seal(&key, det, &plain, &mut again).unwrap();
                assert_eq!(out == again, det, "deterministic {det}");
                let sealed = out.clone();
                open(&key, &mut out, 2).unwrap();
                assert_eq!(out.get(2..).unwrap(), &plain[..]);
                for i in 2..sealed.len() {
                    let mut t = sealed.clone();
                    t[i] ^= 1;
                    assert!(open(&key, &mut t, 2).is_err());
                }
                for cut in 2..sealed.len() {
                    let mut t = sealed[..cut].to_vec();
                    assert!(open(&key, &mut t, 2).is_err());
                }
            }
        }
    }

    #[test]
    fn normalization_round_trips() {
        let t = |code: u8, size: u32, scale: u8| {
            let mut t = TypeInfo { ty: code, size, scale, ..TypeInfo::default() };
            t.set_kind();
            t
        };
        let cases: [(TypeInfo, &[u8]); 9] = [
            (t(ty::INTN, 4, 0), &(-5i32).to_le_bytes()),
            (t(ty::INTN, 1, 0), &[200]),
            (t(ty::INTN, 2, 0), &(-300i16).to_le_bytes()),
            (t(ty::BITN, 1, 0), &[1]),
            (t(ty::MONEYN, 4, 0), &(-12345i32).to_le_bytes()),
            (t(ty::DECIMALN, 5, 0), &[0, 1, 2, 3, 4]),
            (t(ty::TIMEN, 0, 3), &[0x10, 0x20, 0x30, 0x01]),
            (t(ty::DATETIME2N, 0, 2), &[1, 2, 3, 9, 8, 7]),
            (t(ty::DATETIMEOFFSETN, 0, 7), &[1, 2, 3, 4, 5, 9, 8, 7, 0x3c, 0]),
        ];
        for (info, wire) in cases {
            let mut out = vec![0xee];
            normalize(&info, wire, &mut out).unwrap();
            denormalize(&info, &mut out, 1).unwrap();
            assert_eq!(out.get(1..).unwrap(), wire, "{:?}", info.ty);
        }
    }
}
