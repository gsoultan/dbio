//! TTC, the format of the messages inside TNS data packets: constants,
//! encoders into the write buffer, and a reader over received bytes.
//!
//! Replies are parsed with [`Rd`], synchronously, over the bytes received
//! so far. A message cut short by the end of what has arrived stops with
//! [`Stop::Short`], saying how many more bytes it needs at least; the
//! caller reads packets until they are there and parses the message again
//! from its start. Nothing a parse writes before it stops is kept, so a
//! second parse sees the state of the first.

// TNS packet types.
pub(crate) const PKT_CONNECT: u8 = 1;
pub(crate) const PKT_ACCEPT: u8 = 2;
pub(crate) const PKT_REFUSE: u8 = 4;
pub(crate) const PKT_REDIRECT: u8 = 5;
pub(crate) const PKT_DATA: u8 = 6;
pub(crate) const PKT_RESEND: u8 = 11;
pub(crate) const PKT_MARKER: u8 = 12;

/// The TNS versions offered: 300 (Oracle 8) to 317 (Oracle 23).
pub(crate) const TNS_VERSION: u16 = 317;
pub(crate) const TNS_LO_VERSION: u16 = 300;
/// The session data unit asked for: the largest packet either side sends.
pub(crate) const SDU: u32 = 0x0020_0000;
/// The largest packet accepted, whatever was negotiated.
pub(crate) const MAX_PACKET: usize = 1 << 24;

// TTC message types.
pub(crate) const MSG_PROTOCOL: u8 = 1;
pub(crate) const MSG_DATA_TYPES: u8 = 2;
pub(crate) const MSG_FUNCTION: u8 = 3;
pub(crate) const MSG_ONEWAY_FUNCTION: u8 = 26;
pub(crate) const MSG_ERROR: u8 = 4;
pub(crate) const MSG_ROW_HEADER: u8 = 6;
pub(crate) const MSG_ROW_DATA: u8 = 7;
pub(crate) const MSG_PARAMETER: u8 = 8;
pub(crate) const MSG_STATUS: u8 = 9;
pub(crate) const MSG_IO_VECTOR: u8 = 11;
pub(crate) const MSG_LOB_DATA: u8 = 14;
pub(crate) const MSG_WARNING: u8 = 15;
pub(crate) const MSG_DESCRIBE: u8 = 16;
pub(crate) const MSG_PIGGYBACK: u8 = 17;
pub(crate) const MSG_FLUSH_OUT_BINDS: u8 = 19;
pub(crate) const MSG_BIT_VECTOR: u8 = 21;
pub(crate) const MSG_SERVER_SIDE_PIGGYBACK: u8 = 23;
pub(crate) const MSG_IMPLICIT_RESULTSET: u8 = 27;

// TTC function codes.
pub(crate) const FN_REEXECUTE: u8 = 4;
pub(crate) const FN_FETCH: u8 = 5;
pub(crate) const FN_LOGOFF: u8 = 9;
pub(crate) const FN_COMMIT: u8 = 14;
pub(crate) const FN_ROLLBACK: u8 = 15;
pub(crate) const FN_REEXECUTE_AND_FETCH: u8 = 78;
pub(crate) const FN_EXECUTE: u8 = 94;
pub(crate) const FN_LOB_OP: u8 = 96;
pub(crate) const FN_CLOSE_CURSORS: u8 = 105;
pub(crate) const FN_AUTH_PHASE_TWO: u8 = 115;
pub(crate) const FN_AUTH_PHASE_ONE: u8 = 118;
pub(crate) const FN_PING: u8 = 147;
pub(crate) const FN_SESSION_RELEASE: u8 = 163;
/// A DRCP release that also ends the session.
pub(crate) const DRCP_DEAUTHENTICATE: u32 = 2;

// Execute options.
/// LOB operations.
pub(crate) const LOB_GET_LENGTH: u32 = 0x0001;
pub(crate) const LOB_READ: u32 = 0x0002;
pub(crate) const LOB_TRIM: u32 = 0x0020;
pub(crate) const LOB_WRITE: u32 = 0x0040;
pub(crate) const LOB_GET_CHUNK_SIZE: u32 = 0x4000;

pub(crate) const OP_PARSE: u32 = 0x1;
pub(crate) const OP_BIND: u32 = 0x8;
pub(crate) const OP_DEFINE: u32 = 0x10;
pub(crate) const OP_EXECUTE: u32 = 0x20;
pub(crate) const OP_FETCH: u32 = 0x40;
pub(crate) const OP_COMMIT: u32 = 0x100;
pub(crate) const OP_PLSQL_BIND: u32 = 0x400;
pub(crate) const OP_NOT_PLSQL: u32 = 0x8000;
pub(crate) const OP_PLSQL: u32 = 0x40000;
/// Runs every row of an array DML and reports the rows that failed.
pub(crate) const OP_BATCH_ERRORS: u32 = 0x80000;

/// Oracle's data type codes.
pub mod types {
    /// `VARCHAR2` and `NVARCHAR2`.
    pub const VARCHAR: u8 = 1;
    /// `NUMBER` and `FLOAT`.
    pub const NUMBER: u8 = 2;
    /// A binary integer.
    pub const BINARY_INTEGER: u8 = 3;
    /// `LONG`.
    pub const LONG: u8 = 8;
    /// `ROWID`.
    pub const ROWID: u8 = 11;
    /// `DATE`.
    pub const DATE: u8 = 12;
    /// `RAW`.
    pub const RAW: u8 = 23;
    /// `LONG RAW`.
    pub const LONG_RAW: u8 = 24;
    /// A long `VARCHAR`, as large text binds and defined LOBs travel.
    pub const LONG_VARCHAR: u8 = 94;
    /// A long `VARRAW`.
    pub const LONG_VARRAW: u8 = 95;
    /// `CHAR` and `NCHAR`.
    pub const CHAR: u8 = 96;
    /// `BINARY_FLOAT`.
    pub const BINARY_FLOAT: u8 = 100;
    /// `BINARY_DOUBLE`.
    pub const BINARY_DOUBLE: u8 = 101;
    /// A `REF CURSOR`.
    pub const CURSOR: u8 = 102;
    /// An object or collection.
    pub const OBJECT: u8 = 109;
    /// `CLOB` and `NCLOB`.
    pub const CLOB: u8 = 112;
    /// `BLOB`.
    pub const BLOB: u8 = 113;
    /// `BFILE`.
    pub const BFILE: u8 = 114;
    /// `JSON`.
    pub const JSON: u8 = 119;
    /// `VECTOR`.
    pub const VECTOR: u8 = 127;
    /// `TIMESTAMP`.
    pub const TIMESTAMP: u8 = 180;
    /// `TIMESTAMP WITH TIME ZONE`.
    pub const TIMESTAMP_TZ: u8 = 181;
    /// `INTERVAL YEAR TO MONTH`.
    pub const INTERVAL_YM: u8 = 182;
    /// `INTERVAL DAY TO SECOND`.
    pub const INTERVAL_DS: u8 = 183;
    /// `UROWID`.
    pub const UROWID: u8 = 208;
    /// `TIMESTAMP WITH LOCAL TIME ZONE`.
    pub const TIMESTAMP_LTZ: u8 = 231;
    /// `BOOLEAN` (Oracle 23).
    pub const BOOLEAN: u8 = 252;
}

// Character sets.
pub(crate) const CS_US7ASCII: u16 = 1;
pub(crate) const CS_WE8ISO8859P1: u16 = 31;
pub(crate) const CS_WE8MSWIN1252: u16 = 178;
pub(crate) const CS_UTF8: u16 = 871;
pub(crate) const CS_AL32UTF8: u16 = 873;
pub(crate) const CS_AL16UTF16: u16 = 2000;
pub(crate) const CS_AL16UTF16LE: u16 = 2002;

/// Why a parse stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    /// The bytes received end inside the message: at least this many more
    /// are needed.
    Short(usize),
    /// The message breaks the protocol.
    Bad(&'static str),
}

pub(crate) type Parse<T> = std::result::Result<T, Stop>;

/// A byte string as it lies in the bytes received.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Clr {
    /// NULL, which is also how Oracle sends an empty string.
    Null,
    /// `len` bytes from `start`.
    Bytes { start: usize, len: usize },
    /// Chunks from `start`, `len` bytes in all, to be gathered.
    Chunked { start: usize, len: usize },
}

/// A reader over received bytes, from position `p`.
pub(crate) struct Rd<'a> {
    pub(crate) b: &'a [u8],
    pub(crate) p: usize,
    /// Whether chunk lengths are compressed integers rather than bytes.
    pub(crate) big_chunks: bool,
}

impl<'a> Rd<'a> {
    #[inline(always)]
    pub(crate) fn new(b: &'a [u8], p: usize, big_chunks: bool) -> Self {
        Self { b, p, big_chunks }
    }

    #[inline(always)]
    fn short(&self, n: usize) -> Stop {
        Stop::Short(self.p.saturating_add(n).saturating_sub(self.b.len()).max(1))
    }

    /// The next `n` bytes.
    #[inline(always)]
    pub(crate) fn take(&mut self, n: usize) -> Parse<&'a [u8]> {
        let end = self.p.checked_add(n).ok_or(Stop::Bad("a length out of range"))?;
        match self.b.get(self.p..end) {
            Some(s) => {
                self.p = end;
                Ok(s)
            }
            None => Err(self.short(n)),
        }
    }

    #[inline(always)]
    pub(crate) fn skip(&mut self, n: usize) -> Parse<()> {
        self.take(n).map(drop)
    }

    #[inline(always)]
    pub(crate) fn u8(&mut self) -> Parse<u8> {
        match self.b.get(self.p) {
            Some(&v) => {
                self.p += 1;
                Ok(v)
            }
            None => Err(self.short(1)),
        }
    }

    #[inline(always)]
    pub(crate) fn u16be(&mut self) -> Parse<u16> {
        let s = self.take(2)?;
        Ok(u16::from_be_bytes([s.first().copied().unwrap_or(0), s.get(1).copied().unwrap_or(0)]))
    }

    #[inline(always)]
    pub(crate) fn u32be(&mut self) -> Parse<u32> {
        let s = self.take(4)?;
        let mut a = [0u8; 4];
        a.copy_from_slice(s.get(..4).unwrap_or(&[0; 4]));
        Ok(u32::from_be_bytes(a))
    }

    /// A compressed integer: a length byte, its top bit the sign, then
    /// that many big-endian bytes.
    #[inline]
    fn compressed(&mut self) -> Parse<(bool, u64)> {
        let n = self.u8()?;
        let neg = n & 0x80 != 0;
        let n = (n & 0x7f) as usize;
        if n == 0 {
            return Ok((false, 0));
        }
        if n > 8 {
            return Err(Stop::Bad("a compressed integer longer than 8 bytes"));
        }
        let mut v = 0u64;
        for &c in self.take(n)? {
            v = v << 8 | c as u64;
        }
        Ok((neg, v))
    }

    /// A compressed unsigned integer.
    #[inline]
    pub(crate) fn ub(&mut self) -> Parse<u64> {
        self.compressed().map(|(_, v)| v)
    }

    /// A compressed signed integer.
    #[inline]
    pub(crate) fn sb(&mut self) -> Parse<i64> {
        let (neg, v) = self.compressed()?;
        let v = v as i64;
        Ok(if neg { v.wrapping_neg() } else { v })
    }

    /// A compressed integer that must be a count or length: at least zero
    /// and at most `max`.
    #[inline]
    pub(crate) fn count(&mut self, max: usize) -> Parse<usize> {
        let v = self.sb()?;
        if v < 0 {
            return Ok(0);
        }
        if v as u64 > max as u64 {
            return Err(Stop::Bad("a count larger than allowed"));
        }
        Ok(v as usize)
    }

    /// A byte string: a length byte, or chunks after `0xFE`. `max` bounds
    /// the length of chunked ones.
    pub(crate) fn clr(&mut self, max: usize) -> Parse<Clr> {
        let n = self.u8()?;
        match n {
            0 | 0xfd | 0xff => Ok(Clr::Null),
            0xfe => {
                let start = self.p;
                let mut len = 0usize;
                loop {
                    let size = if self.big_chunks { self.sb()? } else { self.u8()? as i64 };
                    if size <= 0 {
                        return Ok(Clr::Chunked { start, len });
                    }
                    let size = size as usize;
                    len = len.saturating_add(size);
                    if len > max {
                        return Err(Stop::Bad("a value larger than the largest allowed"));
                    }
                    self.skip(size)?;
                }
            }
            n => {
                let start = self.p;
                self.skip(n as usize)?;
                Ok(Clr::Bytes { start, len: n as usize })
            }
        }
    }

    /// A byte string, which must be contiguous and short: names, messages.
    pub(crate) fn clr_slice(&mut self, max: usize) -> Parse<&'a [u8]> {
        match self.clr(max)? {
            Clr::Null => Ok(&[]),
            Clr::Bytes { start, len } => Ok(self.b.get(start..start + len).unwrap_or_default()),
            // Rare where this is used; read as empty rather than gathered.
            Clr::Chunked { .. } => Ok(&[]),
        }
    }

    /// Skips a byte string.
    #[inline]
    pub(crate) fn skip_clr(&mut self) -> Parse<()> {
        self.clr(usize::MAX).map(drop)
    }

    /// A length, then a byte string cut to it.
    pub(crate) fn dlc(&mut self, max: usize) -> Parse<&'a [u8]> {
        let n = self.sb()?;
        if n <= 0 {
            return Ok(&[]);
        }
        let s = self.clr_slice(max)?;
        Ok(s.get(..(n as usize).min(s.len())).unwrap_or(s))
    }

    /// Skips a length and a byte string.
    pub(crate) fn skip_dlc(&mut self) -> Parse<()> {
        if self.sb()? > 0 {
            self.skip_clr()?;
        }
        Ok(())
    }

    /// A key-value pair of a dictionary: key, value, flags.
    pub(crate) fn key_val(&mut self) -> Parse<(&'a [u8], &'a [u8], i64)> {
        let k = self.dlc(1 << 20)?;
        let v = self.dlc(1 << 20)?;
        let n = self.sb()?;
        Ok((k, v, n))
    }
}

/// Copies the chunks of a chunked byte string, `len` bytes from `start` in
/// `b`, into `out`.
pub(crate) fn gather(b: &[u8], start: usize, len: usize, big_chunks: bool, out: &mut Vec<u8>) -> Parse<()> {
    let mut r = Rd::new(b, start, big_chunks);
    out.reserve(len);
    loop {
        let size = if big_chunks { r.sb()? } else { r.u8()? as i64 };
        if size <= 0 {
            return Ok(());
        }
        out.extend_from_slice(r.take(size as usize)?);
    }
}

// ---- writing ------------------------------------------------------------------

/// A compressed unsigned integer.
#[inline]
pub(crate) fn put_ub(out: &mut Vec<u8>, v: u64) {
    if v == 0 {
        out.push(0);
        return;
    }
    let n = 8 - (v.leading_zeros() / 8) as usize;
    out.push(n as u8);
    out.extend_from_slice(v.to_be_bytes().get(8 - n..).unwrap_or_default());
}

/// A byte string: short ones after a length byte, long ones in chunks
/// after `0xFE`.
#[inline]
pub(crate) fn put_clr(out: &mut Vec<u8>, b: &[u8], big_chunks: bool) {
    match b.len() {
        0 => out.push(0),
        n @ 1..=0xfc => {
            out.push(n as u8);
            out.extend_from_slice(b);
        }
        _ => put_chunked(out, b, big_chunks),
    }
}

#[cold]
fn put_chunked(out: &mut Vec<u8>, b: &[u8], big_chunks: bool) {
    out.push(0xfe);
    let size = if big_chunks { 0x7fff } else { 0x40 };
    for chunk in b.chunks(size) {
        if big_chunks {
            put_ub(out, chunk.len() as u64);
        } else {
            out.push(chunk.len() as u8);
        }
        out.extend_from_slice(chunk);
    }
    out.push(0);
}

/// A key-value pair of the logon dictionary.
pub(crate) fn put_key_val(out: &mut Vec<u8>, key: &[u8], val: &[u8], flag: u32, big_chunks: bool) {
    for s in [key, val] {
        if s.is_empty() {
            out.push(0);
        } else {
            put_ub(out, s.len() as u64);
            put_clr(out, s, big_chunks);
        }
    }
    put_ub(out, flag as u64);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_round_trip() {
        for v in [0u64, 1, 0x7f, 0x80, 0xff, 0x100, 0xffff_ffff, u64::MAX] {
            let mut b = Vec::new();
            put_ub(&mut b, v);
            let mut r = Rd::new(&b, 0, true);
            assert_eq!(r.ub(), Ok(v));
            assert_eq!(r.p, b.len());
        }
        let mut r = Rd::new(&[0x82, 1, 2], 0, true);
        assert_eq!(r.sb(), Ok(-0x102));
        assert_eq!(Rd::new(&[9, 0, 0], 0, true).ub(), Err(Stop::Bad("a compressed integer longer than 8 bytes")));
        assert_eq!(Rd::new(&[2, 0], 0, true).ub(), Err(Stop::Short(1)));
    }

    #[test]
    fn byte_strings() {
        for big in [false, true] {
            for n in [0usize, 1, 252, 253, 1000, 70000] {
                let v: Vec<u8> = (0..n).map(|i| i as u8).collect();
                let mut b = Vec::new();
                put_clr(&mut b, &v, big);
                let mut r = Rd::new(&b, 0, big);
                let got = match r.clr(1 << 20).unwrap() {
                    Clr::Null => Vec::new(),
                    Clr::Bytes { start, len } => b[start..start + len].to_vec(),
                    Clr::Chunked { start, len } => {
                        let mut out = Vec::new();
                        gather(&b, start, len, big, &mut out).unwrap();
                        assert_eq!(out.len(), len);
                        out
                    }
                };
                assert_eq!(got, v);
                assert_eq!(r.p, b.len());
                // Every cut short asks for more, never more than is missing.
                for cut in 0..b.len().min(300) {
                    match Rd::new(&b[..cut], 0, big).clr(1 << 20) {
                        Err(Stop::Short(k)) => assert!(k >= 1 && k <= b.len() - cut),
                        other => panic!("{n} cut at {cut}: {other:?}"),
                    }
                }
            }
        }
        let mut b = Vec::new();
        put_clr(&mut b, &[7; 1000], true);
        assert_eq!(Rd::new(&b, 0, true).clr(999), Err(Stop::Bad("a value larger than the largest allowed")));
    }
}
