//! Protocol constants and the small codecs every packet needs.

use crate::error::{Error, Result};

pub(crate) const CLIENT_LONG_PASSWORD: u32 = 1;
pub(crate) const CLIENT_FOUND_ROWS: u32 = 1 << 1;
pub(crate) const CLIENT_LONG_FLAG: u32 = 1 << 2;
pub(crate) const CLIENT_CONNECT_WITH_DB: u32 = 1 << 3;
pub(crate) const CLIENT_COMPRESS: u32 = 1 << 5;
pub(crate) const CLIENT_LOCAL_FILES: u32 = 1 << 7;
pub(crate) const CLIENT_PROTOCOL_41: u32 = 1 << 9;
pub(crate) const CLIENT_SSL: u32 = 1 << 11;
pub(crate) const CLIENT_TRANSACTIONS: u32 = 1 << 13;
pub(crate) const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
pub(crate) const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
pub(crate) const CLIENT_PS_MULTI_RESULTS: u32 = 1 << 18;
pub(crate) const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
pub(crate) const CLIENT_CONNECT_ATTRS: u32 = 1 << 20;
pub(crate) const CLIENT_PLUGIN_AUTH_LENENC: u32 = 1 << 21;
pub(crate) const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;
/// MySQL 8.0.3 on: `resultset_metadata = NONE` leaves out result columns.
pub(crate) const CLIENT_OPTIONAL_RESULTSET_METADATA: u32 = 1 << 25;
pub(crate) const CLIENT_ZSTD_COMPRESSION_ALGORITHM: u32 = 1 << 26;
/// MariaDB's extended capability (bit 36, the fifth of the upper word): a
/// statement's result columns are sent only when they change.
pub(crate) const MARIADB_CLIENT_CACHE_METADATA: u32 = 1 << 4;

pub(crate) const COM_QUIT: u8 = 0x01;
pub(crate) const COM_QUERY: u8 = 0x03;
pub(crate) const COM_PING: u8 = 0x0e;
pub(crate) const COM_STMT_PREPARE: u8 = 0x16;
pub(crate) const COM_STMT_EXECUTE: u8 = 0x17;
pub(crate) const COM_STMT_SEND_LONG_DATA: u8 = 0x18;
pub(crate) const COM_STMT_CLOSE: u8 = 0x19;
pub(crate) const COM_RESET_CONNECTION: u8 = 0x1f;

pub(crate) const OK: u8 = 0x00;
pub(crate) const AUTH_MORE: u8 = 0x01;
pub(crate) const LOCAL_INFILE: u8 = 0xfb;
pub(crate) const EOF: u8 = 0xfe;
pub(crate) const ERR: u8 = 0xff;

/// The server is in a transaction.
pub const STATUS_IN_TRANS: u16 = 0x0001;
/// Autocommit is on.
pub const STATUS_AUTOCOMMIT: u16 = 0x0002;
pub(crate) const STATUS_MORE_RESULTS: u16 = 0x0008;
pub(crate) const STATUS_CURSOR_EXISTS: u16 = 0x0040;
pub(crate) const STATUS_LAST_ROW_SENT: u16 = 0x0080;
pub(crate) const COM_STMT_FETCH: u8 = 0x1c;
pub(crate) const CURSOR_TYPE_READ_ONLY: u8 = 0x01;

/// Reads a length-encoded integer. `None` is 0xfb, which in a text row
/// stands for NULL.
#[inline(always)]
pub(crate) fn lenenc(b: &[u8], at: &mut usize) -> Result<Option<u64>> {
    let bad = || Error::Protocol("truncated length-encoded integer");
    let first = *b.get(*at).ok_or_else(bad)?;
    *at += 1;
    let n = match first {
        0..=0xfa => return Ok(Some(first as u64)),
        0xfb => return Ok(None),
        0xfc => 2,
        0xfd => 3,
        0xfe => 8,
        0xff => return Err(Error::Protocol("0xff where a length-encoded integer was expected")),
    };
    let s = b.get(*at..*at + n).ok_or_else(bad)?;
    *at += n;
    let mut v = [0u8; 8];
    for (d, b) in v.iter_mut().zip(s) {
        *d = *b;
    }
    Ok(Some(u64::from_le_bytes(v)))
}

/// Reads a length-encoded integer that may not be NULL.
#[inline(always)]
pub(crate) fn lenenc_int(b: &[u8], at: &mut usize) -> Result<u64> {
    lenenc(b, at)?.ok_or_else(|| Error::Protocol("unexpected NULL length"))
}

/// Reads a length-encoded string, returning where its bytes are.
#[inline(always)]
pub(crate) fn lenenc_str(b: &[u8], at: &mut usize) -> Result<(usize, usize)> {
    let n = lenenc_int(b, at)?;
    let start = *at;
    if (b.len() - start) as u64 >= n {
        *at = start + n as usize;
        Ok((start, *at))
    } else {
        Err(Error::Protocol("truncated length-encoded string"))
    }
}

#[inline(always)]
pub(crate) fn put_lenenc(out: &mut Vec<u8>, v: u64) {
    match v {
        0..=0xfa => out.push(v as u8),
        0xfb..=0xffff => {
            out.push(0xfc);
            out.extend_from_slice(&(v as u16).to_le_bytes());
        }
        0x1_0000..=0xff_ffff => {
            out.push(0xfd);
            out.extend_from_slice(&(v as u32).to_le_bytes()[..3]);
        }
        _ => {
            out.push(0xfe);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

#[inline(always)]
pub(crate) fn put_lenenc_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_lenenc(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// An OK packet, or the OK that ends a result set in place of EOF.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct OkPacket {
    pub(crate) affected_rows: u64,
    pub(crate) last_insert_id: u64,
    pub(crate) status: u16,
    pub(crate) warnings: u16,
}

#[inline]
pub(crate) fn parse_ok(p: &[u8]) -> Result<OkPacket> {
    let mut at = 1;
    let affected_rows = lenenc_int(p, &mut at)?;
    let last_insert_id = lenenc_int(p, &mut at)?;
    let Some(&[s0, s1, w0, w1]) = p.get(at..at + 4) else {
        return Err(Error::Protocol("truncated OK packet"));
    };
    Ok(OkPacket {
        affected_rows,
        last_insert_id,
        status: u16::from_le_bytes([s0, s1]),
        warnings: u16::from_le_bytes([w0, w1]),
    })
}

/// The status of an old-style EOF packet: header, warnings, status.
#[inline]
pub(crate) fn parse_eof_status(p: &[u8]) -> u16 {
    match p.get(3..5) {
        Some(&[a, b]) => u16::from_le_bytes([a, b]),
        _ => 0,
    }
}

/// Whether a packet in a result set ends it: 0xfe, and shorter than a row
/// starting with an eight-byte length could be.
#[inline(always)]
pub(crate) fn is_end(p: &[u8]) -> bool {
    p.first() == Some(&EOF) && p.len() < 0xff_ffff
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lenenc_round_trip() {
        for v in [0u64, 250, 251, 0xffff, 0x1_0000, 0xff_ffff, 0x100_0000, u64::MAX] {
            let mut b = Vec::new();
            put_lenenc(&mut b, v);
            let mut at = 0;
            assert_eq!(lenenc_int(&b, &mut at).unwrap(), v);
            assert_eq!(at, b.len());
        }
        let mut at = 0;
        assert!(lenenc(&[0xfb], &mut at).unwrap().is_none());
        let mut at = 0;
        assert!(lenenc(&[0xfc, 1], &mut at).is_err());
        let mut at = 0;
        assert!(lenenc_str(&[3, b'a', b'b'], &mut at).is_err());
    }
}
