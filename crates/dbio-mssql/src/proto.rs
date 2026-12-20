//! TDS 7.4's constants, and UTF-16, which every string of the protocol is.

// Packet types.
pub(crate) const PKT_SQL_BATCH: u8 = 0x01;
pub(crate) const PKT_RPC: u8 = 0x03;
pub(crate) const PKT_REPLY: u8 = 0x04;
pub(crate) const PKT_ATTENTION: u8 = 0x06;
pub(crate) const PKT_BULK_LOAD: u8 = 0x07;
pub(crate) const PKT_LOGIN7: u8 = 0x10;
pub(crate) const PKT_PRELOGIN: u8 = 0x12;
#[cfg(feature = "gssapi")]
pub(crate) const PKT_SSPI: u8 = 0x11;

/// The last packet of a message.
pub(crate) const STATUS_EOM: u8 = 0x01;
/// With EOM: the server drops the whole message unread.
pub(crate) const STATUS_IGNORE: u8 = 0x02;
/// On a request's first packet: reset the session before running it.
pub(crate) const STATUS_RESET: u8 = 0x08;

pub(crate) const HEADER: usize = 8;

/// TDS 7.4, SQL Server 2012 and later.
pub(crate) const TDS_VERSION: u32 = 0x7400_0004;

// Tokens.
pub(crate) const TOK_RETURN_STATUS: u8 = 0x79;
pub(crate) const TOK_COLMETADATA: u8 = 0x81;
pub(crate) const TOK_ALT_METADATA: u8 = 0x88;
pub(crate) const TOK_TABNAME: u8 = 0xa4;
pub(crate) const TOK_COLINFO: u8 = 0xa5;
pub(crate) const TOK_ORDER: u8 = 0xa9;
pub(crate) const TOK_ERROR: u8 = 0xaa;
pub(crate) const TOK_INFO: u8 = 0xab;
pub(crate) const TOK_RETURN_VALUE: u8 = 0xac;
pub(crate) const TOK_LOGINACK: u8 = 0xad;
pub(crate) const TOK_FEATURE_EXT_ACK: u8 = 0xae;
pub(crate) const TOK_ROW: u8 = 0xd1;
pub(crate) const TOK_NBCROW: u8 = 0xd2;
pub(crate) const TOK_ALT_ROW: u8 = 0xd3;
pub(crate) const TOK_ENVCHANGE: u8 = 0xe3;
pub(crate) const TOK_SSPI: u8 = 0xed;
pub(crate) const TOK_FEDAUTH_INFO: u8 = 0xee;
pub(crate) const TOK_DONE: u8 = 0xfd;
pub(crate) const TOK_DONEPROC: u8 = 0xfe;
pub(crate) const TOK_DONEINPROC: u8 = 0xff;

// DONE status bits.
pub(crate) const DONE_ERROR: u16 = 0x0002;
pub(crate) const DONE_COUNT: u16 = 0x0010;
pub(crate) const DONE_ATTN: u16 = 0x0020;

// ENVCHANGE types.
pub(crate) const ENV_DATABASE: u8 = 1;
pub(crate) const ENV_PACKET_SIZE: u8 = 4;
pub(crate) const ENV_BEGIN_TRAN: u8 = 8;
pub(crate) const ENV_COMMIT_TRAN: u8 = 9;
pub(crate) const ENV_ROLLBACK_TRAN: u8 = 10;
pub(crate) const ENV_DEFECT_TRAN: u8 = 12;
pub(crate) const ENV_ROUTING: u8 = 20;

// System procedures, called by id.
pub(crate) const PROC_EXECUTESQL: u16 = 10;
pub(crate) const PROC_EXECUTE: u16 = 12;
pub(crate) const PROC_PREPEXEC: u16 = 13;
pub(crate) const PROC_UNPREPARE: u16 = 15;

/// Separates the calls of one RPC request.
pub(crate) const BATCH_FLAG: u8 = 0xff;

/// The PLP length of NULL, and of a value sent in chunks without its total.
pub(crate) const PLP_NULL: u64 = u64::MAX;
pub(crate) const PLP_UNKNOWN: u64 = u64::MAX - 1;

/// The data types of TYPE_INFO.
#[allow(missing_docs)]
pub mod types {
    pub const NULL: u8 = 0x1f;
    pub const IMAGE: u8 = 0x22;
    pub const TEXT: u8 = 0x23;
    pub const GUID: u8 = 0x24;
    pub const VARBINARY: u8 = 0x25;
    pub const INTN: u8 = 0x26;
    pub const VARCHAR: u8 = 0x27;
    pub const DATEN: u8 = 0x28;
    pub const TIMEN: u8 = 0x29;
    pub const DATETIME2N: u8 = 0x2a;
    pub const DATETIMEOFFSETN: u8 = 0x2b;
    pub const BINARY: u8 = 0x2d;
    pub const CHAR: u8 = 0x2f;
    pub const INT1: u8 = 0x30;
    pub const BIT: u8 = 0x32;
    pub const INT2: u8 = 0x34;
    pub const DECIMAL: u8 = 0x37;
    pub const INT4: u8 = 0x38;
    pub const DATETIM4: u8 = 0x3a;
    pub const FLT4: u8 = 0x3b;
    pub const MONEY: u8 = 0x3c;
    pub const DATETIME: u8 = 0x3d;
    pub const FLT8: u8 = 0x3e;
    pub const NUMERIC: u8 = 0x3f;
    pub const VARIANT: u8 = 0x62;
    pub const NTEXT: u8 = 0x63;
    pub const BITN: u8 = 0x68;
    pub const DECIMALN: u8 = 0x6a;
    pub const NUMERICN: u8 = 0x6c;
    pub const FLTN: u8 = 0x6d;
    pub const MONEYN: u8 = 0x6e;
    pub const DATETIMEN: u8 = 0x6f;
    pub const MONEY4: u8 = 0x7a;
    pub const INT8: u8 = 0x7f;
    pub const BIGVARBINARY: u8 = 0xa5;
    pub const BIGVARCHAR: u8 = 0xa7;
    pub const BIGBINARY: u8 = 0xad;
    pub const BIGCHAR: u8 = 0xaf;
    pub const NVARCHAR: u8 = 0xe7;
    pub const NCHAR: u8 = 0xef;
    pub const UDT: u8 = 0xf0;
    pub const XML: u8 = 0xf1;
}

/// Appends `s` as UTF-16LE.
#[inline]
pub(crate) fn put_utf16(out: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    if b.is_ascii() {
        out.reserve(2 * b.len());
        for &c in b {
            out.extend_from_slice(&[c, 0]);
        }
        return;
    }
    for u in s.encode_utf16() {
        out.extend_from_slice(&u.to_le_bytes());
    }
}

/// The length of `s` in UTF-16 code units.
#[inline]
pub(crate) fn utf16_len(s: &str) -> usize {
    if s.is_ascii() { s.len() } else { s.chars().map(char::len_utf16).sum() }
}

/// Appends UTF-16LE `b` to `out` as UTF-8. An unpaired surrogate becomes
/// U+FFFD, as SQL Server's own conversion does; an odd trailing byte is
/// dropped.
#[inline]
pub(crate) fn utf16_to_utf8(b: &[u8], out: &mut Vec<u8>) {
    out.reserve(b.len() / 2);
    let mut i = 0;
    // ASCII, the common case, eight bytes (four code units) at a time.
    while let Some(chunk) = b.get(i..i + 8).and_then(|c| <[u8; 8]>::try_from(c).ok()) {
        let v = u64::from_le_bytes(chunk);
        if v & 0xff80_ff80_ff80_ff80 != 0 {
            break;
        }
        out.extend_from_slice(&[v as u8, (v >> 16) as u8, (v >> 32) as u8, (v >> 48) as u8]);
        i += 8;
    }
    let units =
        b.get(i..).unwrap_or_default().chunks_exact(2).map(|c| <[u8; 2]>::try_from(c).map_or(0, u16::from_le_bytes));
    let mut tmp = [0u8; 4];
    for r in char::decode_utf16(units) {
        let c = r.unwrap_or(char::REPLACEMENT_CHARACTER);
        if (c as u32) < 0x80 {
            out.push(c as u8);
        } else {
            out.extend_from_slice(c.encode_utf8(&mut tmp).as_bytes());
        }
    }
}

/// UTF-16LE `b` as a `String`.
pub(crate) fn utf16_string(b: &[u8]) -> String {
    let mut v = Vec::new();
    utf16_to_utf8(b, &mut v);
    // `utf16_to_utf8` writes only whole characters.
    String::from_utf8(v).unwrap_or_default()
}

/// Puts the decimal digits of `n` into `out`.
#[inline]
pub(crate) fn put_uint(out: &mut Vec<u8>, mut n: u64) {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    loop {
        i -= 1;
        if let Some(d) = tmp.get_mut(i) {
            *d = b'0' + (n % 10) as u8;
        }
        n /= 10;
        if n == 0 || i == 0 {
            break;
        }
    }
    out.extend_from_slice(tmp.get(i..).unwrap_or_default());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf16_round_trip() {
        for s in ["", "a", "abcdefgh", "abcdefghi", "héllo wörld", "日本語のテキスト", "😀 emoji 😀", "abcd😀"]
        {
            let mut w = Vec::new();
            put_utf16(&mut w, s);
            assert_eq!(w.len(), 2 * utf16_len(s));
            assert_eq!(utf16_string(&w), s);
        }
        // An unpaired surrogate.
        assert_eq!(utf16_string(&[0x00, 0xd8, b'a', 0]), "\u{fffd}a");
    }

    #[test]
    fn uint_digits() {
        for n in [0u64, 7, 10, 12345, u64::MAX] {
            let mut v = Vec::new();
            put_uint(&mut v, n);
            assert_eq!(std::str::from_utf8(&v).unwrap(), n.to_string());
        }
    }
}
