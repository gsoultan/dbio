//! HPACK (RFC 7541), as much as a client needs: header fields written as
//! literals, and header blocks read with no dynamic table, which the
//! client's settings tell the server to keep at size 0.

use crate::error::{Error, Result};

const MALFORMED: Error = Error::Protocol("a malformed HPACK header block");

/// The static table's names and values (RFC 7541 appendix A).
static STATIC: [(&[u8], &[u8]); 61] = [
    (b":authority", b""),
    (b":method", b"GET"),
    (b":method", b"POST"),
    (b":path", b"/"),
    (b":path", b"/index.html"),
    (b":scheme", b"http"),
    (b":scheme", b"https"),
    (b":status", b"200"),
    (b":status", b"204"),
    (b":status", b"206"),
    (b":status", b"304"),
    (b":status", b"400"),
    (b":status", b"404"),
    (b":status", b"500"),
    (b"accept-charset", b""),
    (b"accept-encoding", b"gzip, deflate"),
    (b"accept-language", b""),
    (b"accept-ranges", b""),
    (b"accept", b""),
    (b"access-control-allow-origin", b""),
    (b"age", b""),
    (b"allow", b""),
    (b"authorization", b""),
    (b"cache-control", b""),
    (b"content-disposition", b""),
    (b"content-encoding", b""),
    (b"content-language", b""),
    (b"content-length", b""),
    (b"content-location", b""),
    (b"content-range", b""),
    (b"content-type", b""),
    (b"cookie", b""),
    (b"date", b""),
    (b"etag", b""),
    (b"expect", b""),
    (b"expires", b""),
    (b"from", b""),
    (b"host", b""),
    (b"if-match", b""),
    (b"if-modified-since", b""),
    (b"if-none-match", b""),
    (b"if-range", b""),
    (b"if-unmodified-since", b""),
    (b"last-modified", b""),
    (b"link", b""),
    (b"location", b""),
    (b"max-forwards", b""),
    (b"proxy-authenticate", b""),
    (b"proxy-authorization", b""),
    (b"range", b""),
    (b"referer", b""),
    (b"refresh", b""),
    (b"retry-after", b""),
    (b"server", b""),
    (b"set-cookie", b""),
    (b"strict-transport-security", b""),
    (b"transfer-encoding", b""),
    (b"user-agent", b""),
    (b"vary", b""),
    (b"via", b""),
    (b"www-authenticate", b""),
];

/// Static table indexes the client writes.
pub(crate) const METHOD_POST: u8 = 3;
pub(crate) const SCHEME_HTTP: u8 = 6;
pub(crate) const SCHEME_HTTPS: u8 = 7;
pub(crate) const NAME_AUTHORITY: u64 = 1;
pub(crate) const NAME_PATH: u64 = 4;
pub(crate) const NAME_CONTENT_TYPE: u64 = 31;
pub(crate) const NAME_USER_AGENT: u64 = 58;

/// Appends an integer with an `n`-bit prefix, the prefix's other bits
/// `flags`.
pub(crate) fn int(b: &mut Vec<u8>, n: u32, flags: u8, mut v: u64) {
    let max = (1u64 << n) - 1;
    if v < max {
        b.push(flags | v as u8);
        return;
    }
    b.push(flags | max as u8);
    v -= max;
    while v >= 128 {
        b.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

/// Appends a string literal, not Huffman-coded.
pub(crate) fn string(b: &mut Vec<u8>, s: &[u8]) {
    int(b, 7, 0, s.len() as u64);
    b.extend_from_slice(s);
}

/// Appends a fully indexed field from the static table.
pub(crate) fn indexed(b: &mut Vec<u8>, index: u8) {
    int(b, 7, 0x80, u64::from(index));
}

/// Appends a field whose name is in the static table, without indexing.
pub(crate) fn literal_indexed_name(b: &mut Vec<u8>, name: u64, value: &[u8]) {
    int(b, 4, 0, name);
    string(b, value);
}

/// Appends a field with a new name, without indexing; `never` marks it
/// never to be indexed by an intermediary, for a secret.
pub(crate) fn literal(b: &mut Vec<u8>, name: &[u8], value: &[u8], never: bool) {
    b.push(if never { 0x10 } else { 0 });
    string(b, name);
    string(b, value);
}

/// Reads an integer with an `n`-bit prefix.
fn read_int(b: &mut &[u8], n: u32) -> Result<u64> {
    let max = (1u64 << n) - 1;
    let (&first, rest) = b.split_first().ok_or(MALFORMED)?;
    *b = rest;
    let mut v = u64::from(first) & max;
    if v < max {
        return Ok(v);
    }
    for shift in (0..35).step_by(7) {
        let (&c, rest) = b.split_first().ok_or(MALFORMED)?;
        *b = rest;
        v += u64::from(c & 0x7f) << shift;
        if c < 0x80 {
            return Ok(v);
        }
    }
    Err(MALFORMED)
}

/// Reads a string literal into `out`, Huffman-decoding it if it is coded;
/// returns its range in `out`.
fn read_string(b: &mut &[u8], out: &mut Vec<u8>) -> Result<(usize, usize)> {
    let huffman = b.first().is_some_and(|&c| c & 0x80 != 0);
    let n = usize::try_from(read_int(b, 7)?).map_err(|_| MALFORMED)?;
    if n > b.len() {
        return Err(MALFORMED);
    }
    let (s, rest) = b.split_at(n);
    *b = rest;
    let start = out.len();
    if huffman {
        huffman_decode(s, out)?;
    } else {
        out.extend_from_slice(s);
    }
    Ok((start, out.len()))
}

/// Reads a header block, calling `field` with each name and value. The
/// strings are decoded into `scratch`.
pub(crate) fn decode(
    mut b: &[u8],
    scratch: &mut Vec<u8>,
    mut field: impl FnMut(&[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    while let Some(&c) = b.first() {
        scratch.clear();
        if c & 0x80 != 0 {
            // An indexed field: only the static table, the dynamic one
            // being empty.
            let i = read_int(&mut b, 7)?;
            let (name, value) = static_entry(i)?;
            field(name, value)?;
            continue;
        }
        if c & 0xe0 == 0x20 {
            // A dynamic table size update: it must keep the table empty.
            if read_int(&mut b, 5)? != 0 {
                return Err(Error::Protocol("the server grew the HPACK table the client set to 0"));
            }
            continue;
        }
        // A literal: with incremental indexing (6-bit prefix), which an
        // empty table of size 0 does nothing with, or without indexing or
        // never indexed (4-bit prefix).
        let prefix = if c & 0x40 != 0 { 6 } else { 4 };
        let i = read_int(&mut b, prefix)?;
        let name = if i == 0 { Some(read_string(&mut b, scratch)?) } else { None };
        let value = read_string(&mut b, scratch)?;
        let v = scratch.get(value.0..value.1).unwrap_or_default();
        match name {
            Some((s, e)) => field(scratch.get(s..e).unwrap_or_default(), v)?,
            None => field(static_entry(i)?.0, v)?,
        }
    }
    Ok(())
}

fn static_entry(i: u64) -> Result<(&'static [u8], &'static [u8])> {
    let i = usize::try_from(i).map_err(|_| MALFORMED)?;
    match i.checked_sub(1).and_then(|i| STATIC.get(i)) {
        Some(&e) => Ok(e),
        None if i == 0 => Err(MALFORMED),
        None => Err(Error::Protocol("an HPACK index into the dynamic table the client set to 0")),
    }
}

/// Each symbol's code length in bits (RFC 7541 appendix B); 256 is EOS.
const HUFFMAN_LEN: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28,
    28, 28, 28, 6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12,
    10, 13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6, 15, 5, 6,
    5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28, 20, 22, 20, 20, 22, 22,
    22, 23, 22, 23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24, 22, 21, 20,
    22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
    26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28,
    27, 27, 27, 20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28,
    27, 27, 27, 27, 27, 26, 30,
];

/// The canonical code's tables: how many codes each length has, the first
/// code of each length, and the symbols in code order.
struct Canon {
    count: [u32; 31],
    first: [u32; 31],
    offset: [u16; 31],
    symbols: [u16; 257],
}

// Evaluated at compile time: an index out of range fails the build, it
// cannot panic at run time.
#[allow(clippy::indexing_slicing)]
const fn canon() -> Canon {
    let mut c = Canon { count: [0; 31], first: [0; 31], offset: [0; 31], symbols: [0; 257] };
    let mut s = 0;
    while s < 257 {
        c.count[HUFFMAN_LEN[s] as usize] += 1;
        s += 1;
    }
    let mut code = 0u32;
    let mut at = 0u16;
    let mut len = 1;
    while len < 31 {
        code <<= 1;
        c.first[len] = code;
        c.offset[len] = at;
        code += c.count[len];
        at += c.count[len] as u16;
        len += 1;
    }
    // The symbols of each length, in order.
    let mut fill = c.offset;
    let mut s = 0;
    while s < 257 {
        let l = HUFFMAN_LEN[s] as usize;
        c.symbols[fill[l] as usize] = s as u16;
        fill[l] += 1;
        s += 1;
    }
    c
}

static CANON: Canon = canon();

/// Decodes Huffman-coded `s` into `out`.
fn huffman_decode(s: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let c = &CANON;
    let (mut code, mut len) = (0u32, 0usize);
    for &byte in s {
        for bit in (0..8).rev() {
            code = code << 1 | u32::from(byte >> bit & 1);
            len += 1;
            let (Some(&count), Some(&first), Some(&offset)) = (c.count.get(len), c.first.get(len), c.offset.get(len))
            else {
                return Err(MALFORMED);
            };
            if count > 0 && code >= first && code - first < count {
                let sym = c.symbols.get(usize::from(offset) + (code - first) as usize).copied().unwrap_or(256);
                if sym > 255 {
                    // EOS inside a string is an error.
                    return Err(MALFORMED);
                }
                out.push(sym as u8);
                code = 0;
                len = 0;
            }
        }
    }
    // Padding: fewer than 8 bits, all ones (the start of EOS).
    if len >= 8 || code != (1u32 << len) - 1 {
        return Err(MALFORMED);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    #[test]
    fn huffman() {
        // RFC 7541 C.4.1 to C.4.3.
        for (coded, plain) in [
            ("f1e3 c2e5 f23a 6ba0 ab90 f4ff", "www.example.com"),
            ("a8eb 1064 9cbf", "no-cache"),
            ("25a8 49e9 5ba9 7d7f", "custom-key"),
            ("25a8 49e9 5bb8 e8b4 bf", "custom-value"),
            ("6402", "302"),
            ("aec3 771a 4b", "private"),
            ("d07a be94 1054 d444 a820 0595 040b 8166 e082 a62d 1bff", "Mon, 21 Oct 2013 20:13:21 GMT"),
        ] {
            let mut out = Vec::new();
            huffman_decode(&hex(coded), &mut out).unwrap();
            assert_eq!(out, plain.as_bytes());
        }
        let mut out = Vec::new();
        assert!(huffman_decode(&[0x00], &mut out).is_err(), "padding of zeros");
        assert!(huffman_decode(&[0xff, 0xff, 0xff, 0xff], &mut out).is_err(), "EOS");
    }

    #[test]
    fn blocks() {
        // RFC 7541 C.3.1, without the dynamic table, and C.4.1 coded.
        for block in ["8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d", "8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff"]
        {
            let mut got = Vec::new();
            let mut scratch = Vec::new();
            decode(&hex(block), &mut scratch, |n, v| {
                got.push((String::from_utf8(n.to_vec()).unwrap(), String::from_utf8(v.to_vec()).unwrap()));
                Ok(())
            })
            .unwrap();
            assert_eq!(
                got,
                [(":method", "GET"), (":scheme", "http"), (":path", "/"), (":authority", "www.example.com")]
                    .map(|(a, b)| (a.to_owned(), b.to_owned()))
            );
        }
        let mut out = Vec::new();
        int(&mut out, 5, 0, 1337);
        assert_eq!(out, [31, 154, 10]);
        let mut b = &out[..];
        assert_eq!(read_int(&mut b, 5).unwrap(), 1337);
        let mut scratch = Vec::new();
        for bad in ["be", "80", "3f e1 1f", "0f", "40 85 61"] {
            assert!(decode(&hex(bad), &mut scratch, |_, _| Ok(())).is_err(), "{bad}");
        }
        assert!(decode(&hex("20 88"), &mut scratch, |_, _| Ok(())).is_ok());
    }
}
