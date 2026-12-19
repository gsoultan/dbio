//! A JSON reader that works in place on a response body: it finds where
//! values start and end, and decodes a string only when it has escapes.
//! Nesting is bounded, and every position is checked, so broken or
//! hostile input is an error, never a panic.

use crate::error::{Error, Result};

/// How deeply arrays and objects may nest.
const MAX_DEPTH: u32 = 64;

const BAD: Error = Error::Protocol("malformed JSON");

/// The first byte at or after `i` that is not white space.
#[inline]
pub(crate) fn ws(b: &[u8], mut i: usize) -> usize {
    while let Some(&c) = b.get(i) {
        if !matches!(c, b' ' | b'\t' | b'\n' | b'\r') {
            break;
        }
        i += 1;
    }
    i
}

/// The end of the string whose opening quote is at `i`, and whether it has
/// escapes.
#[inline]
pub(crate) fn string_end(b: &[u8], i: usize) -> Result<(usize, bool)> {
    let mut j = i + 1;
    let mut escaped = false;
    loop {
        // Plain text is skipped a run at a time.
        let rest = b.get(j..).ok_or(BAD)?;
        j += rest.iter().position(|&c| c == b'"' || c == b'\\' || c < 0x20).ok_or(BAD)?;
        match b.get(j) {
            Some(b'"') => return Ok((j + 1, escaped)),
            Some(b'\\') => {
                escaped = true;
                j += 2;
            }
            _ => return Err(BAD),
        }
    }
}

#[inline]
fn literal(b: &[u8], i: usize, word: &[u8]) -> Result<usize> {
    match b.get(i..i + word.len()) {
        Some(w) if w == word => Ok(i + word.len()),
        _ => Err(BAD),
    }
}

#[inline]
fn number_end(b: &[u8], mut i: usize) -> usize {
    while let Some(&c) = b.get(i) {
        if !matches!(c, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
            break;
        }
        i += 1;
    }
    i
}

/// The end of the value starting at `i`, which must not be white space.
/// Arrays and objects are scanned with their brackets matched and their
/// nesting bounded.
pub(crate) fn value_end(b: &[u8], i: usize) -> Result<usize> {
    match b.get(i) {
        Some(b'"') => string_end(b, i).map(|(e, _)| e),
        Some(b'{' | b'[') => container_end(b, i),
        Some(b't') => literal(b, i, b"true"),
        Some(b'f') => literal(b, i, b"false"),
        Some(b'n') => literal(b, i, b"null"),
        Some(b'-' | b'0'..=b'9') => Ok(number_end(b, i)),
        _ => Err(BAD),
    }
}

/// The end of the array or object opening at `i`. A bit per level says
/// which bracket closes it.
fn container_end(b: &[u8], mut i: usize) -> Result<usize> {
    let mut stack: u64 = 0;
    let mut depth: u32 = 0;
    loop {
        match b.get(i) {
            Some(&c @ (b'[' | b'{')) => {
                if depth >= MAX_DEPTH {
                    return Err(Error::Protocol("JSON nested too deeply"));
                }
                stack = (stack << 1) | u64::from(c == b'{');
                depth += 1;
                i += 1;
            }
            Some(&c @ (b']' | b'}')) => {
                if depth == 0 || (stack & 1 == 1) != (c == b'}') {
                    return Err(BAD);
                }
                stack >>= 1;
                depth -= 1;
                i += 1;
                if depth == 0 {
                    return Ok(i);
                }
            }
            Some(b'"') => i = string_end(b, i)?.0,
            Some(_) => {
                // What is not a bracket or a string is skipped a run at a
                // time.
                let rest = b.get(i..).ok_or(BAD)?;
                i += rest.iter().position(|&c| matches!(c, b'[' | b']' | b'{' | b'}' | b'"')).ok_or(BAD)?;
            }
            None => return Err(BAD),
        }
    }
}

/// Calls `f` with each member of the object at `i`: its key, still
/// escaped, and where its value starts and ends. Returns the end of the
/// object.
pub(crate) fn object<'a>(
    b: &'a [u8],
    i: usize,
    mut f: impl FnMut(&'a [u8], usize, usize) -> Result<()>,
) -> Result<usize> {
    object_scan(b, i, |k, vs| {
        let ve = value_end(b, vs)?;
        f(k, vs, ve)?;
        Ok(ve)
    })
}

/// [`object`] for a reader that scans a member's value itself, in the same
/// pass: `f` gets the key and where the value starts, and returns where it
/// ends.
pub(crate) fn object_scan<'a>(
    b: &'a [u8],
    i: usize,
    mut f: impl FnMut(&'a [u8], usize) -> Result<usize>,
) -> Result<usize> {
    if b.get(i) != Some(&b'{') {
        return Err(BAD);
    }
    let mut j = ws(b, i + 1);
    if b.get(j) == Some(&b'}') {
        return Ok(j + 1);
    }
    loop {
        if b.get(j) != Some(&b'"') {
            return Err(BAD);
        }
        let (ke, _) = string_end(b, j)?;
        let key = b.get(j + 1..ke - 1).ok_or(BAD)?;
        j = ws(b, ke);
        if b.get(j) != Some(&b':') {
            return Err(BAD);
        }
        let vs = ws(b, j + 1);
        let ve = f(key, vs)?;
        if ve <= vs {
            return Err(BAD);
        }
        j = ws(b, ve);
        match b.get(j) {
            Some(b',') => j = ws(b, j + 1),
            Some(b'}') => return Ok(j + 1),
            _ => return Err(BAD),
        }
    }
}

/// Calls `f` with where each element of the array at `i` starts and ends.
/// Returns the end of the array.
pub(crate) fn array(b: &[u8], i: usize, mut f: impl FnMut(usize, usize) -> Result<()>) -> Result<usize> {
    if b.get(i) != Some(&b'[') {
        return Err(BAD);
    }
    let mut j = ws(b, i + 1);
    if b.get(j) == Some(&b']') {
        return Ok(j + 1);
    }
    loop {
        let e = value_end(b, j)?;
        f(j, e)?;
        j = ws(b, e);
        match b.get(j) {
            Some(b',') => j = ws(b, j + 1),
            Some(b']') => return Ok(j + 1),
            _ => return Err(BAD),
        }
    }
}

/// Appends the text of a string's escaped contents (without its quotes).
/// A lone surrogate becomes U+FFFD.
pub(crate) fn unescape(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut i = 0;
    while i < raw.len() {
        let Some(p) = raw.get(i..).and_then(|r| r.iter().position(|&c| c == b'\\')) else {
            out.extend_from_slice(raw.get(i..).unwrap_or_default());
            return Ok(());
        };
        out.extend_from_slice(raw.get(i..i + p).unwrap_or_default());
        i += p;
        let c = match raw.get(i + 1) {
            Some(b'"') => b'"',
            Some(b'\\') => b'\\',
            Some(b'/') => b'/',
            Some(b'b') => 8,
            Some(b'f') => 12,
            Some(b'n') => b'\n',
            Some(b'r') => b'\r',
            Some(b't') => b'\t',
            Some(b'u') => {
                let hi = hex4(raw, i + 2)?;
                i += 6;
                let ch = if (0xD800..0xDC00).contains(&hi) {
                    match (raw.get(i), raw.get(i + 1)) {
                        (Some(b'\\'), Some(b'u')) => match hex4(raw, i + 2)? {
                            lo @ 0xDC00..=0xDFFF => {
                                i += 6;
                                char::from_u32(0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00))
                            }
                            _ => None,
                        },
                        _ => None,
                    }
                } else {
                    char::from_u32(hi)
                };
                let mut tmp = [0u8; 4];
                out.extend_from_slice(ch.unwrap_or('\u{FFFD}').encode_utf8(&mut tmp).as_bytes());
                continue;
            }
            _ => return Err(BAD),
        };
        out.push(c);
        i += 2;
    }
    Ok(())
}

fn hex4(b: &[u8], i: usize) -> Result<u32> {
    let h = b.get(i..i + 4).ok_or(BAD)?;
    h.iter().try_fold(0u32, |a, &c| {
        let d = match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => return Err(BAD),
        };
        Ok(a * 16 + u32::from(d))
    })
}

/// The integer a JSON number is, if it is one in range.
#[inline]
pub(crate) fn int(b: &[u8]) -> Option<i64> {
    let (neg, digits) = match b.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, b),
    };
    if digits.is_empty() || digits.len() > 19 {
        return None;
    }
    let mut n: u64 = 0;
    for &c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        n = n * 10 + u64::from(c - b'0');
    }
    if neg {
        if n > i64::MAX as u64 + 1 {
            return None;
        }
        Some((n as i64).wrapping_neg())
    } else {
        i64::try_from(n).ok()
    }
}

/// The float a JSON number is, if it is one.
#[inline]
pub(crate) fn float(b: &[u8]) -> Option<f64> {
    if !b.first().is_some_and(|c| *c == b'-' || c.is_ascii_digit()) {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Sets `out` to the string at `vs..ve`, unescaped.
pub(crate) fn set_str(b: &[u8], vs: usize, ve: usize, out: &mut String) -> Result<()> {
    out.clear();
    if b.get(vs) != Some(&b'"') {
        return Err(BAD);
    }
    let raw = b.get(vs + 1..ve.checked_sub(1).ok_or(BAD)?).ok_or(BAD)?;
    // Cursors, ids and next URIs change length from response to response:
    // room for twice the longest seen keeps a longer one from reallocating.
    if out.capacity() < raw.len() {
        out.reserve(raw.len().saturating_mul(2).next_power_of_two());
    }
    if !raw.contains(&b'\\') {
        out.push_str(std::str::from_utf8(raw).map_err(|_| BAD)?);
        return Ok(());
    }
    // A String's bytes are taken out, extended, and put back if UTF-8.
    let mut v = std::mem::take(out).into_bytes();
    unescape(raw, &mut v)?;
    *out = String::from_utf8(v).map_err(|_| BAD)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scanning() {
        let b = br#"{"a": [1, {"b": "x\"]"}], "c": true, "d": null, "e": -1.5e3}"#;
        let mut keys = Vec::new();
        let end = object(b, 0, |k, s, e| {
            keys.push((String::from_utf8(k.to_vec()).unwrap(), String::from_utf8(b[s..e].to_vec()).unwrap()));
            Ok(())
        })
        .unwrap();
        assert_eq!(end, b.len());
        assert_eq!(keys[0].1, r#"[1, {"b": "x\"]"}]"#);
        assert_eq!(keys[2].1, "null");
        assert_eq!(keys[3].1, "-1.5e3");
        for bad in [&b"[1,]"[..], b"[1 2]", b"{\"a\"}", b"[}", b"{]", b"[", b"\"x", b"tru", b"[\"\x01\"]"] {
            assert!(value_end(bad, 0).and_then(|_| array(bad, 0, |_, _| Ok(())).map(|_| ())).is_err(), "{bad:?}");
        }
        let deep = vec![b'['; 100];
        assert!(value_end(&deep, 0).is_err());
    }

    #[test]
    fn strings() {
        let mut out = Vec::new();
        unescape(br#"a\n\"\u00e9\ud83d\ude00\ud800x"#, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "a\n\"é😀\u{FFFD}x");
        assert!(unescape(br"\q", &mut Vec::new()).is_err());
        assert!(unescape(br"\u12", &mut Vec::new()).is_err());
        let mut s = String::new();
        set_str(br#""a\tb""#, 0, 6, &mut s).unwrap();
        assert_eq!(s, "a\tb");
        assert_eq!(int(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(int(b"9223372036854775808"), None);
        assert_eq!(int(b"1.5"), None);
        assert_eq!(float(b"1.5e2"), Some(150.0));
        assert_eq!(float(b"inf"), None);
    }
}
