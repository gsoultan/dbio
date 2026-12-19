//! Just enough JSON: checking a document, and finding a top-level key's
//! value in an object, both where the text lies.

/// How deep arrays and objects may nest.
const MAX_DEPTH: usize = 128;

/// Whether `b` is one JSON value, with only whitespace around it.
pub(crate) fn valid(b: &[u8]) -> bool {
    let mut at = 0;
    value(b, &mut at, 0).is_some() && {
        space(b, &mut at);
        at == b.len()
    }
}

/// The raw text of `key`'s value in the JSON object `b`, if it has one.
/// `None` for a key it does not have; `Err` for text that is not an
/// object.
pub(crate) fn get<'a>(b: &'a [u8], key: &str) -> Result<Option<&'a [u8]>, ()> {
    let mut at = 0;
    space(b, &mut at);
    if b.get(at) != Some(&b'{') {
        return Err(());
    }
    at += 1;
    space(b, &mut at);
    if b.get(at) == Some(&b'}') {
        return Ok(None);
    }
    let mut found = None;
    loop {
        space(b, &mut at);
        let start = at;
        string(b, &mut at).ok_or(())?;
        let name = b.get(start + 1..at - 1).ok_or(())?;
        space(b, &mut at);
        if b.get(at) != Some(&b':') {
            return Err(());
        }
        at += 1;
        space(b, &mut at);
        let v = at;
        value(b, &mut at, 1).ok_or(())?;
        // A name with escapes is compared as written; keys that need them
        // are rare, and a later duplicate wins, as most parsers have it.
        if name == key.as_bytes() {
            found = b.get(v..at);
        }
        space(b, &mut at);
        match b.get(at) {
            Some(b',') => at += 1,
            Some(b'}') => return Ok(found),
            _ => return Err(()),
        }
    }
}

fn space(b: &[u8], at: &mut usize) {
    while matches!(b.get(*at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        *at += 1;
    }
}

fn value(b: &[u8], at: &mut usize, depth: usize) -> Option<()> {
    if depth > MAX_DEPTH {
        return None;
    }
    space(b, at);
    match *b.get(*at)? {
        b'"' => string(b, at),
        b'{' => {
            *at += 1;
            space(b, at);
            if b.get(*at) == Some(&b'}') {
                *at += 1;
                return Some(());
            }
            loop {
                space(b, at);
                string(b, at)?;
                space(b, at);
                if b.get(*at) != Some(&b':') {
                    return None;
                }
                *at += 1;
                value(b, at, depth + 1)?;
                space(b, at);
                match b.get(*at)? {
                    b',' => *at += 1,
                    b'}' => {
                        *at += 1;
                        return Some(());
                    }
                    _ => return None,
                }
            }
        }
        b'[' => {
            *at += 1;
            space(b, at);
            if b.get(*at) == Some(&b']') {
                *at += 1;
                return Some(());
            }
            loop {
                value(b, at, depth + 1)?;
                space(b, at);
                match b.get(*at)? {
                    b',' => *at += 1,
                    b']' => {
                        *at += 1;
                        return Some(());
                    }
                    _ => return None,
                }
            }
        }
        b't' => word(b, at, b"true"),
        b'f' => word(b, at, b"false"),
        b'n' => word(b, at, b"null"),
        _ => number(b, at),
    }
}

fn word(b: &[u8], at: &mut usize, w: &[u8]) -> Option<()> {
    if b.get(*at..*at + w.len())? == w {
        *at += w.len();
        Some(())
    } else {
        None
    }
}

fn digits(b: &[u8], at: &mut usize) -> usize {
    let start = *at;
    while b.get(*at).is_some_and(u8::is_ascii_digit) {
        *at += 1;
    }
    *at - start
}

fn number(b: &[u8], at: &mut usize) -> Option<()> {
    if b.get(*at) == Some(&b'-') {
        *at += 1;
    }
    match b.get(*at)? {
        b'0' => *at += 1,
        b'1'..=b'9' => {
            digits(b, at);
        }
        _ => return None,
    }
    if b.get(*at) == Some(&b'.') {
        *at += 1;
        if digits(b, at) == 0 {
            return None;
        }
    }
    if matches!(b.get(*at), Some(b'e' | b'E')) {
        *at += 1;
        if matches!(b.get(*at), Some(b'+' | b'-')) {
            *at += 1;
        }
        if digits(b, at) == 0 {
            return None;
        }
    }
    Some(())
}

fn string(b: &[u8], at: &mut usize) -> Option<()> {
    if b.get(*at) != Some(&b'"') {
        return None;
    }
    *at += 1;
    let start = *at;
    loop {
        match *b.get(*at)? {
            b'"' => break,
            b'\\' => {
                *at += 1;
                match *b.get(*at)? {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => *at += 1,
                    b'u' => {
                        let hex = b.get(*at + 1..*at + 5)?;
                        if !hex.iter().all(u8::is_ascii_hexdigit) {
                            return None;
                        }
                        *at += 5;
                    }
                    _ => return None,
                }
            }
            c if c < 0x20 => return None,
            _ => *at += 1,
        }
    }
    std::str::from_utf8(b.get(start..*at)?).ok()?;
    *at += 1;
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks() {
        for ok in [&b"{}"[..], b" [1, -2.5e3, \"a\\u00e9\\n\", true, false, null, {\"x\": []}] ", b"0", b"\"\""] {
            assert!(valid(ok), "{}", String::from_utf8_lossy(ok));
        }
        for bad in [&b""[..], b"{", b"[1,]", b"01", b"1.", b"\"\\x\"", b"{\"a\" 1}", b"tru", b"1 2", b"\"\x01\""] {
            assert!(!valid(bad), "{}", String::from_utf8_lossy(bad));
        }
        assert!(!valid(&[b'['; 200]));
        let doc = br#"{"a": 1, "b": {"c": [1, 2]}, "s": "x\"y", "a": 2}"#;
        assert_eq!(get(doc, "b").unwrap(), Some(&br#"{"c": [1, 2]}"#[..]));
        assert_eq!(get(doc, "s").unwrap(), Some(&br#""x\"y""#[..]));
        assert_eq!(get(doc, "a").unwrap(), Some(&b"2"[..]));
        assert_eq!(get(doc, "z").unwrap(), None);
        assert_eq!(get(b"{}", "z").unwrap(), None);
        assert!(get(b"[1]", "a").is_err());
        assert!(get(b"{\"a\":}", "a").is_err());
    }
}
