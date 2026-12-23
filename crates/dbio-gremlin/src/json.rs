//! JSON, read in place.
//!
//! A message is checked once, whole, as it comes: its grammar, its nesting
//! (bounded), and its UTF-8. A string with escapes in it is unescaped then,
//! into a side buffer the connection keeps, and where it lies recorded, so
//! every string can later be lent as a `&str`. After that the message is
//! walked by skipping: tokens are found again, never checked again.

use crate::error::{Error, Result};

/// How deep arrays and objects may nest.
pub(crate) const MAX_DEPTH: u32 = 128;

pub(crate) const BAD: Error = Error::Protocol("malformed JSON");

/// A string that had escapes: where its token starts, and where its
/// unescaped bytes lie in the side buffer.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Esc {
    at: u32,
    start: u32,
    end: u32,
}

/// Where a large object or array ends.
#[derive(Clone, Copy, Debug)]
struct Span {
    at: u32,
    end: u32,
}

/// An object or array this long or longer has its end recorded, so going
/// past it is a lookup rather than a scan.
const SPAN_MIN: usize = 32;

/// What the check of a message learned: its unescaped strings, and where
/// its large objects and arrays end.
#[derive(Debug, Default)]
pub(crate) struct Parsed {
    esc: Vec<Esc>,
    side: Vec<u8>,
    spans: Vec<Span>,
}

/// Records past this many are let go of before the next message, so one
/// huge reply does not pin its memory on a pooled connection.
const KEEP: usize = 1 << 20;

impl Parsed {
    /// With room for a typical reply's records, so the first replies do
    /// not each grow them.
    pub(crate) fn with_room() -> Self {
        Parsed { esc: Vec::with_capacity(64), side: Vec::with_capacity(1024), spans: Vec::with_capacity(1024) }
    }

    pub(crate) fn clear(&mut self) {
        if self.esc.capacity() > KEEP {
            self.esc = Vec::new();
        }
        if self.side.capacity() > KEEP * 16 {
            self.side = Vec::new();
        }
        if self.spans.capacity() > KEEP {
            self.spans = Vec::new();
        }
        self.esc.clear();
        self.side.clear();
        self.spans.clear();
    }

    /// The side buffer, to append a value's text to.
    #[inline]
    pub(crate) fn side(&mut self) -> &mut Vec<u8> {
        &mut self.side
    }

    /// Records `side[start..]` as the text of the value keyed `at`. Keys
    /// go in rising order, as a message is checked from its start.
    pub(crate) fn record(&mut self, at: usize, start: usize) -> Result<()> {
        let big = || Error::Protocol("a message too large");
        let at = u32::try_from(at).map_err(|_| big())?;
        let start = u32::try_from(start).map_err(|_| big())?;
        let end = u32::try_from(self.side.len()).map_err(|_| big())?;
        self.esc.push(Esc { at, start, end });
        Ok(())
    }
}

/// A checked message and its unescaped strings.
#[derive(Clone, Copy)]
pub(crate) struct Doc<'a> {
    pub(crate) json: &'a [u8],
    pub(crate) parsed: &'a Parsed,
}

#[inline]
fn byte(json: &[u8], i: usize) -> u8 {
    json.get(i).copied().unwrap_or(0)
}

#[inline]
pub(crate) fn ws(json: &[u8], mut i: usize) -> usize {
    while matches!(byte(json, i), b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    i
}

/// Checks a whole message: one value, and nothing but whitespace after.
pub(crate) fn check(json: &[u8], parsed: &mut Parsed) -> Result<()> {
    parsed.clear();
    if std::str::from_utf8(json).is_err() {
        return Err(Error::Protocol("a message not in UTF-8"));
    }
    let end = value(json, ws(json, 0), 0, parsed)?;
    if ws(json, end) != json.len() {
        return Err(BAD);
    }
    Ok(())
}

/// Checks the value at `i` and returns where it ends.
fn value(json: &[u8], i: usize, depth: u32, p: &mut Parsed) -> Result<usize> {
    if depth > MAX_DEPTH {
        return Err(Error::Protocol("JSON nested too deep"));
    }
    match byte(json, i) {
        b'"' => string(json, i, p),
        b'{' | b'[' => {
            let slot = p.spans.len();
            p.spans.push(Span { at: i as u32, end: 0 });
            let end = container(json, i, depth, p)?;
            if end - i < SPAN_MIN && p.spans.len() == slot + 1 {
                // Small, and so are all inside it: scanned when skipped.
                p.spans.pop();
            } else if let Some(s) = p.spans.get_mut(slot) {
                s.end = end as u32;
            }
            Ok(end)
        }
        b't' => literal(json, i, b"true"),
        b'f' => literal(json, i, b"false"),
        b'n' => literal(json, i, b"null"),
        b'-' | b'0'..=b'9' => number(json, i),
        _ => Err(BAD),
    }
}

/// Checks the object or array at `i` and returns where it ends.
fn container(json: &[u8], i: usize, depth: u32, p: &mut Parsed) -> Result<usize> {
    match byte(json, i) {
        b'{' => {
            let mut j = ws(json, i + 1);
            if byte(json, j) == b'}' {
                return Ok(j + 1);
            }
            loop {
                if byte(json, j) != b'"' {
                    return Err(BAD);
                }
                j = ws(json, string(json, j, p)?);
                if byte(json, j) != b':' {
                    return Err(BAD);
                }
                j = ws(json, value(json, ws(json, j + 1), depth + 1, p)?);
                match byte(json, j) {
                    b',' => j = ws(json, j + 1),
                    b'}' => return Ok(j + 1),
                    _ => return Err(BAD),
                }
            }
        }
        b'[' => {
            let mut j = ws(json, i + 1);
            if byte(json, j) == b']' {
                return Ok(j + 1);
            }
            loop {
                j = ws(json, value(json, j, depth + 1, p)?);
                match byte(json, j) {
                    b',' => j = ws(json, j + 1),
                    b']' => return Ok(j + 1),
                    _ => return Err(BAD),
                }
            }
        }
        _ => Err(BAD),
    }
}

fn literal(json: &[u8], i: usize, lit: &[u8]) -> Result<usize> {
    if json.get(i..i + lit.len()) == Some(lit) { Ok(i + lit.len()) } else { Err(BAD) }
}

fn digits(json: &[u8], mut i: usize) -> Result<usize> {
    let start = i;
    while byte(json, i).is_ascii_digit() {
        i += 1;
    }
    if i == start { Err(BAD) } else { Ok(i) }
}

fn number(json: &[u8], mut i: usize) -> Result<usize> {
    if byte(json, i) == b'-' {
        i += 1;
    }
    if byte(json, i) == b'0' {
        i += 1;
    } else {
        i = digits(json, i)?;
    }
    if byte(json, i) == b'.' {
        i = digits(json, i + 1)?;
    }
    if matches!(byte(json, i), b'e' | b'E') {
        i += 1;
        if matches!(byte(json, i), b'+' | b'-') {
            i += 1;
        }
        i = digits(json, i)?;
    }
    Ok(i)
}

fn hex4(json: &[u8], i: usize) -> Result<u32> {
    let mut n = 0;
    for k in 0..4 {
        let d = (byte(json, i + k) as char).to_digit(16).ok_or(BAD)?;
        n = n << 4 | d;
    }
    Ok(n)
}

/// Checks the string at `i` (its opening quote), unescaping it into the
/// side buffer if it has escapes, and returns where it ends.
fn string(json: &[u8], at: usize, p: &mut Parsed) -> Result<usize> {
    let mut i = at + 1;
    // The fast path: no escapes.
    loop {
        match byte(json, i) {
            b'"' => return Ok(i + 1),
            b'\\' => break,
            0..=0x1F => return Err(BAD),
            _ => i += 1,
        }
    }
    let start = p.side.len();
    p.side.extend_from_slice(json.get(at + 1..i).ok_or(BAD)?);
    loop {
        match byte(json, i) {
            b'"' => break,
            0..=0x1F => return Err(BAD),
            b'\\' => {
                let c = match byte(json, i + 1) {
                    b'"' => b'"',
                    b'\\' => b'\\',
                    b'/' => b'/',
                    b'b' => 8,
                    b'f' => 12,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'u' => {
                        let mut cp = hex4(json, i + 2)?;
                        i += 6;
                        if (0xD800..0xDC00).contains(&cp) {
                            if byte(json, i) != b'\\' || byte(json, i + 1) != b'u' {
                                return Err(Error::Protocol("a lone surrogate in a JSON string"));
                            }
                            let lo = hex4(json, i + 2)?;
                            if !(0xDC00..0xE000).contains(&lo) {
                                return Err(Error::Protocol("a lone surrogate in a JSON string"));
                            }
                            cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                            i += 6;
                        }
                        let ch = char::from_u32(cp).ok_or(Error::Protocol("a lone surrogate in a JSON string"))?;
                        let mut b = [0; 4];
                        p.side.extend_from_slice(ch.encode_utf8(&mut b).as_bytes());
                        continue;
                    }
                    _ => return Err(BAD),
                };
                p.side.push(c);
                i += 2;
            }
            c => {
                p.side.push(c);
                i += 1;
            }
        }
    }
    let at = u32::try_from(at).map_err(|_| BAD)?;
    let (start, end) = (start as u32, p.side.len() as u32);
    p.esc.push(Esc { at, start, end });
    Ok(i + 1)
}

/// Where the value at `i` in a checked message ends.
pub(crate) fn skip(doc: Doc<'_>, i: usize) -> usize {
    let json = doc.json;
    match byte(json, i) {
        b'"' => skip_string(json, i).0,
        b'{' | b'[' => {
            if let Ok(k) = doc.parsed.spans.binary_search_by_key(&(i as u32), |s| s.at) {
                if let Some(s) = doc.parsed.spans.get(k) {
                    return s.end as usize;
                }
            }
            let mut depth = 0usize;
            let mut j = i;
            loop {
                match byte(json, j) {
                    b'"' => {
                        j = skip_string(json, j).0;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            return j + 1;
                        }
                    }
                    _ if j >= json.len() => return json.len(),
                    _ => {}
                }
                j += 1;
            }
        }
        _ => {
            let mut j = i;
            while j < json.len() && !matches!(byte(json, j), b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                j += 1;
            }
            j
        }
    }
}

/// Where the string at `i` in a checked message ends, and whether it has
/// escapes.
#[inline]
fn skip_string(json: &[u8], i: usize) -> (usize, bool) {
    let mut j = i + 1;
    let mut esc = false;
    loop {
        match json.get(j) {
            Some(b'"') => return (j + 1, esc),
            Some(b'\\') => {
                esc = true;
                j += 2;
            }
            Some(_) => j += 1,
            None => return (json.len(), esc),
        }
    }
}

/// A JSON value of a checked message: where it lies.
#[derive(Clone, Copy)]
pub(crate) struct Raw<'a> {
    pub(crate) doc: Doc<'a>,
    pub(crate) at: usize,
    pub(crate) end: usize,
}

impl<'a> Raw<'a> {
    /// The value at `i`.
    #[inline]
    pub(crate) fn at(doc: Doc<'a>, i: usize) -> Self {
        let at = ws(doc.json, i);
        Raw { doc, at, end: skip(doc, at) }
    }

    #[inline]
    pub(crate) fn first(&self) -> u8 {
        byte(self.doc.json, self.at)
    }

    /// The token's bytes, as they came.
    #[inline]
    pub(crate) fn bytes(&self) -> &'a [u8] {
        self.doc.json.get(self.at..self.end).unwrap_or_default()
    }

    /// The string this is, if it is one.
    #[inline]
    pub(crate) fn str(&self) -> Option<Str<'a>> {
        (self.first() == b'"').then(|| {
            let (end, esc) = skip_string(self.doc.json, self.at);
            Str { doc: self.doc, at: self.at, end, esc }
        })
    }

    /// The items of the array this is, if it is one.
    #[inline]
    pub(crate) fn array(&self) -> Option<Items<'a>> {
        (self.first() == b'[').then(|| Items { doc: self.doc, i: self.at + 1, end: self.end })
    }

    /// The members of the object this is, if it is one.
    #[inline]
    pub(crate) fn object(&self) -> Option<Members<'a>> {
        (self.first() == b'{').then(|| Members { doc: self.doc, i: self.at + 1, end: self.end })
    }

    /// The type and the value of a typed value written as servers write
    /// one, `{"@type":"...","@value":...}`; `None` for anything else, which
    /// the caller then reads member by member.
    #[inline]
    pub(crate) fn typed(&self) -> Option<(Str<'a>, Raw<'a>)> {
        const TYPE: &[u8] = b"{\"@type\":";
        const VALUE: &[u8] = b",\"@value\":";
        let json = self.doc.json;
        if !self.bytes().starts_with(TYPE) {
            return None;
        }
        let t = Raw { doc: self.doc, at: self.at + TYPE.len(), end: self.end }.str()?;
        if !json.get(t.end..)?.starts_with(VALUE) {
            return None;
        }
        let v = Raw::at(self.doc, t.end + VALUE.len());
        (ws(json, v.end) + 1 == self.end).then_some((t, v))
    }

    /// The member `key` of the object this is.
    pub(crate) fn member(&self, key: &str) -> Option<Raw<'a>> {
        self.object()?.find(|(k, _)| k.eq_str(key)).map(|(_, v)| v)
    }
}

/// A string of a checked message.
#[derive(Clone, Copy)]
pub struct Str<'a> {
    doc: Doc<'a>,
    at: usize,
    end: usize,
    esc: bool,
}

impl<'a> Str<'a> {
    /// The string, unescaped.
    #[inline]
    pub fn as_str(&self) -> &'a str {
        std::str::from_utf8(self.as_bytes()).unwrap_or_default()
    }

    /// Its UTF-8 bytes, unescaped.
    pub fn as_bytes(&self) -> &'a [u8] {
        if !self.esc {
            return self.doc.json.get(self.at.wrapping_add(1)..self.end.saturating_sub(1)).unwrap_or_default();
        }
        let p = self.doc.parsed;
        let at = self.at as u32;
        match p.esc.binary_search_by_key(&at, |e| e.at) {
            Ok(k) => p.esc.get(k).and_then(|e| p.side.get(e.start as usize..e.end as usize)).unwrap_or_default(),
            Err(_) => &[],
        }
    }

    /// The UTF-8 bytes at `start..end` of a checked GraphBinary message.
    #[inline]
    pub(crate) fn bin(doc: Doc<'a>, start: usize, end: usize) -> Self {
        // `as_bytes` reads inside the token's quotes: these stand one byte
        // either side.
        Str { doc, at: start.wrapping_sub(1), end: end + 1, esc: false }
    }

    /// The text recorded in the side buffer for the value keyed `key`.
    #[inline]
    pub(crate) fn side(doc: Doc<'a>, key: usize) -> Self {
        Str { doc, at: key, end: key, esc: true }
    }

    #[inline]
    pub(crate) fn eq_str(&self, s: &str) -> bool {
        self.as_bytes() == s.as_bytes()
    }
}

impl PartialEq for Str<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl std::fmt::Debug for Str<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

impl std::fmt::Display for Str<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The items of an array.
#[derive(Clone, Copy)]
pub(crate) struct Items<'a> {
    pub(crate) doc: Doc<'a>,
    pub(crate) i: usize,
    pub(crate) end: usize,
}

impl<'a> Iterator for Items<'a> {
    type Item = Raw<'a>;

    #[inline]
    fn next(&mut self) -> Option<Raw<'a>> {
        let json = self.doc.json;
        let i = ws(json, self.i);
        if i >= self.end || byte(json, i) == b']' {
            self.i = self.end;
            return None;
        }
        let v = Raw::at(self.doc, i);
        let j = ws(json, v.end);
        self.i = if byte(json, j) == b',' { j + 1 } else { j };
        Some(v)
    }
}

/// The members of an object.
#[derive(Clone, Copy)]
pub(crate) struct Members<'a> {
    doc: Doc<'a>,
    i: usize,
    end: usize,
}

impl<'a> Iterator for Members<'a> {
    type Item = (Str<'a>, Raw<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let json = self.doc.json;
        let i = ws(json, self.i);
        if i >= self.end || byte(json, i) != b'"' {
            self.i = self.end;
            return None;
        }
        let k = Raw::at(self.doc, i).str()?;
        let colon = ws(json, k.end);
        let v = Raw::at(self.doc, colon + 1);
        let j = ws(json, v.end);
        self.i = if byte(json, j) == b',' { j + 1 } else { j };
        Some((k, v))
    }
}

// ---- Writing ----

/// Appends `s` as a JSON string.
pub(crate) fn write_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let b = s.as_bytes();
    let mut from = 0;
    for (i, &c) in b.iter().enumerate() {
        let esc: &[u8] = match c {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0..=0x1F => b"",
            _ => continue,
        };
        out.extend_from_slice(b.get(from..i).unwrap_or_default());
        if esc.is_empty() {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.extend_from_slice(b"\\u00");
            out.push(HEX.get(c as usize >> 4).copied().unwrap_or(b'0'));
            out.push(HEX.get(c as usize & 15).copied().unwrap_or(b'0'));
        } else {
            out.extend_from_slice(esc);
        }
        from = i + 1;
    }
    out.extend_from_slice(b.get(from..).unwrap_or_default());
    out.push(b'"');
}

/// Appends an integer.
pub(crate) fn write_int(out: &mut Vec<u8>, n: i128) {
    let mut b = [0u8; 40];
    let mut i = b.len();
    let neg = n < 0;
    let mut m = n.unsigned_abs();
    loop {
        i -= 1;
        if let Some(d) = b.get_mut(i) {
            *d = b'0' + (m % 10) as u8;
        }
        m /= 10;
        if m == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        if let Some(d) = b.get_mut(i) {
            *d = b'-';
        }
    }
    out.extend_from_slice(b.get(i..).unwrap_or_default());
}

/// Appends a float as JSON, or its name for one JSON has no number for.
pub(crate) fn write_float(out: &mut Vec<u8>, f: f64) {
    use std::io::Write;
    if f.is_nan() {
        out.extend_from_slice(b"\"NaN\"");
    } else if f.is_infinite() {
        out.extend_from_slice(if f > 0.0 { b"\"Infinity\"" } else { b"\"-Infinity\"" });
    } else if f == f.trunc() && f.abs() < 1e15 {
        // Whole: written with a point, so it reads back as a float.
        let _ = write!(out, "{f:.1}");
    } else {
        let _ = write!(out, "{f:?}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checks(s: &str) -> Result<()> {
        check(s.as_bytes(), &mut Parsed::default())
    }

    #[test]
    fn grammar() {
        for good in [
            "1",
            " -0.5e+10 ",
            "\"a\"",
            "[]",
            "{}",
            "[1, [2, {\"a\": null}], true, false]",
            "{\"a\":{\"b\":[\"\\u00e9\\n\\\"\"]}}",
            "\"\\ud83d\\ude00\"",
        ] {
            checks(good).unwrap();
        }
        for bad in [
            "",
            "01",
            "1.",
            "-",
            "1e",
            "[1,]",
            "{\"a\"}",
            "{\"a\":1,}",
            "{a:1}",
            "[1 2]",
            "\"a",
            "\"\\x\"",
            "\"\\ud83d\"",
            "\"\\udc00\"",
            "\"a\nb\"",
            "tru",
            "nul",
            "[1]]",
            "1 2",
            "\"\\u12\"",
        ] {
            assert!(checks(bad).is_err(), "{bad}");
        }
        let deep = "[".repeat(10_000) + &"]".repeat(10_000);
        assert!(checks(&deep).is_err());
        assert!(check(b"\"\xff\"", &mut Parsed::default()).is_err());
    }

    #[test]
    fn strings_are_lent_unescaped() {
        let json = br#"{"plain": "abc", "esc": "a\"b\\c\u00e9\ud83d\ude00", "k\"ey": [1, "x", {"y": "\/"}]}"#;
        let mut p = Parsed::default();
        check(json, &mut p).unwrap();
        let doc = Doc { json, parsed: &p };
        let top = Raw::at(doc, 0);
        assert_eq!(top.member("plain").unwrap().str().unwrap().as_str(), "abc");
        assert_eq!(top.member("esc").unwrap().str().unwrap().as_str(), "a\"b\\cé😀");
        let arr = top.member("k\"ey").unwrap();
        let items: Vec<_> = arr.array().unwrap().collect();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].bytes(), b"1");
        assert_eq!(items[1].str().unwrap().as_str(), "x");
        assert_eq!(items[2].member("y").unwrap().str().unwrap().as_str(), "/");
        assert!(top.member("nope").is_none());
    }

    #[test]
    fn writing() {
        let mut out = Vec::new();
        write_str(&mut out, "a\"\\\n\u{1}é");
        assert_eq!(out, b"\"a\\\"\\\\\\n\\u0001\xc3\xa9\"");
        let mut p = Parsed::default();
        check(&out, &mut p).unwrap();
        out.clear();
        for n in [0i128, -1, i64::MIN as i128, u64::MAX as i128] {
            write_int(&mut out, n);
            out.push(b' ');
        }
        assert_eq!(out, b"0 -1 -9223372036854775808 18446744073709551615 ");
        out.clear();
        for f in [1.0, -2.5, 1e300, 0.1] {
            write_float(&mut out, f);
            out.push(b' ');
        }
        assert_eq!(std::str::from_utf8(&out).unwrap(), "1.0 -2.5 1e300 0.1 ");
    }
}
