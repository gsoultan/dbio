//! JSON read in place, for what a changefeed sends: no tree is built and
//! nothing is copied. A document is checked once when it arrives; a
//! [`Json`] is then a slice of it that reads its value on
//! demand.

use std::borrow::Cow;
use std::fmt;

/// How deep arrays and objects may nest: deeper is refused, so a hostile
/// document cannot exhaust the stack.
const MAX_DEPTH: u32 = 128;

/// One JSON value, read in place from the feed's buffer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Json<'a> {
    raw: &'a str,
}

/// What a [`Json`] holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// `null`.
    Null,
    /// `true` or `false`.
    Bool,
    /// A number.
    Number,
    /// A string.
    String,
    /// An array.
    Array,
    /// An object.
    Object,
}

pub(crate) const NULL: Json<'static> = Json { raw: "null" };

impl<'a> Json<'a> {
    /// A value from text already checked by [`check`].
    pub(crate) fn checked(raw: &'a str) -> Self {
        Json { raw: raw.trim_matches(is_ws_char) }
    }

    /// The value's JSON text.
    pub fn raw(&self) -> &'a str {
        self.raw
    }

    /// What the value is.
    pub fn kind(&self) -> Kind {
        match self.raw.as_bytes().first() {
            Some(b'n') => Kind::Null,
            Some(b't' | b'f') => Kind::Bool,
            Some(b'"') => Kind::String,
            Some(b'[') => Kind::Array,
            Some(b'{') => Kind::Object,
            _ => Kind::Number,
        }
    }

    /// Whether the value is `null`.
    pub fn is_null(&self) -> bool {
        self.raw == "null"
    }

    /// A boolean.
    pub fn as_bool(&self) -> Option<bool> {
        match self.raw {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        }
    }

    /// A number's text, exactly as sent: what a `DECIMAL` or a large
    /// `INT8` should be parsed from, to keep its digits.
    pub fn as_number(&self) -> Option<&'a str> {
        (self.kind() == Kind::Number).then_some(self.raw)
    }

    /// A number that is a whole `i64`.
    pub fn as_i64(&self) -> Option<i64> {
        self.as_number()?.parse().ok()
    }

    /// A number that is a whole `u64`.
    pub fn as_u64(&self) -> Option<u64> {
        self.as_number()?.parse().ok()
    }

    /// A number as an `f64`.
    pub fn as_f64(&self) -> Option<f64> {
        self.as_number()?.parse().ok()
    }

    /// A string, borrowed in place unless it holds escapes. CockroachDB
    /// writes most column types other than numbers and booleans as strings:
    /// timestamps, dates, UUIDs, `BYTES` (as `\x` and hex), enums.
    pub fn as_str(&self) -> Option<Cow<'a, str>> {
        let inner = self.raw.strip_prefix('"')?.strip_suffix('"')?;
        if !inner.contains('\\') {
            return Some(Cow::Borrowed(inner));
        }
        let mut s = String::with_capacity(inner.len());
        for c in Unescape::new(inner) {
            s.push(c?);
        }
        Some(Cow::Owned(s))
    }

    /// Whether the value is the string `s`; no allocation, escapes or not.
    pub fn str_eq(&self, s: &str) -> bool {
        let Some(inner) = self.raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')) else { return false };
        if !inner.contains('\\') {
            return inner == s;
        }
        let mut want = s.chars();
        for c in Unescape::new(inner) {
            if c != want.next() {
                return false;
            }
        }
        want.next().is_none()
    }

    /// An object's member `name`.
    pub fn get(&self, name: &str) -> Option<Json<'a>> {
        self.entries().find(|(k, _)| k.str_eq(name)).map(|(_, v)| v)
    }

    /// An object's members, in order: each name (a string) and its value.
    /// Empty for a value that is not an object.
    pub fn entries(&self) -> Entries<'a> {
        let rest = if self.kind() == Kind::Object { self.raw.get(1..).unwrap_or("") } else { "" };
        Entries { rest }
    }

    /// An array's elements, in order. Empty for a value that is not an
    /// array.
    pub fn elements(&self) -> Elements<'a> {
        let rest = if self.kind() == Kind::Array { self.raw.get(1..).unwrap_or("") } else { "" };
        Elements { rest }
    }
}

impl fmt::Debug for Json<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.raw)
    }
}

impl fmt::Display for Json<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.raw)
    }
}

/// An object's members: see [`Json::entries`].
#[derive(Clone, Debug)]
pub struct Entries<'a> {
    rest: &'a str,
}

impl<'a> Iterator for Entries<'a> {
    type Item = (Json<'a>, Json<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let b = self.rest.as_bytes();
        let i = skip_ws(b, 0);
        if b.get(i) != Some(&b'"') {
            self.rest = "";
            return None;
        }
        let kend = skip_value(b, i, 0)?;
        let key = self.rest.get(i..kend)?;
        let j = skip_ws(b, kend);
        if b.get(j) != Some(&b':') {
            self.rest = "";
            return None;
        }
        let vstart = skip_ws(b, j + 1);
        let vend = skip_value(b, vstart, 0)?;
        let value = self.rest.get(vstart..vend)?;
        let k = skip_ws(b, vend);
        self.rest = match b.get(k) {
            Some(b',') => self.rest.get(k + 1..).unwrap_or(""),
            _ => "",
        };
        Some((Json { raw: key }, Json { raw: value }))
    }
}

/// An array's elements: see [`Json::elements`].
#[derive(Clone, Debug)]
pub struct Elements<'a> {
    rest: &'a str,
}

impl<'a> Iterator for Elements<'a> {
    type Item = Json<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let b = self.rest.as_bytes();
        let i = skip_ws(b, 0);
        if matches!(b.get(i), None | Some(b']')) {
            self.rest = "";
            return None;
        }
        let end = skip_value(b, i, 0)?;
        let value = self.rest.get(i..end)?;
        let k = skip_ws(b, end);
        self.rest = match b.get(k) {
            Some(b',') => self.rest.get(k + 1..).unwrap_or(""),
            _ => "",
        };
        Some(Json { raw: value })
    }
}

/// Checks that `s` is one whole JSON value with nothing after it.
pub(crate) fn check(s: &str) -> bool {
    let b = s.as_bytes();
    let i = skip_ws(b, 0);
    match skip_value(b, i, 0) {
        Some(end) => skip_ws(b, end) == b.len(),
        None => false,
    }
}

fn is_ws_char(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

fn skip_ws(b: &[u8], mut i: usize) -> usize {
    while matches!(b.get(i), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        i += 1;
    }
    i
}

/// The end of the value that starts at `i`, or `None` if it is not one.
fn skip_value(b: &[u8], i: usize, depth: u32) -> Option<usize> {
    match *b.get(i)? {
        b'"' => skip_string(b, i),
        b'{' => {
            if depth >= MAX_DEPTH {
                return None;
            }
            let mut j = skip_ws(b, i + 1);
            if b.get(j) == Some(&b'}') {
                return Some(j + 1);
            }
            loop {
                if b.get(j) != Some(&b'"') {
                    return None;
                }
                j = skip_ws(b, skip_string(b, j)?);
                if b.get(j) != Some(&b':') {
                    return None;
                }
                j = skip_ws(b, j + 1);
                j = skip_ws(b, skip_value(b, j, depth + 1)?);
                match b.get(j)? {
                    b',' => j = skip_ws(b, j + 1),
                    b'}' => return Some(j + 1),
                    _ => return None,
                }
            }
        }
        b'[' => {
            if depth >= MAX_DEPTH {
                return None;
            }
            let mut j = skip_ws(b, i + 1);
            if b.get(j) == Some(&b']') {
                return Some(j + 1);
            }
            loop {
                j = skip_ws(b, skip_value(b, j, depth + 1)?);
                match b.get(j)? {
                    b',' => j = skip_ws(b, j + 1),
                    b']' => return Some(j + 1),
                    _ => return None,
                }
            }
        }
        b't' => literal(b, i, b"true"),
        b'f' => literal(b, i, b"false"),
        b'n' => literal(b, i, b"null"),
        _ => skip_number(b, i),
    }
}

fn literal(b: &[u8], i: usize, word: &[u8]) -> Option<usize> {
    let end = i + word.len();
    (b.get(i..end)? == word).then_some(end)
}

fn skip_string(b: &[u8], i: usize) -> Option<usize> {
    let mut j = i + 1;
    loop {
        match *b.get(j)? {
            b'"' => return Some(j + 1),
            b'\\' => match *b.get(j + 1)? {
                b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => j += 2,
                b'u' => {
                    let hex = b.get(j + 2..j + 6)?;
                    if !hex.iter().all(u8::is_ascii_hexdigit) {
                        return None;
                    }
                    j += 6;
                }
                _ => return None,
            },
            0..=0x1f => return None,
            _ => j += 1,
        }
    }
}

fn skip_number(b: &[u8], i: usize) -> Option<usize> {
    let mut j = i;
    if b.get(j) == Some(&b'-') {
        j += 1;
    }
    let digits = |j: &mut usize| {
        let s = *j;
        while b.get(*j).is_some_and(u8::is_ascii_digit) {
            *j += 1;
        }
        *j > s
    };
    if !digits(&mut j) {
        return None;
    }
    if b.get(j) == Some(&b'.') {
        j += 1;
        if !digits(&mut j) {
            return None;
        }
    }
    if matches!(b.get(j), Some(b'e' | b'E')) {
        j += 1;
        if matches!(b.get(j), Some(b'+' | b'-')) {
            j += 1;
        }
        if !digits(&mut j) {
            return None;
        }
    }
    Some(j)
}

/// The characters of a string's escaped inside; `None` for a bad escape.
struct Unescape<'a> {
    chars: std::str::Chars<'a>,
}

impl<'a> Unescape<'a> {
    fn new(inner: &'a str) -> Self {
        Unescape { chars: inner.chars() }
    }

    fn hex4(&mut self) -> Option<u32> {
        let mut v = 0;
        for _ in 0..4 {
            v = v * 16 + self.chars.next()?.to_digit(16)?;
        }
        Some(v)
    }
}

impl Iterator for Unescape<'_> {
    type Item = Option<char>;

    fn next(&mut self) -> Option<Option<char>> {
        let c = self.chars.next()?;
        if c != '\\' {
            return Some(Some(c));
        }
        Some(match self.chars.next() {
            Some('"') => Some('"'),
            Some('\\') => Some('\\'),
            Some('/') => Some('/'),
            Some('b') => Some('\u{8}'),
            Some('f') => Some('\u{c}'),
            Some('n') => Some('\n'),
            Some('r') => Some('\r'),
            Some('t') => Some('\t'),
            Some('u') => (|| {
                let hi = self.hex4()?;
                if (0xd800..0xdc00).contains(&hi) {
                    if self.chars.next()? != '\\' || self.chars.next()? != 'u' {
                        return None;
                    }
                    let lo = self.hex4()?;
                    if !(0xdc00..0xe000).contains(&lo) {
                        return None;
                    }
                    char::from_u32(0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00))
                } else {
                    char::from_u32(hi)
                }
            })(),
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(s: &str) -> Json<'_> {
        assert!(check(s), "{s}");
        Json::checked(s)
    }

    #[test]
    fn reads_values() {
        let v = j(
            r#" {"a": 1, "b": "x\"y", "c": [1, -2.5e3, true, null], "d": {"e": "\u00e9\ud83d\ude00"}, "f": 12345678901234567890.5} "#,
        );
        assert_eq!(v.get("a").unwrap().as_i64(), Some(1));
        assert_eq!(v.get("b").unwrap().as_str().unwrap(), "x\"y");
        assert!(v.get("b").unwrap().str_eq("x\"y"));
        let c: Vec<_> = v.get("c").unwrap().elements().map(|e| e.raw()).collect();
        assert_eq!(c, ["1", "-2.5e3", "true", "null"]);
        assert_eq!(v.get("d").unwrap().get("e").unwrap().as_str().unwrap(), "é😀");
        assert_eq!(v.get("f").unwrap().as_number(), Some("12345678901234567890.5"));
        assert!(v.get("zz").is_none());
        assert_eq!(v.entries().count(), 5);
        assert_eq!(j("[]").elements().count(), 0);
        assert_eq!(j("{}").entries().count(), 0);
        assert!(j("null").is_null());
        assert_eq!(j("false").as_bool(), Some(false));
        assert!(j(r#""a\u0062c""#).str_eq("abc"));
        assert!(!j(r#""abc""#).str_eq("ab"));
    }

    #[test]
    fn refuses_broken_documents() {
        for s in [
            "",
            "{",
            "}",
            "[1,]",
            "{\"a\"}",
            "{\"a\":}",
            "{a:1}",
            "\"abc",
            "\"\\x\"",
            "\"\\u12\"",
            "01x",
            "-",
            "1.",
            "1e",
            "tru",
            "nul",
            "[1 2]",
            "{\"a\":1 \"b\":2}",
            "1 2",
            "\"\u{1}\"",
        ] {
            assert!(!check(s), "{s:?}");
        }
        let deep = "[".repeat(1000) + &"]".repeat(1000);
        assert!(!check(&deep));
        let ok = "[".repeat(100) + &"]".repeat(100);
        assert!(check(&ok));
        // A lone surrogate decodes to an error, not a panic.
        assert!(j(r#""\ud800""#).as_str().is_none());
    }

    #[test]
    fn random_bytes_never_panic() {
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let alphabet = br#"{}[]:,"\\u0aZ-1.e+ tfnrl"#;
        for _ in 0..20000 {
            let n = (x % 24) as usize;
            let mut s = String::new();
            for _ in 0..n {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                s.push(alphabet[(x % alphabet.len() as u64) as usize] as char);
            }
            if check(&s) {
                let v = Json::checked(&s);
                let _ = (v.kind(), v.as_str(), v.as_f64(), v.get("a"));
                for (k, e) in v.entries() {
                    let _ = (k.as_str(), e.as_i64());
                }
                for e in v.elements() {
                    let _ = e.as_str();
                }
            }
        }
    }
}
