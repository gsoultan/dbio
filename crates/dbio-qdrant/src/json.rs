//! Payload values given as JSON text, written straight into a request as
//! the `qdrant.Value` messages they denote, with nothing built between.

use crate::error::{Error, Result};
use crate::proto;

const BAD: Error = Error::Usage("payload JSON that is not valid JSON");

/// How deep JSON may nest.
const MAX_DEPTH: usize = 64;

/// Writes the fields of the `qdrant.Value` that `text` denotes.
pub(crate) fn write_value(b: &mut Vec<u8>, text: &str, depth: usize) -> Result<()> {
    let mut j = Json { s: text.as_bytes(), i: 0 };
    j.value(b, depth)?;
    j.end()
}

/// Writes the members of the JSON object `text` as `map<string, Value>`
/// entries of field `field`.
pub(crate) fn write_fields(b: &mut Vec<u8>, field: u32, text: &str) -> Result<()> {
    let mut j = Json { s: text.as_bytes(), i: 0 };
    j.ws();
    if j.peek() != Some(b'{') {
        return Err(Error::Usage("payload JSON that is not an object"));
    }
    j.fields(b, field, 0)?;
    j.end()
}

struct Json<'a> {
    s: &'a [u8],
    i: usize,
}

impl Json<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn ws(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.peek() {
            self.i += 1;
        }
    }

    fn eat(&mut self, c: u8) -> Result<()> {
        self.ws();
        if self.peek() != Some(c) {
            return Err(BAD);
        }
        self.i += 1;
        Ok(())
    }

    fn word(&mut self, w: &[u8]) -> Result<()> {
        if self.s.get(self.i..self.i + w.len()) != Some(w) {
            return Err(BAD);
        }
        self.i += w.len();
        Ok(())
    }

    fn end(&mut self) -> Result<()> {
        self.ws();
        if self.i != self.s.len() {
            return Err(BAD);
        }
        Ok(())
    }

    /// One value: its `qdrant.Value` fields.
    fn value(&mut self, b: &mut Vec<u8>, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Usage("payload JSON nested more than 64 deep"));
        }
        self.ws();
        match self.peek().ok_or(BAD)? {
            b'{' => proto::message(b, 6, |b| self.fields(b, 1, depth + 1)),
            b'[' => proto::message(b, 7, |b| self.list(b, depth + 1)),
            b'"' => proto::message(b, 4, |b| self.string(b)),
            b't' => {
                self.word(b"true")?;
                proto::boolean(b, 5, true);
                Ok(())
            }
            b'f' => {
                self.word(b"false")?;
                proto::boolean(b, 5, false);
                Ok(())
            }
            b'n' => {
                self.word(b"null")?;
                proto::uint(b, 1, 0);
                Ok(())
            }
            _ => self.number(b),
        }
    }

    /// An object's members, each a map entry of field `field`.
    fn fields(&mut self, b: &mut Vec<u8>, field: u32, depth: usize) -> Result<()> {
        self.eat(b'{')?;
        self.ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            return Ok(());
        }
        loop {
            self.ws();
            if self.peek() != Some(b'"') {
                return Err(BAD);
            }
            proto::message(b, field, |b| {
                proto::message(b, 1, |b| self.string(b))?;
                self.eat(b':')?;
                proto::message(b, 2, |b| self.value(b, depth))
            })?;
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    return Ok(());
                }
                _ => return Err(BAD),
            }
        }
    }

    /// A list's values, each a `ListValue` entry.
    fn list(&mut self, b: &mut Vec<u8>, depth: usize) -> Result<()> {
        self.eat(b'[')?;
        self.ws();
        if self.peek() == Some(b']') {
            self.i += 1;
            return Ok(());
        }
        loop {
            proto::message(b, 1, |b| self.value(b, depth))?;
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b']') => {
                    self.i += 1;
                    return Ok(());
                }
                _ => return Err(BAD),
            }
        }
    }

    /// A string, unescaped into `b`.
    fn string(&mut self, b: &mut Vec<u8>) -> Result<()> {
        self.eat(b'"')?;
        loop {
            // The run up to the next quote or escape, as it is.
            let from = self.i;
            while let Some(c) = self.peek() {
                if c == b'"' || c == b'\\' {
                    break;
                }
                if c < 0x20 {
                    return Err(BAD);
                }
                self.i += 1;
            }
            b.extend_from_slice(self.s.get(from..self.i).ok_or(BAD)?);
            match self.peek().ok_or(BAD)? {
                b'"' => {
                    self.i += 1;
                    return Ok(());
                }
                _ => {
                    self.i += 1;
                    let e = self.peek().ok_or(BAD)?;
                    self.i += 1;
                    let c = match e {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let hi = self.hex4()?;
                            let cp = if (0xd800..0xdc00).contains(&hi) {
                                self.word(b"\\u")?;
                                let lo = self.hex4()?;
                                if !(0xdc00..0xe000).contains(&lo) {
                                    return Err(BAD);
                                }
                                0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00)
                            } else {
                                hi
                            };
                            char::from_u32(cp).ok_or(BAD)?
                        }
                        _ => return Err(BAD),
                    };
                    let mut buf = [0u8; 4];
                    b.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                }
            }
        }
    }

    fn hex4(&mut self) -> Result<u32> {
        let h = self.s.get(self.i..self.i + 4).ok_or(BAD)?;
        let mut v = 0;
        for &c in h {
            v = v * 16 + (c as char).to_digit(16).ok_or(BAD)?;
        }
        self.i += 4;
        Ok(v)
    }

    /// A number: an integer if it is one and fits, a double otherwise.
    fn number(&mut self, b: &mut Vec<u8>) -> Result<()> {
        let from = self.i;
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        let digits = |j: &mut Self| {
            let at = j.i;
            while let Some(b'0'..=b'9') = j.peek() {
                j.i += 1;
            }
            j.i - at
        };
        let int_at = self.i;
        let n = digits(self);
        // No leading zeros, as JSON has it.
        if n == 0 || (n > 1 && self.s.get(int_at) == Some(&b'0')) {
            return Err(BAD);
        }
        let mut whole = true;
        if self.peek() == Some(b'.') {
            self.i += 1;
            whole = false;
            if digits(self) == 0 {
                return Err(BAD);
            }
        }
        if let Some(b'e' | b'E') = self.peek() {
            self.i += 1;
            whole = false;
            if let Some(b'+' | b'-') = self.peek() {
                self.i += 1;
            }
            if digits(self) == 0 {
                return Err(BAD);
            }
        }
        let text = std::str::from_utf8(self.s.get(from..self.i).ok_or(BAD)?).map_err(|_| BAD)?;
        if whole {
            if let Ok(v) = text.parse::<i64>() {
                proto::int(b, 3, v);
                return Ok(());
            }
        }
        let v: f64 = text.parse().map_err(|_| BAD)?;
        if !v.is_finite() {
            return Err(Error::Usage("a payload JSON number too large for a double"));
        }
        proto::double(b, 2, v);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{Value, write_map};

    fn as_json(text: &str) -> Result<Vec<u8>> {
        let mut b = Vec::new();
        write_fields(&mut b, 3, text)?;
        Ok(b)
    }

    #[test]
    fn json_writes_what_values_write() {
        let tags = [Value::from("a\"b\n"), Value::Null, Value::Bool(true), Value::Float(1.5)];
        let inner = [("x", Value::Int(-3)), ("é", Value::from("\u{1F600}"))];
        let payload = [
            ("s", Value::from("hi")),
            ("n", Value::Int(9007199254740993)),
            ("f", Value::Float(-2.5e-3)),
            ("big", Value::Float(1e30)),
            ("l", Value::List(&tags)),
            ("m", Value::Map(&inner)),
            ("e", Value::List(&[])),
            ("o", Value::Map(&[])),
        ];
        let mut want = Vec::new();
        write_map(&mut want, 3, &payload, 0).unwrap();
        let text = r#" { "s" : "hi", "n": 9007199254740993, "f": -2.5e-3, "big": 1000000000000000000000000000000,
            "l": ["a\"b\n", null, true, 1.5], "m": {"x": -3, "\u00e9": "\ud83d\ude00"}, "e": [], "o": {} } "#;
        assert_eq!(as_json(text).unwrap(), want);
        // A value on its own, and inside a Value.
        let via = [("v", Value::Json(r#"{"x": -3, "é": "😀"}"#))];
        let mut got = Vec::new();
        write_map(&mut got, 3, &via, 0).unwrap();
        let mut want = Vec::new();
        write_map(&mut want, 3, &[("v", Value::Map(&inner))], 0).unwrap();
        assert_eq!(got, want);
    }

    #[test]
    fn broken_json_is_an_error() {
        for bad in [
            "",
            "[]",
            "{",
            "{\"a\"}",
            "{\"a\":}",
            "{\"a\":1,}",
            "{\"a\":1}x",
            "{a:1}",
            "{\"a\":01}",
            "{\"a\":1.}",
            "{\"a\":-}",
            "{\"a\":1e}",
            "{\"a\":tru}",
            "{\"a\":\"\\x\"}",
            "{\"a\":\"\\ud800\"}",
            "{\"a\":\"\\udc00\"}",
            "{\"a\":\"\u{1}\"}",
            "{\"a\":\"open}",
            "{\"a\":1e999}",
            "{\"a\":[1,]}",
        ] {
            assert!(as_json(bad).is_err(), "{bad:?}");
        }
        let deep = format!("{{\"a\":{}{}}}", "[".repeat(100), "]".repeat(100));
        assert!(as_json(&deep).is_err());
        // Bytes changed anywhere: an error or a payload, never a panic.
        let text = r#"{"s":"h\u00e9","n":[1,-2.5e3,{"t":true,"u":null}]}"#;
        let mut seed = 3u64;
        for _ in 0..20000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut b = text.as_bytes().to_vec();
            let i = (seed % b.len() as u64) as usize;
            let alphabet = b"{}[]\":,\\0129.eE-+tnu \x01";
            b[i] = alphabet[(seed >> 32) as usize % alphabet.len()];
            if let Ok(t) = std::str::from_utf8(&b) {
                let _ = as_json(t);
            }
        }
    }
}
