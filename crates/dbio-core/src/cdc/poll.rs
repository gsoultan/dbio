//! What the polling change sources share.
//!
//! A database with no change log of its own (a search engine, a graph
//! store, a vector store, a SQL engine over files) can still be followed
//! by polling: read the records whose cursor, a field that grows with
//! every write (an insertion time, a sequence, a version), is past the last
//! one handed on, in the cursor's order, a batch at a time, and wait a
//! while when a poll finds nothing. A second field, one that tells apart
//! records written at the same time (the key), makes the order total, so
//! a poll that stops in the middle of a tie resumes in the right place.
//!
//! Polling sees inserts, and updates that move the cursor on (write a new
//! version); it does not see deletes unless a record marks them, nor
//! changes that leave the cursor where it was.
//!
//! The pieces here are the drivers' common parts:
//!
//! - [`Cursor`], the last record's cursor values, kept as JSON scalars in
//!   buffers reused from poll to poll, so following a source allocates
//!   nothing once warm;
//! - [`PollPosition`], what a change hands out to save: the cursor as a
//!   JSON array (`[1700000000123,"key-17"]`), which prints and parses back;
//! - [`Pacer`], the wait between polls that found nothing.

use std::fmt::{self, Write as _};
use std::time::{Duration, Instant};

/// One cursor value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value<'a> {
    /// JSON `null`.
    Null,
    /// `true` or `false`.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A number with a fraction or an exponent.
    Float(f64),
    /// A string.
    Str(&'a str),
}

impl Value<'_> {
    /// Writes the value as JSON.
    pub fn write_json(&self, out: &mut impl fmt::Write) -> fmt::Result {
        match *self {
            Value::Null => out.write_str("null"),
            Value::Bool(b) => out.write_str(if b { "true" } else { "false" }),
            Value::Int(n) => write!(out, "{n}"),
            Value::Float(f) if f.is_finite() => {
                // `{:?}` keeps a `.0` on whole numbers, so the value reads
                // back as a float.
                write!(out, "{f:?}")
            }
            Value::Float(_) => out.write_str("null"),
            Value::Str(s) => write_json_str(out, s),
        }
    }
}

/// Writes `s` as a JSON string.
pub fn write_json_str(out: &mut impl fmt::Write, s: &str) -> fmt::Result {
    out.write_char('"')?;
    let mut start = 0;
    for (i, c) in s.char_indices() {
        let esc = match c {
            '"' => "\\\"",
            '\\' => "\\\\",
            '\n' => "\\n",
            '\r' => "\\r",
            '\t' => "\\t",
            c if (c as u32) < 0x20 => "",
            _ => continue,
        };
        out.write_str(s.get(start..i).unwrap_or_default())?;
        if esc.is_empty() {
            write!(out, "\\u{:04x}", c as u32)?;
        } else {
            out.write_str(esc)?;
        }
        start = i + c.len_utf8();
    }
    out.write_str(s.get(start..).unwrap_or_default())?;
    out.write_char('"')
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Null,
    Bool,
    Int,
    Float,
    Str,
}

/// One slot of a [`Cursor`]: the value's kind, its number, and its text
/// for a string.
#[derive(Clone, Debug)]
struct Slot {
    kind: Kind,
    bits: u64,
    text: String,
}

impl Slot {
    const EMPTY: Slot = Slot { kind: Kind::Null, bits: 0, text: String::new() };

    fn get(&self) -> Value<'_> {
        match self.kind {
            Kind::Null => Value::Null,
            Kind::Bool => Value::Bool(self.bits != 0),
            Kind::Int => Value::Int(self.bits as i64),
            Kind::Float => Value::Float(f64::from_bits(self.bits)),
            Kind::Str => Value::Str(&self.text),
        }
    }

    fn set(&mut self, v: Value<'_>) {
        match v {
            Value::Null => self.kind = Kind::Null,
            Value::Bool(b) => (self.kind, self.bits) = (Kind::Bool, b as u64),
            Value::Int(n) => (self.kind, self.bits) = (Kind::Int, n as u64),
            Value::Float(f) => (self.kind, self.bits) = (Kind::Float, f.to_bits()),
            Value::Str(s) => {
                self.kind = Kind::Str;
                self.text.clear();
                // Room to spare: ids that grow by a digit now and then (a
                // counter's, a graph's element ids) do not grow it each time.
                if self.text.capacity() < s.len() {
                    self.text.reserve(s.len().next_power_of_two().max(64));
                }
                self.text.push_str(s);
            }
        }
    }
}

/// The cursor of the last record a poll stream handed on: one value per
/// cursor field, reused from record to record. A cursor that holds a
/// variable number of values (a value and the ids tied on it) grows with
/// [`Cursor::push`] and shrinks with [`Cursor::truncate`], keeping the
/// buffers of the values let go of for the next.
#[derive(Clone, Debug, Default)]
pub struct Cursor {
    slots: Vec<Slot>,
    /// How many of the slots are in use.
    n: usize,
    set: bool,
}

impl Cursor {
    /// A cursor of `n` fields, not yet set: the stream reads from the
    /// beginning.
    pub fn new(n: usize) -> Cursor {
        Cursor { slots: vec![Slot::EMPTY; n], n, set: false }
    }

    /// A cursor at `p`; an error if `p` does not have `n` values.
    pub fn at(n: usize, p: &PollPosition) -> Result<Cursor, PositionError> {
        if p.values.len() != n {
            return Err(PositionError("the position does not have a value for each cursor field"));
        }
        Cursor::at_least(n, p)
    }

    /// A cursor at `p`, of as many values as it has; an error if it has
    /// fewer than `n`.
    pub fn at_least(n: usize, p: &PollPosition) -> Result<Cursor, PositionError> {
        if p.values.len() < n {
            return Err(PositionError("the position does not have a value for each cursor field"));
        }
        let mut c = Cursor::new(p.values.len());
        for (s, v) in c.slots.iter_mut().zip(&p.values) {
            s.set(v.get());
        }
        c.set = true;
        Ok(c)
    }

    /// Whether a record was handed on (or a position given): polls read
    /// past it. Unset, they read from the beginning.
    pub fn is_set(&self) -> bool {
        self.set
    }

    /// How many fields the cursor has.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether the cursor has no fields.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Field `i`'s value; `Null` past the end.
    pub fn get(&self, i: usize) -> Value<'_> {
        if i >= self.n {
            return Value::Null;
        }
        self.slots.get(i).map_or(Value::Null, Slot::get)
    }

    /// The values in order.
    pub fn values(&self) -> impl Iterator<Item = Value<'_>> {
        self.slots.iter().take(self.n).map(Slot::get)
    }

    /// Sets field `i` (ignored past the end) and marks the cursor set.
    pub fn put(&mut self, i: usize, v: Value<'_>) {
        if i < self.n {
            if let Some(s) = self.slots.get_mut(i) {
                s.set(v);
            }
        }
        self.set = true;
    }

    /// Adds a value at the end, reusing the buffer of one let go of, and
    /// marks the cursor set.
    pub fn push(&mut self, v: Value<'_>) {
        match self.slots.get_mut(self.n) {
            Some(s) => s.set(v),
            None => {
                let mut s = Slot::EMPTY;
                s.set(v);
                self.slots.push(s);
            }
        }
        self.n += 1;
        self.set = true;
    }

    /// Keeps the first `n` values, if there are more.
    pub fn truncate(&mut self, n: usize) {
        self.n = self.n.min(n);
    }

    /// Writes the cursor as a JSON array, as [`PollPosition`] prints it.
    pub fn write_json(&self, out: &mut impl fmt::Write) -> fmt::Result {
        out.write_char('[')?;
        for (i, v) in self.values().enumerate() {
            if i > 0 {
                out.write_char(',')?;
            }
            v.write_json(out)?;
        }
        out.write_char(']')
    }

    /// The cursor as a position to keep.
    pub fn position(&self) -> PollPosition {
        PollPosition { values: self.slots.iter().take(self.n).cloned().collect() }
    }
}

/// Where a polling stream stands: the cursor values of the last record it
/// handed on. Its text is a JSON array of scalars, `[1700000000123,"k17"]`.
#[derive(Clone, Debug)]
pub struct PollPosition {
    values: Vec<Slot>,
}

impl PartialEq for PollPosition {
    fn eq(&self, o: &Self) -> bool {
        self.values.len() == o.values.len() && self.values().zip(o.values()).all(|(a, b)| a == b)
    }
}

impl PollPosition {
    /// A position of these values.
    pub fn new(values: &[Value<'_>]) -> PollPosition {
        let mut c = Cursor::new(values.len());
        for (i, v) in values.iter().enumerate() {
            c.put(i, v.clone());
        }
        c.position()
    }

    /// The values in order.
    pub fn values(&self) -> impl Iterator<Item = Value<'_>> {
        self.values.iter().map(Slot::get)
    }
}

impl fmt::Display for PollPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_char('[')?;
        for (i, v) in self.values().enumerate() {
            if i > 0 {
                f.write_char(',')?;
            }
            v.write_json(f)?;
        }
        f.write_char(']')
    }
}

/// A position's text that does not parse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PositionError(pub &'static str);

impl fmt::Display for PositionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for PositionError {}

impl std::str::FromStr for PollPosition {
    type Err = PositionError;

    fn from_str(s: &str) -> Result<Self, PositionError> {
        const BAD: PositionError = PositionError("a poll position is a JSON array of scalars");
        let mut p = Scan { s: s.as_bytes(), i: 0 };
        p.ws();
        if !p.eat(b'[') {
            return Err(BAD);
        }
        let mut values = Vec::new();
        p.ws();
        if !p.eat(b']') {
            loop {
                p.ws();
                let mut slot = Slot::EMPTY;
                match p.peek() {
                    Some(b'"') => {
                        slot.kind = Kind::Str;
                        p.string(&mut slot.text).ok_or(BAD)?;
                    }
                    Some(b't') if p.word(b"true") => (slot.kind, slot.bits) = (Kind::Bool, 1),
                    Some(b'f') if p.word(b"false") => (slot.kind, slot.bits) = (Kind::Bool, 0),
                    Some(b'n') if p.word(b"null") => {}
                    Some(b'-' | b'0'..=b'9') => {
                        let n = p.number().ok_or(BAD)?;
                        match n.parse::<i64>() {
                            Ok(i) => (slot.kind, slot.bits) = (Kind::Int, i as u64),
                            Err(_) => {
                                (slot.kind, slot.bits) = (Kind::Float, n.parse::<f64>().map_err(|_| BAD)?.to_bits())
                            }
                        }
                    }
                    _ => return Err(BAD),
                }
                values.push(slot);
                p.ws();
                if p.eat(b',') {
                    continue;
                }
                if p.eat(b']') {
                    break;
                }
                return Err(BAD);
            }
        }
        p.ws();
        if p.i != p.s.len() || values.is_empty() {
            return Err(BAD);
        }
        Ok(PollPosition { values })
    }
}

impl super::Position for PollPosition {}

struct Scan<'a> {
    s: &'a [u8],
    i: usize,
}

impl Scan<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn eat(&mut self, c: u8) -> bool {
        let ok = self.peek() == Some(c);
        self.i += ok as usize;
        ok
    }

    fn ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.i += 1;
        }
    }

    fn word(&mut self, w: &[u8]) -> bool {
        let ok = self.s.get(self.i..).is_some_and(|r| r.starts_with(w));
        if ok {
            self.i += w.len();
        }
        ok
    }

    fn number(&mut self) -> Option<&str> {
        let start = self.i;
        while matches!(self.peek(), Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')) {
            self.i += 1;
        }
        std::str::from_utf8(self.s.get(start..self.i)?).ok()
    }

    fn hex4(&mut self) -> Option<u32> {
        let mut n = 0;
        for _ in 0..4 {
            let d = char::from(self.peek()?).to_digit(16)?;
            self.i += 1;
            n = n * 16 + d;
        }
        Some(n)
    }

    fn string(&mut self, out: &mut String) -> Option<()> {
        if !self.eat(b'"') {
            return None;
        }
        loop {
            let start = self.i;
            while !matches!(self.peek()?, b'"' | b'\\') {
                self.i += 1;
            }
            out.push_str(std::str::from_utf8(self.s.get(start..self.i)?).ok()?);
            let c = self.peek()?;
            self.i += 1;
            if c == b'"' {
                return Some(());
            }
            let e = self.peek()?;
            self.i += 1;
            match e {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'/' => out.push('/'),
                b'b' => out.push('\u{8}'),
                b'f' => out.push('\u{c}'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => {
                    let hi = self.hex4()?;
                    let c = if (0xd800..0xdc00).contains(&hi) && self.word(b"\\u") {
                        let lo = self.hex4()?;
                        char::from_u32(0x10000 + ((hi - 0xd800) << 10) + (lo.checked_sub(0xdc00)? & 0x3ff))
                    } else {
                        char::from_u32(hi)
                    };
                    out.push(c.unwrap_or('\u{fffd}'));
                }
                _ => return None,
            }
        }
    }
}

/// When the next poll may run: at once after a poll that found records,
/// `interval` later after one that found none.
#[derive(Clone, Copy, Debug)]
pub struct Pacer {
    interval: Duration,
    idle_until: Option<Instant>,
}

/// What a stream does before its next poll.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// Poll now.
    Go,
    /// Sleep this long, then ask again.
    Sleep(Duration),
    /// The caller's deadline comes first: return with nothing.
    Expired,
}

impl Pacer {
    /// A pacer waiting `interval` after an empty poll, clamped to between
    /// 1 ms and an hour.
    pub fn new(interval: Duration) -> Pacer {
        Pacer { interval: interval.clamp(Duration::from_millis(1), Duration::from_secs(3600)), idle_until: None }
    }

    /// What to do now, given the caller's deadline.
    pub fn wait(&mut self, deadline: Option<Instant>) -> Wait {
        let now = Instant::now();
        match self.idle_until {
            Some(t) if t > now => match deadline {
                Some(d) if d <= now => Wait::Expired,
                Some(d) if d < t => Wait::Sleep(d - now),
                _ => Wait::Sleep(t - now),
            },
            _ => {
                self.idle_until = None;
                Wait::Go
            }
        }
    }

    /// A poll came back: with records, the next runs at once; without,
    /// after the interval.
    pub fn polled(&mut self, found: bool) {
        self.idle_until = if found { None } else { Instant::now().checked_add(self.interval) };
    }

    /// The interval.
    pub fn interval(&self) -> Duration {
        self.interval
    }
}

/// Checks a field name a driver puts into a query: letters, digits, `_`,
/// `.`, `$` and `@`, not empty; for the stores whose queries name fields
/// with no quoting of their own.
pub fn check_field(name: &str) -> Result<(), PositionError> {
    if !name.is_empty()
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'$' | b'@' | b'-'))
    {
        Ok(())
    } else {
        Err(PositionError("a field name is letters, digits and _ . $ @ -"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_print_and_parse() {
        let p = PollPosition::new(&[
            Value::Int(-17),
            Value::Str("a\"b\\c\n\u{1}é"),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Null,
        ]);
        let s = p.to_string();
        assert_eq!(s, r#"[-17,"a\"b\\c\n\u0001é",1.5,true,null]"#);
        let q: PollPosition = s.parse().unwrap();
        assert_eq!(p, q);
        let q: PollPosition = r#" [ 1 , "\ud83d\ude00" , 2.0e3 ] "#.parse().unwrap();
        assert_eq!(q.values().collect::<Vec<_>>(), [Value::Int(1), Value::Str("😀"), Value::Float(2000.0)]);
        for bad in ["", "[]", "[", "[1,]", "{}", "[1] x", "[\"a]", "[tru]", "[\"\\x\"]", "[-]", "[\"\\u12\"]"] {
            assert!(bad.parse::<PollPosition>().is_err(), "{bad}");
        }
        // Whole floats keep their fraction, so they read back as floats.
        assert_eq!(PollPosition::new(&[Value::Float(3.0)]).to_string(), "[3.0]");
    }

    #[test]
    fn cursors() {
        let mut c = Cursor::new(2);
        assert!(!c.is_set());
        c.put(0, Value::Int(5));
        c.put(1, Value::Str("k"));
        c.put(9, Value::Int(1));
        assert!(c.is_set());
        let mut s = String::new();
        c.write_json(&mut s).unwrap();
        assert_eq!(s, r#"[5,"k"]"#);
        let p = c.position();
        let d = Cursor::at(2, &p).unwrap();
        assert_eq!(d.values().collect::<Vec<_>>(), c.values().collect::<Vec<_>>());
        assert!(Cursor::at(3, &p).is_err());
        // Grows and shrinks, keeping what it let go of for the next.
        c.push(Value::Str("id1"));
        c.push(Value::Int(7));
        assert_eq!(c.len(), 4);
        assert_eq!(c.position().to_string(), r#"[5,"k","id1",7]"#);
        c.truncate(1);
        assert_eq!((c.len(), c.get(1)), (1, Value::Null));
        c.put(1, Value::Int(3));
        assert_eq!(c.position().to_string(), "[5]");
        c.push(Value::Str("id2"));
        assert_eq!(c.position().to_string(), r#"[5,"id2"]"#);
        let d = Cursor::at_least(1, &c.position()).unwrap();
        assert_eq!(d.len(), 2);
        assert!(Cursor::at_least(3, &c.position()).is_err());
    }

    #[test]
    fn pacing() {
        let mut p = Pacer::new(Duration::from_millis(50));
        assert_eq!(p.wait(None), Wait::Go);
        p.polled(false);
        assert!(matches!(p.wait(None), Wait::Sleep(d) if d <= Duration::from_millis(50)));
        assert_eq!(p.wait(Some(Instant::now())), Wait::Expired);
        p.polled(true);
        assert_eq!(p.wait(None), Wait::Go);
    }

    #[test]
    fn fields() {
        assert!(check_field("a.b_c").is_ok());
        assert!(check_field("a b").is_err());
        assert!(check_field("").is_err());
    }
}
