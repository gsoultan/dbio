//! GraphBinary 1.0: replies checked once and then read in place, and
//! requests transcoded from the GraphSON the rest of the crate writes.
//!
//! A reply is walked whole when it comes: every length is checked against
//! the message, nesting is bounded, and strings are checked as UTF-8. The
//! values that have no text of their own in the message (a UUID, a big
//! number, a byte buffer, an element's id as GraphSON) get one then, in the
//! connection's side buffer, so a [`Value`] lends them as `&str` the way it
//! lends a string. After that the message is walked by skipping.

use crate::error::{Error, Result};
use crate::graphson::{
    BulkSet, Edge, List, Map, Node, Path, Property, Traverser, Typed, Value, Vertex, VertexProperty,
};
use crate::json::{Doc, Parsed, Raw, Str, write_str};

/// The request format.
pub(crate) const MIME: &[u8] = b"application/vnd.graphbinary-v1.0";
/// The version byte that starts a request and a reply.
const VERSION: u8 = 0x81;

pub(crate) const CUSTOM: u8 = 0x00;
pub(crate) const INT: u8 = 0x01;
pub(crate) const LONG: u8 = 0x02;
pub(crate) const STRING: u8 = 0x03;
pub(crate) const DATE: u8 = 0x04;
pub(crate) const TIMESTAMP: u8 = 0x05;
pub(crate) const CLASS: u8 = 0x06;
pub(crate) const DOUBLE: u8 = 0x07;
pub(crate) const FLOAT: u8 = 0x08;
pub(crate) const LIST: u8 = 0x09;
pub(crate) const MAP: u8 = 0x0A;
pub(crate) const SET: u8 = 0x0B;
pub(crate) const UUID: u8 = 0x0C;
pub(crate) const EDGE: u8 = 0x0D;
pub(crate) const PATH: u8 = 0x0E;
pub(crate) const PROPERTY: u8 = 0x0F;
pub(crate) const GRAPH: u8 = 0x10;
pub(crate) const VERTEX: u8 = 0x11;
pub(crate) const VERTEX_PROPERTY: u8 = 0x12;
pub(crate) const BARRIER: u8 = 0x13;
pub(crate) const BINDING: u8 = 0x14;
pub(crate) const BYTECODE: u8 = 0x15;
pub(crate) const CARDINALITY: u8 = 0x16;
pub(crate) const COLUMN: u8 = 0x17;
pub(crate) const DIRECTION: u8 = 0x18;
pub(crate) const OPERATOR: u8 = 0x19;
pub(crate) const ORDER: u8 = 0x1A;
pub(crate) const PICK: u8 = 0x1B;
pub(crate) const POP: u8 = 0x1C;
pub(crate) const LAMBDA: u8 = 0x1D;
pub(crate) const P: u8 = 0x1E;
pub(crate) const SCOPE: u8 = 0x1F;
pub(crate) const T: u8 = 0x20;
pub(crate) const TRAVERSER: u8 = 0x21;
pub(crate) const BIG_DECIMAL: u8 = 0x22;
pub(crate) const BIG_INTEGER: u8 = 0x23;
pub(crate) const BYTE: u8 = 0x24;
pub(crate) const BYTE_BUFFER: u8 = 0x25;
pub(crate) const SHORT: u8 = 0x26;
pub(crate) const BOOLEAN: u8 = 0x27;
pub(crate) const TEXT_P: u8 = 0x28;
pub(crate) const TRAVERSAL_STRATEGY: u8 = 0x29;
pub(crate) const BULK_SET: u8 = 0x2A;
pub(crate) const TREE: u8 = 0x2B;
pub(crate) const METRICS: u8 = 0x2C;
pub(crate) const TRAVERSAL_METRICS: u8 = 0x2D;
pub(crate) const MERGE: u8 = 0x2E;
pub(crate) const DT: u8 = 0x2F;
pub(crate) const CHAR: u8 = 0x80;
pub(crate) const DURATION: u8 = 0x81;
pub(crate) const INET_ADDRESS: u8 = 0x82;
pub(crate) const INSTANT: u8 = 0x83;
pub(crate) const LOCAL_DATE: u8 = 0x84;
pub(crate) const LOCAL_DATE_TIME: u8 = 0x85;
pub(crate) const LOCAL_TIME: u8 = 0x86;
pub(crate) const MONTH_DAY: u8 = 0x87;
pub(crate) const OFFSET_DATE_TIME: u8 = 0x88;
pub(crate) const OFFSET_TIME: u8 = 0x89;
pub(crate) const PERIOD: u8 = 0x8A;
pub(crate) const YEAR: u8 = 0x8B;
pub(crate) const YEAR_MONTH: u8 = 0x8C;
pub(crate) const ZONED_DATE_TIME: u8 = 0x8D;
pub(crate) const ZONE_OFFSET: u8 = 0x8E;
pub(crate) const NULL: u8 = 0xFE;

const BAD: Error = Error::Protocol("a malformed GraphBinary value");
/// How deep values may nest.
const MAX_DEPTH: u32 = 128;
/// The longest big integer read, in bytes (some 2,400 digits).
const MAX_BIG: usize = 1024;
/// The largest scale of a big decimal written out with a decimal point;
/// past it, with an exponent.
const MAX_POINT: i64 = 64;

// ---- Reading primitives ----

#[inline]
fn u8_at(b: &[u8], i: usize) -> Result<u8> {
    b.get(i).copied().ok_or(BAD)
}

#[inline]
fn arr<const N: usize>(b: &[u8], i: usize) -> Result<[u8; N]> {
    b.get(i..i.checked_add(N).ok_or(BAD)?).and_then(|s| s.try_into().ok()).ok_or(BAD)
}

#[inline]
pub(crate) fn i32_at(b: &[u8], i: usize) -> Result<i32> {
    arr::<4>(b, i).map(i32::from_be_bytes)
}

#[inline]
pub(crate) fn i64_at(b: &[u8], i: usize) -> Result<i64> {
    arr::<8>(b, i).map(i64::from_be_bytes)
}

/// A count or a length: not negative.
#[inline]
fn count_at(b: &[u8], i: usize) -> Result<usize> {
    usize::try_from(i32_at(b, i)?).map_err(|_| BAD)
}

/// Where `n` bytes from `i` end, if they lie within the message.
#[inline]
fn within(b: &[u8], i: usize, n: usize) -> Result<usize> {
    let end = i.checked_add(n).ok_or(BAD)?;
    if end > b.len() {
        return Err(BAD);
    }
    Ok(end)
}

/// The bytes a UTF-8 character starting with `first` takes.
fn char_len(first: u8) -> usize {
    match first {
        0xF0..=0xFF => 4,
        0xE0..=0xEF => 3,
        0xC0..=0xDF => 2,
        _ => 1,
    }
}

/// The bytes of a fixed-size value of type `code`, `None` for any other.
fn fixed(code: u8) -> Option<usize> {
    Some(match code {
        INT | YEAR | ZONE_OFFSET => 4,
        LONG | DATE | TIMESTAMP | DOUBLE | LOCAL_TIME => 8,
        FLOAT => 4,
        UUID => 16,
        BYTE | BOOLEAN => 1,
        SHORT | MONTH_DAY => 2,
        DURATION | INSTANT | OFFSET_TIME | PERIOD => 12,
        LOCAL_DATE => 6,
        YEAR_MONTH => 5,
        LOCAL_DATE_TIME => 14,
        OFFSET_DATE_TIME | ZONED_DATE_TIME => 18,
        _ => return None,
    })
}

// ---- Walking ----

/// What a walk does at the values that need it: nothing when skipping,
/// a check and the side buffer's text when a reply comes.
trait Visit {
    fn string(&mut self, b: &[u8], start: usize, end: usize) -> Result<()>;
    fn uuid(&mut self, b: &[u8], at: usize) -> Result<()>;
    fn big(&mut self, b: &[u8], at: usize, len: usize, scale: Option<i32>) -> Result<()>;
    fn bytes(&mut self, b: &[u8], at: usize, len: usize) -> Result<()>;
    fn element_id(&mut self, b: &[u8], id: usize) -> Result<()>;
}

/// Skips: the message was checked when it came.
struct Skip;

impl Visit for Skip {
    #[inline]
    fn string(&mut self, _: &[u8], _: usize, _: usize) -> Result<()> {
        Ok(())
    }
    #[inline]
    fn uuid(&mut self, _: &[u8], _: usize) -> Result<()> {
        Ok(())
    }
    #[inline]
    fn big(&mut self, _: &[u8], _: usize, _: usize, _: Option<i32>) -> Result<()> {
        Ok(())
    }
    #[inline]
    fn bytes(&mut self, _: &[u8], _: usize, _: usize) -> Result<()> {
        Ok(())
    }
    #[inline]
    fn element_id(&mut self, _: &[u8], _: usize) -> Result<()> {
        Ok(())
    }
}

/// Checks a message as it comes, and gives its values their text.
struct Check<'p> {
    p: &'p mut Parsed,
    scratch: Vec<u8>,
}

impl Visit for Check<'_> {
    fn string(&mut self, b: &[u8], start: usize, end: usize) -> Result<()> {
        match b.get(start..end).map(std::str::from_utf8) {
            Some(Ok(_)) => Ok(()),
            _ => Err(Error::Protocol("a GraphBinary string not in UTF-8")),
        }
    }

    fn uuid(&mut self, b: &[u8], at: usize) -> Result<()> {
        let u = arr::<16>(b, at)?;
        let start = self.p.side().len();
        uuid_text(self.p.side(), &u);
        self.p.record(at, start)
    }

    fn big(&mut self, b: &[u8], at: usize, len: usize, scale: Option<i32>) -> Result<()> {
        if len > MAX_BIG {
            return Err(Error::Protocol("a big number longer than the limit"));
        }
        let digits = b.get(at..within(b, at, len)?).ok_or(BAD)?;
        let start = self.p.side().len();
        big_text(self.p.side(), &mut self.scratch, digits, scale);
        self.p.record(at, start)
    }

    fn bytes(&mut self, b: &[u8], at: usize, len: usize) -> Result<()> {
        let data = b.get(at..within(b, at, len)?).ok_or(BAD)?;
        let start = self.p.side().len();
        crate::graphson::base64(self.p.side(), data.iter().copied());
        self.p.record(at, start)
    }

    fn element_id(&mut self, b: &[u8], id: usize) -> Result<()> {
        let start = self.p.side().len();
        id_json(self.p.side(), b, id);
        self.p.record(id, start)
    }
}

/// Walks the fully qualified value at `i` and returns where it ends.
fn walk_fq<V: Visit>(v: &mut V, b: &[u8], i: usize, depth: u32) -> Result<usize> {
    let code = u8_at(b, i)?;
    let flag = u8_at(b, i + 1)?;
    match (code, flag) {
        (_, 1) => Ok(i + 2),
        (NULL, _) => Err(BAD),
        (CUSTOM, _) => Err(Error::Protocol("a custom GraphBinary type, which this driver cannot read")),
        (_, 0) => walk_bare(v, b, code, i + 2, depth),
        _ => Err(BAD),
    }
}

/// Walks a bare string at `i` and returns where it ends.
#[inline]
fn walk_str<V: Visit>(v: &mut V, b: &[u8], i: usize) -> Result<usize> {
    let n = count_at(b, i)?;
    let end = within(b, i + 4, n)?;
    v.string(b, i + 4, end)?;
    Ok(end)
}

/// Walks `n` fully qualified values from `i`.
fn walk_n<V: Visit>(v: &mut V, b: &[u8], mut i: usize, n: usize, depth: u32) -> Result<usize> {
    for _ in 0..n {
        i = walk_fq(v, b, i, depth)?;
    }
    Ok(i)
}

/// Walks a bare list (or set) at `i`.
fn walk_list<V: Visit>(v: &mut V, b: &[u8], i: usize, depth: u32) -> Result<usize> {
    let n = count_at(b, i)?;
    walk_n(v, b, i + 4, n, depth)
}

/// Walks a bare map at `i`.
fn walk_map<V: Visit>(v: &mut V, b: &[u8], i: usize, depth: u32) -> Result<usize> {
    let n = count_at(b, i)?;
    walk_n(v, b, i + 4, n.checked_mul(2).ok_or(BAD)?, depth)
}

/// Walks a bare value of type `code` at `i` and returns where it ends.
fn walk_bare<V: Visit>(v: &mut V, b: &[u8], code: u8, i: usize, depth: u32) -> Result<usize> {
    if depth > MAX_DEPTH {
        return Err(Error::Protocol("GraphBinary nested too deep"));
    }
    let d = depth + 1;
    if let Some(n) = fixed(code) {
        if code == UUID {
            v.uuid(b, i)?;
        }
        return within(b, i, n);
    }
    match code {
        STRING | CLASS => walk_str(v, b, i),
        CHAR => {
            let n = char_len(u8_at(b, i)?);
            let end = within(b, i, n)?;
            v.string(b, i, end)?;
            Ok(end)
        }
        LIST | SET => walk_list(v, b, i, d),
        MAP => walk_map(v, b, i, d),
        BYTE_BUFFER | INET_ADDRESS => {
            let n = count_at(b, i)?;
            let end = within(b, i + 4, n)?;
            if code == BYTE_BUFFER {
                v.bytes(b, i + 4, n)?;
            }
            Ok(end)
        }
        BIG_INTEGER => {
            let n = count_at(b, i)?;
            let end = within(b, i + 4, n)?;
            v.big(b, i + 4, n, None)?;
            Ok(end)
        }
        BIG_DECIMAL => {
            let scale = i32_at(b, i)?;
            let n = count_at(b, i + 4)?;
            let end = within(b, i + 8, n)?;
            v.big(b, i + 8, n, Some(scale))?;
            Ok(end)
        }
        VERTEX => {
            v.element_id(b, i)?;
            let j = walk_fq(v, b, i, d)?;
            let j = walk_str(v, b, j)?;
            walk_fq(v, b, j, d)
        }
        EDGE => {
            v.element_id(b, i)?;
            let mut j = walk_fq(v, b, i, d)?;
            j = walk_str(v, b, j)?;
            j = walk_fq(v, b, j, d)?;
            j = walk_str(v, b, j)?;
            j = walk_fq(v, b, j, d)?;
            j = walk_str(v, b, j)?;
            walk_n(v, b, j, 2, d)
        }
        VERTEX_PROPERTY => {
            v.element_id(b, i)?;
            let j = walk_fq(v, b, i, d)?;
            let j = walk_str(v, b, j)?;
            walk_n(v, b, j, 3, d)
        }
        PROPERTY => {
            let j = walk_str(v, b, i)?;
            walk_n(v, b, j, 2, d)
        }
        PATH => walk_n(v, b, i, 2, d),
        TRAVERSER => walk_fq(v, b, within(b, i, 8)?, d),
        BULK_SET => {
            let n = count_at(b, i)?;
            let mut j = i + 4;
            for _ in 0..n {
                j = walk_fq(v, b, j, d)?;
                j = within(b, j, 8)?;
            }
            Ok(j)
        }
        BARRIER | CARDINALITY | COLUMN | DIRECTION | OPERATOR | ORDER | PICK | POP | SCOPE | T | MERGE | DT => {
            walk_fq(v, b, i, d)
        }
        BINDING => {
            let j = walk_str(v, b, i)?;
            walk_fq(v, b, j, d)
        }
        P | TEXT_P => {
            let j = walk_str(v, b, i)?;
            let n = count_at(b, j)?;
            walk_n(v, b, j + 4, n, d)
        }
        LAMBDA => {
            let j = walk_str(v, b, i)?;
            let j = walk_str(v, b, j)?;
            within(b, j, 4)
        }
        BYTECODE => {
            let mut j = i;
            for _ in 0..2 {
                let n = count_at(b, j)?;
                j += 4;
                for _ in 0..n {
                    j = walk_str(v, b, j)?;
                    let args = count_at(b, j)?;
                    j = walk_n(v, b, j + 4, args, d)?;
                }
            }
            Ok(j)
        }
        TRAVERSAL_STRATEGY => {
            let j = walk_str(v, b, i)?;
            walk_map(v, b, j, d)
        }
        TREE => walk_tree(v, b, i, d),
        METRICS => {
            let mut j = walk_str(v, b, i)?;
            j = walk_str(v, b, j)?;
            j = within(b, j, 8)?;
            j = walk_map(v, b, j, d)?;
            j = walk_map(v, b, j, d)?;
            walk_list(v, b, j, d)
        }
        TRAVERSAL_METRICS => walk_list(v, b, within(b, i, 8)?, d),
        GRAPH => Err(Error::Protocol("a graph, which this driver cannot read")),
        _ => Err(Error::Protocol("a GraphBinary type this driver does not know")),
    }
}

fn walk_tree<V: Visit>(v: &mut V, b: &[u8], i: usize, depth: u32) -> Result<usize> {
    if depth > MAX_DEPTH {
        return Err(Error::Protocol("GraphBinary nested too deep"));
    }
    let n = count_at(b, i)?;
    let mut j = i + 4;
    for _ in 0..n {
        j = walk_fq(v, b, j, depth + 1)?;
        j = walk_tree(v, b, j, depth + 1)?;
    }
    Ok(j)
}

/// Where the fully qualified value at `i` of a checked message ends.
#[inline]
pub(crate) fn skip(b: &[u8], i: usize) -> Result<usize> {
    walk_fq(&mut Skip, b, i, 0)
}

// ---- Text for values that have none ----

const HEX: &[u8; 16] = b"0123456789abcdef";

/// Appends a UUID's text.
pub(crate) fn uuid_text(out: &mut Vec<u8>, u: &[u8; 16]) {
    for (k, x) in u.iter().enumerate() {
        if matches!(k, 4 | 6 | 8 | 10) {
            out.push(b'-');
        }
        out.push(HEX.get((x >> 4) as usize).copied().unwrap_or(b'0'));
        out.push(HEX.get((x & 15) as usize).copied().unwrap_or(b'0'));
    }
}

/// The 16 bytes of a UUID's text, `None` if it is not one.
pub(crate) fn uuid_bytes(s: &[u8]) -> Option<[u8; 16]> {
    let mut out = [0u8; 16];
    let mut n = 0usize;
    let mut half: Option<u8> = None;
    for &c in s {
        let d = match c {
            b'-' => continue,
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => return None,
        };
        match half.take() {
            None => half = Some(d),
            Some(h) => {
                *out.get_mut(n)? = h << 4 | d;
                n += 1;
            }
        }
    }
    (n == 16 && half.is_none() && s.len() == 36).then_some(out)
}

/// Appends the decimal digits of the two's complement big-endian integer
/// `bytes`, and of a big decimal's when `scale` is given.
fn big_text(out: &mut Vec<u8>, scratch: &mut Vec<u8>, bytes: &[u8], scale: Option<i32>) {
    let negative = bytes.first().is_some_and(|&b| b & 0x80 != 0);
    // The magnitude, big-endian.
    scratch.clear();
    scratch.extend_from_slice(bytes);
    if negative {
        // Two's complement: invert, then add one.
        let mut carry = true;
        for b in scratch.iter_mut().rev() {
            *b = !*b;
            if carry {
                let (s, c) = b.overflowing_add(1);
                *b = s;
                carry = c;
            }
        }
    }
    if negative {
        out.push(b'-');
    }
    let digits_at = out.len();
    // Repeated division by 10^9, the remainders' digits written backwards.
    let mut first = scratch.iter().position(|&b| b != 0).unwrap_or(scratch.len());
    if first == scratch.len() {
        out.push(b'0');
    }
    while first < scratch.len() {
        let mut rem: u64 = 0;
        for b in scratch.iter_mut().skip(first) {
            let cur = rem << 8 | *b as u64;
            *b = (cur / 1_000_000_000) as u8;
            rem = cur % 1_000_000_000;
        }
        while first < scratch.len() && scratch.get(first) == Some(&0) {
            first += 1;
        }
        let more = first < scratch.len();
        for _ in 0..9 {
            out.push(b'0' + (rem % 10) as u8);
            rem /= 10;
            if !more && rem == 0 {
                break;
            }
        }
    }
    if let Some(d) = out.get_mut(digits_at..) {
        d.reverse();
    }
    let Some(scale) = scale.map(i64::from) else { return };
    if scale == 0 {
        return;
    }
    let len = out.len().saturating_sub(digits_at) as i64;
    if scale > 0 && scale <= MAX_POINT {
        if scale < len {
            let at = digits_at + (len - scale) as usize;
            out.insert(at, b'.');
        } else {
            // 0.000ddd
            let zeros = (scale - len) as usize;
            let tail_at = digits_at;
            let mut lead = [b'0'; 2 + MAX_POINT as usize];
            if let Some(d) = lead.get_mut(1) {
                *d = b'.';
            }
            let lead = lead.get(..2 + zeros).unwrap_or_default();
            out.splice(tail_at..tail_at, lead.iter().copied());
        }
    } else {
        out.push(b'E');
        out.extend_from_slice(itoa(-scale).as_bytes());
    }
}

/// A small integer's digits, on the stack.
struct Digits {
    buf: [u8; 24],
    at: usize,
}

impl Digits {
    fn as_bytes(&self) -> &[u8] {
        self.buf.get(self.at..).unwrap_or_default()
    }
}

fn itoa(n: i64) -> Digits {
    let mut d = Digits { buf: [0; 24], at: 24 };
    let mut m = n.unsigned_abs();
    loop {
        d.at -= 1;
        if let Some(c) = d.buf.get_mut(d.at) {
            *c = b'0' + (m % 10) as u8;
        }
        m /= 10;
        if m == 0 {
            break;
        }
    }
    if n < 0 {
        d.at -= 1;
        if let Some(c) = d.buf.get_mut(d.at) {
            *c = b'-';
        }
    }
    d
}

/// Appends the GraphSON of an element's id at `i`, so it can be sent back
/// as a binding the way a GraphSON reply's can: `null` for an id of a
/// type with no plain GraphSON form.
fn id_json(out: &mut Vec<u8>, b: &[u8], i: usize) {
    let code = b.get(i).copied().unwrap_or(NULL);
    let flag = b.get(i + 1).copied().unwrap_or(1);
    let at = i + 2;
    if flag != 0 {
        out.extend_from_slice(b"null");
        return;
    }
    let typed = |out: &mut Vec<u8>, t: &[u8], n: i64| {
        out.extend_from_slice(b"{\"@type\":\"");
        out.extend_from_slice(t);
        out.extend_from_slice(b"\",\"@value\":");
        out.extend_from_slice(itoa(n).as_bytes());
        out.push(b'}');
    };
    match code {
        INT => match i32_at(b, at) {
            Ok(n) => typed(out, b"g:Int32", n.into()),
            Err(_) => out.extend_from_slice(b"null"),
        },
        LONG => match i64_at(b, at) {
            Ok(n) => typed(out, b"g:Int64", n),
            Err(_) => out.extend_from_slice(b"null"),
        },
        STRING => {
            let s =
                count_at(b, at).ok().and_then(|n| b.get(at + 4..at + 4 + n)).and_then(|s| std::str::from_utf8(s).ok());
            match s {
                Some(s) => write_str(out, s),
                None => out.extend_from_slice(b"null"),
            }
        }
        UUID => match arr::<16>(b, at) {
            Ok(u) => {
                out.extend_from_slice(b"{\"@type\":\"g:UUID\",\"@value\":\"");
                uuid_text(out, &u);
                out.extend_from_slice(b"\"}");
            }
            Err(_) => out.extend_from_slice(b"null"),
        },
        _ => out.extend_from_slice(b"null"),
    }
}

// ---- Replies ----

/// A reply's envelope: where its parts lie.
pub(crate) struct Envelope {
    /// The request it answers, if it says.
    pub(crate) id: Option<[u8; 16]>,
    pub(crate) code: i32,
    /// The status message's bytes, if there is one.
    pub(crate) message: Option<(usize, usize)>,
    /// The status attributes: a bare map.
    pub(crate) attributes: usize,
    /// The result's data: a fully qualified value.
    pub(crate) data: usize,
}

/// Checks a whole reply and gives its values their text.
pub(crate) fn check(b: &[u8], p: &mut Parsed, scratch: &mut Vec<u8>) -> Result<Envelope> {
    p.clear();
    let mut c = Check { p, scratch: std::mem::take(scratch) };
    let r = envelope(&mut c, b);
    *scratch = c.scratch;
    if scratch.capacity() > 4 * MAX_BIG {
        *scratch = Vec::new();
    }
    r
}

fn envelope(c: &mut Check<'_>, b: &[u8]) -> Result<Envelope> {
    if u8_at(b, 0)? != VERSION {
        return Err(Error::Protocol("a reply of another GraphBinary version"));
    }
    let (id, mut i) = match u8_at(b, 1)? {
        0 => (Some(arr::<16>(b, 2)?), 18),
        1 => (None, 2),
        _ => return Err(BAD),
    };
    let code = i32_at(b, i)?;
    i += 4;
    let message = match u8_at(b, i)? {
        0 => {
            let end = walk_str(c, b, i + 1)?;
            let m = (i + 5, end);
            i = end;
            Some(m)
        }
        1 => {
            i += 1;
            None
        }
        _ => return Err(BAD),
    };
    let attributes = i;
    i = walk_map(c, b, i, 1)?;
    i = walk_map(c, b, i, 1)?;
    let data = i;
    i = walk_fq(c, b, i, 1)?;
    if i != b.len() {
        return Err(Error::Protocol("bytes after a GraphBinary reply"));
    }
    Ok(Envelope { id, code, message, attributes, data })
}

/// Where a reply's results lie: the first item and how many there are,
/// or the one value.
pub(crate) fn results(doc: Doc<'_>, data: usize) -> Result<(usize, usize, bool)> {
    let b = doc.json;
    let code = u8_at(b, data)?;
    if code == NULL || u8_at(b, data + 1)? == 1 {
        return Ok((0, 0, false));
    }
    if code == LIST || code == SET {
        return Ok((data + 6, count_at(b, data + 2)?, false));
    }
    Ok((data, 1, true))
}

/// The item at `i` of a reply's results: how many times it stands, where
/// its value lies, and where the next item starts.
pub(crate) fn result_item(doc: Doc<'_>, i: usize) -> Result<(u64, usize, usize)> {
    let b = doc.json;
    let next = skip(b, i)?;
    if u8_at(b, i)? == TRAVERSER && u8_at(b, i + 1)? == 0 {
        let bulk = u64::try_from(i64_at(b, i + 2)?).map_err(|_| Error::Protocol("a traverser with a negative bulk"))?;
        return Ok((bulk, i + 10, next));
    }
    Ok((1, i, next))
}

// ---- Values ----

/// A value whose bytes start at `at`, past its type code and flag.
#[derive(Clone, Copy)]
pub(crate) struct Bin<'a> {
    pub(crate) doc: Doc<'a>,
    pub(crate) at: usize,
}

impl<'a> Bin<'a> {
    #[inline]
    fn b(&self) -> &'a [u8] {
        self.doc.json
    }
}

/// The bare string at `i`.
#[inline]
fn str_at(doc: Doc<'_>, i: usize) -> Result<(Str<'_>, usize)> {
    let n = count_at(doc.json, i)?;
    let end = within(doc.json, i + 4, n)?;
    Ok((Str::bin(doc, i + 4, end), end))
}

/// The type name a value of type `code` has in GraphSON.
fn type_name(code: u8) -> &'static str {
    match code {
        BARRIER => "g:Barrier",
        BINDING => "g:Binding",
        BYTECODE => "g:Bytecode",
        CARDINALITY => "g:Cardinality",
        COLUMN => "g:Column",
        OPERATOR => "g:Operator",
        ORDER => "g:Order",
        PICK => "g:Pick",
        POP => "g:Pop",
        LAMBDA => "g:Lambda",
        P => "g:P",
        SCOPE => "g:Scope",
        TEXT_P => "g:TextP",
        TRAVERSAL_STRATEGY => "g:TraversalStrategy",
        TREE => "gx:Tree",
        METRICS => "g:Metrics",
        TRAVERSAL_METRICS => "g:TraversalMetrics",
        MERGE => "g:Merge",
        DT => "g:DT",
        DURATION => "gx:Duration",
        INET_ADDRESS => "gx:InetAddress",
        INSTANT => "gx:Instant",
        LOCAL_DATE => "gx:LocalDate",
        LOCAL_DATE_TIME => "gx:LocalDateTime",
        LOCAL_TIME => "gx:LocalTime",
        MONTH_DAY => "gx:MonthDay",
        OFFSET_DATE_TIME => "gx:OffsetDateTime",
        OFFSET_TIME => "gx:OffsetTime",
        PERIOD => "gx:Period",
        YEAR => "gx:Year",
        YEAR_MONTH => "gx:YearMonth",
        ZONED_DATE_TIME => "gx:ZonedDateTime",
        ZONE_OFFSET => "gx:ZoneOffset",
        _ => "typed",
    }
}

/// Reads the fully qualified value at `i`.
pub(crate) fn decode(doc: Doc<'_>, i: usize) -> Result<Value<'_>> {
    let b = doc.json;
    let code = u8_at(b, i)?;
    match u8_at(b, i + 1)? {
        1 => return Ok(Value::Null),
        0 if code != NULL => {}
        _ => return Err(BAD),
    }
    let at = i + 2;
    let bin = Bin { doc, at };
    let n = Node::B(bin);
    Ok(match code {
        INT => Value::Int(i32_at(b, at)?.into()),
        LONG => Value::Int(i64_at(b, at)?),
        SHORT => Value::Int(i16::from_be_bytes(arr::<2>(b, at)?).into()),
        BYTE => Value::Int((u8_at(b, at)? as i8).into()),
        BOOLEAN => Value::Bool(u8_at(b, at)? != 0),
        DOUBLE => Value::Float(f64::from_bits(i64_at(b, at)? as u64)),
        FLOAT => Value::Float(f32::from_bits(i32_at(b, at)? as u32).into()),
        DATE | TIMESTAMP => Value::Date(i64_at(b, at)?),
        STRING | CLASS => Value::String(str_at(doc, at)?.0),
        CHAR => {
            let end = within(b, at, char_len(u8_at(b, at)?))?;
            Value::String(Str::bin(doc, at, end))
        }
        UUID => Value::Uuid(Str::side(doc, at)),
        BIG_INTEGER => Value::BigInteger(Str::side(doc, at + 4).as_str()),
        BIG_DECIMAL => Value::BigDecimal(Str::side(doc, at + 8).as_str()),
        BYTE_BUFFER => Value::Bytes(Str::side(doc, at + 4)),
        LIST => Value::List(List { n }),
        SET => Value::Set(List { n }),
        MAP => Value::Map(Map { n }),
        BULK_SET => Value::BulkSet(BulkSet { n }),
        VERTEX => Value::Vertex(Vertex { n }),
        EDGE => Value::Edge(Edge { n }),
        VERTEX_PROPERTY => Value::VertexProperty(VertexProperty { n }),
        PROPERTY => Value::Property(Property { n }),
        PATH => Value::Path(Path { n }),
        TRAVERSER => Value::Traverser(Traverser { n }),
        T => Value::T(fq_str(doc, at)?),
        DIRECTION => Value::Direction(fq_str(doc, at)?),
        BARRIER | CARDINALITY | COLUMN | OPERATOR | ORDER | PICK | POP | SCOPE | MERGE | DT => {
            Value::Typed(Typed { type_name: type_name(code), n, value: Some(Node::B(bin)) })
        }
        _ => Value::Typed(Typed { type_name: type_name(code), n, value: None }),
    })
}

/// The fully qualified string at `i`, as an enum's value is.
fn fq_str(doc: Doc<'_>, i: usize) -> Result<Str<'_>> {
    if u8_at(doc.json, i)? != STRING || u8_at(doc.json, i + 1)? != 0 {
        return Err(BAD);
    }
    Ok(str_at(doc, i + 2)?.0)
}

/// The fully qualified values of a list from `i`, `n` of them, as where
/// each lies.
#[derive(Clone, Copy)]
pub(crate) struct Items<'a> {
    b: &'a [u8],
    i: usize,
    left: usize,
}

impl Iterator for Items<'_> {
    type Item = Result<usize>;

    #[inline]
    fn next(&mut self) -> Option<Result<usize>> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let at = self.i;
        match skip(self.b, at) {
            Ok(next) => {
                self.i = next;
                Some(Ok(at))
            }
            Err(e) => {
                self.left = 0;
                Some(Err(e))
            }
        }
    }
}

impl<'a> Bin<'a> {
    /// The items of the bare list, set or map (two items an entry) here.
    pub(crate) fn items(&self, per: usize) -> Items<'a> {
        let n = count_at(self.b(), self.at).unwrap_or(0).saturating_mul(per);
        Items { b: self.b(), i: self.at + 4, left: n }
    }

    /// How many items (or entries) the bare list, set or map here has.
    pub(crate) fn count(&self) -> usize {
        count_at(self.b(), self.at).unwrap_or(0)
    }

    /// The value at `i`.
    #[inline]
    pub(crate) fn value(&self, i: usize) -> Result<Value<'a>> {
        decode(self.doc, i)
    }

    /// The bulk set's items and their counts.
    pub(crate) fn bulk_items(self) -> impl Iterator<Item = Result<(Value<'a>, i64)>> + use<'a> {
        let (doc, b) = (self.doc, self.b());
        let mut left = count_at(b, self.at).unwrap_or(0);
        let mut i = self.at + 4;
        std::iter::from_fn(move || {
            if left == 0 {
                return None;
            }
            left -= 1;
            let r = (|| {
                let v = decode(doc, i)?;
                let end = skip(b, i)?;
                let n = i64_at(b, end)?;
                i = end + 8;
                Ok((v, n))
            })();
            if r.is_err() {
                left = 0;
            }
            Some(r)
        })
    }

    /// Where the fields of an element lie: each fully qualified value, or
    /// bare string, after the one before. `strs` says which are strings.
    pub(crate) fn fields<const N: usize>(&self, strs: [bool; N]) -> Result<[usize; N]> {
        let b = self.b();
        let mut out = [0usize; N];
        let mut i = self.at;
        for (o, s) in out.iter_mut().zip(strs) {
            *o = i;
            i = if s { within(b, i + 4, count_at(b, i)?)? } else { skip(b, i)? };
        }
        Ok(out)
    }

    /// The bare string at `i`.
    pub(crate) fn str(&self, i: usize) -> Result<Str<'a>> {
        Ok(str_at(self.doc, i)?.0)
    }

    /// The GraphSON of the element id at `i`, made when the reply came.
    pub(crate) fn id_json(&self, i: usize) -> &'a [u8] {
        Str::side(self.doc, i).as_bytes()
    }

    pub(crate) fn i64(&self, i: usize) -> Result<i64> {
        i64_at(self.b(), i)
    }
}

// ---- Requests ----

const UNSENDABLE: Error = Error::Usage("a value GraphBinary has no form for");

/// Rewrites a request written in this crate's GraphSON as GraphBinary,
/// after its format's name.
pub(crate) fn transcode_request(doc: Doc<'_>, out: &mut Vec<u8>) -> Result<()> {
    out.push(MIME.len() as u8);
    out.extend_from_slice(MIME);
    out.push(VERSION);
    let root = Raw::at(doc, 0);
    let id = match root.member("requestId").and_then(|r| r.typed()) {
        Some((_, v)) => v.str().and_then(|s| uuid_bytes(s.as_bytes())),
        None => None,
    };
    out.extend_from_slice(&id.ok_or(Error::Usage("a request without its id"))?);
    for key in ["op", "processor"] {
        let s = root.member(key).and_then(|r| r.str()).ok_or(Error::Usage("a request without its op"))?;
        bare_str(out, s.as_bytes());
    }
    let args = root.member("args").and_then(|a| a.object()).ok_or(Error::Usage("a request without its args"))?;
    put_i32(out, args.count())?;
    for (k, v) in args {
        fq_string(out, k.as_bytes());
        value(out, v, 0)?;
    }
    Ok(())
}

#[inline]
fn put_i32(out: &mut Vec<u8>, n: usize) -> Result<()> {
    let n = i32::try_from(n).map_err(|_| Error::Usage("a request too large"))?;
    out.extend_from_slice(&n.to_be_bytes());
    Ok(())
}

#[inline]
fn bare_str(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(&(s.len().min(i32::MAX as usize) as i32).to_be_bytes());
    out.extend_from_slice(s);
}

#[inline]
fn fq_string(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(&[STRING, 0]);
    bare_str(out, s);
}

/// Writes the GraphSON value `v` as a fully qualified GraphBinary one.
fn value(out: &mut Vec<u8>, v: Raw<'_>, depth: u32) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(Error::Usage("a value nested too deep"));
    }
    let d = depth + 1;
    match v.first() {
        b'n' => out.extend_from_slice(&[NULL, 1]),
        b't' => out.extend_from_slice(&[BOOLEAN, 0, 1]),
        b'f' => out.extend_from_slice(&[BOOLEAN, 0, 0]),
        b'"' => fq_string(out, v.str().ok_or(UNSENDABLE)?.as_bytes()),
        b'[' => {
            out.extend_from_slice(&[LIST, 0]);
            list(out, v, d)?;
        }
        b'-' | b'0'..=b'9' => number(out, v.bytes())?,
        b'{' => match v.typed() {
            Some((t, x)) => typed(out, t.as_bytes(), x, d)?,
            None => {
                // A plain object: a map with string keys.
                let m = v.object().ok_or(UNSENDABLE)?;
                out.extend_from_slice(&[MAP, 0]);
                put_i32(out, m.count())?;
                for (k, x) in m {
                    fq_string(out, k.as_bytes());
                    value(out, x, d)?;
                }
            }
        },
        _ => return Err(UNSENDABLE),
    }
    Ok(())
}

/// The items of the array `v`, as a bare list.
fn list(out: &mut Vec<u8>, v: Raw<'_>, depth: u32) -> Result<()> {
    let items = v.array().ok_or(UNSENDABLE)?;
    put_i32(out, items.count())?;
    for x in items {
        value(out, x, depth)?;
    }
    Ok(())
}

/// A plain JSON number: a long, a big integer, or a double.
fn number(out: &mut Vec<u8>, s: &[u8]) -> Result<()> {
    if s.iter().any(|c| matches!(c, b'.' | b'e' | b'E')) {
        let f: f64 = std::str::from_utf8(s).ok().and_then(|s| s.parse().ok()).ok_or(UNSENDABLE)?;
        out.extend_from_slice(&[DOUBLE, 0]);
        out.extend_from_slice(&f.to_be_bytes());
        return Ok(());
    }
    match std::str::from_utf8(s).ok().and_then(|s| s.parse::<i64>().ok()) {
        Some(n) => {
            out.extend_from_slice(&[LONG, 0]);
            out.extend_from_slice(&n.to_be_bytes());
        }
        None => {
            out.extend_from_slice(&[BIG_INTEGER, 0]);
            big_int(out, s)?;
        }
    }
    Ok(())
}

/// The digits `s` as a bare big integer: a length, then the two's
/// complement bytes, big-endian, as few as hold it.
fn big_int(out: &mut Vec<u8>, s: &[u8]) -> Result<()> {
    let (negative, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, s),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) || digits.len() > MAX_BIG * 2 {
        return Err(Error::Usage("a big integer that is not one"));
    }
    let len_at = out.len();
    out.extend_from_slice(&[0; 4]);
    let start = out.len();
    // The magnitude, little-endian while it grows: times ten, plus the
    // digit.
    for &c in digits {
        let mut carry = (c - b'0') as u32;
        for b in out.iter_mut().skip(start) {
            let x = *b as u32 * 10 + carry;
            *b = x as u8;
            carry = x >> 8;
        }
        while carry > 0 {
            out.push(carry as u8);
            carry >>= 8;
        }
    }
    if out.len() == start {
        out.push(0);
    }
    if negative {
        let mut carry = true;
        for b in out.iter_mut().skip(start) {
            *b = !*b;
            if carry {
                let (s, c) = b.overflowing_add(1);
                *b = s;
                carry = c;
            }
        }
    }
    // Room for the sign bit.
    let top = out.last().copied().unwrap_or(0);
    if negative && top & 0x80 == 0 {
        out.push(0xFF);
    } else if !negative && top & 0x80 != 0 {
        out.push(0);
    }
    if let Some(m) = out.get_mut(start..) {
        m.reverse();
    }
    let n = i32::try_from(out.len() - start).map_err(|_| UNSENDABLE)?;
    if let Some(l) = out.get_mut(len_at..start) {
        l.copy_from_slice(&n.to_be_bytes());
    }
    Ok(())
}

/// A big decimal's text, as a bare big decimal: its scale, then its
/// unscaled value.
fn big_decimal(out: &mut Vec<u8>, s: &[u8]) -> Result<()> {
    const BADNUM: Error = Error::Usage("a big decimal that is not one");
    let (mantissa, exp) = match s.iter().position(|&c| c == b'e' || c == b'E') {
        Some(e) => {
            let x = s.get(e + 1..).and_then(|x| std::str::from_utf8(x).ok()).and_then(|x| x.parse::<i64>().ok());
            (s.get(..e).unwrap_or_default(), x.ok_or(BADNUM)?)
        }
        None => (s, 0),
    };
    let mut digits = [0u8; MAX_BIG * 2 + 1];
    let mut n = 0usize;
    let mut scale: i64 = 0;
    let mut point = false;
    for &c in mantissa {
        match c {
            b'-' if n == 0 => {
                *digits.get_mut(n).ok_or(BADNUM)? = b'-';
                n += 1;
            }
            b'+' if n == 0 => {}
            b'.' if !point => point = true,
            b'0'..=b'9' => {
                *digits.get_mut(n).ok_or(BADNUM)? = c;
                n += 1;
                if point {
                    scale += 1;
                }
            }
            _ => return Err(BADNUM),
        }
    }
    let scale = i32::try_from(scale - exp).map_err(|_| BADNUM)?;
    out.extend_from_slice(&scale.to_be_bytes());
    big_int(out, digits.get(..n).unwrap_or_default())
}

/// The base64 `s`, decoded, as a bare byte buffer.
fn byte_buffer(out: &mut Vec<u8>, s: &[u8]) -> Result<()> {
    const BADNUM: Error = Error::Usage("a byte buffer that is not base64");
    let len_at = out.len();
    out.extend_from_slice(&[0; 4]);
    let start = out.len();
    let mut acc: u32 = 0;
    let mut bits = 0u32;
    for &c in s {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => break,
            _ => return Err(BADNUM),
        };
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    let n = i32::try_from(out.len() - start).map_err(|_| BADNUM)?;
    if let Some(l) = out.get_mut(len_at..start) {
        l.copy_from_slice(&n.to_be_bytes());
    }
    Ok(())
}

/// The integer in a typed value's `@value`, within `bits`.
fn int_of(x: Raw<'_>, bits: u32) -> Result<i64> {
    let n: i64 = std::str::from_utf8(x.bytes()).ok().and_then(|s| s.parse().ok()).ok_or(UNSENDABLE)?;
    if bits < 64 && (n < -(1i64 << (bits - 1)) || n >= 1i64 << (bits - 1)) {
        return Err(UNSENDABLE);
    }
    Ok(n)
}

fn float_of(x: Raw<'_>) -> Result<f64> {
    if let Some(s) = x.str() {
        return match s.as_bytes() {
            b"NaN" => Ok(f64::NAN),
            b"Infinity" => Ok(f64::INFINITY),
            b"-Infinity" => Ok(f64::NEG_INFINITY),
            _ => Err(UNSENDABLE),
        };
    }
    std::str::from_utf8(x.bytes()).ok().and_then(|s| s.parse().ok()).ok_or(UNSENDABLE)
}

/// The GraphBinary type of a GraphSON enum.
fn enum_code(t: &[u8]) -> Option<u8> {
    Some(match t {
        b"g:T" => T,
        b"g:Order" => ORDER,
        b"g:Direction" => DIRECTION,
        b"g:Column" => COLUMN,
        b"g:Scope" => SCOPE,
        b"g:Pop" => POP,
        b"g:Cardinality" => CARDINALITY,
        b"g:Operator" => OPERATOR,
        b"g:Pick" => PICK,
        b"g:Barrier" => BARRIER,
        b"g:Merge" => MERGE,
        b"g:DT" => DT,
        _ => return None,
    })
}

/// Writes a typed GraphSON value.
fn typed(out: &mut Vec<u8>, t: &[u8], x: Raw<'_>, depth: u32) -> Result<()> {
    let s = || x.str().ok_or(UNSENDABLE);
    match t {
        b"g:Int32" => {
            out.extend_from_slice(&[INT, 0]);
            out.extend_from_slice(&(int_of(x, 32)? as i32).to_be_bytes());
        }
        b"g:Int64" => {
            out.extend_from_slice(&[LONG, 0]);
            out.extend_from_slice(&int_of(x, 64)?.to_be_bytes());
        }
        b"gx:Int16" => {
            out.extend_from_slice(&[SHORT, 0]);
            out.extend_from_slice(&(int_of(x, 16)? as i16).to_be_bytes());
        }
        b"gx:Byte" => out.extend_from_slice(&[BYTE, 0, int_of(x, 8)? as i8 as u8]),
        b"g:Double" => {
            out.extend_from_slice(&[DOUBLE, 0]);
            out.extend_from_slice(&float_of(x)?.to_be_bytes());
        }
        b"g:Float" => {
            out.extend_from_slice(&[FLOAT, 0]);
            out.extend_from_slice(&(float_of(x)? as f32).to_be_bytes());
        }
        b"g:Date" | b"g:Timestamp" => {
            out.extend_from_slice(&[if t == b"g:Date" { DATE } else { TIMESTAMP }, 0]);
            out.extend_from_slice(&int_of(x, 64)?.to_be_bytes());
        }
        b"g:UUID" => {
            let u = uuid_bytes(s()?.as_bytes()).ok_or(Error::Usage("a UUID that is not one"))?;
            out.extend_from_slice(&[UUID, 0]);
            out.extend_from_slice(&u);
        }
        b"gx:ByteBuffer" => {
            out.extend_from_slice(&[BYTE_BUFFER, 0]);
            byte_buffer(out, s()?.as_bytes())?;
        }
        b"gx:BigInteger" => {
            out.extend_from_slice(&[BIG_INTEGER, 0]);
            let digits = match x.str() {
                Some(s) => s.as_bytes(),
                None => x.bytes(),
            };
            big_int(out, digits)?;
        }
        b"gx:BigDecimal" => {
            out.extend_from_slice(&[BIG_DECIMAL, 0]);
            let digits = match x.str() {
                Some(s) => s.as_bytes(),
                None => x.bytes(),
            };
            big_decimal(out, digits)?;
        }
        b"g:Class" => {
            out.extend_from_slice(&[CLASS, 0]);
            bare_str(out, s()?.as_bytes());
        }
        b"gx:Char" => {
            let c = s()?.as_str().chars().next().ok_or(UNSENDABLE)?;
            out.extend_from_slice(&[CHAR, 0]);
            out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
        }
        b"g:List" | b"g:Set" => {
            out.extend_from_slice(&[if t == b"g:List" { LIST } else { SET }, 0]);
            list(out, x, depth)?;
        }
        b"g:Map" => {
            let items = x.array().ok_or(UNSENDABLE)?;
            let n = items.count();
            if n % 2 != 0 {
                return Err(UNSENDABLE);
            }
            out.extend_from_slice(&[MAP, 0]);
            put_i32(out, n / 2)?;
            for v in items {
                value(out, v, depth)?;
            }
        }
        b"g:Bytecode" => {
            out.extend_from_slice(&[BYTECODE, 0]);
            for part in ["step", "source"] {
                match x.member(part).and_then(|p| p.array()) {
                    Some(insts) => {
                        put_i32(out, insts.count())?;
                        for inst in insts {
                            let mut it = inst.array().ok_or(UNSENDABLE)?;
                            let name = it.next().and_then(|n| n.str()).ok_or(UNSENDABLE)?;
                            bare_str(out, name.as_bytes());
                            put_i32(out, it.count())?;
                            for a in it {
                                value(out, a, depth)?;
                            }
                        }
                    }
                    None => put_i32(out, 0)?,
                }
            }
        }
        b"g:P" | b"g:TextP" => {
            out.extend_from_slice(&[if t == b"g:P" { P } else { TEXT_P }, 0]);
            let name = x.member("predicate").and_then(|p| p.str()).ok_or(UNSENDABLE)?;
            bare_str(out, name.as_bytes());
            let v = x.member("value").ok_or(UNSENDABLE)?;
            // A range's ends, and the values of within and without, go as
            // arguments of their own: the server finds the predicate by
            // its arguments' types.
            let spread = matches!(name.as_bytes(), b"between" | b"inside" | b"outside" | b"within" | b"without");
            match (v.first(), v.typed()) {
                // and, or: their operands.
                (b'[', _) => list(out, v, depth)?,
                (_, Some((lt, l))) if spread && lt.as_bytes() == b"g:List" => list(out, l, depth)?,
                _ => {
                    put_i32(out, 1)?;
                    value(out, v, depth)?;
                }
            }
        }
        _ => match enum_code(t) {
            Some(code) => {
                out.extend_from_slice(&[code, 0]);
                fq_string(out, s()?.as_bytes());
            }
            None => return Err(UNSENDABLE),
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn big(bytes: &[u8], scale: Option<i32>) -> String {
        let mut out = Vec::new();
        big_text(&mut out, &mut Vec::new(), bytes, scale);
        String::from_utf8(out).unwrap()
    }

    fn big_bytes(s: &str) -> Vec<u8> {
        let mut out = Vec::new();
        big_int(&mut out, s.as_bytes()).unwrap();
        out.drain(..4);
        out
    }

    #[test]
    fn big_numbers() {
        assert_eq!(big(&[0x00], None), "0");
        assert_eq!(big(&[], None), "0");
        assert_eq!(big(&[0x7F], None), "127");
        assert_eq!(big(&[0x80], None), "-128");
        assert_eq!(big(&[0xFF], None), "-1");
        assert_eq!(big(&[0x00, 0x80], None), "128");
        assert_eq!(big(&[0x3B, 0x9A, 0xCA, 0x00], None), "1000000000");
        let n = 123456789012345678901234567890u128;
        let b = n.to_be_bytes();
        let first = b.iter().position(|&x| x != 0).unwrap();
        assert_eq!(big(&b[first..], None), n.to_string());
        assert_eq!(big(&(-(n as i128)).to_be_bytes(), None), format!("-{n}"));
        assert_eq!(big(&(i128::MIN).to_be_bytes(), None), i128::MIN.to_string());
        assert_eq!(big(&[0x30, 0x39], Some(2)), "123.45");
        assert_eq!(big(&[0x05], Some(3)), "0.005");
        assert_eq!(big(&[0xFB], Some(1)), "-0.5");
        assert_eq!(big(&[0x05], Some(-3)), "5E3");
        assert_eq!(big(&[0x05], Some(100)), "5E-100");
        for s in ["0", "1", "-1", "127", "128", "-128", "-129", "255", "256", "65535", "-65536", &n.to_string()] {
            let bytes = big_bytes(s);
            assert_eq!(big(&bytes, None), s.trim_start_matches('+'), "{s}");
        }
        assert_eq!(big_bytes("128"), [0x00, 0x80]);
        assert_eq!(big_bytes("-128"), [0x80]);
        assert_eq!(big_bytes("-129"), [0xFF, 0x7F]);
        let mut out = Vec::new();
        big_decimal(&mut out, b"-123.45").unwrap();
        assert_eq!(out, [0, 0, 0, 2, 0, 0, 0, 2, 0xCF, 0xC7]);
        out.clear();
        big_decimal(&mut out, b"1.5E3").unwrap();
        assert_eq!(out, [0xFF, 0xFF, 0xFF, 0xFE, 0, 0, 0, 1, 15]);
        assert!(big_int(&mut out, b"12x").is_err());
        assert!(big_int(&mut out, b"").is_err());
    }

    #[test]
    fn uuids() {
        let t = b"41d2e28a-20a4-4ab0-b379-d810dede3786";
        let u = uuid_bytes(t).unwrap();
        let mut out = Vec::new();
        uuid_text(&mut out, &u);
        assert_eq!(out, t);
        assert!(uuid_bytes(b"41d2e28a-20a4-4ab0-b379-d810dede378").is_none());
        assert!(uuid_bytes(b"41d2e28a-20a4-4ab0-b379-d810dede378x").is_none());
    }

    #[test]
    fn base64_round_trip() {
        for data in [&b""[..], b"a", b"ab", b"abc", b"abcd", &[0, 1, 0xFF, 0xFE, 7]] {
            let mut enc = Vec::new();
            crate::graphson::base64(&mut enc, data.iter().copied());
            let mut out = Vec::new();
            byte_buffer(&mut out, &enc).unwrap();
            assert_eq!(&out[4..], data);
            assert_eq!(out[..4], (data.len() as i32).to_be_bytes());
        }
    }

    #[test]
    fn fixed_sizes() {
        assert_eq!(fixed(LOCAL_DATE), Some(6));
        assert_eq!(fixed(YEAR_MONTH), Some(5));
        assert_eq!(fixed(OFFSET_DATE_TIME), Some(18));
        assert_eq!(fixed(STRING), None);
    }
}
