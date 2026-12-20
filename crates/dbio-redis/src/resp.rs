//! RESP, versions 2 and 3: commands out, replies in.
//!
//! A command is an array of bulk strings, written straight into the
//! connection's write buffer from the arguments given, with no dynamic
//! dispatch for tuples. A reply is scanned once as it arrives, to find
//! where it ends and to check it against the limits (lengths, element
//! counts, nesting); then it stays in the read buffer and [`Reply`] reads
//! it in place.

use crate::error::{Error, Result};

/// The longest simple string, error or number line accepted.
pub(crate) const MAX_LINE: usize = 64 * 1024;
/// The longest bulk string accepted: Redis's own `proto-max-bulk-len`.
pub(crate) const MAX_BULK: usize = 512 << 20;
/// The most elements one aggregate may hold.
pub(crate) const MAX_ELEMENTS: usize = 1 << 24;
/// How deeply aggregates may nest.
pub(crate) const MAX_DEPTH: usize = 64;

/// An argument of a command: a string, bytes or a number.
///
/// Strings and bytes are sent as they are; numbers in decimal, as Redis
/// reads them. Implemented for `str`, `String`, `[u8]`, `Vec<u8>`, byte
/// arrays, the integers but `u8` (a `[u8]` is bytes), `f32`, `f64`, `bool`
/// (`1` or `0`) and `char`.
pub trait ToArg {
    /// The bytes of a string-like argument, borrowed.
    fn arg_bytes(&self) -> Option<&[u8]> {
        None
    }
    /// A number's text, written into `tmp`; returns its length.
    fn arg_text(&self, tmp: &mut [u8; 32]) -> usize {
        let _ = tmp;
        0
    }
}

/// The arguments of a command: one [`ToArg`], a slice or `Vec` of them, or a
/// tuple of any of those, so `("MGET", &keys[..])` expands the keys in place.
pub trait Args {
    /// How many arguments this is.
    fn count(&self) -> usize;
    /// Writes them.
    #[doc(hidden)]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>);
}

/// Where a command's arguments are written. Not used directly.
#[doc(hidden)]
pub struct Encoder<'a, 'b> {
    pub(crate) buf: &'b mut Vec<u8>,
    /// Large arguments left where they lie, each to go out after `buf[..at]`.
    pub(crate) big: &'b mut [(usize, &'a [u8])],
    pub(crate) nbig: usize,
}

/// From this size on, an argument of a single command is sent from where
/// it lies rather than copied into the write buffer.
pub(crate) const BIG_ARG: usize = 64 * 1024;
/// How much of such an argument is copied all the same, to go out in one
/// write with what precedes it: Redis reads a query 16 KiB at a time.
pub(crate) const BIG_HEAD: usize = 16 * 1024;

impl<'a> Encoder<'a, '_> {
    #[inline]
    pub fn arg<T: ToArg + ?Sized>(&mut self, a: &'a T) {
        match a.arg_bytes() {
            Some(b) => self.bytes(b),
            None => {
                let mut tmp = [0u8; 32];
                let n = a.arg_text(&mut tmp);
                bulk(self.buf, tmp.get(..n).unwrap_or_default());
            }
        }
    }

    #[inline]
    fn bytes(&mut self, b: &'a [u8]) {
        if b.len() >= BIG_ARG {
            let Some(slot) = self.big.get_mut(self.nbig) else { return bulk(self.buf, b) };
            header(self.buf, b'$', b.len());
            let (head, rest) = b.split_at(BIG_HEAD.min(b.len()));
            self.buf.extend_from_slice(head);
            *slot = (self.buf.len(), rest);
            self.nbig += 1;
            self.buf.extend_from_slice(b"\r\n");
            return;
        }
        bulk(self.buf, b);
    }
}

#[inline]
pub(crate) fn header(buf: &mut Vec<u8>, marker: u8, n: usize) {
    let mut tmp = [0u8; 32];
    let len = itoa(n as u64, false, &mut tmp);
    buf.push(marker);
    buf.extend_from_slice(tmp.get(..len).unwrap_or_default());
    buf.extend_from_slice(b"\r\n");
}

#[inline]
pub(crate) fn bulk(buf: &mut Vec<u8>, b: &[u8]) {
    header(buf, b'$', b.len());
    buf.extend_from_slice(b);
    buf.extend_from_slice(b"\r\n");
}

/// Writes a command: its argument count, then the arguments.
#[inline]
pub(crate) fn encode<'a, A: Args + ?Sized>(
    buf: &mut Vec<u8>,
    big: &mut [(usize, &'a [u8])],
    args: &'a A,
) -> Result<usize> {
    let n = args.count();
    if n == 0 {
        return Err(Error::Usage("a command needs at least its name"));
    }
    header(buf, b'*', n);
    let mut e = Encoder { buf, big, nbig: 0 };
    args.write_to(&mut e);
    Ok(e.nbig)
}

/// Writes `v` in decimal into `tmp`, returning its length.
#[inline]
pub(crate) fn itoa(mut v: u64, neg: bool, tmp: &mut [u8; 32]) -> usize {
    let mut i = tmp.len();
    loop {
        i -= 1;
        if let Some(d) = tmp.get_mut(i) {
            *d = b'0' + (v % 10) as u8;
        }
        v /= 10;
        if v == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        if let Some(d) = tmp.get_mut(i) {
            *d = b'-';
        }
    }
    let n = tmp.len() - i;
    tmp.copy_within(i.., 0);
    n
}

macro_rules! args_one {
    ($($t:ty),*) => {$(
        impl Args for $t {
            #[inline]
            fn count(&self) -> usize { 1 }
            #[inline]
            fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) { e.arg(self) }
        }
    )*};
}

impl ToArg for str {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}
impl ToArg for String {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}
impl ToArg for [u8] {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        Some(self)
    }
}
impl ToArg for Vec<u8> {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        Some(self)
    }
}
impl<const N: usize> ToArg for [u8; N] {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        Some(self)
    }
}
impl<const N: usize> Args for [u8; N] {
    #[inline]
    fn count(&self) -> usize {
        1
    }
    #[inline]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        e.arg(self)
    }
}
impl<T: ToArg + ?Sized> ToArg for &T {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        (**self).arg_bytes()
    }
    #[inline]
    fn arg_text(&self, tmp: &mut [u8; 32]) -> usize {
        (**self).arg_text(tmp)
    }
}
impl ToArg for std::borrow::Cow<'_, str> {
    #[inline]
    fn arg_bytes(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}

macro_rules! int_arg {
    ($($t:ty),*) => {$(
        impl ToArg for $t {
            #[inline]
            fn arg_text(&self, tmp: &mut [u8; 32]) -> usize {
                #[allow(unused_comparisons)]
                let neg = *self < 0;
                itoa((*self as i128).unsigned_abs() as u64, neg, tmp)
            }
        }
    )*};
}
int_arg!(i8, i16, u16, i32, u32, i64, u64, isize, usize);

impl ToArg for bool {
    #[inline]
    fn arg_text(&self, tmp: &mut [u8; 32]) -> usize {
        tmp[0] = if *self { b'1' } else { b'0' };
        1
    }
}

impl ToArg for char {
    #[inline]
    fn arg_text(&self, tmp: &mut [u8; 32]) -> usize {
        self.encode_utf8(tmp).len()
    }
}

macro_rules! float_arg {
    ($($t:ty),*) => {$(
        impl ToArg for $t {
            fn arg_text(&self, tmp: &mut [u8; 32]) -> usize {
                use std::io::Write;
                let v = *self;
                let mut w = tmp.as_mut_slice();
                let r = if v.is_infinite() {
                    w.write_all(if v > 0.0 { b"+inf" } else { b"-inf" })
                } else if v == v.trunc() && v.abs() < 1e15 {
                    // An integral value as an integer: what INCRBYFLOAT and
                    // friends answer with, and shorter.
                    write!(w, "{}", v as i64)
                } else {
                    // Debug is the shortest text that reads back the same, with
                    // an exponent for very large or small values.
                    write!(w, "{v:?}")
                };
                let left = w.len();
                if r.is_err() { 0 } else { 32 - left }
            }
        }
    )*};
}
float_arg!(f32, f64);

args_one!(
    str,
    String,
    [u8],
    Vec<u8>,
    std::borrow::Cow<'_, str>,
    i8,
    i16,
    u16,
    i32,
    u32,
    i64,
    u64,
    isize,
    usize,
    f32,
    f64,
    bool,
    char
);

impl Args for () {
    #[inline]
    fn count(&self) -> usize {
        0
    }
    #[inline]
    fn write_to<'a>(&'a self, _: &mut Encoder<'a, '_>) {}
}

/// One [`ToArg`] as [`Args`], for a generic argument that may be unsized.
#[doc(hidden)]
pub struct ArgRef<'x, T: ?Sized>(pub &'x T);

impl<T: ToArg + ?Sized> Args for ArgRef<'_, T> {
    #[inline]
    fn count(&self) -> usize {
        1
    }
    #[inline]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        e.arg(self.0)
    }
}

impl<T: Args + ?Sized> Args for &T {
    #[inline]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        (**self).write_to(e)
    }
}

impl<T: ToArg> Args for [T] {
    #[inline]
    fn count(&self) -> usize {
        self.len()
    }
    #[inline]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        for a in self {
            e.arg(a)
        }
    }
}

impl<T: ToArg, const N: usize> Args for [T; N] {
    #[inline]
    fn count(&self) -> usize {
        N
    }
    #[inline]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        for a in self {
            e.arg(a)
        }
    }
}

impl<T: ToArg> Args for Vec<T> {
    #[inline]
    fn count(&self) -> usize {
        self.len()
    }
    #[inline]
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        for a in self {
            e.arg(a)
        }
    }
}

macro_rules! args_tuple {
    ($($n:tt $t:ident),+) => {
        impl<$($t: Args),+> Args for ($($t,)+) {
            #[inline]
            fn count(&self) -> usize { 0 $(+ self.$n.count())+ }
            #[inline]
            fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) { $(self.$n.write_to(e);)+ }
        }
    };
}
args_tuple!(0 A);
args_tuple!(0 A, 1 B);
args_tuple!(0 A, 1 B, 2 C);
args_tuple!(0 A, 1 B, 2 C, 3 D);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K);
args_tuple!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L);

// ---------------------------------------------------------------------------
// Replies in.

/// Where a reply's scan stands, kept between reads so that a reply that
/// arrives in pieces is never scanned from its start again.
#[derive(Clone, Copy)]
pub(crate) struct Scan {
    /// Where the next element starts, from the reply's first byte.
    pub(crate) off: usize,
    /// Elements still owed by each open aggregate; the top bit marks an
    /// attribute, which does not count as an element of its parent.
    stack: [u32; MAX_DEPTH],
    depth: usize,
}

const ATTR: u32 = 1 << 31;

/// What a scan step found.
pub(crate) enum Step {
    /// The reply ends here.
    Done(usize),
    /// At least this many bytes from the reply's start are needed.
    More(usize),
}

impl Scan {
    pub(crate) const fn new() -> Self {
        Scan { off: 0, stack: [0; MAX_DEPTH], depth: 0 }
    }

    /// Scans on from where it stood over `b`, the reply's bytes so far.
    pub(crate) fn run(&mut self, b: &[u8], max: usize) -> Result<Step> {
        loop {
            let at = self.off;
            let Some(&marker) = b.get(at) else { return Ok(Step::More(at + 1)) };
            let Some(eol) = line_end(b, at + 1)? else {
                return Ok(Step::More(b.len() + 1));
            };
            let line = b.get(at + 1..eol).unwrap_or_default();
            let next = eol + 2;
            let mut done = true;
            match marker {
                b'+' | b'-' | b':' | b',' | b'(' => {}
                b'_' => {
                    if !line.is_empty() {
                        return Err(Error::Protocol("a null with a body"));
                    }
                }
                b'#' => {
                    if line != b"t" && line != b"f" {
                        return Err(Error::Protocol("a boolean that is neither t nor f"));
                    }
                }
                b'$' | b'!' | b'=' => {
                    let n = length(line)?;
                    if n >= 0 {
                        let n = n as usize;
                        if n > MAX_BULK {
                            return Err(Error::Protocol("a bulk string longer than 512 MiB"));
                        }
                        let end = next + n + 2;
                        if end > max {
                            return Err(Error::Protocol("a reply larger than max_reply_size"));
                        }
                        if b.len() < end {
                            return Ok(Step::More(end));
                        }
                        if b.get(end - 2..end) != Some(b"\r\n") {
                            return Err(Error::Protocol("a bulk string not ended by CRLF"));
                        }
                        self.off = end;
                    } else if marker != b'$' || n != -1 {
                        return Err(Error::Protocol("a negative length"));
                    }
                }
                b'*' | b'~' | b'>' | b'%' | b'|' => {
                    let n = length(line)?;
                    if n < 0 {
                        if marker != b'*' || n != -1 {
                            return Err(Error::Protocol("a negative count"));
                        }
                    } else {
                        let n = n as usize;
                        if n > MAX_ELEMENTS {
                            return Err(Error::Protocol("an aggregate of more than 2^24 elements"));
                        }
                        let n = if marker == b'%' || marker == b'|' { 2 * n } else { n };
                        if marker == b'|' {
                            // An attribute decorates the element after it, and is not
                            // one of its parent's elements itself.
                            done = false;
                            if n > 0 {
                                self.push(n as u32 | ATTR)?;
                            }
                        } else if n > 0 {
                            done = false;
                            self.push(n as u32)?;
                        }
                    }
                }
                _ => return Err(Error::Protocol("an unknown reply type")),
            }
            if self.off == at {
                self.off = next;
            }
            if next > max {
                return Err(Error::Protocol("a reply larger than max_reply_size"));
            }
            if done {
                // An element ended: close every aggregate it completes.
                loop {
                    let Some(top) = self.depth.checked_sub(1) else { return Ok(Step::Done(self.off)) };
                    let Some(slot) = self.stack.get_mut(top) else { return Err(Error::Protocol("scan stack")) };
                    *slot -= 1;
                    if *slot & !ATTR != 0 {
                        break;
                    }
                    let attr = *slot & ATTR != 0;
                    self.depth = top;
                    if attr {
                        // The attribute is done; the element it decorates is next.
                        break;
                    }
                }
            }
        }
    }

    fn push(&mut self, n: u32) -> Result<()> {
        let slot = self.stack.get_mut(self.depth).ok_or_else(|| Error::Protocol("aggregates nested too deeply"))?;
        *slot = n;
        self.depth += 1;
        Ok(())
    }
}

/// Where the CRLF that ends the line starting at `from` is, if it has
/// arrived.
#[inline]
fn line_end(b: &[u8], from: usize) -> Result<Option<usize>> {
    let rest = b.get(from..).unwrap_or_default();
    let window = rest.get(..MAX_LINE + 1).unwrap_or(rest);
    match window.iter().position(|&c| c == b'\r') {
        Some(i) => match window.get(i + 1) {
            Some(b'\n') => Ok(Some(from + i)),
            Some(_) => Err(Error::Protocol("a CR not followed by LF")),
            None => Ok(None),
        },
        None if window.len() > MAX_LINE => Err(Error::Protocol("a line longer than 64 KiB")),
        None => Ok(None),
    }
}

/// A length or count: a decimal integer, or -1.
#[inline]
fn length(s: &[u8]) -> Result<i64> {
    if s == b"-1" {
        return Ok(-1);
    }
    if s.first() == Some(&b'?') {
        return Err(Error::Protocol("streamed strings and aggregates are not supported"));
    }
    parse_uint(s).map(|v| v as i64).ok_or_else(|| Error::Protocol("a bad length"))
}

/// A non-negative decimal of at most 18 digits.
#[inline]
fn parse_uint(s: &[u8]) -> Option<u64> {
    if s.is_empty() || s.len() > 18 {
        return None;
    }
    let mut v = 0u64;
    for &c in s {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v * 10 + (c - b'0') as u64;
    }
    Some(v)
}

#[inline]
fn parse_int(s: &[u8]) -> Option<i64> {
    let (neg, digits) = match s.split_first() {
        Some((b'-', r)) => (true, r),
        Some((b'+', r)) => (false, r),
        _ => (false, s),
    };
    if digits.is_empty() || digits.len() > 19 {
        return None;
    }
    let mut v: i64 = 0;
    for &c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        // Accumulated negative, so that i64::MIN fits.
        v = v.checked_mul(10)?.checked_sub((c - b'0') as i64)?;
    }
    if neg { Some(v) } else { v.checked_neg() }
}

/// Where the element at `at` of a scanned reply ends: past it, its
/// attributes and everything it holds.
#[inline]
pub(crate) fn skip(b: &[u8], mut at: usize) -> usize {
    let mut owed: u64 = 1;
    while owed > 0 {
        let Some(&marker) = b.get(at) else { return b.len() };
        let eol = match b.get(at + 1..).and_then(|r| r.iter().position(|&c| c == b'\r')) {
            Some(i) => at + 1 + i,
            None => return b.len(),
        };
        let line = b.get(at + 1..eol).unwrap_or_default();
        let n = parse_uint(line).unwrap_or(0);
        at = eol + 2;
        owed -= 1;
        match marker {
            b'$' | b'!' | b'=' if line != b"-1" => at += n as usize + 2,
            b'*' | b'~' | b'>' => owed += n,
            b'%' => owed += 2 * n,
            // The attribute's pairs, and the element it decorates.
            b'|' => owed += 2 * n + 1,
            _ => {}
        }
    }
    at.min(b.len())
}

/// Where the element at the start of a scanned reply's `b` ends.
#[inline]
pub(crate) fn element_len(b: &[u8]) -> usize {
    skip(b, 0)
}

/// The type of a reply, by its RESP marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Kind {
    /// `+OK` and other simple strings.
    Simple,
    /// An error reply (`-` or `!`).
    Error,
    /// An integer (`:`).
    Int,
    /// A bulk string (`$`).
    Bulk,
    /// A verbatim string (`=`), RESP3.
    Verbatim,
    /// Null: `_` in RESP3, `$-1` or `*-1` in RESP2.
    Null,
    /// A double (`,`), RESP3.
    Double,
    /// A boolean (`#`), RESP3.
    Bool,
    /// A big number (`(`), RESP3: its digits.
    BigNumber,
    /// An array (`*`).
    Array,
    /// A set (`~`), RESP3.
    Set,
    /// A map (`%`), RESP3.
    Map,
    /// A push message (`>`), RESP3.
    Push,
}

/// One reply, or one element of one, read in place from the connection's
/// read buffer: nothing is copied or allocated.
///
/// It borrows the connection, so read it, or convert it to an owned type,
/// before the next command.
#[derive(Clone, Copy)]
pub struct Reply<'a> {
    /// The element's bytes, its attributes skipped.
    b: &'a [u8],
}

impl std::fmt::Debug for Reply<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind() {
            Kind::Array | Kind::Set | Kind::Push => f.debug_list().entries(self.iter()).finish(),
            Kind::Map => f.debug_map().entries(self.pairs()).finish(),
            Kind::Null => f.write_str("Null"),
            Kind::Int => write!(f, "{}", self.as_i64().unwrap_or(0)),
            k => match self.as_bytes() {
                Some(b) => write!(f, "{k:?}({:?})", String::from_utf8_lossy(b)),
                None => write!(f, "{k:?}"),
            },
        }
    }
}

impl<'a> Reply<'a> {
    /// A reply over a whole scanned element, its leading attributes skipped.
    #[inline]
    pub(crate) fn new(b: &'a [u8]) -> Self {
        let mut b = b;
        while b.first() == Some(&b'|') {
            // An attribute: its map, then the element.
            let end = skip_map_only(b);
            b = b.get(end..).unwrap_or_default();
        }
        Reply { b }
    }

    #[inline]
    fn head(&self) -> (u8, &'a [u8], usize) {
        let b = self.b;
        let marker = b.first().copied().unwrap_or(b'_');
        let eol = b.iter().position(|&c| c == b'\r').unwrap_or(b.len());
        (marker, b.get(1..eol).unwrap_or_default(), eol + 2)
    }

    /// The reply's type.
    pub fn kind(&self) -> Kind {
        let (m, line, _) = self.head();
        match m {
            b'+' => Kind::Simple,
            b'-' | b'!' => Kind::Error,
            b':' => Kind::Int,
            b'$' if line == b"-1" => Kind::Null,
            b'$' => Kind::Bulk,
            b'=' => Kind::Verbatim,
            b',' => Kind::Double,
            b'#' => Kind::Bool,
            b'(' => Kind::BigNumber,
            b'*' if line == b"-1" => Kind::Null,
            b'*' => Kind::Array,
            b'~' => Kind::Set,
            b'%' => Kind::Map,
            b'>' => Kind::Push,
            _ => Kind::Null,
        }
    }

    /// The RESP marker: `+`, `$`, `*`, `%`, ...
    #[inline]
    pub fn marker(&self) -> u8 {
        self.b.first().copied().unwrap_or(b'_')
    }

    /// Whether this is a null.
    #[inline]
    pub fn is_null(&self) -> bool {
        self.kind() == Kind::Null
    }

    /// The text of a string, error, number, double, boolean or big number;
    /// a verbatim string without its format. `None` for null and aggregates.
    #[inline]
    pub fn as_bytes(&self) -> Option<&'a [u8]> {
        let (m, line, start) = self.head();
        match m {
            b'$' | b'!' => {
                let n = parse_uint(line)? as usize;
                self.b.get(start..start + n)
            }
            // `txt:` and the like: three characters and a colon.
            b'=' => {
                let n = parse_uint(line)? as usize;
                self.b.get(start + 4.min(n)..start + n)
            }
            b'+' | b'-' | b':' | b',' | b'#' | b'(' => Some(line),
            _ => None,
        }
    }

    /// [`Reply::as_bytes`] as UTF-8.
    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        std::str::from_utf8(self.as_bytes()?).ok()
    }

    /// An integer, or a string that holds one, as `GET` of a counter does.
    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match self.marker() {
            b':' | b'$' | b'+' | b'(' => parse_int(self.as_bytes()?),
            _ => None,
        }
    }

    /// A double, an integer, or a string that holds either.
    pub fn as_f64(&self) -> Option<f64> {
        match self.marker() {
            b',' | b':' | b'$' | b'+' => {
                let s = std::str::from_utf8(self.as_bytes()?).ok()?;
                match s {
                    "inf" | "+inf" => Some(f64::INFINITY),
                    "-inf" => Some(f64::NEG_INFINITY),
                    "nan" => Some(f64::NAN),
                    _ => s.parse().ok(),
                }
            }
            _ => None,
        }
    }

    /// A boolean (`#t`, `#f`), or an integer 1 or 0, as RESP2 sends them.
    pub fn as_bool(&self) -> Option<bool> {
        match (self.marker(), self.as_bytes()?) {
            (b'#', b"t") | (b':', b"1") => Some(true),
            (b'#', b"f") | (b':', b"0") => Some(false),
            _ => None,
        }
    }

    /// How many elements an aggregate holds (a map's pairs count once);
    /// 0 for anything else.
    #[inline]
    pub fn len(&self) -> usize {
        let (m, line, _) = self.head();
        match m {
            b'*' | b'~' | b'>' | b'%' => parse_uint(line).unwrap_or(0) as usize,
            _ => 0,
        }
    }

    /// Whether [`Reply::len`] is 0.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The elements of an array, set or push; a map's keys and values one
    /// after another. Empty for anything else.
    #[inline]
    pub fn iter(&self) -> Iter<'a> {
        let (m, _, start) = self.head();
        let left = match m {
            b'%' => 2 * self.len(),
            b'*' | b'~' | b'>' => self.len(),
            _ => 0,
        };
        Iter { b: self.b, at: start.min(self.b.len()), left }
    }

    /// A map's pairs; for an array, as RESP2 sends `HGETALL` and the like,
    /// its elements two by two.
    #[inline]
    pub fn pairs(&self) -> Pairs<'a> {
        Pairs(self.iter())
    }

    /// The element at `i` of an aggregate.
    pub fn get(&self, i: usize) -> Option<Reply<'a>> {
        self.iter().nth(i)
    }

    /// The value under `key` in a map, or in an array of pairs.
    pub fn field(&self, key: &str) -> Option<Reply<'a>> {
        self.pairs().find(|(k, _)| k.as_bytes() == Some(key.as_bytes())).map(|(_, v)| v)
    }

    /// The reply's bytes as RESP.
    pub fn raw(&self) -> &'a [u8] {
        self.b
    }

    /// Converts the reply to `T`.
    #[inline]
    pub fn to<T: FromReply<'a>>(self) -> Result<T> {
        T::from_reply(self)
    }
}

/// Where an attribute's map ends: what [`Reply::new`] skips.
fn skip_map_only(b: &[u8]) -> usize {
    let eol = b.iter().position(|&c| c == b'\r').unwrap_or(b.len());
    let n = parse_uint(b.get(1..eol).unwrap_or_default()).unwrap_or(0) as usize;
    let mut at = eol + 2;
    for _ in 0..2 * n {
        if at >= b.len() {
            break;
        }
        at = skip(b, at);
    }
    at.min(b.len())
}

/// The elements of an aggregate [`Reply`].
#[derive(Clone)]
pub struct Iter<'a> {
    b: &'a [u8],
    at: usize,
    left: usize,
}

impl<'a> Iterator for Iter<'a> {
    type Item = Reply<'a>;

    #[inline]
    fn next(&mut self) -> Option<Reply<'a>> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let end = skip(self.b, self.at);
        let r = Reply::new(self.b.get(self.at..end).unwrap_or_default());
        self.at = end;
        Some(r)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl ExactSizeIterator for Iter<'_> {}

/// A map's pairs, from [`Reply::pairs`].
#[derive(Clone)]
pub struct Pairs<'a>(Iter<'a>);

impl<'a> Iterator for Pairs<'a> {
    type Item = (Reply<'a>, Reply<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let k = self.0.next()?;
        let v = self.0.next()?;
        Some((k, v))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.0.left / 2, Some(self.0.left / 2))
    }
}

/// A type a [`Reply`] converts to.
///
/// Borrowed types (`&str`, `&[u8]`, [`Reply`]) read the connection's buffer
/// and allocate nothing; owned ones (`String`, `Vec<T>`, ...) copy.
pub trait FromReply<'a>: Sized {
    /// Converts the reply. An error reply never reaches this: it is
    /// [`Error::Server`] before.
    fn from_reply(r: Reply<'a>) -> Result<Self>;
}

impl<'a> FromReply<'a> for Reply<'a> {
    #[inline]
    fn from_reply(r: Reply<'a>) -> Result<Self> {
        Ok(r)
    }
}

impl FromReply<'_> for () {
    #[inline]
    fn from_reply(_: Reply<'_>) -> Result<Self> {
        Ok(())
    }
}

impl<'a> FromReply<'a> for &'a [u8] {
    #[inline]
    fn from_reply(r: Reply<'a>) -> Result<Self> {
        r.as_bytes().ok_or_else(|| Error::conversion(r.marker(), "&[u8]"))
    }
}

impl<'a> FromReply<'a> for &'a str {
    #[inline]
    fn from_reply(r: Reply<'a>) -> Result<Self> {
        r.as_str().ok_or_else(|| Error::conversion(r.marker(), "&str"))
    }
}

impl FromReply<'_> for String {
    #[inline]
    fn from_reply(r: Reply<'_>) -> Result<Self> {
        r.as_str().map(str::to_owned).ok_or_else(|| Error::conversion(r.marker(), "String"))
    }
}

impl FromReply<'_> for Vec<u8> {
    #[inline]
    fn from_reply(r: Reply<'_>) -> Result<Self> {
        r.as_bytes().map(<[u8]>::to_vec).ok_or_else(|| Error::conversion(r.marker(), "Vec<u8>"))
    }
}

macro_rules! int_reply {
    ($($t:ty),*) => {$(
        impl FromReply<'_> for $t {
            #[inline]
            fn from_reply(r: Reply<'_>) -> Result<Self> {
                r.as_i64()
                    .and_then(|v| <$t>::try_from(v).ok())
                    .ok_or_else(|| Error::conversion(r.marker(), stringify!($t)))
            }
        }
    )*};
}
// Not u8: a `Vec<u8>` is a string's bytes.
int_reply!(i8, i16, i32, i64, u16, u32, u64, isize, usize);

impl FromReply<'_> for f64 {
    #[inline]
    fn from_reply(r: Reply<'_>) -> Result<Self> {
        r.as_f64().ok_or_else(|| Error::conversion(r.marker(), "f64"))
    }
}

impl FromReply<'_> for f32 {
    #[inline]
    fn from_reply(r: Reply<'_>) -> Result<Self> {
        r.as_f64().map(|v| v as f32).ok_or_else(|| Error::conversion(r.marker(), "f32"))
    }
}

impl FromReply<'_> for bool {
    /// `#t`/`#f`, an integer 1 or 0, or `+OK` as true.
    #[inline]
    fn from_reply(r: Reply<'_>) -> Result<Self> {
        if let Some(b) = r.as_bool() {
            return Ok(b);
        }
        match (r.marker(), r.as_bytes()) {
            (b'+', Some(b"OK")) => Ok(true),
            _ => Err(Error::conversion(r.marker(), "bool")),
        }
    }
}

impl<'a, T: FromReply<'a>> FromReply<'a> for Option<T> {
    #[inline]
    fn from_reply(r: Reply<'a>) -> Result<Self> {
        if r.is_null() { Ok(None) } else { T::from_reply(r).map(Some) }
    }
}

impl<'a, T: FromReply<'a>> FromReply<'a> for Vec<T> {
    fn from_reply(r: Reply<'a>) -> Result<Self> {
        match r.marker() {
            b'*' | b'~' | b'>' | b'%' if !r.is_null() => r.iter().map(T::from_reply).collect(),
            _ => Err(Error::conversion(r.marker(), "Vec")),
        }
    }
}

impl<'a, K, V, S> FromReply<'a> for std::collections::HashMap<K, V, S>
where
    K: FromReply<'a> + Eq + std::hash::Hash,
    V: FromReply<'a>,
    S: std::hash::BuildHasher + Default,
{
    fn from_reply(r: Reply<'a>) -> Result<Self> {
        match r.marker() {
            b'*' | b'%' if !r.is_null() => r.pairs().map(|(k, v)| Ok((K::from_reply(k)?, V::from_reply(v)?))).collect(),
            _ => Err(Error::conversion(r.marker(), "HashMap")),
        }
    }
}

macro_rules! tuple_reply {
    ($n:expr; $($t:ident),+) => {
        impl<'a, $($t: FromReply<'a>),+> FromReply<'a> for ($($t,)+) {
            fn from_reply(r: Reply<'a>) -> Result<Self> {
                if !matches!(r.marker(), b'*' | b'~' | b'>' | b'%') || r.iter().len() != $n {
                    return Err(Error::conversion(r.marker(), "a tuple"));
                }
                let mut it = r.iter();
                Ok(($($t::from_reply(it.next().ok_or_else(|| Error::conversion(r.marker(), "a tuple"))?)?,)+))
            }
        }
    };
}
tuple_reply!(1; A);
tuple_reply!(2; A, B);
tuple_reply!(3; A, B, C);
tuple_reply!(4; A, B, C, D);

#[cfg(test)]
mod tests {
    use super::*;

    fn scan(b: &[u8]) -> Result<Step> {
        Scan::new().run(b, usize::MAX)
    }

    fn whole(b: &[u8]) -> Reply<'_> {
        match scan(b).unwrap() {
            Step::Done(n) => {
                assert_eq!(n, b.len());
                Reply::new(b)
            }
            Step::More(n) => panic!("wants {n} of {}", b.len()),
        }
    }

    #[test]
    fn encodes() {
        let mut buf = Vec::new();
        let mut big = [(0, &b""[..]); 2];
        let keys = ["a", "bc"];
        let args = ("MGET", &keys[..], -12i64, 1.5f64, 3.0f64, true);
        encode(&mut buf, &mut big, &args).unwrap();
        assert_eq!(buf, b"*7\r\n$4\r\nMGET\r\n$1\r\na\r\n$2\r\nbc\r\n$3\r\n-12\r\n$3\r\n1.5\r\n$1\r\n3\r\n$1\r\n1\r\n");
        buf.clear();
        assert!(encode(&mut buf, &mut big, &[] as &[&str]).is_err());
        let mut tmp = [0u8; 32];
        let n = i64::MIN.arg_text(&mut tmp);
        assert_eq!(&tmp[..n], b"-9223372036854775808");
        let n = 1e300f64.arg_text(&mut tmp);
        assert_eq!(&tmp[..n], b"1e300");
        let n = (-f64::MAX).arg_text(&mut tmp);
        assert_eq!(&tmp[..n], b"-1.7976931348623157e308");
    }

    #[test]
    fn big_args_stay_in_place() {
        let mut buf = Vec::new();
        let v = vec![b'x'; 100_000];
        let args = ("SET", "k", &v[..]);
        let mut big = [(0, &b""[..]); 2];
        let n = encode(&mut buf, &mut big, &args).unwrap();
        assert_eq!(n, 1);
        let (at, rest) = big[0];
        assert_eq!(rest.len(), 100_000 - BIG_HEAD);
        let mut whole = buf[..at].to_vec();
        whole.extend_from_slice(rest);
        whole.extend_from_slice(&buf[at..]);
        let mut want = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100000\r\n".to_vec();
        want.extend_from_slice(&v);
        want.extend_from_slice(b"\r\n");
        assert_eq!(whole, want);
    }

    #[test]
    fn scans_and_reads() {
        let r = whole(b"+OK\r\n");
        assert_eq!(r.kind(), Kind::Simple);
        assert_eq!(r.as_str(), Some("OK"));
        let r = whole(b"$5\r\nhe\r\no\r\n");
        assert_eq!(r.as_bytes(), Some(&b"he\r\no"[..]));
        assert!(whole(b"$-1\r\n").is_null());
        assert!(whole(b"*-1\r\n").is_null());
        assert!(whole(b"_\r\n").is_null());
        assert_eq!(whole(b":-42\r\n").as_i64(), Some(-42));
        assert_eq!(whole(b",3.25\r\n").as_f64(), Some(3.25));
        assert_eq!(whole(b"#t\r\n").as_bool(), Some(true));
        assert_eq!(whole(b"=15\r\ntxt:Some string\r\n").as_str(), Some("Some string"));

        let b = b"*3\r\n$1\r\na\r\n*2\r\n:1\r\n:2\r\n%1\r\n+k\r\n$1\r\nv\r\n";
        let r = whole(b);
        assert_eq!(r.len(), 3);
        let parts: Vec<Reply> = r.iter().collect();
        assert_eq!(parts[0].as_str(), Some("a"));
        assert_eq!(parts[1].to::<Vec<i64>>().unwrap(), vec![1, 2]);
        assert_eq!(parts[2].field("k").and_then(|v| v.as_str()), Some("v"));

        // An attribute before the reply and before an element.
        let r = whole(b"|1\r\n+ttl\r\n:3\r\n*2\r\n|1\r\n+a\r\n+b\r\n:1\r\n:2\r\n");
        assert_eq!(r.to::<(i64, i64)>().unwrap(), (1, 2));
        let r = whole(b"*1\r\n|1\r\n+a\r\n+b\r\n:7\r\n");
        assert_eq!(r.to::<Vec<i64>>().unwrap(), vec![7]);
    }

    #[test]
    fn resumes_where_it_stopped() {
        let b = b"*2\r\n$3\r\nfoo\r\n%1\r\n+a\r\n*1\r\n:9\r\n";
        let mut s = Scan::new();
        let mut done = None;
        for n in 0..=b.len() {
            match s.run(&b[..n], usize::MAX).unwrap() {
                Step::Done(end) => {
                    done = Some((n, end));
                    break;
                }
                Step::More(need) => assert!(need > n, "{need} <= {n}"),
            }
        }
        assert_eq!(done, Some((b.len(), b.len())));
    }

    #[test]
    fn refuses() {
        for bad in [
            &b"?\r\n"[..],
            b"$-2\r\n",
            b"$3\r\nabcd\r\n",
            b"*-2\r\n",
            b"#x\r\n",
            b"_x\r\n",
            b"$?\r\n",
            b"*99999999999\r\n",
            b"+a\rb\r\n",
            b"$abc\r\n",
        ] {
            assert!(scan(bad).is_err(), "{:?}", String::from_utf8_lossy(bad));
        }
        let deep: Vec<u8> = b"*1\r\n".repeat(MAX_DEPTH + 1);
        assert!(scan(&deep).is_err());
        assert!(Scan::new().run(b"$10\r\n", 12).is_err());
        let long = vec![b'a'; MAX_LINE + 2];
        let mut line = b"+".to_vec();
        line.extend_from_slice(&long);
        assert!(scan(&line).is_err());
    }
}
