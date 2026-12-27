//! HTTP/1.1 over one kept-alive connection: a request written whole into
//! a buffer and sent in one write, the response read into another buffer,
//! de-chunked in place as it arrives, and its body read there, a line at a
//! time for a query's rows or whole for the rest.

use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::kept::Rest;
use dbio_core::transport;
use std::io;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a long row or a large response is shrunk
/// back before the next request, so one does not pin its memory on a
/// pooled connection.
const BUF_KEEP: usize = 16 << 20;
/// The largest status line and headers taken.
const MAX_HEAD: usize = 1 << 20;
/// The longest chunk header or trailer line taken.
const MAX_CHUNK_LINE: usize = 4096;

/// What the head of a response said about its connection.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Head {
    pub(crate) status: u16,
    pub(crate) close: bool,
}

/// How the body in hand ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// No response is being read.
    Idle,
    /// This many bytes are still to come.
    Length(usize),
    /// Chunked: what is left of the chunk in hand, and whether the next
    /// chunk header is the first.
    Chunked { left: usize, first: bool },
    /// To the end of the connection.
    Eof,
    /// The body is all here.
    Done,
}

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    /// What has been read. `head..data` is body not yet consumed, de-chunked;
    /// `raw..tail` is what is not yet de-chunked; `data..raw` is chunk
    /// headers already taken out.
    buf: Vec<u8>,
    head: usize,
    data: usize,
    raw: usize,
    tail: usize,
    /// Where the search for the next line's end resumes.
    scan: usize,
    mode: Mode,
    /// Bytes of the response read so far: none means the server closed a
    /// kept-alive connection before it answered.
    pub(crate) got: usize,
    /// Set from a request's write until its response is read to its end.
    /// Still set at the next request, it means the response was left
    /// part-read, by rows dropped early or a future dropped mid-exchange,
    /// and the connection cannot be used again.
    pub(crate) interrupted: bool,
    /// Requests answered on this connection.
    pub(crate) served: u64,
    /// Since when the connection rests.
    pub(crate) rest: Rest,
}

impl<S: Connect> Io<S> {
    /// A connection over `stream`, reading into `buf` (a buffer an earlier
    /// connection let go) if it is not empty.
    pub(crate) fn new(stream: S, mut buf: Vec<u8>) -> Self {
        if buf.len() < READ_BUF {
            buf = vec![0; READ_BUF];
        }
        Self {
            stream,
            buf,
            head: 0,
            data: 0,
            raw: 0,
            tail: 0,
            scan: 0,
            mode: Mode::Idle,
            got: 0,
            interrupted: false,
            served: 0,
            rest: Rest::new(),
        }
    }

    /// Before a request: forgets the last response, shrinking a buffer a
    /// large one grew.
    pub(crate) fn reset(&mut self) {
        self.head = 0;
        self.data = 0;
        self.raw = 0;
        self.tail = 0;
        self.scan = 0;
        self.mode = Mode::Idle;
        if self.buf.len() > BUF_KEEP {
            self.buf.truncate(READ_BUF);
            self.buf.shrink_to_fit();
        }
    }

    /// Writes a request whole: one write.
    pub(crate) async fn flush(&mut self, req: &[u8]) -> Result<()> {
        self.interrupted = true;
        transport::write_all(&mut self.stream, req).await.map_err(Error::Io)
    }

    /// Reads a response's status line and headers, calling `header` with
    /// each header's name and value, and readies its body to be read.
    pub(crate) async fn read_head<F>(&mut self, mut header: F) -> Result<Head>
    where
        F: FnMut(&[u8], &[u8]),
    {
        self.got = 0;
        loop {
            let (head, length, chunked, n) = self.parse_head(&mut header).await?;
            self.head += n;
            self.data = self.head;
            self.raw = self.head;
            self.scan = self.head;
            // An interim response, such as 100 Continue, comes before the
            // real one.
            if (100..200).contains(&head.status) && head.status != 101 {
                continue;
            }
            self.mode = if head.status == 204 || head.status == 304 {
                Mode::Done
            } else if chunked {
                Mode::Chunked { left: 0, first: true }
            } else {
                match length {
                    Some(0) => Mode::Done,
                    Some(len) => Mode::Length(len),
                    None => Mode::Eof,
                }
            };
            self.process()?;
            return Ok(head);
        }
    }

    /// Parses the status line and headers; returns them, the length and
    /// framing of the body, and the head's length.
    async fn parse_head<F: FnMut(&[u8], &[u8])>(
        &mut self,
        header: &mut F,
    ) -> Result<(Head, Option<usize>, bool, usize)> {
        let mut scanned: usize = 0;
        let n = loop {
            let have = self.buf.get(self.head..self.tail).unwrap_or_default();
            let from = scanned.saturating_sub(3);
            if let Some(p) = have.get(from..).and_then(|h| h.windows(4).position(|w| w == b"\r\n\r\n")) {
                break from + p + 4;
            }
            scanned = have.len();
            if scanned > MAX_HEAD {
                return Err(Error::Protocol("response headers over 1 MiB"));
            }
            self.more_raw(MAX_HEAD).await?;
        };
        let text = self.buf.get(self.head..self.head + n).unwrap_or_default();
        let mut lines = text.split(|&c| c == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l));
        let status_line = lines.next().unwrap_or_default();
        let mut h = Head { status: status(status_line)?, close: status_line.starts_with(b"HTTP/1.0") };
        let (mut length, mut chunked) = (None, false);
        for line in lines.filter(|l| !l.is_empty()) {
            let Some(colon) = line.iter().position(|&c| c == b':') else {
                return Err(Error::Protocol("a malformed response header"));
            };
            let name = line.get(..colon).unwrap_or_default();
            let value = trim(line.get(colon + 1..).unwrap_or_default());
            if name.eq_ignore_ascii_case(b"content-length") {
                let len = std::str::from_utf8(value).ok().and_then(|v| v.parse::<usize>().ok());
                length = Some(len.ok_or(Error::Protocol("a malformed Content-Length"))?);
            } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
                chunked = value.eq_ignore_ascii_case(b"chunked");
            } else if name.eq_ignore_ascii_case(b"connection") {
                if value.eq_ignore_ascii_case(b"close") {
                    h.close = true;
                } else if value.eq_ignore_ascii_case(b"keep-alive") {
                    h.close = false;
                }
            } else {
                header(name, value);
            }
        }
        Ok((h, length, chunked, n))
    }

    /// The next line of the body, without its line end, as a range of the
    /// buffer ([`Io::slice`]), or `None` at the body's end. A line longer
    /// than `max` is an error.
    pub(crate) async fn line(&mut self, max: usize) -> Result<Option<(usize, usize)>> {
        loop {
            let from = self.scan.max(self.head);
            if let Some(p) = self.buf.get(from..self.data).and_then(|b| b.iter().position(|&c| c == b'\n')) {
                let (s, nl) = (self.head, from + p);
                self.head = nl + 1;
                self.scan = self.head;
                let e = if nl > s && self.buf.get(nl - 1) == Some(&b'\r') { nl - 1 } else { nl };
                return Ok(Some((s, e)));
            }
            self.scan = self.data;
            if self.mode == Mode::Done {
                if self.head == self.data {
                    return Ok(None);
                }
                // A last line with no line end.
                let s = self.head;
                self.head = self.data;
                return Ok(Some((s, self.data)));
            }
            if self.data - self.head > max {
                return Err(Error::Protocol("a row longer than the limit"));
            }
            self.more(max).await?;
        }
    }

    /// Reads the rest of the body, which must be no more than `max` bytes
    /// and, with `empty`, nothing but white space; returns its range.
    pub(crate) async fn rest(&mut self, max: usize) -> Result<(usize, usize)> {
        while self.mode != Mode::Done {
            if self.data - self.head > max {
                return Err(Error::Protocol("a response larger than the limit"));
            }
            self.more(max).await?;
        }
        if self.data - self.head > max {
            return Err(Error::Protocol("a response larger than the limit"));
        }
        let r = (self.head, self.data);
        self.head = self.data;
        self.done();
        Ok(r)
    }

    /// Marks the response read to its end: the connection can be used
    /// again.
    pub(crate) fn done(&mut self) {
        self.interrupted = false;
        self.served += 1;
        self.rest = Rest::new();
    }

    /// Bytes of the buffer, from [`Io::line`] or [`Io::rest`].
    #[inline]
    pub(crate) fn slice(&self, (s, e): (usize, usize)) -> &[u8] {
        self.buf.get(s..e).unwrap_or_default()
    }

    /// The whole buffer, which ranges from [`Io::line`] point into.
    #[inline]
    pub(crate) fn buf(&self) -> &[u8] {
        &self.buf
    }

    /// Reads once more and de-chunks what came, keeping the body's
    /// unconsumed part, which may grow to `limit`, in the buffer.
    async fn more(&mut self, limit: usize) -> Result<()> {
        self.room(limit)?;
        self.fill().await?;
        self.process()
    }

    /// Reads once more, for the head.
    async fn more_raw(&mut self, limit: usize) -> Result<()> {
        self.room(limit)?;
        self.fill().await
    }

    /// Makes room at the buffer's end, moving what is kept to its start or
    /// growing it.
    fn room(&mut self, limit: usize) -> Result<()> {
        if self.tail < self.buf.len() {
            return Ok(());
        }
        if self.head > 0 || self.raw > self.data {
            // Moves the body down to the start, then what is not yet
            // de-chunked down after it, closing the gap of chunk headers.
            let body = self.data - self.head;
            self.buf.copy_within(self.head..self.data, 0);
            self.buf.copy_within(self.raw..self.tail, body);
            self.tail = body + (self.tail - self.raw);
            self.scan = self.scan.saturating_sub(self.head);
            self.head = 0;
            self.data = body;
            self.raw = body;
            if self.tail < self.buf.len() {
                return Ok(());
            }
        }
        let cap = limit.saturating_add(MAX_HEAD + READ_BUF);
        if self.buf.len() >= cap {
            return Err(Error::Protocol("a response larger than the limit"));
        }
        let grown = self.buf.len().saturating_mul(2).min(cap);
        self.buf.resize(grown, 0);
        Ok(())
    }

    /// One read into the room at `tail`.
    async fn fill(&mut self) -> Result<()> {
        let room = self.buf.get_mut(self.tail..).unwrap_or_default();
        match transport::read(&mut self.stream, room).await {
            Ok(0) if self.mode == Mode::Eof => {
                self.mode = Mode::Done;
                Ok(())
            }
            Ok(0) => Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
            Ok(k) => {
                self.tail += k;
                self.got += k;
                Ok(())
            }
            Err(e) => Err(Error::Io(e)),
        }
    }

    /// Takes `k` bytes of body at `raw`, moving them down to `data`.
    fn take(&mut self, k: usize) {
        if self.raw != self.data {
            self.buf.copy_within(self.raw..self.raw + k, self.data);
        }
        self.raw += k;
        self.data += k;
    }

    /// De-chunks what has been read.
    fn process(&mut self) -> Result<()> {
        loop {
            let avail = self.tail - self.raw;
            match self.mode {
                Mode::Idle | Mode::Done => return Ok(()),
                Mode::Eof => {
                    self.take(avail);
                    return Ok(());
                }
                Mode::Length(rem) => {
                    let k = avail.min(rem);
                    self.take(k);
                    self.mode = if rem == k { Mode::Done } else { Mode::Length(rem - k) };
                    return Ok(());
                }
                Mode::Chunked { left, .. } if left > 0 => {
                    let k = avail.min(left);
                    self.take(k);
                    self.mode = Mode::Chunked { left: left - k, first: false };
                    if left > k {
                        return Ok(());
                    }
                }
                Mode::Chunked { first, .. } => {
                    let bad = Error::Protocol("a malformed chunk");
                    let raw = self.buf.get(self.raw..self.tail).unwrap_or_default();
                    // The line end of the chunk before, then the size.
                    let skip = if first { 0 } else { 2 };
                    if raw.len() < skip {
                        return Ok(());
                    }
                    if !first && raw.get(..2) != Some(b"\r\n") {
                        return Err(bad);
                    }
                    let Some(p) = raw.get(skip..).and_then(|r| r.iter().position(|&c| c == b'\n')) else {
                        return if raw.len() > MAX_CHUNK_LINE { Err(bad) } else { Ok(()) };
                    };
                    let line = raw.get(skip..skip + p).unwrap_or_default();
                    let size = chunk_size(line.strip_suffix(b"\r").unwrap_or(line))?;
                    let mut at = skip + p + 1;
                    if size > 0 {
                        self.raw += at;
                        self.mode = Mode::Chunked { left: size, first: false };
                        continue;
                    }
                    // The last chunk: trailers, to an empty line.
                    loop {
                        let Some(p) = raw.get(at..).and_then(|r| r.iter().position(|&c| c == b'\n')) else {
                            return if raw.len() > MAX_CHUNK_LINE * 4 { Err(bad) } else { Ok(()) };
                        };
                        let empty = p == 0 || (p == 1 && raw.get(at) == Some(&b'\r'));
                        at += p + 1;
                        if empty {
                            break;
                        }
                    }
                    self.raw += at;
                    self.mode = Mode::Done;
                    return Ok(());
                }
            }
        }
    }

    /// Whether a response's body is being read: its head was.
    pub(crate) fn in_body(&self) -> bool {
        self.mode != Mode::Idle
    }

    /// Reads past the rest of the body, `limit` bytes at most; returns
    /// whether it ended, leaving the connection ready for another request.
    pub(crate) async fn skip(&mut self, limit: usize) -> Result<bool> {
        let mut skipped = 0usize;
        loop {
            skipped += self.data - self.head;
            self.head = self.data;
            self.scan = self.data;
            if self.mode == Mode::Done {
                self.done();
                return Ok(true);
            }
            if skipped > limit {
                return Ok(false);
            }
            self.more(READ_BUF).await?;
        }
    }

    /// Closes the connection and gives back its buffer, for the next.
    pub(crate) fn close(mut self) -> Vec<u8> {
        self.stream.shutdown();
        let mut buf = std::mem::take(&mut self.buf);
        if buf.len() > BUF_KEEP {
            buf.truncate(READ_BUF);
            buf.shrink_to_fit();
        }
        buf
    }
}

fn trim(mut b: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = b {
        b = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = b {
        b = rest;
    }
    b
}

/// The status code of `HTTP/1.x NNN reason`.
fn status(line: &[u8]) -> Result<u16> {
    let bad = Error::Protocol("not an HTTP response");
    if !line.starts_with(b"HTTP/1.") {
        return Err(bad);
    }
    match line.get(9..12) {
        Some(&[a, b, c]) if line.get(8) == Some(&b' ') && [a, b, c].iter().all(u8::is_ascii_digit) => {
            Ok(u16::from(a - b'0') * 100 + u16::from(b - b'0') * 10 + u16::from(c - b'0'))
        }
        _ => Err(bad),
    }
}

/// A chunk's size: hex digits, then perhaps extensions after `;`.
fn chunk_size(line: &[u8]) -> Result<usize> {
    let hex = line.split(|&c| c == b';').next().map(trim).unwrap_or_default();
    if hex.is_empty() || hex.len() > 12 {
        return Err(Error::Protocol("a malformed chunk"));
    }
    hex.iter().try_fold(0usize, |a, &c| {
        let d = match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => return Err(Error::Protocol("a malformed chunk")),
        };
        Ok(a * 16 + usize::from(d))
    })
}

/// Appends `s` escaped as a URL path segment.
pub(crate) fn path_escape(out: &mut Vec<u8>, s: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &c in s {
        match c {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(c),
            _ => {
                out.push(b'%');
                out.push(HEX.get(usize::from(c >> 4)).copied().unwrap_or(b'0'));
                out.push(HEX.get(usize::from(c & 15)).copied().unwrap_or(b'0'));
            }
        }
    }
}

/// Appends a number's decimal digits.
pub(crate) fn put_usize(out: &mut Vec<u8>, mut n: usize) {
    let mut d = [0u8; 20];
    let mut i = d.len();
    loop {
        i -= 1;
        if let Some(c) = d.get_mut(i) {
            *c = b'0' + (n % 10) as u8;
        }
        n /= 10;
        if n == 0 || i == 0 {
            break;
        }
    }
    out.extend_from_slice(d.get(i..).unwrap_or_default());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pieces() {
        assert_eq!(status(b"HTTP/1.1 200 OK").unwrap(), 200);
        assert_eq!(status(b"HTTP/1.0 503").unwrap(), 503);
        assert!(status(b"HTTP/1.1 2x0 OK").is_err());
        assert!(status(b"SSH-2.0").is_err());
        assert_eq!(chunk_size(b"1aF;x=y").unwrap(), 0x1af);
        assert!(chunk_size(b"").is_err());
        assert!(chunk_size(b"fffffffffffffffff").is_err());
        let mut out = Vec::new();
        path_escape(&mut out, "a b/é".as_bytes());
        assert_eq!(out, b"a%20b%2F%C3%A9");
        out.clear();
        put_usize(&mut out, 1234567);
        assert_eq!(out, b"1234567");
    }
}
