//! HTTP/1.1 over one kept-alive connection: a request written whole into
//! a buffer and sent in one write, the response read into another buffer
//! and its body left there, de-chunked in place, to be parsed where it lies.

use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::kept::Rest;
use dbio_core::transport;
use std::io;
use std::time::Instant;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large page is shrunk back before the
/// next request, so one huge page does not pin its memory on a pooled
/// connection.
const BUF_KEEP: usize = 16 << 20;
/// The largest status line and headers taken.
const MAX_HEAD: usize = 1 << 20;

/// What the head of a response said about its body and connection.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Head {
    pub(crate) status: u16,
    length: Option<usize>,
    chunked: bool,
    pub(crate) close: bool,
}

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    /// What has been read: `head..tail` is not yet consumed.
    buf: Vec<u8>,
    head: usize,
    tail: usize,
    /// The last response's body, in `buf`.
    body: (usize, usize),
    max_body: usize,
    /// Bytes of the response read so far: none means the server closed a
    /// kept-alive connection before it answered.
    pub(crate) got: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// When the exchange must be done by, if it is bounded as a whole.
    pub(crate) deadline: Option<Instant>,
    /// Requests answered on this connection.
    pub(crate) served: u64,
    /// Since when the connection rests.
    pub(crate) rest: Rest,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, max_body: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            head: 0,
            tail: 0,
            body: (0, 0),
            max_body,
            got: 0,
            interrupted: false,
            deadline: None,
            served: 0,
            rest: Rest::new(),
        }
    }

    /// The last response's body.
    #[inline]
    pub(crate) fn body(&self) -> &[u8] {
        self.buf.get(self.body.0..self.body.1).unwrap_or_default()
    }

    /// Before a request: forgets the last response, shrinking a buffer a
    /// large one grew.
    pub(crate) fn reset(&mut self) {
        self.head = 0;
        self.tail = 0;
        self.body = (0, 0);
        if self.buf.len() > BUF_KEEP {
            self.buf.truncate(READ_BUF);
            self.buf.shrink_to_fit();
        }
    }

    /// Writes a request whole: one write.
    pub(crate) async fn flush(&mut self, req: &[u8]) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, req).await;
        self.interrupted = false;
        r.map_err(Error::Io)
    }

    /// Reads a response. `header` is called with the status and each
    /// header's name and value. The body is left in the buffer: see
    /// [`Io::body`].
    pub(crate) async fn read<F>(&mut self, mut header: F) -> Result<Head>
    where
        F: FnMut(u16, &[u8], &[u8]),
    {
        self.interrupted = true;
        self.got = 0;
        let r = async {
            loop {
                let (head, n) = self.read_head(&mut header).await?;
                // An interim response, such as 100 Continue, comes before
                // the real one.
                if (100..200).contains(&head.status) && head.status != 101 {
                    self.head += n;
                    continue;
                }
                self.read_body(head, n).await?;
                return Ok(head);
            }
        }
        .await;
        if r.is_ok() {
            self.interrupted = false;
            self.served += 1;
            self.rest = Rest::new();
        }
        r
    }

    /// Reads the status line and headers; returns them and their length.
    async fn read_head<F: FnMut(u16, &[u8], &[u8])>(&mut self, header: &mut F) -> Result<(Head, usize)> {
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
            self.more().await?;
        };
        let text = self.buf.get(self.head..self.head + n).unwrap_or_default();
        let mut lines = text.split(|&c| c == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l));
        let status_line = lines.next().unwrap_or_default();
        let mut h = Head { status: status(status_line)?, ..Head::default() };
        let http10 = status_line.starts_with(b"HTTP/1.0");
        h.close = http10;
        for line in lines.filter(|l| !l.is_empty()) {
            let Some(colon) = line.iter().position(|&c| c == b':') else {
                return Err(Error::Protocol("a malformed response header"));
            };
            let name = line.get(..colon).unwrap_or_default();
            let value = trim(line.get(colon + 1..).unwrap_or_default());
            if name.eq_ignore_ascii_case(b"content-length") {
                let len = std::str::from_utf8(value).ok().and_then(|v| v.parse::<usize>().ok());
                h.length = Some(len.ok_or(Error::Protocol("a malformed Content-Length"))?);
            } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
                h.chunked = value.eq_ignore_ascii_case(b"chunked");
            } else if name.eq_ignore_ascii_case(b"connection") {
                if value.eq_ignore_ascii_case(b"close") {
                    h.close = true;
                } else if value.eq_ignore_ascii_case(b"keep-alive") {
                    h.close = false;
                }
            } else {
                header(h.status, name, value);
            }
        }
        Ok((h, n))
    }

    /// Reads the body after `n` bytes of head; leaves it in place.
    async fn read_body(&mut self, h: Head, n: usize) -> Result<()> {
        if h.status == 204 || h.status == 304 {
            self.consume(n, n);
            return Ok(());
        }
        if h.chunked {
            return self.read_chunked(n).await;
        }
        match h.length {
            Some(len) => {
                if len > self.max_body {
                    return Err(Error::Protocol("a response larger than the limit"));
                }
                self.need(n + len).await?;
                self.consume(n, n + len);
            }
            None => {
                // No length: the body runs to the end of the connection.
                loop {
                    if self.tail - self.head - n > self.max_body {
                        return Err(Error::Protocol("a response larger than the limit"));
                    }
                    match self.more().await {
                        Ok(()) => {}
                        Err(Error::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                        Err(e) => return Err(e),
                    }
                }
                let len = self.tail - self.head - n;
                self.consume(n, n + len);
            }
        }
        Ok(())
    }

    /// Takes the body as `head+s..head+e` and moves past it.
    fn consume(&mut self, s: usize, e: usize) {
        self.body = (self.head + s, self.head + e);
        self.head += e;
    }

    /// Reads a chunked body starting `n` bytes past `head`, moving each
    /// chunk's data down over the chunk headers so the body is one run.
    async fn read_chunked(&mut self, n: usize) -> Result<()> {
        let start = n;
        let mut w = n; // where the next chunk's data goes
        let mut r = n; // the next chunk header
        loop {
            let line = self.line(r).await?;
            let size_text = line.0;
            let size = chunk_size(self.buf.get(self.head + r..self.head + r + size_text).unwrap_or_default())?;
            r += line.1;
            if size == 0 {
                // Trailers, to an empty line.
                loop {
                    let (len, total) = self.line(r).await?;
                    r += total;
                    if len == 0 {
                        break;
                    }
                }
                self.body = (self.head + start, self.head + w);
                self.head += r;
                return Ok(());
            }
            if w - start + size > self.max_body {
                return Err(Error::Protocol("a response larger than the limit"));
            }
            self.need(r + size + 2).await?;
            let s = self.head + r;
            if self.buf.get(s + size..s + size + 2) != Some(b"\r\n") {
                return Err(Error::Protocol("a malformed chunk"));
            }
            if r != w {
                self.buf.copy_within(s..s + size, self.head + w);
            }
            w += size;
            r += size + 2;
        }
    }

    /// The line starting `at` bytes past `head`: its length without its
    /// end, and with it.
    async fn line(&mut self, at: usize) -> Result<(usize, usize)> {
        loop {
            let have = self.buf.get(self.head + at..self.tail).unwrap_or_default();
            if let Some(p) = have.iter().position(|&c| c == b'\n') {
                let len = if p > 0 && have.get(p - 1) == Some(&b'\r') { p - 1 } else { p };
                return Ok((len, p + 1));
            }
            if have.len() > 4096 {
                return Err(Error::Protocol("a malformed chunk"));
            }
            self.more().await?;
        }
    }

    /// Reads until `n` bytes past `head` are there.
    async fn need(&mut self, n: usize) -> Result<()> {
        if self.head + n > self.buf.len() {
            self.compact();
            if n > self.buf.len() {
                self.buf.resize(n, 0);
            }
        }
        while self.tail - self.head < n {
            self.fill().await?;
        }
        Ok(())
    }

    /// Reads once more, making room first if there is none.
    async fn more(&mut self) -> Result<()> {
        if self.tail == self.buf.len() {
            if self.head > 0 {
                self.compact();
            } else {
                let grown = self.buf.len().saturating_mul(2).min(self.max_body.saturating_add(MAX_HEAD + READ_BUF));
                self.buf.resize(grown.max(self.buf.len() + 1), 0);
            }
        }
        self.fill().await
    }

    /// Moves what is not yet consumed to the buffer's start.
    fn compact(&mut self) {
        if self.head > 0 {
            self.buf.copy_within(self.head..self.tail, 0);
            self.tail -= self.head;
            self.head = 0;
        }
    }

    /// One read into the room at `tail`.
    async fn fill(&mut self) -> Result<()> {
        let room = self.buf.get_mut(self.tail..).unwrap_or_default();
        match transport::read(&mut self.stream, room).await {
            Ok(0) => Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
            Ok(k) => {
                self.tail += k;
                self.got += k;
                if self.deadline.is_some_and(|d| Instant::now() > d) {
                    return Err(Error::Io(io::ErrorKind::TimedOut.into()));
                }
                Ok(())
            }
            Err(e) => Err(Error::Io(e)),
        }
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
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

/// Appends `s` escaped as a URL query component, as Trino's headers take
/// their values: unreserved bytes as they are, a space as `+`.
pub(crate) fn query_escape(out: &mut Vec<u8>, s: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &c in s {
        match c {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(c),
            b' ' => out.push(b'+'),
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
        query_escape(&mut out, "a b=é/".as_bytes());
        assert_eq!(out, b"a+b%3D%C3%A9%2F");
        out.clear();
        put_usize(&mut out, 1234567);
        assert_eq!(out, b"1234567");
    }
}
