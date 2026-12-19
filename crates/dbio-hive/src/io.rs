//! The socket, its buffers, and the transport's framing.
//!
//! With SASL every message is a frame: a four-byte big-endian length and
//! that many bytes. With NOSASL messages follow each other bare, and a
//! message's end is found by reading it. Either way replies are read into
//! `buf`, as much as the socket has, and parsed there in place; requests,
//! several at once when they can be, are written into `wbuf`. Both are
//! kept for the connection's life.
//!
//! Over HTTP each message is a POST's body, its headers written before it
//! with a Content-Length of fixed width filled in at its end; each reply is
//! a response, its body taken whole (de-chunked in place when chunked).

use crate::error::{Error, Result};
use crate::thrift::is_short;
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::io;
use std::time::Instant;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large reply is shrunk back before the
/// next exchange, so one huge result does not pin its memory on a pooled
/// connection.
const BUF_KEEP: usize = 16 << 20;
/// The largest SASL reply taken.
const MAX_SASL: usize = 64 << 10;
/// The largest HTTP response head taken.
const MAX_HEAD: usize = 64 << 10;
/// The width of a request's Content-Length: zeros pad it, so the headers
/// are written before the body's length is known.
const LEN_WIDTH: usize = 10;

/// The HTTP transport: the head of every request, and the session cookie.
pub(crate) struct Http {
    /// The request line and the headers that do not change.
    head: Vec<u8>,
    /// The server's cookie (`name=value`), sent back with each request.
    cookie: Vec<u8>,
    /// Where the Content-Length of the request being written goes.
    len_at: usize,
}

impl Http {
    /// The head for `POST /path` to `host:port`, with a Basic login when
    /// there is one and the extra headers.
    pub(crate) fn new(
        host: &str,
        port: u16,
        path: &str,
        login: Option<(&str, &str)>,
        extra: &[(String, String)],
    ) -> Result<Self> {
        let safe = |s: &str| !s.bytes().any(|b| b.is_ascii_control());
        if !safe(host) || !safe(path) || path.contains(' ') {
            return Err(Error::Config("an invalid HTTP path or host"));
        }
        let mut h = Vec::with_capacity(256);
        h.extend_from_slice(b"POST /");
        h.extend_from_slice(path.as_bytes());
        h.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        if host.contains(':') {
            h.push(b'[');
            h.extend_from_slice(host.as_bytes());
            h.push(b']');
        } else {
            h.extend_from_slice(host.as_bytes());
        }
        h.push(b':');
        h.extend_from_slice(port.to_string().as_bytes());
        h.extend_from_slice(
            b"\r\nContent-Type: application/x-thrift\r\nAccept: application/x-thrift\r\nUser-Agent: dbio-hive\r\n",
        );
        if let Some((user, password)) = login {
            let mut plain = String::with_capacity(user.len() + password.len() + 1);
            plain.push_str(user);
            plain.push(':');
            plain.push_str(password);
            let mut b64 = String::new();
            dbio_core::base64::encode(plain.as_bytes(), &mut b64);
            h.extend_from_slice(b"Authorization: Basic ");
            h.extend_from_slice(b64.as_bytes());
            h.extend_from_slice(b"\r\n");
        }
        for (k, v) in extra {
            if k.is_empty() || !safe(k) || k.contains([':', ' ']) || !safe(v) {
                return Err(Error::Config("an invalid HTTP header"));
            }
            h.extend_from_slice(k.as_bytes());
            h.extend_from_slice(b": ");
            h.extend_from_slice(v.as_bytes());
            h.extend_from_slice(b"\r\n");
        }
        Ok(Http { head: h, cookie: Vec::new(), len_at: 0 })
    }
}

/// A response's head: its status, how its body comes, and whether the
/// server closes the connection after it.
struct Head {
    status: u16,
    /// Where the body starts, past `head`.
    len: usize,
    body: Option<usize>,
    chunked: bool,
}

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    /// What has been read: `head..tail` is not yet parsed.
    buf: Vec<u8>,
    head: usize,
    tail: usize,
    /// The last message read: its bytes in `buf`.
    msg: (usize, usize),
    /// The requests being written.
    pub(crate) wbuf: Vec<u8>,
    framed: bool,
    pub(crate) http: Option<Http>,
    max_message: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// While connecting, when the login must be done by: a server that
    /// trickles its reply cannot stretch it past the connect timeout.
    pub(crate) deadline: Option<Instant>,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, framed: bool, max_message: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            head: 0,
            tail: 0,
            msg: (0, 0),
            wbuf: Vec::with_capacity(4096),
            framed,
            http: None,
            max_message,
            interrupted: false,
            deadline: None,
        }
    }

    /// The largest reply taken.
    #[inline]
    pub(crate) fn max_message(&self) -> usize {
        self.max_message
    }

    /// The last message read.
    #[inline]
    pub(crate) fn message(&self) -> &[u8] {
        self.buf.get(self.msg.0..self.msg.1).unwrap_or_default()
    }

    /// Starts a message in `wbuf`: a frame header's room if messages are
    /// framed. Returns where it starts, for [`Io::end`].
    #[inline]
    pub(crate) fn start(&mut self) -> usize {
        let at = self.wbuf.len();
        if self.framed {
            self.wbuf.extend_from_slice(&[0; 4]);
        } else if let Some(h) = &mut self.http {
            self.wbuf.extend_from_slice(&h.head);
            if !h.cookie.is_empty() {
                self.wbuf.extend_from_slice(b"Cookie: ");
                self.wbuf.extend_from_slice(&h.cookie);
                self.wbuf.extend_from_slice(b"\r\n");
            }
            self.wbuf.extend_from_slice(b"Content-Length: ");
            h.len_at = self.wbuf.len();
            self.wbuf.extend_from_slice(&[b'0'; LEN_WIDTH]);
            self.wbuf.extend_from_slice(b"\r\n\r\n");
        }
        at
    }

    /// Fills in the frame header of the message started at `at`.
    pub(crate) fn end(&mut self, at: usize) -> Result<()> {
        if let Some(h) = &self.http {
            let body = h.len_at + LEN_WIDTH + 4;
            let mut n = self.wbuf.len().saturating_sub(body);
            if n > i32::MAX as usize {
                return Err(Error::Usage("a request over 2 GiB"));
            }
            if let Some(digits) = self.wbuf.get_mut(h.len_at..h.len_at + LEN_WIDTH) {
                for d in digits.iter_mut().rev() {
                    *d = b'0' + (n % 10) as u8;
                    n /= 10;
                }
            }
            return Ok(());
        }
        if !self.framed {
            return Ok(());
        }
        let n = self.wbuf.len().saturating_sub(at + 4);
        let n = u32::try_from(n).ok().filter(|&n| n <= i32::MAX as u32).ok_or(Error::Usage("a request over 2 GiB"))?;
        if let Some(h) = self.wbuf.get_mut(at..at + 4) {
            h.copy_from_slice(&n.to_be_bytes());
        }
        Ok(())
    }

    /// Writes `wbuf` whole: one write for every message in it.
    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.interrupted = false;
        r.map_err(Error::Io)
    }

    /// Between operations, with nothing unread: shrinks a buffer a large
    /// reply grew.
    pub(crate) fn trim(&mut self) {
        if self.head == self.tail {
            self.head = 0;
            self.tail = 0;
            if self.buf.len() > BUF_KEEP {
                self.buf.truncate(READ_BUF);
                self.buf.shrink_to_fit();
            }
        }
    }

    /// Reads the next message and parses it with `parse`, which returns
    /// what it read and how many bytes the message took. A message that is
    /// not all there yet, on the bare transport, is parsed again once more
    /// has come.
    pub(crate) async fn read<T, F>(&mut self, mut parse: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<(T, usize)>,
    {
        self.interrupted = true;
        let r = if self.http.is_some() {
            self.read_http(&mut parse).await
        } else if self.framed {
            async {
                self.need(4).await?;
                let n = match self.buf.get(self.head..self.head + 4) {
                    Some(&[a, b, c, d]) => u32::from_be_bytes([a, b, c, d]) as usize,
                    _ => return Err(Error::Protocol("a short frame header")),
                };
                if n > self.max_message {
                    return Err(Error::Protocol("a reply larger than the limit"));
                }
                self.need(4 + n).await?;
                let (s, e) = (self.head + 4, self.head + 4 + n);
                let (v, used) = parse(self.buf.get(s..e).unwrap_or_default())?;
                if used != n {
                    return Err(Error::Protocol("bytes after the reply"));
                }
                self.msg = (s, e);
                self.head = e;
                Ok(v)
            }
            .await
        } else {
            async {
                loop {
                    let (s, e) = (self.head, self.tail);
                    if s < e {
                        match parse(self.buf.get(s..e).unwrap_or_default()) {
                            Ok((v, used)) => {
                                self.msg = (s, s + used);
                                self.head = s + used;
                                return Ok(v);
                            }
                            Err(e) if is_short(&e) => {}
                            Err(e) => return Err(e),
                        }
                    }
                    if self.tail - self.head >= self.max_message {
                        return Err(Error::Protocol("a reply larger than the limit"));
                    }
                    self.more().await?;
                }
            }
            .await
        };
        if r.is_ok() {
            self.interrupted = false;
        }
        r
    }

    /// Reads an HTTP response and parses its body, which must be one
    /// message.
    async fn read_http<T, F>(&mut self, parse: &mut F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<(T, usize)>,
    {
        let head = self.read_head().await?;
        let (body_len, used) = if head.chunked {
            self.dechunk(head.len).await?
        } else {
            let n = head.body.ok_or(Error::Protocol("an HTTP response with no length"))?;
            if n > self.max_message {
                return Err(Error::Protocol("a reply larger than the limit"));
            }
            self.need(head.len + n).await?;
            (n, head.len + n)
        };
        let (s, e) = (self.head + head.len, self.head + head.len + body_len);
        if head.status != 200 {
            self.head += used;
            return Err(match head.status {
                401 | 403 => Error::Auth(format!("the server refused the login (HTTP {})", head.status).into()),
                _ => Error::Application(format!("the server answered HTTP {}", head.status).into()),
            });
        }
        let (v, n) = parse(self.buf.get(s..e).unwrap_or_default())?;
        if n != body_len {
            return Err(Error::Protocol("bytes after the reply"));
        }
        self.msg = (s, e);
        self.head += used;
        Ok(v)
    }

    /// Reads a response's head, keeping the session cookie it sets.
    async fn read_head(&mut self) -> Result<Head> {
        let mut looked: usize = 0;
        let end = loop {
            let have = self.buf.get(self.head..self.tail).unwrap_or_default();
            if let Some(i) =
                have.get(looked.saturating_sub(3)..).and_then(|h| h.windows(4).position(|w| w == b"\r\n\r\n"))
            {
                break looked.saturating_sub(3) + i + 4;
            }
            looked = have.len();
            if looked > MAX_HEAD {
                return Err(Error::Protocol("an HTTP response head over 64 KiB"));
            }
            self.more().await?;
        };
        let text = self.buf.get(self.head..self.head + end).unwrap_or_default();
        let mut lines = text.split(|&b| b == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l));
        let status = lines
            .next()
            .and_then(|l| l.strip_prefix(b"HTTP/1.1 ").or_else(|| l.strip_prefix(b"HTTP/1.0 ")))
            .and_then(|l| l.get(..3))
            .and_then(|c| std::str::from_utf8(c).ok())
            .and_then(|c| c.parse::<u16>().ok())
            .ok_or(Error::Protocol("an answer that is not HTTP"))?;
        let mut head = Head { status, len: end, body: None, chunked: false };
        let mut cookie: Option<&[u8]> = None;
        for line in lines {
            let Some(colon) = line.iter().position(|&c| c == b':') else { continue };
            let (name, value) = line.split_at(colon);
            let value = value.get(1..).unwrap_or_default().trim_ascii();
            if name.eq_ignore_ascii_case(b"content-length") {
                let n = std::str::from_utf8(value).ok().and_then(|v| v.parse::<usize>().ok());
                head.body = Some(n.ok_or(Error::Protocol("an invalid Content-Length"))?);
            } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
                head.chunked = value.eq_ignore_ascii_case(b"chunked");
            } else if name.eq_ignore_ascii_case(b"set-cookie") && value.starts_with(b"hive.server2.auth=") {
                cookie = value.split(|&b| b == b';').next();
            }
        }
        if let (Some(c), Some(h)) = (cookie, &mut self.http) {
            if c != &h.cookie[..] && c.len() <= 4096 && !c.iter().any(|b| b.is_ascii_control()) {
                h.cookie.clear();
                h.cookie.extend_from_slice(c);
            }
        }
        Ok(head)
    }

    /// Joins a chunked body's chunks where its first starts, `at` bytes
    /// past `head`. Returns the body's length and the bytes the response
    /// took.
    async fn dechunk(&mut self, at: usize) -> Result<(usize, usize)> {
        let mut w = 0;
        let mut p = at;
        loop {
            // The chunk's size line.
            let line_end = loop {
                let have = self.buf.get(self.head + p..self.tail).unwrap_or_default();
                if let Some(i) = have.windows(2).position(|x| x == b"\r\n") {
                    break i;
                }
                if have.len() > 1024 {
                    return Err(Error::Protocol("a malformed chunk"));
                }
                self.more().await?;
            };
            let line = self.buf.get(self.head + p..self.head + p + line_end).unwrap_or_default();
            let hex = line.split(|&b| b == b';').next().unwrap_or_default().trim_ascii();
            let size = std::str::from_utf8(hex)
                .ok()
                .and_then(|h| usize::from_str_radix(h, 16).ok())
                .ok_or(Error::Protocol("a malformed chunk"))?;
            p += line_end + 2;
            if size == 0 {
                // Trailers, then the blank line.
                loop {
                    self.need(p + 2).await?;
                    let have = self.buf.get(self.head + p..self.tail).unwrap_or_default();
                    match have.windows(2).position(|x| x == b"\r\n") {
                        Some(0) => return Ok((w, p + 2)),
                        Some(i) => p += i + 2,
                        None if have.len() > MAX_HEAD => return Err(Error::Protocol("a malformed chunk")),
                        None => self.more().await?,
                    }
                }
            }
            if w + size > self.max_message {
                return Err(Error::Protocol("a reply larger than the limit"));
            }
            self.need(p + size + 2).await?;
            let src = self.head + p;
            self.buf.copy_within(src..src + size, self.head + at + w);
            w += size;
            p += size + 2;
        }
    }

    /// Reads a SASL message: a status byte, a four-byte length and that
    /// many bytes. Returns the status and the bytes.
    pub(crate) async fn read_sasl(&mut self) -> Result<(u8, &[u8])> {
        self.interrupted = true;
        self.need(5).await?;
        let (status, n) = match self.buf.get(self.head..self.head + 5) {
            Some(&[s, a, b, c, d]) => (s, u32::from_be_bytes([a, b, c, d]) as usize),
            _ => return Err(Error::Protocol("a short SASL header")),
        };
        if n > MAX_SASL {
            return Err(Error::Protocol("the server does not speak SASL; is it set to NOSASL?"));
        }
        self.need(5 + n).await?;
        let (s, e) = (self.head + 5, self.head + 5 + n);
        self.head = e;
        self.interrupted = false;
        Ok((status, self.buf.get(s..e).unwrap_or_default()))
    }

    /// Reads until `n` bytes past `head` are there.
    async fn need(&mut self, n: usize) -> Result<()> {
        if self.head == self.tail {
            self.head = 0;
            self.tail = 0;
        }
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
                let grown = self.buf.len().saturating_mul(2).min(self.max_message.saturating_add(READ_BUF));
                self.buf.resize(grown.max(self.buf.len() + 1), 0);
            }
        }
        self.fill().await
    }

    /// Moves what is not yet parsed to the buffer's start.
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
