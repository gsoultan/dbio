//! The socket, its buffers, and the transport's framing.
//!
//! With SASL every message is a frame: a four-byte big-endian length and
//! that many bytes. With NOSASL messages follow each other bare, and a
//! message's end is found by reading it. Either way replies are read into
//! `buf`, as much as the socket has, and parsed there in place; requests,
//! several at once when they can be, are written into `wbuf`. Both are
//! kept for the connection's life.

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
            max_message,
            interrupted: false,
            deadline: None,
        }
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
        }
        at
    }

    /// Fills in the frame header of the message started at `at`.
    pub(crate) fn end(&mut self, at: usize) -> Result<()> {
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
        let r = if self.framed {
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
