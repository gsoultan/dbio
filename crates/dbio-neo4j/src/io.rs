//! The socket, its buffers, and Bolt's chunking.
//!
//! A message arrives as chunks, each a two-byte length and that many bytes,
//! ended by an empty chunk. It is read into `buf` and served in place: the
//! first chunk's bytes stay where they came, and any further chunk's are
//! moved down to follow them, so the message is one slice. Messages are
//! consumed by moving a read offset, not by moving the bytes after them,
//! so a buffer full of small records costs no copying.

use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::io;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large message is shrunk back once it is
/// served, so one huge record does not pin its memory on a pooled
/// connection.
const BUF_KEEP: usize = 16 << 20;
/// The most a chunk holds.
pub(crate) const MAX_CHUNK: usize = 0xFFFF;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    pub(crate) buf: Vec<u8>,
    /// Where unread bytes start.
    r: usize,
    /// Where they end.
    w: usize,
    /// Where the bytes after the message being served start.
    next: usize,
    /// The request being written.
    pub(crate) wbuf: Vec<u8>,
    max_message: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, max_message: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            r: 0,
            w: 0,
            next: 0,
            wbuf: Vec::with_capacity(4096),
            max_message,
            interrupted: false,
        }
    }

    /// Whether bytes past the message being served have been read: a server
    /// that sent what nobody asked for.
    pub(crate) fn has_buffered(&self) -> bool {
        self.w > self.next
    }

    /// Sends what `wbuf` holds and empties it.
    pub(crate) async fn flush(&mut self) -> Result<()> {
        if self.wbuf.is_empty() {
            return Ok(());
        }
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.interrupted = false;
        self.wbuf.clear();
        r.map_err(Error::Io)
    }

    /// Sends `bytes` whole, apart from `wbuf`: the handshake.
    pub(crate) async fn send_raw(&mut self, bytes: &[u8]) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, bytes).await;
        self.interrupted = false;
        r.map_err(Error::Io)
    }

    /// Reads until `n` unread bytes are at hand, from `r`.
    async fn fill(&mut self, n: usize) -> Result<()> {
        if self.w - self.r >= n {
            return Ok(());
        }
        if self.r + n > self.buf.len() {
            if self.r > 0 {
                self.buf.copy_within(self.r..self.w, 0);
                self.w -= self.r;
                self.next = self.next.saturating_sub(self.r);
                self.r = 0;
            }
            if n > self.buf.len() {
                // A chunk's room beyond the message, and a little more.
                let cap = self.max_message + 2 * MAX_CHUNK + 16;
                if n > cap {
                    return Err(Error::Protocol("a message larger than the limit"));
                }
                self.buf.resize(n.max(self.buf.len().saturating_mul(2)).min(cap), 0);
            }
        }
        self.interrupted = true;
        while self.w - self.r < n {
            let room = self.buf.get_mut(self.w..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => self.w += k,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        self.interrupted = false;
        Ok(())
    }

    /// Reads exactly `out.len()` bytes, apart from messages: the handshake's
    /// answer.
    pub(crate) async fn read_raw(&mut self, out: &mut [u8]) -> Result<()> {
        self.fill(out.len()).await?;
        let src = self.buf.get(self.r..self.r + out.len()).ok_or(Error::Protocol("a short read"))?;
        out.copy_from_slice(src);
        self.r += out.len();
        self.next = self.r;
        Ok(())
    }

    #[inline]
    fn u16_at(&self, at: usize) -> Result<usize> {
        match self.buf.get(at..at + 2) {
            Some(&[a, b]) => Ok(u16::from_be_bytes([a, b]) as usize),
            _ => Err(Error::Protocol("a short chunk header")),
        }
    }

    /// Reads the next message whole, after letting go of the one before, and
    /// returns where it lies in `buf`. Empty chunks between messages, the
    /// server's keep-alives, are skipped.
    pub(crate) async fn read_message(&mut self) -> Result<(usize, usize)> {
        self.r = self.next;
        if self.r == self.w {
            self.r = 0;
            self.w = 0;
            self.next = 0;
            if self.buf.len() > BUF_KEEP {
                self.buf.truncate(READ_BUF);
                self.buf.shrink_to_fit();
            }
        }
        loop {
            self.fill(2).await?;
            if self.u16_at(self.r)? != 0 {
                break;
            }
            self.r += 2;
        }
        // Positions from `r`: the message's bytes are at [2, 2 + len), the
        // next chunk's header at `pos`.
        let mut pos = 0usize;
        let mut len = 0usize;
        loop {
            self.fill(pos + 2).await?;
            let n = self.u16_at(self.r + pos)?;
            if n == 0 {
                self.next = self.r + pos + 2;
                return Ok((self.r + 2, self.r + 2 + len));
            }
            if len + n > self.max_message {
                return Err(Error::Protocol("a message larger than the limit"));
            }
            self.fill(pos + 2 + n).await?;
            if pos != 0 {
                let at = self.r + pos + 2;
                self.buf.copy_within(at..at + n, self.r + 2 + len);
            }
            len += n;
            pos += 2 + n;
            // Tiny chunks leave their headers behind as a gap; past a chunk's
            // worth, close it up so the buffer stays near the message's size.
            let gap = pos - (2 + len);
            if gap > MAX_CHUNK {
                let from = self.r + pos;
                self.buf.copy_within(from..self.w, self.r + 2 + len);
                self.w -= gap;
                pos -= gap;
            }
        }
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}

/// Starts a message in `out`: room for its first chunk's header.
#[inline]
pub(crate) fn begin(out: &mut Vec<u8>) -> usize {
    let at = out.len();
    out.extend_from_slice(&[0, 0]);
    at
}

/// Ends the message begun at `at`: fills in its chunk headers, splitting a
/// body over 64 KiB into chunks, and adds the empty chunk that ends it.
pub(crate) fn end(out: &mut Vec<u8>, at: usize) {
    let body = out.len() - at - 2;
    if body <= MAX_CHUNK {
        if let Some(h) = out.get_mut(at..at + 2) {
            h.copy_from_slice(&(body as u16).to_be_bytes());
        }
        out.extend_from_slice(&[0, 0]);
        return;
    }
    // Chunk k's body moves right by 2k for the headers before it; move the
    // last first so nothing is overwritten.
    let chunks = body.div_ceil(MAX_CHUNK);
    out.resize(out.len() + 2 * (chunks - 1), 0);
    for k in (0..chunks).rev() {
        let from = at + 2 + k * MAX_CHUNK;
        let n = MAX_CHUNK.min(body - k * MAX_CHUNK);
        let to = at + k * (MAX_CHUNK + 2) + 2;
        out.copy_within(from..from + n, to);
        if let Some(h) = out.get_mut(to - 2..to) {
            h.copy_from_slice(&(n as u16).to_be_bytes());
        }
    }
    out.extend_from_slice(&[0, 0]);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Undoes `end`: the bodies of the chunks, joined.
    fn dechunk(mut b: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let n = u16::from_be_bytes([b[0], b[1]]) as usize;
            if n == 0 {
                assert_eq!(b.len(), 2);
                return out;
            }
            out.extend_from_slice(&b[2..2 + n]);
            b = &b[2 + n..];
        }
    }

    #[test]
    fn chunks() {
        for size in [1, MAX_CHUNK - 1, MAX_CHUNK, MAX_CHUNK + 1, 3 * MAX_CHUNK + 7] {
            let body: Vec<u8> = (0..size).map(|i| i as u8).collect();
            let mut out = vec![9, 9];
            let at = begin(&mut out);
            out.extend_from_slice(&body);
            end(&mut out, at);
            assert_eq!(&out[..2], &[9, 9]);
            assert_eq!(dechunk(&out[2..]), body, "{size}");
        }
    }
}
