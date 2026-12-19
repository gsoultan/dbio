//! The socket and its buffers.
//!
//! A reply is read whole into `buf`, `buf[..msg]`, and served from there in
//! place until the next one is read. Bytes read past it, such as a second
//! reply that came in the same read, stay behind it.

use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::io;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large reply is shrunk back once it is
/// served, so one huge result does not pin its memory for the life of a
/// pooled connection. Ordinary replies, up to a few megabytes, stay.
pub(crate) const BUF_KEEP: usize = 16 << 20;
/// The header every message starts with: length, request id, the id it
/// answers, op code.
pub(crate) const HEADER: usize = 16;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    pub(crate) buf: Vec<u8>,
    /// Bytes in `buf`.
    w: usize,
    /// The length of the reply being served, at `buf[..msg]`.
    msg: usize,
    /// The requests being written.
    pub(crate) wbuf: Vec<u8>,
    /// The largest reply taken.
    pub(crate) max_msg: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, max_msg: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            w: 0,
            msg: 0,
            wbuf: Vec::with_capacity(4096),
            max_msg,
            interrupted: false,
        }
    }

    /// Whether bytes past the reply being served have been read: a server
    /// that sent what nobody asked for.
    pub(crate) fn has_buffered(&self) -> bool {
        self.w > self.msg
    }

    /// Sends `wbuf`.
    pub(crate) async fn send(&mut self) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.interrupted = false;
        self.wbuf.clear();
        if self.wbuf.capacity() > BUF_KEEP {
            self.wbuf.shrink_to(4096);
        }
        r.map_err(Error::Io)
    }

    /// Lets go of the reply being served.
    fn consume(&mut self) {
        if self.msg > 0 {
            if self.w > self.msg {
                self.buf.copy_within(self.msg..self.w, 0);
            }
            self.w -= self.msg;
            self.msg = 0;
        }
        if self.w == 0 && self.buf.len() > BUF_KEEP {
            self.buf.truncate(READ_BUF);
            self.buf.shrink_to_fit();
        }
    }

    /// Reads until `buf` holds at least `n` bytes.
    async fn fill(&mut self, n: usize) -> Result<()> {
        if self.w >= n {
            return Ok(());
        }
        if self.buf.len() < n {
            // Grows to what the header says only once it is checked
            // against the limit, and at least doubles.
            self.buf.resize(n.max(self.buf.len().saturating_mul(2)).min(self.max_msg.max(READ_BUF)), 0);
        }
        self.interrupted = true;
        while self.w < n {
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

    /// Reads the next message whole, after letting go of the one before;
    /// returns its length. It lies at `buf[..len]`.
    pub(crate) async fn read_msg(&mut self) -> Result<usize> {
        self.consume();
        self.fill(HEADER).await?;
        let len = self.buf.get(..4).and_then(|b| b.try_into().ok()).map(i32::from_le_bytes).unwrap_or(0);
        if len < HEADER as i32 + 5 || len as usize > self.max_msg {
            return Err(Error::Protocol("a message whose length is out of bounds"));
        }
        let len = len as usize;
        self.fill(len).await?;
        self.msg = len;
        Ok(len)
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}
