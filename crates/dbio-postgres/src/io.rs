//! The socket and its two buffers.

use crate::error::{Error, Result};
use dbio_core::transport::{self, Transport};

pub(crate) use dbio_core::stream::Stream;

/// The read buffer's size. A DataRow of a typical OLTP row is well under a
/// kilobyte, so one read takes in hundreds of rows.
const READ_BUF: usize = 64 * 1024;
/// A read buffer grown past this for one large message is shrunk back once
/// it is empty, so one huge value does not pin its memory for the life of
/// a pooled connection.
const READ_BUF_KEEP: usize = 1024 * 1024;
/// The largest message accepted from the server, before and after login. A
/// length beyond it is a broken or hostile peer, and allocating for it is
/// what it would want.
const MAX_MESSAGE: usize = 1 << 30;
const MAX_LOGIN_MESSAGE: usize = 1 << 20;

/// The socket, the bytes waiting to be written and the bytes read but not
/// yet consumed.
pub(crate) struct Io<S> {
    pub(crate) stream: S,
    rbuf: Vec<u8>,
    rpos: usize,
    rend: usize,
    pub(crate) wbuf: Vec<u8>,
    max_message: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
}

impl<S: Transport> Io<S> {
    pub(crate) fn new(stream: S) -> Self {
        Self {
            stream,
            rbuf: vec![0; READ_BUF],
            rpos: 0,
            rend: 0,
            wbuf: Vec::with_capacity(8 * 1024),
            max_message: MAX_LOGIN_MESSAGE,
            interrupted: false,
        }
    }

    pub(crate) fn logged_in(&mut self) {
        self.max_message = MAX_MESSAGE;
    }

    /// Writes out everything buffered.
    #[inline]
    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.interrupted = false;
        self.wbuf.clear();
        if self.wbuf.capacity() > READ_BUF_KEEP {
            self.wbuf.shrink_to(8 * 1024);
        }
        r.map_err(Error::Io)
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.rpos < self.rend
    }

    /// The next message: its tag and where its body sits in [`Io::buf`]. The
    /// body stays there until the next call.
    #[inline]
    pub(crate) async fn read_msg(&mut self) -> Result<(u8, usize, usize)> {
        loop {
            let avail = self.rend - self.rpos;
            if let Some(&[tag, a, b, c, d]) = self.rbuf.get(self.rpos..self.rpos + 5).filter(|_| avail >= 5) {
                let len = i32::from_be_bytes([a, b, c, d]);
                if len < 4 || len as usize > self.max_message {
                    return Err(Error::Protocol("message length out of range"));
                }
                let total = 1 + len as usize;
                if avail >= total {
                    let start = self.rpos + 5;
                    self.rpos += total;
                    return Ok((tag, start, self.rpos));
                }
                self.fill(total).await?;
            } else {
                self.fill(5).await?;
            }
        }
    }

    /// The bytes `s..e` of the read buffer, as [`Io::read_msg`] gave them;
    /// empty if the range is not there, so a stale range reads as nothing.
    #[inline]
    pub(crate) fn body(&self, s: usize, e: usize) -> &[u8] {
        self.rbuf.get(s..e).unwrap_or_default()
    }

    /// The byte at `s`, or `None` past the end.
    #[inline]
    pub(crate) fn byte(&self, s: usize) -> Option<u8> {
        self.rbuf.get(s).copied()
    }

    /// Reads until at least `need` bytes are buffered from `rpos`.
    async fn fill(&mut self, need: usize) -> Result<()> {
        if self.rpos == self.rend {
            self.rpos = 0;
            self.rend = 0;
            if self.rbuf.len() > READ_BUF_KEEP && need <= READ_BUF {
                self.rbuf.truncate(READ_BUF);
                self.rbuf.shrink_to_fit();
            }
        }
        if self.rbuf.len() - self.rpos < need {
            // Move what is left to the front, and grow if it still does not fit.
            self.rbuf.copy_within(self.rpos..self.rend, 0);
            self.rend -= self.rpos;
            self.rpos = 0;
        }
        self.interrupted = true;
        while self.rend - self.rpos < need {
            if self.rend == self.rbuf.len() {
                // Grow with what arrives, doubling, never straight to what a
                // length field claims: a hostile length costs nothing until
                // its bytes come.
                let want = self.rpos + need;
                let len = self.rbuf.len().saturating_mul(2).max(READ_BUF).min(want);
                self.rbuf.resize(len, 0);
            }
            match transport::read(&mut self.stream, self.rbuf.get_mut(self.rend..).unwrap_or_default()).await {
                Ok(0) => return Err(Error::Io(std::io::ErrorKind::UnexpectedEof.into())),
                Ok(n) => self.rend += n,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        self.interrupted = false;
        Ok(())
    }
}
