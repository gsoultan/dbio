//! The socket and its two buffers.

use crate::error::{Error, Result};
use crate::resp::{Scan, Step};
use dbio_core::transport::{self, Transport};

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A write buffer grown past this, by a large pipeline, is shrunk back once
/// written, so one burst does not pin its memory for the life of a pooled
/// connection.
const WBUF_KEEP: usize = 1024 * 1024;
/// A read buffer grown for a large reply is shrunk back after this many
/// small replies in a row: shrinking at once would allocate again on every
/// large value read in a loop.
const SHRINK_AFTER: u32 = 64;
/// The largest reply before login.
pub(crate) const MAX_LOGIN_REPLY: usize = 64 * 1024;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    rbuf: Vec<u8>,
    rpos: usize,
    rend: usize,
    pub(crate) wbuf: Vec<u8>,
    pub(crate) max_reply: usize,
    small: u32,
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
            max_reply: MAX_LOGIN_REPLY,
            small: 0,
            interrupted: false,
        }
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.rpos < self.rend
    }

    /// The bytes `s..e` of the read buffer, as [`Io::read_reply`] gave them.
    #[inline]
    pub(crate) fn body(&self, s: usize, e: usize) -> &[u8] {
        self.rbuf.get(s..e).unwrap_or_default()
    }

    /// Writes out everything buffered.
    #[inline]
    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.done_writing();
        r.map_err(Error::Io)
    }

    /// Writes out the buffer with the large arguments left out of it, each
    /// after `wbuf[..at]`.
    pub(crate) async fn flush_with(&mut self, big: &[(usize, &[u8])]) -> Result<()> {
        self.interrupted = true;
        let mut from = 0;
        let mut r = Ok(());
        for &(at, b) in big {
            let head = self.wbuf.get(from..at).unwrap_or_default();
            r = transport::write_all(&mut self.stream, head).await;
            if r.is_ok() {
                r = transport::write_all(&mut self.stream, b).await;
            }
            if r.is_err() {
                break;
            }
            from = at;
        }
        if r.is_ok() {
            r = transport::write_all(&mut self.stream, self.wbuf.get(from..).unwrap_or_default()).await;
        }
        self.done_writing();
        r.map_err(Error::Io)
    }

    #[inline]
    fn done_writing(&mut self) {
        self.interrupted = false;
        self.wbuf.clear();
        if self.wbuf.capacity() > WBUF_KEEP {
            self.wbuf.shrink_to(8 * 1024);
        }
    }

    /// Reads the next whole reply, returning where it lies in the read
    /// buffer. It stays there until the next read.
    #[inline]
    pub(crate) async fn read_reply(&mut self) -> Result<(usize, usize)> {
        let mut scan = Scan::new();
        loop {
            let avail = self.rbuf.get(self.rpos..self.rend).unwrap_or_default();
            match scan.run(avail, self.max_reply)? {
                Step::Done(n) => return Ok(self.taken(n)),
                Step::More(need) => self.fill(need).await?,
            }
        }
    }

    /// The next reply if all of it is buffered already: never waits.
    #[cfg(feature = "kinetio")]
    #[inline]
    pub(crate) fn buffered_reply(&mut self) -> Result<Option<(usize, usize)>> {
        if !self.has_buffered() {
            return Ok(None);
        }
        let avail = self.rbuf.get(self.rpos..self.rend).unwrap_or_default();
        match Scan::new().run(avail, self.max_reply)? {
            Step::Done(n) => Ok(Some(self.taken(n))),
            Step::More(_) => Ok(None),
        }
    }

    /// Steps past a whole reply of `n` bytes, returning where it lies.
    #[inline]
    fn taken(&mut self, n: usize) -> (usize, usize) {
        let start = self.rpos;
        self.rpos += n;
        if n <= READ_BUF {
            self.small = self.small.saturating_add(1);
        } else {
            self.small = 0;
        }
        (start, start + n)
    }

    /// Reads until at least `need` bytes are buffered from `rpos`, growing
    /// the buffer as bytes arrive, never to what a reply claims at once.
    async fn fill(&mut self, need: usize) -> Result<()> {
        if self.rpos == self.rend {
            self.rpos = 0;
            self.rend = 0;
            if self.rbuf.len() > READ_BUF && self.small >= SHRINK_AFTER && need <= READ_BUF {
                self.rbuf.truncate(READ_BUF);
                self.rbuf.shrink_to_fit();
                self.small = 0;
            }
        } else if self.rpos > 0 && self.rbuf.len() - self.rpos < need {
            // Move what is left of the buffer to its start.
            self.rbuf.copy_within(self.rpos..self.rend, 0);
            self.rend -= self.rpos;
            self.rpos = 0;
        }
        while self.rend - self.rpos < need {
            if self.rend == self.rbuf.len() {
                // At most double: the buffer grows with the bytes that have
                // arrived, never to a length a server only claims. At least
                // by a read's worth, so a reply that ends just past the
                // buffer does not grow it a few bytes at a time.
                let len = self.rbuf.len();
                let to = (self.rpos + need).max(len + READ_BUF).min(len * 2).max(len + 1);
                self.rbuf.resize(to, 0);
            }
            let free = self.rbuf.get_mut(self.rend..).unwrap_or_default();
            self.interrupted = true;
            let n = transport::read(&mut self.stream, free).await;
            self.interrupted = false;
            match n {
                Ok(0) => return Err(Error::Io(std::io::ErrorKind::UnexpectedEof.into())),
                Ok(n) => self.rend += n,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        Ok(())
    }

    /// Reads whatever has arrived without waiting: whether anything is
    /// now buffered.
    pub(crate) fn poll_arrived(&mut self) -> Result<bool>
    where
        S: dbio_core::connect::Connect,
    {
        if self.rpos < self.rend {
            return Ok(true);
        }
        self.rpos = 0;
        self.rend = 0;
        if self.rbuf.is_empty() {
            self.rbuf.resize(READ_BUF, 0);
        }
        match self.stream.try_read(&mut self.rbuf) {
            Ok(0) => Err(Error::Io(std::io::ErrorKind::UnexpectedEof.into())),
            Ok(n) => {
                self.rend = n;
                Ok(true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(false),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => Ok(false),
            Err(e) => Err(Error::Io(e)),
        }
    }

    /// Whether a read that failed with `e` only timed out, having consumed
    /// nothing: the bytes of a reply read so far stay in the buffer.
    pub(crate) fn is_timeout(e: &Error) -> bool {
        matches!(e, Error::Io(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut))
    }
}
