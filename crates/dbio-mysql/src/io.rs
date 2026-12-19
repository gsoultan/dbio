//! The socket, its two buffers, and MySQL's packet framing.
//!
//! A packet is a three-byte little-endian length, a sequence number, and the
//! payload. A payload of 16 MiB - 1 or more is split into parts of that size,
//! ended by a shorter part, possibly empty; [`Io::read_packet`] joins them in
//! place in the read buffer, so a caller always sees one contiguous payload.

use crate::error::{Error, Result};
use dbio_core::transport::{self, Transport};

pub(crate) use dbio_core::stream::Stream;

/// The largest payload of one packet part.
pub(crate) const MAX_PART: usize = 0xFF_FFFF;
const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for one large packet is shrunk back once it is
/// empty, so one huge value does not pin its memory for the life of a
/// pooled connection.
const BUF_KEEP: usize = 1024 * 1024;
/// The largest payload accepted from the server, before and after login:
/// `max_allowed_packet` cannot exceed 1 GiB.
const MAX_PAYLOAD: usize = 1 << 30;
const MAX_LOGIN_PAYLOAD: usize = 1 << 16;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    rbuf: Vec<u8>,
    rpos: usize,
    rend: usize,
    pub(crate) wbuf: Vec<u8>,
    /// The sequence number the next packet read must carry.
    pub(crate) seq: u8,
    max_payload: usize,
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
            seq: 0,
            max_payload: MAX_LOGIN_PAYLOAD,
            interrupted: false,
        }
    }

    pub(crate) fn logged_in(&mut self) {
        self.max_payload = MAX_PAYLOAD;
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.rpos < self.rend
    }

    /// Starts a packet in the write buffer, returning where its header is.
    #[inline(always)]
    pub(crate) fn begin(&mut self) -> usize {
        let at = self.wbuf.len();
        self.wbuf.extend_from_slice(&[0, 0, 0, 0]);
        at
    }

    /// Ends the packet begun at `at`, giving it sequence number `seq`, and
    /// expects the reply to carry the next one. A payload too large for one
    /// part is split.
    #[inline(always)]
    pub(crate) fn finish(&mut self, at: usize, seq: u8) {
        let len = self.wbuf.len() - at - 4;
        if len >= MAX_PART {
            return self.split(at, seq);
        }
        if let Some(h) = self.wbuf.get_mut(at..at + 4) {
            h.copy_from_slice(&[len as u8, (len >> 8) as u8, (len >> 16) as u8, seq]);
        }
        self.seq = seq.wrapping_add(1);
    }

    #[cold]
    fn split(&mut self, at: usize, mut seq: u8) {
        let payload = self.wbuf.split_off(at + 4);
        self.wbuf.truncate(at);
        let mut chunks = payload.chunks(MAX_PART);
        loop {
            let c = chunks.next().unwrap_or(&[]);
            let n = c.len();
            self.wbuf.extend_from_slice(&[n as u8, (n >> 8) as u8, (n >> 16) as u8, seq]);
            self.wbuf.extend_from_slice(c);
            seq = seq.wrapping_add(1);
            // A payload that is an exact multiple of the part size ends with an empty part.
            if n < MAX_PART {
                break;
            }
        }
        self.seq = seq;
    }

    /// Writes out everything buffered.
    #[inline]
    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.interrupted = false;
        self.wbuf.clear();
        if self.wbuf.capacity() > BUF_KEEP {
            self.wbuf.shrink_to(8 * 1024);
        }
        r.map_err(Error::Io)
    }

    /// The bytes `s..e` of the read buffer, as [`Io::read_packet`] gave
    /// them; empty if the range is not there.
    #[inline]
    pub(crate) fn body(&self, s: usize, e: usize) -> &[u8] {
        self.rbuf.get(s..e).unwrap_or_default()
    }

    /// Waits until a packet's header has arrived, consuming nothing: a
    /// timeout here leaves the stream where it was.
    pub(crate) async fn wait_header(&mut self) -> Result<()> {
        if self.rend - self.rpos >= 4 {
            return Ok(());
        }
        self.fill(4).await
    }

    /// The next packet's payload, as where it sits in [`Io::buf`]. It stays
    /// there until the next call.
    #[inline]
    pub(crate) async fn read_packet(&mut self) -> Result<(usize, usize)> {
        loop {
            let avail = self.rend - self.rpos;
            if let Some(&[a, b, c, seq]) = self.rbuf.get(self.rpos..self.rpos + 4).filter(|_| avail >= 4) {
                let len = a as usize | (b as usize) << 8 | (c as usize) << 16;
                if seq != self.seq {
                    return Err(Error::Protocol("packet out of sequence"));
                }
                if len == MAX_PART {
                    return self.read_parts().await;
                }
                if len > self.max_payload {
                    return Err(Error::Protocol("packet larger than allowed"));
                }
                if avail >= 4 + len {
                    self.seq = self.seq.wrapping_add(1);
                    let start = self.rpos + 4;
                    self.rpos = start + len;
                    return Ok((start, self.rpos));
                }
                self.fill(4 + len).await?;
            } else {
                self.fill(4).await?;
            }
        }
    }

    /// Reads a payload split into parts, dropping each later part's header
    /// so that the payload lies whole after the first.
    async fn read_parts(&mut self) -> Result<(usize, usize)> {
        let mut total = 0usize;
        let mut header = 0usize;
        loop {
            self.fill(header + 4).await?;
            let h = self.rpos + header;
            let Some(&[a, b, c, seq]) = self.rbuf.get(h..h + 4) else {
                return Err(Error::Protocol("packet header missing"));
            };
            let len = a as usize | (b as usize) << 8 | (c as usize) << 16;
            if seq != self.seq {
                return Err(Error::Protocol("packet out of sequence"));
            }
            self.seq = self.seq.wrapping_add(1);
            if header != 0 {
                self.rbuf.copy_within(h + 4..self.rend, h);
                self.rend -= 4;
            }
            total += len;
            if total > self.max_payload {
                return Err(Error::Protocol("packet larger than allowed"));
            }
            self.fill(4 + total).await?;
            header = 4 + total;
            if len < MAX_PART {
                break;
            }
        }
        let start = self.rpos + 4;
        self.rpos = start + total;
        Ok((start, self.rpos))
    }

    /// Reads until at least `need` bytes are buffered from `rpos`.
    async fn fill(&mut self, need: usize) -> Result<()> {
        if self.rpos == self.rend {
            self.rpos = 0;
            self.rend = 0;
            if self.rbuf.len() > BUF_KEEP && need <= READ_BUF {
                self.rbuf.truncate(READ_BUF);
                self.rbuf.shrink_to_fit();
            }
        }
        if self.rbuf.len() - self.rpos < need {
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
