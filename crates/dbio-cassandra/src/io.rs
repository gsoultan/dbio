//! The socket and its buffers.
//!
//! A frame is read whole into `buf`, `buf[..frame]`, and served from there
//! in place until the next one is read. Bytes read past it, such as a
//! second frame that came in the same read, stay behind it.

use crate::error::{Error, Result};
use crate::proto::HEADER;
use crate::segment::{self, HEAD_LZ4, HEAD_PLAIN, PAYLOAD_MAX, TRAILER};
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::io;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large frame is shrunk back once it is
/// served, so one huge result does not pin its memory for the life of a
/// pooled connection. Ordinary pages, up to a few megabytes, stay.
pub(crate) const BUF_KEEP: usize = 16 << 20;

/// A frame's header.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Header {
    pub(crate) flags: u8,
    pub(crate) stream: i16,
    pub(crate) opcode: u8,
    /// The body's length; it lies at `buf[HEADER..HEADER + len]`.
    pub(crate) len: usize,
}

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    pub(crate) buf: Vec<u8>,
    /// Bytes in `buf`.
    w: usize,
    /// The length of the frame being served, at `buf[..frame]`.
    frame: usize,
    /// The request being written.
    pub(crate) wbuf: Vec<u8>,
    /// The largest frame taken.
    pub(crate) max_frame: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// The protocol version frames carry.
    pub(crate) version: u8,
    /// v5's segments, once STARTUP is answered: `Some(lz4)`.
    pub(crate) framed: Option<bool>,
    /// Segments as read off the socket, `raw[rr..rw]` not yet decoded.
    raw: Vec<u8>,
    rr: usize,
    rw: usize,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, max_frame: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            w: 0,
            frame: 0,
            wbuf: Vec::with_capacity(4096),
            max_frame,
            interrupted: false,
            version: 4,
            framed: None,
            raw: Vec::new(),
            rr: 0,
            rw: 0,
        }
    }

    /// Whether bytes past the frame being served have been read: a server
    /// that sent what nobody asked for.
    pub(crate) fn has_buffered(&self) -> bool {
        self.w > self.frame || self.rw > self.rr
    }

    /// Sends `bytes` whole.
    pub(crate) async fn send(stream: &mut S, interrupted: &mut bool, bytes: &[u8]) -> Result<()> {
        *interrupted = true;
        let r = transport::write_all(stream, bytes).await;
        *interrupted = false;
        r.map_err(Error::Io)
    }

    /// Lets go of the frame being served.
    fn consume(&mut self) {
        if self.frame > 0 {
            if self.w > self.frame {
                self.buf.copy_within(self.frame..self.w, 0);
            }
            self.w -= self.frame;
            self.frame = 0;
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
        if let Some(lz4) = self.framed {
            self.interrupted = true;
            while self.w < n {
                self.segment(lz4).await?;
            }
            self.interrupted = false;
            return Ok(());
        }
        if self.buf.len() < n {
            // Grows to what the header says only once it is checked
            // against the limit, and at least doubles.
            self.buf.resize(n.max(self.buf.len().saturating_mul(2)).min(self.max_frame + HEADER).max(n), 0);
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

    /// Reads until `raw[rr..]` holds at least `n` bytes.
    async fn fill_raw(&mut self, n: usize) -> Result<()> {
        if self.rw - self.rr >= n {
            return Ok(());
        }
        if self.rr > 0 {
            self.raw.copy_within(self.rr..self.rw, 0);
            self.rw -= self.rr;
            self.rr = 0;
        }
        if self.raw.len() < n {
            self.raw.resize(n.max(READ_BUF), 0);
        }
        while self.rw < n {
            let room = self.raw.get_mut(self.rw..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => self.rw += k,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        Ok(())
    }

    /// Reads one segment and appends its payload, decoded, to `buf`.
    async fn segment(&mut self, lz4: bool) -> Result<()> {
        const BAD: Error = Error::Protocol("a malformed segment");
        let hl = if lz4 { HEAD_LZ4 } else { HEAD_PLAIN };
        self.fill_raw(hl).await?;
        let head = self.raw.get(self.rr..self.rw).unwrap_or_default();
        let h = segment::read_head(head, lz4).ok_or(Error::Protocol("a segment header whose CRC is wrong"))?;
        let total = hl + h.len + TRAILER;
        self.fill_raw(total).await?;
        let seg = self.raw.get(self.rr..self.rr + total).ok_or(BAD)?;
        let (payload, crc) = seg.get(hl..).ok_or(BAD)?.split_at(h.len);
        if segment::payload_crc(payload) != u32::from_le_bytes(crc.try_into().map_err(|_| BAD)?) {
            return Err(Error::Protocol("a segment whose CRC is wrong"));
        }
        let n = if h.ulen == 0 { h.len } else { h.ulen };
        // An LZ4 block grows at most 255 times as it decodes.
        if h.ulen > 255 * h.len + 16 {
            return Err(BAD);
        }
        let end = self.w + n;
        if end > self.max_frame + HEADER + PAYLOAD_MAX {
            return Err(Error::Protocol("a frame larger than the limit"));
        }
        if self.buf.len() < end {
            self.buf.resize(end.max(self.buf.len().saturating_mul(2)).min(self.max_frame + HEADER + PAYLOAD_MAX), 0);
        }
        let dst = self.buf.get_mut(self.w..end).ok_or(BAD)?;
        if h.ulen == 0 {
            dst.copy_from_slice(payload);
        } else {
            crate::lz4::decode(dst, payload).map_err(|()| BAD)?;
        }
        self.w = end;
        self.rr += total;
        if self.rr == self.rw {
            self.rr = 0;
            self.rw = 0;
            if self.raw.len() > 2 * READ_BUF + PAYLOAD_MAX {
                self.raw.truncate(READ_BUF);
                self.raw.shrink_to_fit();
            }
        }
        Ok(())
    }

    /// Reads the next frame whole, after letting go of the one before.
    pub(crate) async fn read_frame(&mut self) -> Result<Header> {
        self.consume();
        self.fill(HEADER).await?;
        let Some(&[version, flags, s0, s1, opcode, l0, l1, l2, l3]) = self.buf.get(..HEADER) else {
            return Err(Error::Protocol("a short frame header"));
        };
        if version != self.version | 0x80 {
            return Err(Error::Protocol("a frame of another protocol version"));
        }
        let len = u32::from_be_bytes([l0, l1, l2, l3]) as usize;
        if len > self.max_frame {
            return Err(Error::Protocol("a frame larger than the limit"));
        }
        self.fill(HEADER + len).await?;
        self.frame = HEADER + len;
        Ok(Header { flags, stream: i16::from_be_bytes([s0, s1]), opcode, len })
    }

    /// The body of the frame being served.
    #[inline]
    pub(crate) fn body(&self) -> &[u8] {
        self.buf.get(HEADER..self.frame).unwrap_or_default()
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}
