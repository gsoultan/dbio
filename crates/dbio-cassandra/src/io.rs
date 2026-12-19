//! The socket and its buffers.
//!
//! A frame is read whole into `buf`, `buf[..frame]`, and served from there
//! in place until the next one is read. Bytes read past it, such as a
//! second frame that came in the same read, stay behind it.

use crate::error::{Error, Result};
use crate::proto::{HEADER, VERSION};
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
        }
    }

    /// Whether bytes past the frame being served have been read: a server
    /// that sent what nobody asked for.
    pub(crate) fn has_buffered(&self) -> bool {
        self.w > self.frame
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

    /// Reads the next frame whole, after letting go of the one before.
    pub(crate) async fn read_frame(&mut self) -> Result<Header> {
        self.consume();
        self.fill(HEADER).await?;
        let Some(&[version, flags, s0, s1, opcode, l0, l1, l2, l3]) = self.buf.get(..HEADER) else {
            return Err(Error::Protocol("a short frame header"));
        };
        if version != VERSION | 0x80 {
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
