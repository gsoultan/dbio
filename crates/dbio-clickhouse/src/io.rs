//! The socket, its buffers, and the compressed frames blocks travel in.
//!
//! Socket bytes land in `buf`, and `buf[r..w]` is unread. While a block is
//! read, `pin` is where it began, and making room keeps everything from
//! there: a block is read whole, then its rows are served from the buffer
//! in place.
//!
//! With compression, a block comes as frames. What has been read off the
//! socket past the packet's header is moved aside into `raw`, the frames
//! are decompressed into `buf` as the block's reader asks for bytes, and
//! what is left of `raw` after the block is put back.

use crate::cityhash;
use crate::error::{Error, Result};
use crate::lz4;
use crate::proto::*;
use dbio_core::connect::Connect;
use dbio_core::transport::{self, Transport};
use std::io;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// The least room a read off the socket is given, so that a large block
/// is not read a few bytes at a time.
const MIN_READ: usize = 32 * 1024;
/// A buffer grown past this for a large block is shrunk back once it is
/// empty, so one huge result does not pin its memory for the life of a
/// pooled connection. Ordinary blocks, up to a few megabytes, stay.
pub(crate) const BUF_KEEP: usize = 16 << 20;
const NO_PIN: usize = usize::MAX;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    pub(crate) buf: Vec<u8>,
    pub(crate) r: usize,
    pub(crate) w: usize,
    /// Where the block being read or served began, or `NO_PIN`.
    pub(crate) pin: usize,
    raw: Vec<u8>,
    rr: usize,
    rw: usize,
    /// Reading a compressed block: `fill` decompresses frames.
    frames: bool,
    /// The request being written.
    pub(crate) wbuf: Vec<u8>,
    /// Scratch for compressing.
    zbuf: Vec<u8>,
    table: Vec<u32>,
    /// ZSTD frames' decoder, made on the first, and what it decodes to.
    zstd: Option<Box<dbio_core::zstd::Decoder>>,
    zout: Vec<u8>,
    max_block: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
}

impl<S: Transport> Io<S> {
    pub(crate) fn new(stream: S, max_block: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            r: 0,
            w: 0,
            pin: NO_PIN,
            raw: Vec::new(),
            rr: 0,
            rw: 0,
            frames: false,
            wbuf: Vec::with_capacity(4096),
            zbuf: Vec::new(),
            table: Vec::new(),
            zstd: None,
            zout: Vec::new(),
            max_block,
            interrupted: false,
        }
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.r < self.w || self.rr < self.rw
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

    /// Compresses `wbuf[from..]`, a block's body, into frames in its place.
    pub(crate) fn compress_from(&mut self, from: usize) {
        if self.table.len() != lz4::TABLE {
            self.table.resize(lz4::TABLE, 0);
        }
        self.zbuf.clear();
        self.zbuf.extend_from_slice(self.wbuf.get(from..).unwrap_or_default());
        self.wbuf.truncate(from);
        for chunk in self.zbuf.chunks(MAX_FRAME) {
            let start = self.wbuf.len();
            self.wbuf.resize(start + FRAME_CHECKSUM + FRAME_HEADER, 0);
            lz4::encode(&mut self.wbuf, chunk, &mut self.table);
            let size = self.wbuf.len() - start - FRAME_CHECKSUM;
            let mut header = [METHOD_LZ4, 0, 0, 0, 0, 0, 0, 0, 0];
            let (a, b) = header.split_at_mut(5);
            if let Some(s) = a.get_mut(1..) {
                s.copy_from_slice(&(size as u32).to_le_bytes());
            }
            b.copy_from_slice(&(chunk.len() as u32).to_le_bytes());
            if let Some(h) = self.wbuf.get_mut(start + FRAME_CHECKSUM..start + FRAME_CHECKSUM + FRAME_HEADER) {
                h.copy_from_slice(&header);
            }
            let (lo, hi) = cityhash::hash128(self.wbuf.get(start + FRAME_CHECKSUM..).unwrap_or_default());
            let mut sum = [0u8; FRAME_CHECKSUM];
            let (a, b) = sum.split_at_mut(8);
            a.copy_from_slice(&lo.to_le_bytes());
            b.copy_from_slice(&hi.to_le_bytes());
            if let Some(h) = self.wbuf.get_mut(start..start + FRAME_CHECKSUM) {
                h.copy_from_slice(&sum);
            }
        }
        if self.zbuf.capacity() > BUF_KEEP {
            self.zbuf = Vec::new();
        }
    }

    /// Starts reading a reply: an empty buffer goes back to its start, and
    /// shrinks if a large block grew it.
    #[inline]
    pub(crate) fn start_reply(&mut self) {
        self.pin = NO_PIN;
        if self.r == self.w {
            self.r = 0;
            self.w = 0;
            if self.buf.len() > BUF_KEEP {
                self.buf.truncate(READ_BUF);
                self.buf.shrink_to_fit();
            }
            if self.raw.capacity() > BUF_KEEP && self.rr == self.rw {
                self.raw = Vec::new();
                self.rr = 0;
                self.rw = 0;
            }
        }
    }

    /// Makes room for `n` more bytes behind `w` and, reading off the socket,
    /// for at least `min_read`, keeping `buf[r..w]` and the pinned block.
    fn room(&mut self, n: usize, min_read: usize) -> Result<()> {
        let want = n.max(min_read);
        let from = self.r.min(self.pin);
        let kept = self.w - from;
        // What the buffer must hold, the kept bytes and those wanted, does
        // not depend on how far a read ran ahead of the rows (`kept + n` is
        // the same whatever the socket gave), so it grows on the first
        // reply that needs more, not on whichever read happens to fill it.
        let need = kept.saturating_add(n).saturating_add(min_read);
        if self.buf.len() - self.w >= want && self.buf.len() >= need {
            return Ok(());
        }
        if kept.saturating_add(n) > self.max_block.saturating_add(READ_BUF) {
            return Err(Error::Protocol("a block larger than the configured max_block_size"));
        }
        if from > 0 {
            self.buf.copy_within(from..self.w, 0);
            self.r -= from;
            if self.pin != NO_PIN {
                self.pin -= from;
            }
            self.w = kept;
        }
        if self.buf.len() - self.w < want || self.buf.len() < need {
            // Grows with what arrives, never to what a length field claims.
            let len = need.max(kept + want).max(self.buf.len().saturating_mul(2));
            self.buf.resize(len, 0);
        }
        Ok(())
    }

    /// Reads until `buf[r..w]` holds at least `n` bytes.
    pub(crate) async fn fill(&mut self, n: usize) -> Result<()> {
        if self.w - self.r >= n {
            return Ok(());
        }
        if self.frames {
            return self.fill_frames(n).await;
        }
        self.room(n - (self.w - self.r), MIN_READ)?;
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

    /// Starts reading a compressed block: what is unread is frames.
    pub(crate) fn begin_frames(&mut self) {
        let unread = self.w - self.r;
        if self.rr == self.rw {
            self.rr = 0;
            self.rw = 0;
        } else if self.rr > 0 {
            self.raw.copy_within(self.rr..self.rw, 0);
            self.rw -= self.rr;
            self.rr = 0;
        }
        if self.raw.len() < (self.rw + unread).max(self.buf.len()) {
            // What is unread never exceeds the read buffer, so sized to
            // it this grows only when that buffer does, never per reply.
            self.raw.resize((self.rw + unread).max(self.buf.len()).max(READ_BUF), 0);
        }
        if let (Some(dst), Some(src)) = (self.raw.get_mut(self.rw..self.rw + unread), self.buf.get(self.r..self.w)) {
            dst.copy_from_slice(src);
        }
        self.rw += unread;
        self.w = self.r;
        self.frames = true;
    }

    /// Ends a compressed block: what is left of the frames read is put
    /// back as unread bytes.
    pub(crate) fn end_frames(&mut self) -> Result<()> {
        self.frames = false;
        if self.r != self.w {
            return Err(Error::Protocol("a compressed block that ends inside a frame"));
        }
        // At most MIN_READ is left (`fill_raw` reads no further), so the
        // buffer is asked for MIN_READ whatever is left: how far the socket
        // ran ahead does not decide whether it grows.
        let rest = self.rw - self.rr;
        self.room(rest, MIN_READ.saturating_sub(rest))?;
        if let (Some(dst), Some(src)) = (self.buf.get_mut(self.w..self.w + rest), self.raw.get(self.rr..self.rw)) {
            dst.copy_from_slice(src);
        }
        self.w += rest;
        self.rr = 0;
        self.rw = 0;
        Ok(())
    }

    /// Decompresses frames into `buf` until it holds `n` unread bytes.
    async fn fill_frames(&mut self, n: usize) -> Result<()> {
        while self.w - self.r < n {
            self.fill_raw(FRAME_CHECKSUM + FRAME_HEADER).await?;
            let h = self.raw.get(self.rr..self.rw).unwrap_or_default();
            let (method, size, plain) = match h.get(FRAME_CHECKSUM..FRAME_CHECKSUM + FRAME_HEADER) {
                Some(&[m, a, b, c, d, e, f, g, i]) => {
                    (m, u32::from_le_bytes([a, b, c, d]) as usize, u32::from_le_bytes([e, f, g, i]) as usize)
                }
                _ => return Err(Error::Protocol("a compressed frame's header missing")),
            };
            if size < FRAME_HEADER || size > self.max_block + FRAME_HEADER || plain > self.max_block {
                return Err(Error::Protocol("a compressed frame of a size out of range"));
            }
            self.fill_raw(FRAME_CHECKSUM + size).await?;
            self.room(plain, 0)?;
            let frame = self.raw.get(self.rr..self.rr + FRAME_CHECKSUM + size).unwrap_or_default();
            let (sum, body) = frame.split_at(FRAME_CHECKSUM.min(frame.len()));
            let (lo, hi) = cityhash::hash128(body);
            if sum.get(..8) != Some(&lo.to_le_bytes()[..]) || sum.get(8..) != Some(&hi.to_le_bytes()[..]) {
                return Err(Error::Protocol("a compressed frame whose checksum does not match"));
            }
            let data = body.get(FRAME_HEADER..).unwrap_or_default();
            let dst =
                self.buf.get_mut(self.w..self.w + plain).ok_or_else(|| Error::Protocol("a frame out of bounds"))?;
            match method {
                METHOD_LZ4 => lz4::decode(dst, data).map_err(|_| Error::Protocol("a malformed LZ4 frame"))?,
                METHOD_NONE if data.len() == plain => dst.copy_from_slice(data),
                METHOD_NONE => return Err(Error::Protocol("an uncompressed frame of the wrong size")),
                METHOD_ZSTD => {
                    let z = self.zstd.get_or_insert_with(Default::default);
                    self.zout.clear();
                    z.decompress(data, plain, &mut self.zout).map_err(|_| Error::Protocol("a malformed ZSTD frame"))?;
                    dst.copy_from_slice(self.zout.get(..plain).unwrap_or_default());
                    if self.zout.capacity() > 4 * READ_BUF.max(self.max_block.min(1 << 22)) {
                        self.zout = Vec::new();
                    }
                }
                _ => return Err(Error::Protocol("a frame compressed with a method other than LZ4 or ZSTD")),
            }
            self.w += plain;
            self.rr += FRAME_CHECKSUM + size;
        }
        Ok(())
    }

    /// Reads off the socket until `raw[rr..rw]` holds `n` bytes.
    async fn fill_raw(&mut self, n: usize) -> Result<()> {
        if self.rw - self.rr >= n {
            return Ok(());
        }
        if self.rr > 0 {
            self.raw.copy_within(self.rr..self.rw, 0);
            self.rw -= self.rr;
            self.rr = 0;
        }
        if self.raw.len() < n + MIN_READ {
            let len = (n + MIN_READ).max(self.raw.len().saturating_mul(2)).max(READ_BUF);
            self.raw.resize(len, 0);
        }
        self.interrupted = true;
        // Reads no more than MIN_READ past what is wanted, which bounds what
        // `end_frames` puts back.
        let end = n.saturating_add(MIN_READ).min(self.raw.len());
        while self.rw < n {
            let room = self.raw.get_mut(self.rw..end).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => self.rw += k,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        self.interrupted = false;
        Ok(())
    }

    // ---- primitives ---------------------------------------------------------

    #[inline]
    pub(crate) async fn uvarint(&mut self) -> Result<u64> {
        loop {
            match uvarint(self.buf.get(self.r..self.w).unwrap_or_default()) {
                Some(Ok((v, n))) => {
                    self.r += n;
                    return Ok(v);
                }
                Some(Err(())) => return Err(Error::Protocol("a malformed varint")),
                None => self.fill(self.w - self.r + 1).await?,
            }
        }
    }

    /// A uvarint that counts something, at most `limit`.
    #[inline]
    pub(crate) async fn count(&mut self, limit: usize) -> Result<usize> {
        let v = self.uvarint().await?;
        if v > limit as u64 {
            return Err(Error::Protocol("a count out of bounds"));
        }
        Ok(v as usize)
    }

    /// Takes `n` bytes, returning where they start in `buf`; valid until
    /// the next read.
    #[inline]
    pub(crate) async fn take(&mut self, n: usize) -> Result<usize> {
        self.fill(n).await?;
        let at = self.r;
        self.r += n;
        Ok(at)
    }

    #[inline]
    pub(crate) async fn u8(&mut self) -> Result<u8> {
        let at = self.take(1).await?;
        Ok(self.buf.get(at).copied().unwrap_or(0))
    }

    #[inline]
    pub(crate) async fn u32(&mut self) -> Result<u32> {
        let at = self.take(4).await?;
        match self.buf.get(at..at + 4) {
            Some(&[a, b, c, d]) => Ok(u32::from_le_bytes([a, b, c, d])),
            _ => Err(Error::Protocol("a short read")),
        }
    }

    /// A string: where its bytes lie in `buf`, valid until the next read.
    #[inline]
    pub(crate) async fn string(&mut self) -> Result<(usize, usize)> {
        let n = self.count(self.max_block).await?;
        let at = self.take(n).await?;
        Ok((at, n))
    }

    /// A string, copied into `out`.
    pub(crate) async fn string_into(&mut self, out: &mut String) -> Result<()> {
        let (at, n) = self.string().await?;
        out.clear();
        out.push_str(&String::from_utf8_lossy(self.buf.get(at..at + n).unwrap_or_default()));
        Ok(())
    }

    #[inline]
    pub(crate) async fn skip_string(&mut self) -> Result<()> {
        self.string().await.map(drop)
    }

    #[inline(always)]
    pub(crate) fn slice(&self, at: usize, n: usize) -> &[u8] {
        self.buf.get(at..at + n).unwrap_or_default()
    }

    /// Pins the block starting at `r`.
    #[inline(always)]
    pub(crate) fn pin_here(&mut self) {
        self.pin = self.r;
    }
}

impl<S: Connect> Io<S> {
    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}
