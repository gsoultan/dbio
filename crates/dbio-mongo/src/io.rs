//! The socket and its buffers.
//!
//! A reply is read whole into `buf`, `buf[..msg]`, and served from there in
//! place until the next one is read. Bytes read past it, such as a second
//! reply that came in the same read, stay behind it.

use crate::config::Compressor;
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
    /// The compression requests go in, once agreed.
    pub(crate) compressor: Option<Compressor>,
    /// Where messages are compressed and replies inflated, swapped with
    /// `buf` once a reply is: both are kept, so a warm connection
    /// allocates nothing.
    zbuf: Vec<u8>,
    /// A zlib reply inflated, before it is put behind its header.
    zraw: Vec<u8>,
    /// The Snappy compressor's hash table.
    ztable: Vec<u32>,
    /// The zstd reader, kept for the next reply.
    zstd: dbio_core::zstd::Decoder,
}

/// The op code of a compressed message.
const OP_COMPRESSED: i32 = 2012;
/// A compressed message's header past the standard one: the original op
/// code, its length, the compressor.
const COMPRESSED_HEADER: usize = HEADER + 9;
/// Commands never compressed: those of the hello and the login.
const NOT_COMPRESSED: [&[u8]; 8] =
    [b"hello", b"isMaster", b"ismaster", b"saslStart", b"saslContinue", b"getnonce", b"authenticate", b"createUser"];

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
            compressor: None,
            zbuf: Vec::new(),
            zraw: Vec::new(),
            ztable: Vec::new(),
            zstd: dbio_core::zstd::Decoder::new(),
        }
    }

    /// Whether bytes past the reply being served have been read: a server
    /// that sent what nobody asked for.
    pub(crate) fn has_buffered(&self) -> bool {
        self.w > self.msg
    }

    /// Sends `wbuf`, compressed if a compression is agreed. `wbuf` is
    /// kept as it is, for a retry; the next request clears it.
    pub(crate) async fn send(&mut self) -> Result<()> {
        let compressed = match self.compressor {
            Some(c) => {
                self.compress(c)?;
                true
            }
            None => false,
        };
        self.interrupted = true;
        let out = if compressed { &self.zbuf } else { &self.wbuf };
        let r = transport::write_all(&mut self.stream, out).await;
        self.interrupted = false;
        if compressed && self.zbuf.capacity() > BUF_KEEP {
            self.zbuf = Vec::new();
        }
        r.map_err(Error::Io)
    }

    /// Writes each message of `wbuf` into `zbuf` as an OP_COMPRESSED.
    fn compress(&mut self, c: Compressor) -> Result<()> {
        self.zbuf.clear();
        let mut p = 0;
        while p < self.wbuf.len() {
            let w = &self.wbuf;
            let field =
                |at: usize| w.get(at..at + 4).and_then(|b| b.try_into().ok()).map(i32::from_le_bytes).unwrap_or(0);
            let len = usize::try_from(field(p)).map_err(|_| Error::Protocol("a request of a negative length"))?;
            let msg = w.get(p..p + len).ok_or(Error::Protocol("a request longer than its buffer"))?;
            p += len;
            let body = msg.get(HEADER..).unwrap_or_default();
            // The command's name: the first key of the body document, after
            // the flags, the section kind, the length and the type.
            let name = body.get(10..).and_then(|b| b.split(|&x| x == 0).next()).unwrap_or_default();
            if NOT_COMPRESSED.contains(&name) {
                self.zbuf.extend_from_slice(msg);
                continue;
            }
            let start = self.zbuf.len();
            self.zbuf.extend_from_slice(&[0; 4]);
            self.zbuf.extend_from_slice(msg.get(4..8).unwrap_or(&[0; 4]));
            self.zbuf.extend_from_slice(&0i32.to_le_bytes());
            self.zbuf.extend_from_slice(&OP_COMPRESSED.to_le_bytes());
            self.zbuf.extend_from_slice(msg.get(12..16).unwrap_or(&[0; 4]));
            self.zbuf.extend_from_slice(&(body.len() as i32).to_le_bytes());
            self.zbuf.push(c.id());
            match c {
                Compressor::Snappy => dbio_core::snappy::compress(body, &mut self.zbuf, &mut self.ztable),
                Compressor::Zlib => dbio_core::zlib::store(body, &mut self.zbuf),
                Compressor::Zstd => dbio_core::zstd::store(body, &mut self.zbuf),
            }
            let n = (self.zbuf.len() - start) as u32;
            if let Some(l) = self.zbuf.get_mut(start..start + 4) {
                l.copy_from_slice(&n.to_le_bytes());
            }
        }
        Ok(())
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
        let op = self.buf.get(12..16).and_then(|b| b.try_into().ok()).map(i32::from_le_bytes).unwrap_or(0);
        if op == OP_COMPRESSED {
            return self.inflate(len);
        }
        Ok(len)
    }

    /// Replaces the compressed reply at `buf[..len]` with the message it
    /// holds, the bytes read past it kept behind; returns its length.
    #[cold]
    fn inflate(&mut self, len: usize) -> Result<usize> {
        if self.compressor.is_none() {
            return Err(Error::Protocol("a compressed reply, though no compression was agreed"));
        }
        let b = self.buf.get(..len).unwrap_or_default();
        let field = |at: usize| b.get(at..at + 4).and_then(|x| x.try_into().ok()).map(i32::from_le_bytes).unwrap_or(0);
        let original = field(16);
        let size =
            usize::try_from(field(20)).map_err(|_| Error::Protocol("a compressed reply of a negative length"))?;
        if size < 5 || size > self.max_msg.saturating_sub(HEADER) {
            return Err(Error::Protocol("a compressed reply whose length is out of bounds"));
        }
        let id = b.get(24).copied().unwrap_or(0);
        let data = b.get(COMPRESSED_HEADER..).unwrap_or_default();
        self.zbuf.clear();
        self.zbuf.extend_from_slice(&((HEADER + size) as i32).to_le_bytes());
        self.zbuf.extend_from_slice(b.get(4..12).unwrap_or(&[0; 8]));
        self.zbuf.extend_from_slice(&original.to_le_bytes());
        match id {
            0 => {
                if data.len() != size {
                    return Err(Error::Protocol("a compressed reply whose length is not its own"));
                }
                self.zbuf.extend_from_slice(data);
            }
            1 => dbio_core::snappy::decompress(data, size, &mut self.zbuf)
                .map_err(|_| Error::Protocol("a corrupt snappy reply"))?,
            2 => {
                dbio_core::zlib::inflate(data, size, &mut self.zraw)
                    .map_err(|_| Error::Protocol("a corrupt zlib reply"))?;
                self.zbuf.extend_from_slice(&self.zraw);
                if self.zraw.capacity() > BUF_KEEP {
                    self.zraw = Vec::new();
                }
            }
            3 => {
                self.zstd.decompress(data, size, &mut self.zbuf).map_err(|_| Error::Protocol("a corrupt zstd reply"))?
            }
            _ => return Err(Error::Protocol("a reply in a compression that was not agreed")),
        }
        let n = self.zbuf.len();
        // What was read past the reply moves with it.
        self.zbuf.extend_from_slice(self.buf.get(len..self.w).unwrap_or_default());
        let w = self.zbuf.len();
        if self.zbuf.len() < READ_BUF {
            self.zbuf.resize(READ_BUF, 0);
        }
        std::mem::swap(&mut self.buf, &mut self.zbuf);
        self.w = w;
        self.msg = n;
        Ok(n)
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}
