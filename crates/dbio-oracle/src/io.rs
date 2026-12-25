//! The socket, its buffers, and TNS's packet framing.
//!
//! A request is written as TTC bytes into `wbuf`, after room for the first
//! packet's header, and sent in data packets of at most the session data
//! unit; most fit one, which then goes out with one write and no copy.
//!
//! Reading, socket bytes land in `inb` and the data packets' payloads are
//! copied into `buf`, so a reply's messages lie contiguous whatever the
//! packets they came in. `buf[r..w]` is unread; `mark` is where the message
//! being parsed began, and making room keeps everything from it, and from
//! `keep` while the last row's values are still referred to.

use crate::error::{Error, Result};
use crate::proto::*;
use dbio_core::connect::Connect;
use dbio_core::transport::{self, Transport};
use std::io;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for one large row is shrunk back once it is
/// empty, so one huge value does not pin its memory for the life of a
/// pooled connection.
const BUF_KEEP: usize = 1024 * 1024;
/// Room left before the TTC bytes of a request: a packet header and the
/// data flags.
pub(crate) const HDR: usize = 10;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    inb: Vec<u8>,
    ir: usize,
    iw: usize,
    pub(crate) buf: Vec<u8>,
    pub(crate) r: usize,
    pub(crate) w: usize,
    pub(crate) mark: usize,
    /// Kept too when making room: where the last row's values start, while
    /// a row that repeats them may follow.
    pub(crate) keep: usize,
    /// How many bytes making room has moved the buffer's contents down by,
    /// in all: a position in `buf` plus this is where the byte lies in the
    /// stream of replies, which does not move.
    pub(crate) moved: usize,
    /// The request being written, from its first packet's header room.
    pub(crate) wbuf: Vec<u8>,
    /// `wbuf` split into packets, when it does not fit one.
    out: Vec<u8>,
    /// The session data unit: the largest packet.
    pub(crate) sdu: usize,
    /// Packet lengths take four bytes, from TNS version 315.
    pub(crate) large: bool,
    /// The largest message read whole.
    pub(crate) max_msg: usize,
    /// Counts the server's breaks: each one discards what had arrived of
    /// the reply.
    pub(crate) resets: u32,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// Native encryption and checksums, once negotiated.
    pub(crate) sec: Option<Box<crate::ano::Security>>,
}

impl<S: Transport> Io<S> {
    pub(crate) fn new(stream: S, max_msg: usize) -> Self {
        Self {
            stream,
            inb: vec![0; READ_BUF],
            ir: 0,
            iw: 0,
            buf: vec![0; READ_BUF],
            r: 0,
            w: 0,
            mark: 0,
            keep: usize::MAX,
            moved: 0,
            wbuf: Vec::with_capacity(8 * 1024),
            out: Vec::new(),
            sdu: 8192,
            large: false,
            max_msg,
            resets: 0,
            interrupted: false,
            sec: None,
        }
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.ir < self.iw || self.r < self.w
    }

    fn header(&self, typ: u8, flags: u8, len: usize) -> [u8; 8] {
        let mut h = [0u8; 8];
        if self.large {
            h[..4].copy_from_slice(&(len as u32).to_be_bytes());
        } else {
            h[..2].copy_from_slice(&(len as u16).to_be_bytes());
        }
        h[4] = typ;
        h[5] = flags;
        h
    }

    /// Writes one packet of any type, for the connect phase.
    pub(crate) async fn send_packet(&mut self, typ: u8, body: &[u8]) -> Result<()> {
        self.out.clear();
        let h = self.header(typ, 0, body.len() + 8);
        self.out.extend_from_slice(&h);
        self.out.extend_from_slice(body);
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.out).await;
        self.interrupted = false;
        r.map_err(Error::Io)
    }

    /// Starts a request in the write buffer, leaving room for its header.
    #[inline(always)]
    pub(crate) fn begin(&mut self) {
        self.wbuf.clear();
        self.wbuf.extend_from_slice(&[0; HDR]);
    }

    /// Sends the request in `wbuf` in data packets.
    pub(crate) async fn send(&mut self) -> Result<()> {
        if self.sec.is_some() {
            return self.send_sealed().await;
        }
        let max = self.sdu.saturating_sub(HDR).max(1);
        let payload = self.wbuf.len().saturating_sub(HDR);
        self.interrupted = true;
        let r = if payload <= max {
            let h = self.header(PKT_DATA, 0, payload + HDR);
            if let Some(d) = self.wbuf.get_mut(..HDR) {
                for (d, s) in d.iter_mut().zip(h.iter().chain(&[0, 0])) {
                    *d = *s;
                }
            }
            transport::write_all(&mut self.stream, &self.wbuf).await
        } else {
            self.out.clear();
            let body = self.wbuf.get(HDR..).unwrap_or_default();
            for chunk in body.chunks(max) {
                let h = self.header(PKT_DATA, 0, chunk.len() + HDR);
                self.out.extend_from_slice(&h);
                self.out.extend_from_slice(&[0, 0]);
                self.out.extend_from_slice(chunk);
            }
            let r = transport::write_all(&mut self.stream, &self.out).await;
            self.out.clear();
            if self.out.capacity() > BUF_KEEP {
                self.out.shrink_to(0);
            }
            r
        };
        self.interrupted = false;
        if self.wbuf.capacity() > BUF_KEEP {
            self.wbuf.shrink_to(8 * 1024);
        }
        r.map_err(Error::Io)
    }

    /// [`send`](Self::send) with native encryption or checksums: each
    /// packet's payload sealed on its own.
    #[cold]
    async fn send_sealed(&mut self) -> Result<()> {
        let Some(sec) = self.sec.as_deref_mut() else {
            return Err(Error::Protocol("no security negotiated"));
        };
        // A payload that fills a packet once sealed, in whole blocks.
        let room = self.sdu.saturating_sub(HDR + sec.overhead());
        let max = (room / 16 * 16).max(16);
        self.out.clear();
        let body = self.wbuf.get(HDR..).unwrap_or_default();
        let mut chunks = body.chunks(max);
        let n = chunks.len().max(1);
        for _ in 0..n {
            let chunk = chunks.next().unwrap_or_default();
            let at = self.out.len();
            self.out.extend_from_slice(&[0; HDR]);
            self.out.extend_from_slice(chunk);
            sec.seal(&mut self.out, at + HDR);
            let len = self.out.len() - at;
            let mut h = [0u8; 8];
            if self.large {
                h[..4].copy_from_slice(&(len as u32).to_be_bytes());
            } else {
                h[..2].copy_from_slice(&(len as u16).to_be_bytes());
            }
            h[4] = PKT_DATA;
            if let Some(d) = self.out.get_mut(at..at + 8) {
                d.copy_from_slice(&h);
            }
        }
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.out).await;
        self.interrupted = false;
        self.out.clear();
        if self.out.capacity() > BUF_KEEP {
            self.out.shrink_to(0);
        }
        if self.wbuf.capacity() > BUF_KEEP {
            self.wbuf.shrink_to(8 * 1024);
        }
        r.map_err(Error::Io)
    }

    /// Starts reading a reply: an empty buffer goes back to its start.
    #[inline]
    pub(crate) fn start_reply(&mut self) {
        if self.r == self.w && self.keep == usize::MAX {
            self.moved = self.moved.wrapping_add(self.r);
            self.r = 0;
            self.w = 0;
            if self.buf.len() > BUF_KEEP {
                self.buf.truncate(READ_BUF);
                self.buf.shrink_to_fit();
            }
        }
        self.mark = self.r;
    }

    /// The bytes received and not yet consumed.
    #[inline(always)]
    pub(crate) fn unread(&self) -> &[u8] {
        self.buf.get(..self.w).unwrap_or_default()
    }

    /// Reads data packets until `buf[r..w]` holds at least `n` bytes.
    /// A break from the server ends the wait early, the reply having
    /// started afresh.
    pub(crate) async fn fill(&mut self, n: usize) -> Result<()> {
        while self.w - self.r < n {
            if self.w - self.mark.min(self.r) > self.max_msg {
                return Err(Error::Protocol("a message larger than the largest allowed"));
            }
            let resets = self.resets;
            self.read_data().await?;
            if self.resets != resets {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Parses one message from `r` with `f`, reading packets while it is
    /// cut short; `r` moves past it once it parses.
    #[inline]
    pub(crate) async fn parse<T>(&mut self, big_chunks: bool, mut f: impl FnMut(&mut Rd<'_>) -> Parse<T>) -> Result<T> {
        self.mark = self.r;
        loop {
            let mut rd = Rd::new(self.unread(), self.r, big_chunks);
            match f(&mut rd) {
                Ok(v) => {
                    self.r = rd.p;
                    return Ok(v);
                }
                Err(Stop::Short(n)) => {
                    let have = self.w - self.r;
                    self.fill(have + n).await?;
                    self.mark = self.r;
                }
                Err(Stop::Bad(m)) => return Err(Error::Protocol(m)),
            }
        }
    }

    /// Reads the next packet, which must be data or a break, and appends its
    /// payload to `buf`.
    async fn read_data(&mut self) -> Result<()> {
        let (typ, s, e) = self.packet().await?;
        match typ {
            PKT_DATA => self.append_data(s, e),
            PKT_MARKER => self.reset().await,
            _ => Err(Error::Protocol("a packet that is neither data nor a marker")),
        }
    }

    fn append_data(&mut self, s: usize, e: usize) -> Result<()> {
        let Some(&[f0, f1]) = self.inb.get(s..s + 2) else {
            return Err(Error::Protocol("a data packet without its flags"));
        };
        if u16::from_be_bytes([f0, f1]) & 0x40 != 0 {
            return Err(Error::Io(io::Error::new(io::ErrorKind::ConnectionAborted, "the server ended the session")));
        }
        let mut n = e - (s + 2);
        if n > 0 {
            if let Some(sec) = self.sec.as_deref_mut() {
                n = sec.open(self.inb.get_mut(s + 2..e).unwrap_or_default())?;
            }
        }
        self.room(n);
        match (self.buf.get_mut(self.w..self.w + n), self.inb.get(s + 2..s + 2 + n)) {
            (Some(dst), Some(src)) => dst.copy_from_slice(src),
            _ => return Err(Error::Protocol("packet out of bounds")),
        }
        self.w += n;
        Ok(())
    }

    /// Calls the reply being read off, however much of it is still to
    /// come: sends an interrupt marker, drops what arrives until the server
    /// answers it with a break, and starts the reply afresh with what
    /// follows, the error the call ended with (ORA-01013).
    #[cold]
    pub(crate) async fn cancel(&mut self) -> Result<()> {
        self.send_packet(PKT_MARKER, &[1, 0, 3]).await?;
        loop {
            let (typ, s, e) = self.packet().await?;
            match typ {
                // Opened all the same: the checksums run on from packet to
                // packet, through the break.
                PKT_DATA => {
                    let b = self.inb.get_mut(s + 2..e).unwrap_or_default();
                    if let Some(sec) = self.sec.as_deref_mut().filter(|_| !b.is_empty()) {
                        sec.open(b)?;
                    }
                }
                PKT_MARKER => return self.reset().await,
                _ => return Err(Error::Protocol("a packet that is neither data nor a marker after an interrupt")),
            }
        }
    }

    /// Answers the server's break: sends a reset marker, skips the markers
    /// that follow, and starts the reply afresh from the first data packet
    /// after them; what had arrived of it before is dropped.
    #[cold]
    async fn reset(&mut self) -> Result<()> {
        self.send_packet(PKT_MARKER, &[1, 0, 2]).await?;
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.reset()?;
        }
        loop {
            let (typ, s, e) = self.packet().await?;
            match typ {
                PKT_MARKER => continue,
                PKT_DATA => {
                    self.r = 0;
                    self.w = 0;
                    self.mark = 0;
                    self.keep = usize::MAX;
                    self.resets = self.resets.wrapping_add(1);
                    return self.append_data(s, e);
                }
                _ => return Err(Error::Protocol("a packet that is neither data nor a marker after a break")),
            }
        }
    }

    /// Makes room for `n` more bytes behind `w`, keeping `buf[mark..w]` and
    /// `buf[keep..w]`.
    fn room(&mut self, n: usize) {
        if self.buf.len() - self.w >= n {
            return;
        }
        let from = self.mark.min(self.r).min(self.keep);
        let kept = self.w - from;
        if from > 0 {
            self.buf.copy_within(from..self.w, 0);
            self.r -= from;
            self.mark -= from.min(self.mark);
            if self.keep != usize::MAX {
                self.keep -= from;
            }
            self.w = kept;
            self.moved = self.moved.wrapping_add(from);
        }
        if self.buf.len() - self.w < n {
            // Grows with what arrives, never to what a length field claims.
            let len = (kept + n).max(self.buf.len().saturating_mul(2));
            self.buf.resize(len, 0);
        }
    }

    /// Reads one whole packet, returning its type and where its body lies
    /// in `inb`, valid until the next read.
    pub(crate) async fn packet(&mut self) -> Result<(u8, usize, usize)> {
        self.fill_in(8).await?;
        let Some(&[h0, h1, h2, h3, typ, ..]) = self.inb.get(self.ir..self.ir + 8) else {
            return Err(Error::Protocol("packet header missing"));
        };
        let len = if self.large {
            u32::from_be_bytes([h0, h1, h2, h3]) as usize
        } else {
            u16::from_be_bytes([h0, h1]) as usize
        };
        if !(8..=MAX_PACKET).contains(&len) {
            return Err(Error::Protocol("a packet length out of range"));
        }
        self.fill_in(len).await?;
        let (s, e) = (self.ir + 8, self.ir + len);
        self.ir += len;
        Ok((typ, s, e))
    }

    /// The bytes `s..e` of the socket buffer, as `packet` returned them.
    pub(crate) fn packet_body(&self, s: usize, e: usize) -> &[u8] {
        self.inb.get(s..e).unwrap_or_default()
    }

    /// Reads from the socket until `inb[ir..iw]` holds `n` bytes.
    async fn fill_in(&mut self, n: usize) -> Result<()> {
        if self.iw - self.ir >= n {
            return Ok(());
        }
        if self.ir == self.iw {
            self.ir = 0;
            self.iw = 0;
        } else if self.inb.len() - self.ir < n {
            self.inb.copy_within(self.ir..self.iw, 0);
            self.iw -= self.ir;
            self.ir = 0;
        }
        if self.inb.len() < n {
            self.inb.resize(n, 0);
        } else if self.inb.len() > BUF_KEEP && n <= READ_BUF && self.ir == 0 && self.iw <= READ_BUF {
            self.inb.truncate(READ_BUF);
            self.inb.shrink_to_fit();
        }
        self.interrupted = true;
        while self.iw - self.ir < n {
            let room = self.inb.get_mut(self.iw..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => self.iw += k,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        self.interrupted = false;
        Ok(())
    }
}

impl<S: Connect> Io<S> {
    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}
