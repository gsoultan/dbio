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
    /// The compressed protocol, once agreed and logged in.
    z: Option<Box<Compressed>>,
}

/// The compressed protocol's state: its frames as they come off the socket,
/// a frame's payload inflated, and frames being written. Each frame is a
/// three-byte compressed length, a sequence number, and a three-byte
/// uncompressed length, 0 when the payload is not compressed. This client
/// sends payloads as they are, which servers take, and inflates what the
/// server compresses.
struct Compressed {
    raw: Vec<u8>,
    rpos: usize,
    rend: usize,
    inflated: Vec<u8>,
    out: Vec<u8>,
    /// The sequence number the next frame written carries, unless it
    /// starts a command: one past the last frame read or written.
    seq: u8,
    /// zstd's reader, when zstd was agreed rather than zlib.
    zstd: Option<dbio_core::zstd::Decoder>,
}

/// A frame header's length.
const FRAME: usize = 7;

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
            z: None,
        }
    }

    pub(crate) fn logged_in(&mut self) {
        self.max_payload = MAX_PAYLOAD;
    }

    /// Switches to the compressed protocol, from the next byte written and
    /// read: after the server's OK to the login.
    pub(crate) fn compress(&mut self, zstd: bool) {
        self.z = Some(Box::new(Compressed {
            raw: vec![0; READ_BUF],
            rpos: 0,
            rend: 0,
            inflated: Vec::new(),
            out: Vec::with_capacity(8 * 1024),
            seq: 0,
            zstd: zstd.then(dbio_core::zstd::Decoder::new),
        }));
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.rpos < self.rend || self.z.as_deref().is_some_and(|z| z.rpos < z.rend)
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
        let r = match self.z.as_deref_mut() {
            None => transport::write_all(&mut self.stream, &self.wbuf).await,
            Some(z) => {
                frame(&self.wbuf, z);
                let r = transport::write_all(&mut self.stream, &z.out).await;
                z.out.clear();
                if z.out.capacity() > BUF_KEEP {
                    z.out.shrink_to(8 * 1024);
                }
                r
            }
        };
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
                // Under compression the server numbers its packets on from
                // its frames, not from ours: the frames' order is what counts.
                if seq != self.seq && self.z.is_none() {
                    return Err(Error::Protocol("packet out of sequence"));
                }
                self.seq = seq;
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
            if seq != self.seq && self.z.is_none() {
                return Err(Error::Protocol("packet out of sequence"));
            }
            self.seq = seq.wrapping_add(1);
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
        if self.z.is_some() {
            while self.rend - self.rpos < need {
                self.read_frame().await?;
            }
            self.interrupted = false;
            return Ok(());
        }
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

    /// Reads one compressed frame and appends its payload to the read
    /// buffer.
    #[cold]
    async fn read_frame(&mut self) -> Result<()> {
        let Some(z) = self.z.as_deref_mut() else { return Ok(()) };
        let (clen, ulen) = loop {
            let avail = z.rend - z.rpos;
            if let Some(&[a, b, c, seq, d, e, f]) = z.raw.get(z.rpos..z.rpos + FRAME).filter(|_| avail >= FRAME) {
                let clen = a as usize | (b as usize) << 8 | (c as usize) << 16;
                let ulen = d as usize | (e as usize) << 8 | (f as usize) << 16;
                z.seq = seq.wrapping_add(1);
                if avail >= FRAME + clen {
                    break (clen, ulen);
                }
                fill_raw(&mut self.stream, z, FRAME + clen).await?;
            } else {
                fill_raw(&mut self.stream, z, FRAME).await?;
            }
        };
        let body = z.raw.get(z.rpos + FRAME..z.rpos + FRAME + clen).unwrap_or_default();
        let payload = if ulen == 0 {
            body
        } else {
            match &mut z.zstd {
                Some(d) => {
                    z.inflated.clear();
                    d.decompress(body, ulen, &mut z.inflated)
                        .map_err(|_| Error::Protocol("a compressed packet that zstd cannot read"))?;
                }
                None => dbio_core::zlib::inflate(body, ulen, &mut z.inflated)
                    .map_err(|_| Error::Protocol("a compressed packet that does not inflate"))?,
            }
            if z.inflated.capacity() > BUF_KEEP && ulen <= READ_BUF {
                z.inflated.shrink_to(READ_BUF);
            }
            &z.inflated
        };
        // Room in the read buffer, moving what is unread to its start.
        if self.rbuf.len() - self.rend < payload.len() {
            self.rbuf.copy_within(self.rpos..self.rend, 0);
            self.rend -= self.rpos;
            self.rpos = 0;
            if self.rbuf.len() - self.rend < payload.len() {
                self.rbuf.resize(self.rend + payload.len(), 0);
            }
        }
        if let Some(dst) = self.rbuf.get_mut(self.rend..self.rend + payload.len()) {
            dst.copy_from_slice(payload);
        }
        self.rend += payload.len();
        z.rpos += FRAME + clen;
        Ok(())
    }
}

/// Reads until `need` bytes of compressed frames are buffered.
async fn fill_raw<S: Transport>(stream: &mut S, z: &mut Compressed, need: usize) -> Result<()> {
    if z.rpos == z.rend {
        z.rpos = 0;
        z.rend = 0;
        if z.raw.len() > BUF_KEEP && need <= READ_BUF {
            z.raw.truncate(READ_BUF);
            z.raw.shrink_to_fit();
        }
    }
    if z.raw.len() - z.rpos < need {
        z.raw.copy_within(z.rpos..z.rend, 0);
        z.rend -= z.rpos;
        z.rpos = 0;
    }
    while z.rend - z.rpos < need {
        if z.rend == z.raw.len() {
            let len = z.raw.len().saturating_mul(2).max(READ_BUF).min(z.rpos + need);
            z.raw.resize(len, 0);
        }
        match transport::read(stream, z.raw.get_mut(z.rend..).unwrap_or_default()).await {
            Ok(0) => return Err(Error::Io(std::io::ErrorKind::UnexpectedEof.into())),
            Ok(n) => z.rend += n,
            Err(e) => return Err(Error::Io(e)),
        }
    }
    Ok(())
}

/// Wraps the packets in `w` into frames in `z.out`, uncompressed. A packet
/// that starts a command (sequence 0) starts a frame of sequence 0, as the
/// server, which starts counting again at each command, expects; one that
/// goes on with an exchange continues from the last frame read.
fn frame(w: &[u8], z: &mut Compressed) {
    let mut seq = z.seq;
    let mut at = 0;
    let mut start = 0;
    let close = |out: &mut Vec<u8>, from: usize, to: usize, seq: &mut u8| {
        let Some(part) = w.get(from..to) else { return };
        if part.is_empty() {
            return;
        }
        let n = part.len();
        out.extend_from_slice(&[n as u8, (n >> 8) as u8, (n >> 16) as u8, *seq, 0, 0, 0]);
        out.extend_from_slice(part);
        *seq = seq.wrapping_add(1);
    };
    while let Some(&[a, b, c, s]) = w.get(at..at + 4) {
        let len = a as usize | (b as usize) << 8 | (c as usize) << 16;
        let end = at + 4 + len;
        if s == 0 || end - start > MAX_PART {
            close(&mut z.out, start, at, &mut seq);
            start = at;
            if s == 0 {
                seq = 0;
            }
        }
        // A packet of a full part is larger than a frame takes: its own
        // frames.
        while end - start > MAX_PART {
            close(&mut z.out, start, start + MAX_PART, &mut seq);
            start += MAX_PART;
        }
        at = end;
    }
    close(&mut z.out, start, w.len(), &mut seq);
    z.seq = seq;
}
