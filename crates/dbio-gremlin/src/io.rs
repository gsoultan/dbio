//! The socket, its buffers, the WebSocket upgrade and its frames.
//!
//! A message arrives as frames, each a header and a payload. It is read
//! into `buf` and served in place: the first frame's payload stays where
//! it came, and any further fragment's is moved down to follow it, so the
//! message is one slice. Control frames between fragments are answered
//! (a ping gets its pong) and dropped. A request is written into `wbuf`
//! after room for its frame header, masked there, and sent with one write.

use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::io;
use std::time::Instant;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large message is shrunk back before the
/// next request, so one huge result does not pin its memory on a pooled
/// connection.
const BUF_KEEP: usize = 16 << 20;
/// The room kept before a request's payload for its frame header: two
/// bytes, eight of length, four of mask.
pub(crate) const HEAD: usize = 14;
/// The most an upgrade's answer may take.
const MAX_UPGRADE: usize = 16 << 10;

pub(crate) const OP_CONT: u8 = 0x0;
pub(crate) const OP_TEXT: u8 = 0x1;
pub(crate) const OP_BINARY: u8 = 0x2;
pub(crate) const OP_CLOSE: u8 = 0x8;
pub(crate) const OP_PING: u8 = 0x9;
pub(crate) const OP_PONG: u8 = 0xA;

/// splitmix64: masks and request ids, seeded once from the system.
#[derive(Debug)]
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn seeded() -> Self {
        let mut b = [0u8; 8];
        if dbio_core::random::fill_random(&mut b).is_err() {
            // No system source: the time, which still differs per run.
            let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
            b = (t.as_nanos() as u64).to_le_bytes();
        }
        Rng(u64::from_le_bytes(b))
    }

    #[inline]
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    pub(crate) buf: Vec<u8>,
    /// Where unread bytes start.
    r: usize,
    /// Where they end.
    w: usize,
    /// Where the bytes after the message being served start.
    next: usize,
    /// The request being written: `HEAD` bytes of room, then its payload.
    pub(crate) wbuf: Vec<u8>,
    max_message: usize,
    pub(crate) rng: Rng,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// While connecting, when the upgrade must be done by.
    pub(crate) deadline: Option<Instant>,
    /// Pongs received, for `ping`.
    pub(crate) pongs: u64,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, max_message: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            r: 0,
            w: 0,
            next: 0,
            wbuf: Vec::with_capacity(4096),
            max_message,
            rng: Rng::seeded(),
            interrupted: false,
            deadline: None,
            pongs: 0,
        }
    }

    /// Whether bytes past the message being served have been read.
    pub(crate) fn has_buffered(&self) -> bool {
        self.w > self.next
    }

    /// Sends `bytes` whole.
    pub(crate) async fn send_raw(&mut self, bytes: &[u8]) -> Result<()> {
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, bytes).await;
        self.interrupted = false;
        r.map_err(Error::Io)
    }

    /// Starts a frame: its header's room.
    #[inline]
    pub(crate) fn begin(&mut self) {
        self.wbuf.clear();
        self.wbuf.extend_from_slice(&[0; HEAD]);
    }

    /// Frames, masks and sends what was written after `begin`.
    pub(crate) async fn send_frame(&mut self, op: u8) -> Result<()> {
        let at = frame(&mut self.wbuf, op, self.rng.next() as u32);
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, self.wbuf.get(at..).unwrap_or_default()).await;
        self.interrupted = false;
        if self.wbuf.capacity() > BUF_KEEP {
            self.wbuf = Vec::with_capacity(4096);
        }
        r.map_err(Error::Io)
    }

    /// Reads until `n` unread bytes are at hand, from `r`.
    async fn fill(&mut self, n: usize) -> Result<()> {
        if self.w - self.r >= n {
            return Ok(());
        }
        if self.r + n > self.buf.len() {
            if self.r > 0 {
                self.buf.copy_within(self.r..self.w, 0);
                self.w -= self.r;
                self.next = self.next.saturating_sub(self.r);
                self.r = 0;
            }
            if n > self.buf.len() {
                // Room for the message and its frames' headers.
                let cap = self.max_message.saturating_mul(2).saturating_add(64 << 10);
                if n > cap {
                    return Err(Error::Protocol("a message larger than the limit"));
                }
                self.buf.resize(n.max(self.buf.len().saturating_mul(2)).min(cap), 0);
            }
        }
        self.interrupted = true;
        while self.w - self.r < n {
            let room = self.buf.get_mut(self.w..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => {
                    self.w += k;
                    if self.deadline.is_some_and(|d| Instant::now() > d) {
                        return Err(Error::Io(io::ErrorKind::TimedOut.into()));
                    }
                }
                Err(e) => return Err(Error::Io(e)),
            }
        }
        self.interrupted = false;
        Ok(())
    }

    /// Reads an HTTP response's head, up to its blank line, and returns its
    /// bytes' place in `buf`.
    pub(crate) async fn read_head(&mut self) -> Result<(usize, usize)> {
        let mut have = 0;
        loop {
            let window = self.buf.get(self.r..self.w).unwrap_or_default();
            if let Some(k) = window.windows(4).position(|x| x == b"\r\n\r\n") {
                let at = self.r;
                self.r += k + 4;
                self.next = self.r;
                return Ok((at, at + k + 2));
            }
            if have >= MAX_UPGRADE {
                return Err(Error::Protocol("an upgrade answer without its end"));
            }
            have = self.w - self.r + 1;
            self.fill(have).await?;
        }
    }

    #[inline]
    fn at(&self, i: usize) -> u8 {
        self.buf.get(self.r + i).copied().unwrap_or(0)
    }

    /// A frame's header from `pos` (relative to `r`): FIN, opcode, the
    /// header's length and the payload's.
    async fn header(&mut self, pos: usize) -> Result<(bool, u8, usize, usize)> {
        self.fill(pos + 2).await?;
        let (b0, b1) = (self.at(pos), self.at(pos + 1));
        if b0 & 0x70 != 0 {
            return Err(Error::Protocol("a WebSocket frame with reserved bits set"));
        }
        if b1 & 0x80 != 0 {
            return Err(Error::Protocol("a masked frame from the server"));
        }
        let (fin, op) = (b0 & 0x80 != 0, b0 & 0x0F);
        let (hlen, n) = match b1 & 0x7F {
            126 => {
                self.fill(pos + 4).await?;
                (4, u16::from_be_bytes([self.at(pos + 2), self.at(pos + 3)]) as u64)
            }
            127 => {
                self.fill(pos + 10).await?;
                let mut b = [0u8; 8];
                for (k, x) in b.iter_mut().enumerate() {
                    *x = self.at(pos + 2 + k);
                }
                (10, u64::from_be_bytes(b))
            }
            n => (2, n as u64),
        };
        if op >= OP_CLOSE && (n > 125 || !fin) {
            return Err(Error::Protocol("a bad WebSocket control frame"));
        }
        let n = usize::try_from(n).ok().filter(|&n| n <= self.max_message);
        let n = n.ok_or(Error::Protocol("a message larger than the limit"))?;
        Ok((fin, op, hlen, n))
    }

    /// Reads the next data message whole, after letting go of the one
    /// before, and returns where its payload lies in `buf`. A ping is
    /// answered, a pong counted, a close is an error.
    pub(crate) async fn read_message(&mut self) -> Result<(usize, usize)> {
        self.r = self.next;
        if self.r == self.w {
            self.r = 0;
            self.w = 0;
            self.next = 0;
            if self.buf.len() > BUF_KEEP {
                self.buf.truncate(READ_BUF);
                self.buf.shrink_to_fit();
            }
        }
        // Positions from `r`: the message's payload is at [start, start +
        // len) once its first frame is in, where that frame put it; the
        // next frame's header is at `pos`.
        let mut pos = 0usize;
        let mut start = 0usize;
        let mut len = 0usize;
        let mut started = false;
        loop {
            let (fin, op, hlen, n) = self.header(pos).await?;
            if len + n > self.max_message {
                return Err(Error::Protocol("a message larger than the limit"));
            }
            self.fill(pos + hlen + n).await?;
            match op {
                OP_PING | OP_PONG | OP_CLOSE => {
                    let p = self.r + pos + hlen;
                    let mut payload = [0u8; 125];
                    let src = self.buf.get(p..p + n).unwrap_or_default();
                    let payload = match payload.get_mut(..src.len()) {
                        Some(d) => {
                            d.copy_from_slice(src);
                            &*d
                        }
                        None => &[],
                    };
                    match op {
                        OP_PING => self.pong(payload).await?,
                        OP_PONG => self.pongs += 1,
                        _ => {
                            let code = match payload {
                                [a, b, ..] => u16::from_be_bytes([*a, *b]),
                                _ => 1005,
                            };
                            return Err(Error::ClosedByServer(code));
                        }
                    }
                    // Drop the control frame from the buffer.
                    if started {
                        let from = self.r + pos + hlen + n;
                        self.buf.copy_within(from..self.w, self.r + pos);
                        self.w -= hlen + n;
                    } else {
                        self.r += hlen + n;
                    }
                    continue;
                }
                OP_TEXT | OP_BINARY if !started => {
                    // The payload stays where it came.
                    started = true;
                    start = pos + hlen;
                    len = n;
                    pos = start + n;
                }
                OP_CONT if started => {
                    // The fragment's payload moves down to follow the
                    // message's bytes so far.
                    let from = self.r + pos + hlen;
                    self.buf.copy_within(from..from + n, self.r + start + len);
                    len += n;
                    pos += hlen + n;
                    // Close the gap the headers left, so the buffer stays
                    // near the message's size.
                    let gap = pos - (start + len);
                    if gap > 0 && (fin || gap > 4096) {
                        let from = self.r + pos;
                        self.buf.copy_within(from..self.w, self.r + start + len);
                        self.w -= gap;
                        pos = start + len;
                    }
                }
                OP_TEXT | OP_BINARY => return Err(Error::Protocol("a new message inside a fragmented one")),
                OP_CONT => return Err(Error::Protocol("a continuation with no message")),
                _ => return Err(Error::Protocol("an unknown WebSocket opcode")),
            }
            if fin {
                self.next = self.r + start + len;
                return Ok((self.r + start, self.r + start + len));
            }
        }
    }

    /// Waits for a pong to the ping just sent, answering pings meanwhile.
    pub(crate) async fn await_pong(&mut self) -> Result<()> {
        let want = self.pongs + 1;
        while self.pongs < want {
            self.r = self.next;
            let (_, op, hlen, n) = self.header(0).await?;
            if op < OP_CLOSE {
                return Err(Error::Protocol("a message no request asked for"));
            }
            self.fill(hlen + n).await?;
            let p = self.r + hlen;
            match op {
                OP_PONG => self.pongs += 1,
                OP_PING => {
                    let mut payload = [0u8; 125];
                    let src = self.buf.get(p..p + n).unwrap_or_default();
                    let len = src.len().min(125);
                    if let (Some(d), Some(s)) = (payload.get_mut(..len), src.get(..len)) {
                        d.copy_from_slice(s);
                    }
                    self.pong(payload.get(..len).unwrap_or_default()).await?;
                }
                OP_CLOSE => {
                    let code = match self.buf.get(p..p + n) {
                        Some([a, b, ..]) => u16::from_be_bytes([*a, *b]),
                        _ => 1005,
                    };
                    return Err(Error::ClosedByServer(code));
                }
                _ => return Err(Error::Protocol("a message no request asked for")),
            }
            self.r += hlen + n;
            self.next = self.r;
        }
        Ok(())
    }

    /// Answers a ping.
    async fn pong(&mut self, payload: &[u8]) -> Result<()> {
        let mut f = [0u8; 6 + 125];
        let n = payload.len().min(125);
        let mask = (self.rng.next() as u32).to_be_bytes();
        f[0] = 0x80 | OP_PONG;
        f[1] = 0x80 | n as u8;
        f[2..6].copy_from_slice(&mask);
        for (k, (d, s)) in f.iter_mut().skip(6).zip(payload).enumerate() {
            *d = s ^ mask.get(k & 3).copied().unwrap_or(0);
        }
        self.send_raw(f.get(..6 + n).unwrap_or_default()).await
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}

/// Fills in the frame header before the payload written after `HEAD`
/// bytes of room, masks the payload, and returns where the frame starts.
pub(crate) fn frame(out: &mut [u8], op: u8, mask: u32) -> usize {
    let n = out.len().saturating_sub(HEAD);
    let mut h = [0u8; HEAD];
    let len = if n < 126 {
        h[1] = 0x80 | n as u8;
        2
    } else if n <= 0xFFFF {
        h[1] = 0x80 | 126;
        h[2..4].copy_from_slice(&(n as u16).to_be_bytes());
        4
    } else {
        h[1] = 0x80 | 127;
        h[2..10].copy_from_slice(&(n as u64).to_be_bytes());
        10
    };
    h[0] = 0x80 | op;
    let mask = mask.to_be_bytes();
    if let Some(m) = h.get_mut(len..len + 4) {
        m.copy_from_slice(&mask);
    }
    let at = HEAD - len - 4;
    if let (Some(d), Some(s)) = (out.get_mut(at..HEAD), h.get(..len + 4)) {
        d.copy_from_slice(s);
    }
    if let Some(p) = out.get_mut(HEAD..) {
        apply_mask(p, mask);
    }
    at
}

/// XORs `p` with the mask, eight bytes at a time.
#[inline]
pub(crate) fn apply_mask(p: &mut [u8], mask: [u8; 4]) {
    let m = u32::from_ne_bytes(mask) as u64;
    let m8 = m | m << 32;
    let mut chunks = p.chunks_exact_mut(8);
    for c in &mut chunks {
        let mut b = [0u8; 8];
        b.copy_from_slice(c);
        c.copy_from_slice(&(u64::from_ne_bytes(b) ^ m8).to_ne_bytes());
    }
    for (k, b) in chunks.into_remainder().iter_mut().enumerate() {
        *b ^= mask.get(k & 3).copied().unwrap_or(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_and_masks() {
        for n in [0, 5, 125, 126, 0xFFFF, 0x10000] {
            let payload: Vec<u8> = (0..n).map(|i| i as u8).collect();
            let mut out = vec![0u8; HEAD];
            out.extend_from_slice(&payload);
            let at = frame(&mut out, OP_BINARY, 0x0102_0304);
            let f = &out[at..];
            assert_eq!(f[0], 0x82);
            assert_eq!(f[1] & 0x80, 0x80);
            let (len, h) = match f[1] & 0x7F {
                126 => (u16::from_be_bytes([f[2], f[3]]) as usize, 4),
                127 => (u64::from_be_bytes(f[2..10].try_into().unwrap()) as usize, 10),
                l => (l as usize, 2),
            };
            assert_eq!(len, n);
            let mask: [u8; 4] = f[h..h + 4].try_into().unwrap();
            assert_eq!(mask, [1, 2, 3, 4]);
            let unmasked: Vec<u8> = f[h + 4..].iter().enumerate().map(|(i, b)| b ^ mask[i % 4]).collect();
            assert_eq!(unmasked, payload);
        }
    }
}
