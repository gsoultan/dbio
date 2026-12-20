//! The socket, its buffers, and TDS's packet framing.
//!
//! A message is split into packets of the negotiated size, each with an
//! eight-byte header; the last carries the end-of-message bit. Reading, the
//! headers are stripped as packets arrive: socket bytes land in `inb`, and
//! the payloads are copied into `buf`, so a reply's tokens lie contiguous.
//! `buf[r..w]` is unread; `mark` is where the token or row being parsed
//! began, which making room keeps.

use crate::error::{Error, Result};
use crate::proto::*;
use dbio_core::connect::Connect;
use dbio_core::transport::{self, Transport};
use std::io;
use std::task::{Context, Poll};
use std::time::Duration;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for one large value is shrunk back once it is
/// empty, so one huge value does not pin its memory for the life of a
/// pooled connection.
const BUF_KEEP: usize = 1024 * 1024;
/// The largest reply read whole before the login is over, a few dozen bytes
/// from a real server: it comes from whoever answered the dial.
pub(crate) const MAX_LOGIN_REPLY: usize = 64 * 1024;

/// What packets travel over: the socket, or TLS over it.
/// No request runs that a cancel could stop.
pub(crate) const IDLE: u8 = 0;
/// A request was written whole and its reply has not ended.
pub(crate) const ACTIVE: u8 = 1;
/// An ATTENTION went out for the request that runs; its acknowledgement is
/// still to be read.
pub(crate) const ATTENDED: u8 = 2;

/// What a connection shares with its [`CancelToken`](crate::CancelToken)s:
/// who writes to the socket, and where the request stands.
#[derive(Debug, Default)]
pub(crate) struct CancelShared {
    /// 0 free, 1 the connection writes, 2 a cancel writes.
    writing: std::sync::atomic::AtomicU8,
    /// [`IDLE`], [`ACTIVE`] or [`ATTENDED`], changed only under the lock.
    state: std::sync::atomic::AtomicU8,
}

impl CancelShared {
    /// Takes the socket for writing as `who` (1 or 2), waiting out the
    /// other's write: a cancel's is 8 bytes, the connection's is bounded by
    /// its I/O timeout.
    pub(crate) fn lock(&self, who: u8) {
        use std::sync::atomic::Ordering;
        while self.writing.compare_exchange_weak(0, who, Ordering::Acquire, Ordering::Relaxed).is_err() {
            std::thread::yield_now();
        }
    }

    pub(crate) fn unlock(&self) {
        self.writing.store(0, std::sync::atomic::Ordering::Release);
    }

    /// The request's state, read under the lock.
    pub(crate) fn state(&self) -> u8 {
        self.state.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Sets the request's state, under the lock.
    pub(crate) fn set(&self, v: u8) {
        self.state.store(v, std::sync::atomic::Ordering::Relaxed);
    }
}

pub(crate) enum Wire<S> {
    Plain(S),
    #[cfg(feature = "tls")]
    Tls(Box<crate::tls::TlsLayer<S>>),
    /// A MARS session, on a connection it shares.
    Mars(crate::mars::Session<S>),
    /// Between a TLS layer being taken off and the socket put back.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    Gone,
}

fn gone() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "the connection is closed")
}

impl<S: Connect> Wire<S> {
    pub(crate) fn set_timeout(&mut self, d: Option<Duration>) -> io::Result<()> {
        match self {
            Wire::Plain(s) => s.set_timeout(d),
            #[cfg(feature = "tls")]
            Wire::Tls(t) => t.sock.set_timeout(d),
            Wire::Mars(s) => s.with_wire(|w| w.set_timeout(d))?,
            Wire::Gone => Ok(()),
        }
    }

    pub(crate) fn idle_ok(&mut self) -> bool {
        match self {
            Wire::Plain(s) => s.idle_ok(),
            #[cfg(feature = "tls")]
            Wire::Tls(t) => t.idle_ok(),
            // The socket is looked at only with no other session on it,
            // whose replies it may hold.
            Wire::Mars(s) => s.idle_ok() && (!s.alone() || s.with_wire(|w| w.idle_ok()).unwrap_or(false)),
            Wire::Gone => false,
        }
    }

    pub(crate) fn shutdown(&mut self) {
        match self {
            Wire::Plain(s) => s.shutdown(),
            #[cfg(feature = "tls")]
            Wire::Tls(t) => t.shutdown(),
            // Only this session ends, unless it is the last.
            Wire::Mars(s) => s.close(|w| w.shutdown()),
            Wire::Gone => {}
        }
    }

    pub(crate) fn is_encrypted(&self) -> bool {
        match self {
            Wire::Mars(s) => s.with_wire(|w| w.is_encrypted()).unwrap_or(false),
            w => !matches!(w, Wire::Plain(_)),
        }
    }
}

impl<S: Transport> Transport for Wire<S> {
    const BLOCKING: bool = S::BLOCKING;

    #[inline]
    fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        match self {
            Wire::Plain(s) => s.poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Wire::Tls(t) => t.poll_read(cx, buf),
            Wire::Mars(s) => s.poll_read(cx, buf),
            Wire::Gone => Poll::Ready(Err(gone())),
        }
    }

    #[inline]
    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self {
            Wire::Plain(s) => s.poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Wire::Tls(t) => t.poll_write(cx, buf),
            Wire::Mars(s) => s.poll_write(cx, buf),
            Wire::Gone => Poll::Ready(Err(gone())),
        }
    }

    #[inline]
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self {
            Wire::Plain(s) => s.poll_flush(cx),
            #[cfg(feature = "tls")]
            Wire::Tls(t) => t.poll_flush(cx),
            Wire::Mars(s) => s.poll_flush(cx),
            Wire::Gone => Poll::Ready(Err(gone())),
        }
    }
}

/// Finds, in `b`, the ENVCHANGE tokens that begin or end a transaction,
/// starting before `starts`, and notes the last one's descriptor in `tx`:
/// what the replies a cancel drops would have told the connection.
fn scan_tx(b: &[u8], starts: usize, tx: &mut Option<[u8; 8]>) {
    for (i, w) in b.windows(14).enumerate() {
        if i >= starts {
            break;
        }
        match *w {
            [0xe3, 0x0b, 0x00, 0x08, 0x08, a, b, c, d, e, f, g, h, 0x00] => *tx = Some([a, b, c, d, e, f, g, h]),
            [0xe3, 0x0b, 0x00, 0x09 | 0x0a | 0x0c, 0x00, 0x08, ..] => *tx = Some([0; 8]),
            _ => {}
        }
    }
}

/// Writes a packet header.
#[inline(always)]
pub(crate) fn header(typ: u8, status: u8, len: usize, id: u8) -> [u8; HEADER] {
    [typ, status, (len >> 8) as u8, len as u8, 0, 0, id, 0]
}

pub(crate) struct Io<S> {
    pub(crate) stream: Wire<S>,
    inb: Vec<u8>,
    ir: usize,
    iw: usize,
    pub(crate) buf: Vec<u8>,
    pub(crate) r: usize,
    pub(crate) w: usize,
    pub(crate) mark: usize,
    /// Whether the reply's last packet has arrived.
    pub(crate) eom: bool,
    /// The message being written, from its first packet's header room.
    pub(crate) wbuf: Vec<u8>,
    /// `wbuf` split into packets, when it does not fit one.
    out: Vec<u8>,
    pub(crate) packet_size: usize,
    /// Has the next request reset the session first.
    pub(crate) reset: bool,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// A request was written whole and its reply not read to its end: the
    /// server may still be running it.
    pub(crate) awaiting: bool,
    /// Whether a timeout waiting on a reply cancels the request (an
    /// ATTENTION) rather than closing the connection: set once logged in.
    pub(crate) cancel_on_timeout: bool,
    /// A request was cancelled and its reply read to the server's
    /// acknowledgement; the connection has yet to forget it.
    pub(crate) cancelled: bool,
    /// What the replies dropped by a cancel said of the transaction: the
    /// descriptor of one begun, or zeros for one ended.
    pub(crate) cancel_tx: Option<[u8; 8]>,
    /// The id of the next packet of a message sent in parts; 0 when none
    /// is under way.
    part_id: u8,
    /// Shared with cancel tokens, once one was made.
    pub(crate) cancel: Option<std::sync::Arc<CancelShared>>,
    /// A cancel token's ATTENTION reached the server after the reply it
    /// meant to stop had ended: its acknowledgement is still to come.
    pub(crate) owed_ack: bool,
    /// Requests the driver sends of its own accord (the rollback after a
    /// cancel) are not marked as running, so a cancel token, whose cancels
    /// are meant for the caller's statements, leaves them alone.
    pub(crate) shielded: bool,
}

impl<S: Transport> Io<S> {
    pub(crate) fn new(stream: Wire<S>) -> Self {
        Self {
            stream,
            inb: vec![0; READ_BUF + 2 * HEADER],
            ir: 0,
            iw: 0,
            buf: vec![0; READ_BUF],
            r: 0,
            w: 0,
            mark: 0,
            eom: true,
            wbuf: Vec::with_capacity(8 * 1024),
            out: Vec::new(),
            packet_size: 4096,
            reset: false,
            interrupted: false,
            awaiting: false,
            cancel_on_timeout: false,
            cancelled: false,
            cancel_tx: None,
            part_id: 0,
            cancel: None,
            owed_ack: false,
            shielded: false,
        }
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.ir < self.iw || self.r < self.w
    }

    /// Starts a message in the write buffer, leaving room for its header.
    #[inline(always)]
    pub(crate) fn begin(&mut self) {
        self.wbuf.clear();
        self.wbuf.extend_from_slice(&[0; HEADER]);
    }

    /// Writes `bytes` to the socket, apart from any cancel token's write;
    /// `whole` says they end a request, which a cancel may then stop.
    async fn write_out(
        stream: &mut Wire<S>,
        cancel: Option<&CancelShared>,
        bytes: &[u8],
        whole: bool,
    ) -> io::Result<()> {
        let Some(c) = cancel else {
            return transport::write_all(stream, bytes).await;
        };
        c.lock(1);
        let r = transport::write_all(stream, bytes).await;
        if whole && r.is_ok() {
            c.set(ACTIVE);
        }
        c.unlock();
        r
    }

    /// Sends the message in `wbuf` as type `typ`, split into packets.
    pub(crate) async fn send(&mut self, typ: u8) -> Result<()> {
        let max = self.packet_size.saturating_sub(HEADER).max(1);
        let payload = self.wbuf.len().saturating_sub(HEADER);
        let mut reset = if std::mem::take(&mut self.reset) { STATUS_RESET } else { 0 };
        self.awaiting = false;
        self.interrupted = true;
        let r = if payload <= max {
            if let Some(h) = self.wbuf.get_mut(..HEADER) {
                h.copy_from_slice(&header(typ, STATUS_EOM | reset, payload + HEADER, 1));
            }
            Self::write_out(&mut self.stream, self.cancel.as_deref(), &self.wbuf, !self.shielded).await
        } else {
            self.out.clear();
            let body = self.wbuf.get(HEADER..).unwrap_or_default();
            let n = body.chunks(max).len();
            for (i, chunk) in body.chunks(max).enumerate() {
                let status = if i + 1 == n { STATUS_EOM } else { 0 } | reset;
                reset = 0;
                self.out.extend_from_slice(&header(typ, status, chunk.len() + HEADER, (i + 1) as u8));
                self.out.extend_from_slice(chunk);
            }
            let r = Self::write_out(&mut self.stream, self.cancel.as_deref(), &self.out, !self.shielded).await;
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
        r.map_err(Error::Io)?;
        self.awaiting = true;
        Ok(())
    }

    /// Sends a message that is too long to hold whole in parts: the whole
    /// packets `wbuf` holds go out and the rest stays, behind the header
    /// room, for more to be added. `last` sends it all, the final packet
    /// marked as the end of the message, and `ignore` with it has the
    /// server drop the message.
    pub(crate) async fn send_part(&mut self, typ: u8, last: bool, ignore: bool) -> Result<()> {
        let max = self.packet_size.saturating_sub(HEADER).max(1);
        let body_len = self.wbuf.len().saturating_sub(HEADER);
        let whole = if last { body_len } else { body_len / max * max };
        if whole == 0 && !last {
            return Ok(());
        }
        if self.part_id == 0 {
            self.part_id = 1;
            self.awaiting = false;
        }
        self.out.clear();
        let body = self.wbuf.get(HEADER..HEADER + whole).unwrap_or_default();
        let n = body.chunks(max).len().max(usize::from(last));
        let mut chunks = body.chunks(max);
        for i in 0..n {
            let chunk = chunks.next().unwrap_or_default();
            let mut status = if last && i + 1 == n { STATUS_EOM } else { 0 };
            if status != 0 && ignore {
                status |= STATUS_IGNORE;
            }
            if self.part_id == 1 && std::mem::take(&mut self.reset) {
                status |= STATUS_RESET;
            }
            self.out.extend_from_slice(&header(typ, status, chunk.len() + HEADER, self.part_id));
            self.out.extend_from_slice(chunk);
            self.part_id = self.part_id.wrapping_add(1).max(1);
        }
        self.interrupted = true;
        let r = Self::write_out(&mut self.stream, self.cancel.as_deref(), &self.out, last && !self.shielded).await;
        self.interrupted = false;
        self.out.clear();
        if self.out.capacity() > BUF_KEEP {
            self.out.shrink_to(0);
        }
        // What did not fill a packet moves up behind the header room.
        self.wbuf.copy_within(HEADER + whole.., HEADER);
        self.wbuf.truncate(self.wbuf.len() - whole);
        r.map_err(Error::Io)?;
        if last {
            self.part_id = 0;
            self.awaiting = true;
            if self.wbuf.capacity() > BUF_KEEP {
                self.wbuf.shrink_to(8 * 1024);
            }
        }
        Ok(())
    }

    /// Starts reading a reply.
    #[inline]
    pub(crate) fn start_reply(&mut self) {
        self.eom = false;
        if self.r == self.w {
            self.r = 0;
            self.w = 0;
            if self.buf.len() > BUF_KEEP {
                self.buf.truncate(READ_BUF);
                self.buf.shrink_to_fit();
            }
        }
        self.mark = self.r;
    }

    /// Notes the end of a reply.
    #[inline]
    pub(crate) fn end_reply(&mut self) {
        self.awaiting = false;
        self.mark = self.r;
        if self.cancel.is_some() {
            self.owed_ack |= self.reply_ended();
        }
    }

    /// Tells cancel tokens the request has ended; returns whether one sent
    /// an ATTENTION for it, whose acknowledgement is then still to read
    /// unless the reply was it.
    pub(crate) fn reply_ended(&mut self) -> bool {
        let Some(c) = self.cancel.as_deref() else {
            return false;
        };
        c.lock(1);
        let was = c.state();
        c.set(IDLE);
        c.unlock();
        was == ATTENDED
    }

    /// Makes `buf[r..w]` hold at least `n` bytes of the reply, reading
    /// packets until it does.
    #[inline]
    pub(crate) async fn fill(&mut self, n: usize) -> Result<()> {
        while self.w - self.r < n {
            if self.eom {
                return Err(Error::Protocol("the reply ended in the middle of a token"));
            }
            self.read_packet().await?;
        }
        Ok(())
    }

    /// Reads the next packet and appends its payload to `buf`.
    pub(crate) async fn read_packet(&mut self) -> Result<()> {
        self.fill_in(HEADER).await?;
        let Some(&[typ, status, l0, l1, ..]) = self.inb.get(self.ir..self.ir + HEADER) else {
            return Err(Error::Protocol("packet header missing"));
        };
        let len = u16::from_be_bytes([l0, l1]) as usize;
        if len < HEADER {
            return Err(Error::Protocol("a packet shorter than its header"));
        }
        if typ != PKT_REPLY {
            return Err(Error::Protocol("a packet that is not a reply"));
        }
        self.fill_in(len).await?;
        let n = len - HEADER;
        self.room(n);
        let (from, to) = (self.ir + HEADER, self.ir + len);
        match (self.buf.get_mut(self.w..self.w + n), self.inb.get(from..to)) {
            (Some(dst), Some(src)) => dst.copy_from_slice(src),
            _ => return Err(Error::Protocol("packet out of bounds")),
        }
        self.w += n;
        self.ir += len;
        self.eom = status & STATUS_EOM != 0;
        Ok(())
    }

    /// Makes room for `n` more bytes behind `w`, keeping `buf[mark..w]`.
    fn room(&mut self, n: usize) {
        if self.buf.len() - self.w >= n {
            return;
        }
        let kept = self.w - self.mark;
        if self.mark > 0 {
            self.buf.copy_within(self.mark..self.w, 0);
            self.r -= self.mark;
            self.w = kept;
            self.mark = 0;
        }
        if self.buf.len() - self.w < n {
            // Grows with what arrives, never to what a length field claims.
            let len = (kept + n).max(self.buf.len().saturating_mul(2));
            self.buf.resize(len, 0);
        }
    }

    /// Reads from the socket until `inb[ir..iw]` holds `n` bytes. A
    /// timeout while a reply is awaited cancels the request.
    async fn fill_in(&mut self, n: usize) -> Result<()> {
        match self.fill_raw(n).await {
            Ok(()) => Ok(()),
            Err(e)
                if self.cancel_on_timeout
                    && self.awaiting
                    && matches!(e.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock) =>
            {
                Err(self.attention().await)
            }
            Err(e) => Err(Error::Io(e)),
        }
    }

    async fn fill_raw(&mut self, n: usize) -> io::Result<()> {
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
        }
        self.interrupted = true;
        while self.iw - self.ir < n {
            let room = self.inb.get_mut(self.iw..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                k => self.iw += k,
            }
        }
        self.interrupted = false;
        Ok(())
    }

    /// Cancels the request being answered: sends an ATTENTION and drops
    /// what the server sends until it acknowledges, a message that ends in
    /// a DONE marked DONE_ATTN. Returns [`Error::Timeout`] once it has, so
    /// the connection can go on; the wait for it is bounded by the same
    /// timeout, and failing it is fatal.
    #[cold]
    async fn attention(&mut self) -> Error {
        self.interrupted = true;
        let pkt = header(PKT_ATTENTION, STATUS_EOM, HEADER, 1);
        // A cancel token may have sent one already: the server answers it.
        let sent = match self.cancel.as_deref() {
            Some(c) => {
                c.lock(1);
                let sent = c.state() == ATTENDED;
                c.set(ATTENDED);
                c.unlock();
                sent
            }
            None => false,
        };
        if !sent {
            if let Err(e) = transport::write_all(&mut self.stream, &pkt).await {
                return Error::Io(e);
            }
        }
        if let Err(e) = self.read_to_attention_ack().await {
            return e;
        }
        self.reply_ended();
        self.cancelled = true;
        Error::Timeout
    }

    /// Drops what the server sends until it acknowledges an ATTENTION: a
    /// message that ends in a DONE marked DONE_ATTN.
    pub(crate) async fn read_to_attention_ack(&mut self) -> Result<()> {
        self.interrupted = true;
        self.r = 0;
        self.w = 0;
        self.mark = 0;
        // The last bytes of the message read so far: at its end, its final
        // token, a DONE; before, what an ENVCHANGE (14 bytes) split across
        // packets began with.
        let mut carry = [0u8; 13];
        let mut carried = 0;
        self.cancel_tx = None;
        loop {
            if let Err(e) = self.fill_raw(HEADER).await {
                return Err(Error::Io(e));
            }
            let Some(&[typ, status, l0, l1, ..]) = self.inb.get(self.ir..self.ir + HEADER) else {
                return Err(Error::Protocol("packet header missing"));
            };
            let len = u16::from_be_bytes([l0, l1]) as usize;
            if len < HEADER || typ != PKT_REPLY {
                return Err(Error::Protocol("a packet that is not a reply"));
            }
            if let Err(e) = self.fill_raw(len).await {
                return Err(Error::Io(e));
            }
            let payload = self.inb.get(self.ir + HEADER..self.ir + len).unwrap_or_default();
            let mut joint = [0u8; 26];
            let head = payload.get(..13).unwrap_or(payload);
            if let (Some(a), Some(b)) = (joint.get_mut(..carried), carry.get(13 - carried..)) {
                a.copy_from_slice(b);
            }
            if let Some(b) = joint.get_mut(carried..carried + head.len()) {
                b.copy_from_slice(head);
            }
            let joint = joint.get(..carried + head.len()).unwrap_or_default();
            scan_tx(joint, carried, &mut self.cancel_tx);
            scan_tx(payload, payload.len(), &mut self.cancel_tx);
            let k = payload.len();
            if k >= carry.len() {
                if let Some(t) = payload.get(k - carry.len()..) {
                    carry.copy_from_slice(t);
                }
                carried = carry.len();
            } else {
                carry.rotate_left(k);
                if let Some(t) = carry.get_mut(13 - k..) {
                    t.copy_from_slice(payload);
                }
                carried = (carried + k).min(carry.len());
            }
            self.ir += len;
            if status & STATUS_EOM != 0 {
                if let (13, [TOK_DONE, s0, s1, ..]) = (carried, carry) {
                    if u16::from_le_bytes([s0, s1]) & DONE_ATTN != 0 {
                        break;
                    }
                }
                carried = 0;
            }
        }
        self.eom = true;
        self.awaiting = false;
        self.interrupted = false;
        Ok(())
    }

    /// Reads a whole reply of at most `limit` bytes, for the short replies
    /// of the login, returning where it lies in `buf`.
    pub(crate) async fn read_message(&mut self, limit: usize) -> Result<(usize, usize)> {
        self.start_reply();
        while !self.eom {
            if self.w - self.r > limit {
                return Err(Error::Protocol("a reply before login larger than allowed"));
            }
            self.read_packet().await?;
        }
        let s = self.r;
        self.r = self.w;
        Ok((s, self.w))
    }

    // ---- reading tokens ---------------------------------------------------

    #[inline(always)]
    pub(crate) fn avail(&self) -> usize {
        self.w - self.r
    }

    /// The bytes `s..e` of the read buffer; empty if they are not there.
    #[inline(always)]
    pub(crate) fn bytes(&self, s: usize, e: usize) -> &[u8] {
        self.buf.get(s..e).unwrap_or_default()
    }

    /// Takes the next `n` bytes, returning where they start in `buf`. They
    /// stay there until the next read, or, from `mark`, until `mark` moves.
    #[inline]
    pub(crate) async fn take(&mut self, n: usize) -> Result<usize> {
        if self.avail() < n {
            self.fill(n).await?;
        }
        let s = self.r;
        self.r += n;
        Ok(s)
    }

    #[inline]
    pub(crate) async fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let s = self.take(N).await?;
        self.buf.get(s..s + N).and_then(|b| <[u8; N]>::try_from(b).ok()).ok_or(Error::Protocol("read out of bounds"))
    }

    #[inline]
    pub(crate) async fn u8(&mut self) -> Result<u8> {
        if let Some(&b) = self.buf.get(self.r).filter(|_| self.r < self.w) {
            self.r += 1;
            return Ok(b);
        }
        self.array::<1>().await.map(|[b]| b)
    }

    #[inline]
    pub(crate) async fn u16(&mut self) -> Result<u16> {
        self.array().await.map(u16::from_le_bytes)
    }

    #[inline]
    pub(crate) async fn u32(&mut self) -> Result<u32> {
        self.array().await.map(u32::from_le_bytes)
    }

    #[inline]
    pub(crate) async fn u64(&mut self) -> Result<u64> {
        self.array().await.map(u64::from_le_bytes)
    }

    /// Discards `n` bytes of the reply.
    pub(crate) async fn skip(&mut self, mut n: usize) -> Result<()> {
        while n > 0 {
            if self.r == self.w {
                self.fill(1).await?;
            }
            let k = n.min(self.w - self.r);
            self.r += k;
            n -= k;
        }
        Ok(())
    }

    /// Reads a B_VARCHAR (a length in characters, one byte, then UTF-16)
    /// into `out`, replacing what it held.
    pub(crate) async fn b_varchar(&mut self, out: &mut String) -> Result<()> {
        let n = self.u8().await? as usize;
        self.utf16(2 * n, out).await
    }

    /// Reads a US_VARCHAR (a length in characters, two bytes, then UTF-16).
    pub(crate) async fn us_varchar(&mut self, out: &mut String) -> Result<()> {
        let n = self.u16().await? as usize;
        self.utf16(2 * n, out).await
    }

    async fn utf16(&mut self, bytes: usize, out: &mut String) -> Result<()> {
        let s = self.take(bytes).await?;
        let b = self.bytes(s, s + bytes);
        // Reused, and compared first, so that a name read again allocates nothing.
        if !same_utf16(b, out) {
            out.clear();
            out.push_str(&crate::proto::utf16_string(b));
        }
        Ok(())
    }

    /// Skips a B_VARCHAR.
    pub(crate) async fn skip_b_varchar(&mut self) -> Result<()> {
        let n = self.u8().await? as usize;
        self.skip(2 * n).await
    }

    /// Skips a US_VARCHAR.
    pub(crate) async fn skip_us_varchar(&mut self) -> Result<()> {
        let n = self.u16().await? as usize;
        self.skip(2 * n).await
    }
}

/// Whether UTF-16LE `b` spells `s`.
fn same_utf16(b: &[u8], s: &str) -> bool {
    if s.is_ascii() {
        return b.len() == 2 * s.len() && b.chunks_exact(2).zip(s.bytes()).all(|(u, c)| u == [c, 0]);
    }
    let mut units = s.encode_utf16();
    b.chunks_exact(2).all(|u| units.next().map(u16::to_le_bytes).is_some_and(|x| x == u)) && units.next().is_none()
}

/// Reads exactly `buf.len()` bytes.
#[cfg_attr(not(feature = "tls"), allow(dead_code))]
pub(crate) async fn read_exact<T: Transport + ?Sized>(t: &mut T, mut buf: &mut [u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match transport::read(t, buf).await? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => buf = buf.get_mut(n..).unwrap_or_default(),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_transactions_in_dropped_replies() {
        let begin = [0xe3, 0x0b, 0, 8, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0];
        let commit = [0xe3, 0x0b, 0, 9, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8];
        let mut tx = None;
        scan_tx(&[0xd1, 1, 2], 3, &mut tx);
        assert_eq!(tx, None);
        let mut b = vec![0xfd, 0, 0];
        b.extend_from_slice(&begin);
        scan_tx(&b, b.len(), &mut tx);
        assert_eq!(tx, Some([1, 2, 3, 4, 5, 6, 7, 8]));
        b.extend_from_slice(&commit);
        scan_tx(&b, b.len(), &mut tx);
        assert_eq!(tx, Some([0; 8]));
        // Only matches that start before `starts`: the rest are another's.
        let mut tx = None;
        scan_tx(&begin, 0, &mut tx);
        assert_eq!(tx, None);
        // Short or broken input finds nothing and does not panic.
        scan_tx(&begin[..13], 13, &mut tx);
        scan_tx(&[], 5, &mut tx);
        assert_eq!(tx, None);
    }

    #[test]
    fn compares_utf16() {
        let mut b = Vec::new();
        put_utf16(&mut b, "naïve");
        assert!(same_utf16(&b, "naïve"));
        assert!(!same_utf16(&b, "naive"));
        assert!(!same_utf16(&b, "naïv"));
        assert!(same_utf16(&[], ""));
        assert!(same_utf16(&[b'i', 0, b'd', 0], "id"));
        assert!(!same_utf16(&[b'i', 0], "id"));
    }
}
