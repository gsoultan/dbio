//! Unary gRPC calls over HTTP/2 (RFC 9113), on one connection, one call at
//! a time: in plain text with prior knowledge (h2c) or over TLS.
//!
//! A call's HEADERS and DATA frames, and any control frame owed, go out in
//! one write when the flow-control windows allow, which the client's
//! settings make large; its response is read frame by frame into a buffer
//! the connection keeps, the message's DATA gathered into another. The
//! client sets the server's HPACK table to size 0, so no header state
//! outlives a header block.

use super::hpack;
use crate::error::{DbError, Error, Result};
use dbio_core::connect::Connect;
use dbio_core::gzip::{self, Gzip};
use dbio_core::kept::Rest;
use dbio_core::transport;
use std::io;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// The largest frame the client takes: HTTP/2's default, so no setting.
const FRAME_MAX: usize = 16384;
const READ_BUF: usize = 64 << 10;
/// Requests this long or longer are sent gzipped, when compression is on:
/// below it the packing costs more CPU than the bytes it saves.
pub(crate) const COMPRESS_MIN: usize = 1024;
/// The largest flow-control window.
const WINDOW_MAX: i64 = (1 << 31) - 1;
/// The longest header block taken.
const BLOCK_MAX: usize = 256 << 10;
/// A buffer grown past this for a large response is shrunk back before the
/// next call.
const BUF_KEEP: usize = 16 << 20;

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const PUSH_PROMISE: u8 = 5;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const WINDOW_UPDATE: u8 = 8;
const CONTINUATION: u8 = 9;

const END_STREAM: u8 = 0x1;
const ACK: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;

/// gRPC status codes.
pub(crate) const CANCELLED: u32 = 1;
pub(crate) const INTERNAL: u32 = 13;
pub(crate) const UNAVAILABLE: u32 = 14;

const BAD: Error = Error::Protocol("a malformed HTTP/2 frame");

/// The buffers of a connection, kept for the next when it closes.
#[derive(Default)]
pub(crate) struct Bufs {
    buf: Vec<u8>,
    out: Vec<u8>,
    body: Vec<u8>,
}

/// What has come of the call's response so far.
#[derive(Default)]
struct Resp {
    /// The first header block has been read.
    headers: bool,
    http_status: u16,
    grpc_status: Option<u32>,
    /// The stream ended.
    ended: bool,
    /// A header block is open, waiting on CONTINUATION frames: its stream,
    /// and whether it ends the stream.
    block: Option<(u32, bool)>,
}

pub(crate) struct H2<S> {
    pub(crate) stream: S,
    /// Read: `head..tail` is what has not been taken.
    buf: Vec<u8>,
    head: usize,
    tail: usize,
    out: Vec<u8>,
    /// Control frames owed the server, sent with the next write.
    pending: Vec<u8>,
    /// A header block being gathered, and the strings it decodes to.
    block: Vec<u8>,
    scratch: Vec<u8>,
    /// The response's DATA: a length-prefixed message.
    body: Vec<u8>,
    /// The last call's grpc-message.
    message: Vec<u8>,
    /// The header fields every call sends after `:path`.
    fixed: Vec<u8>,
    /// gzip for messages of [`COMPRESS_MIN`] bytes or more, when asked
    /// for; the packed request, and an answer unpacked.
    gzip: Option<Gzip>,
    zout: Vec<u8>,
    zin: Vec<u8>,
    https: bool,
    id: u32,
    next_id: u32,
    /// The server's SETTINGS_MAX_FRAME_SIZE and SETTINGS_INITIAL_WINDOW_SIZE.
    peer_frame: usize,
    peer_window: i64,
    /// The send windows: the connection's, and the call's stream's.
    conn_window: i64,
    stream_window: i64,
    /// DATA received and not yet given back to the connection's window.
    owed: u64,
    /// Bytes read for the current call: none means the server closed a
    /// kept-alive connection before it answered.
    pub(crate) got: usize,
    /// Set from a call's write until its response is read to its end. Still
    /// set at the next call, it means a future was dropped mid-exchange and
    /// the connection cannot be used again.
    pub(crate) interrupted: bool,
    /// Calls answered on this connection.
    pub(crate) served: u64,
    /// Since when the connection rests.
    rest: Rest,
    /// The server is going away: the connection takes no more calls.
    pub(crate) goaway: bool,
    /// The server did not process the call (GOAWAY or REFUSED_STREAM): it
    /// can be sent again on another connection.
    pub(crate) refused: bool,
}

/// Appends a frame header.
fn frame_head(out: &mut Vec<u8>, len: usize, kind: u8, flags: u8, stream: u32) {
    let len = len as u32;
    out.extend_from_slice(&[(len >> 16) as u8, (len >> 8) as u8, len as u8, kind, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
}

fn be32(b: &[u8], at: usize) -> u32 {
    b.get(at..at + 4).and_then(|s| <[u8; 4]>::try_from(s).ok()).map_or(0, u32::from_be_bytes)
}

/// Makes room for `extra` more bytes in `v`, with up to 64 KiB to spare:
/// the control frames owed and the answers vary in length from call to
/// call, and one a few bytes longer than any before must not reallocate on
/// a warm connection.
fn room(v: &mut Vec<u8>, extra: usize) {
    let need = v.len().saturating_add(extra);
    if v.capacity() < need {
        v.reserve(need.saturating_add(need.min(64 << 10)).next_power_of_two() - v.len());
    }
}

impl<S: Connect> H2<S> {
    /// A connection over `stream`: `fixed` is the header block's fields
    /// after `:path`.
    /// With `gzip`, requests of [`COMPRESS_MIN`] bytes or more are sent
    /// packed, and packed answers are taken: the caller's `fixed` then
    /// carries `grpc-encoding` and `grpc-accept-encoding`.
    pub(crate) fn new(stream: S, bufs: Bufs, fixed: &[u8], https: bool, gzip: bool) -> Self {
        let Bufs { mut buf, mut out, mut body } = bufs;
        if buf.len() < READ_BUF {
            buf.resize(READ_BUF, 0);
        }
        out.clear();
        body.clear();
        H2 {
            stream,
            buf,
            head: 0,
            tail: 0,
            out,
            pending: Vec::with_capacity(256),
            block: Vec::with_capacity(1024),
            scratch: Vec::with_capacity(256),
            body,
            message: Vec::new(),
            fixed: fixed.to_vec(),
            gzip: gzip.then(Gzip::new),
            zout: Vec::new(),
            zin: Vec::new(),
            https,
            id: 0,
            next_id: 1,
            peer_frame: FRAME_MAX,
            peer_window: 65535,
            conn_window: 65535,
            stream_window: 0,
            owed: 0,
            got: 0,
            interrupted: false,
            served: 0,
            rest: Rest::new(),
            goaway: false,
            refused: false,
        }
    }

    /// Whether a connection that rested is still open, found without a round
    /// trip: before a call that cannot be made twice. What the server sent
    /// meanwhile, such as a PING, is kept for the call to read.
    pub(crate) fn open_still(&mut self) -> bool {
        if !self.rest.is_long() {
            return true;
        }
        if self.head == self.tail {
            self.head = 0;
            self.tail = 0;
        }
        let room = self.buf.get_mut(self.tail..).unwrap_or_default();
        if room.is_empty() {
            return true;
        }
        match self.stream.try_read(room) {
            Ok(0) => false,
            Ok(n) => {
                self.tail += n;
                true
            }
            Err(e) => matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted),
        }
    }

    /// Whether the connection can take another call.
    pub(crate) fn usable(&self) -> bool {
        !self.interrupted && !self.goaway && self.next_id < (1 << 31) - 2
    }

    /// Sends the preface and the client's settings, and reads the server's.
    pub(crate) async fn handshake(&mut self) -> Result<()> {
        self.interrupted = true;
        let o = &mut self.out;
        o.clear();
        o.extend_from_slice(PREFACE);
        // No dynamic HPACK table, no push, the largest stream window.
        frame_head(o, 18, SETTINGS, 0, 0);
        for (id, v) in [(1u16, 0u32), (2, 0), (4, WINDOW_MAX as u32)] {
            o.extend_from_slice(&id.to_be_bytes());
            o.extend_from_slice(&v.to_be_bytes());
        }
        frame_head(o, 4, WINDOW_UPDATE, 0, 0);
        o.extend_from_slice(&((WINDOW_MAX - 65535) as u32).to_be_bytes());
        transport::write_all(&mut self.stream, &self.out).await.map_err(Error::Io)?;
        // The server's preface is a SETTINGS frame.
        let (kind, flags, stream, (s, e)) = self.read_frame().await?;
        if kind != SETTINGS || flags & ACK != 0 || stream != 0 {
            return Err(Error::Protocol("the server does not speak HTTP/2"));
        }
        self.settings(s, e)?;
        self.interrupted = false;
        Ok(())
    }

    /// Applies the server's settings, and owes it their acknowledgement.
    fn settings(&mut self, s: usize, e: usize) -> Result<()> {
        if !(e - s).is_multiple_of(6) {
            return Err(BAD);
        }
        for at in (s..e).step_by(6) {
            let id = u16::from_be_bytes([
                self.buf.get(at).copied().unwrap_or(0),
                self.buf.get(at + 1).copied().unwrap_or(0),
            ]);
            let v = be32(&self.buf, at + 2);
            match id {
                4 => {
                    let v = i64::from(v);
                    if v > WINDOW_MAX {
                        return Err(Error::Protocol("an HTTP/2 window over the largest"));
                    }
                    self.stream_window += v - self.peer_window;
                    self.peer_window = v;
                }
                5 => {
                    if !(16384..=16_777_215).contains(&v) {
                        return Err(Error::Protocol("an invalid HTTP/2 frame size"));
                    }
                    self.peer_frame = v as usize;
                }
                _ => {}
            }
        }
        frame_head(&mut self.pending, 0, SETTINGS, ACK, 0);
        Ok(())
    }

    /// Makes sure `n` bytes are in hand from `head`, reading as needed.
    async fn need(&mut self, n: usize) -> Result<()> {
        while self.tail - self.head < n {
            if self.buf.len() - self.head < n {
                self.buf.copy_within(self.head..self.tail, 0);
                self.tail -= self.head;
                self.head = 0;
                if self.buf.len() < n {
                    self.buf.resize(n.next_power_of_two(), 0);
                }
            }
            let room = self.buf.get_mut(self.tail..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => {
                    self.tail += k;
                    self.got += k;
                }
                Err(e) => return Err(Error::Io(e)),
            }
        }
        Ok(())
    }

    /// Reads a frame: its type, flags, stream and the range of its payload
    /// in the buffer, good until the next read.
    async fn read_frame(&mut self) -> Result<(u8, u8, u32, (usize, usize))> {
        self.need(9).await?;
        let h = self.buf.get(self.head..self.head + 9).unwrap_or_default();
        let Some(&[l0, l1, l2, kind, flags]) = h.first_chunk::<5>() else { return Err(BAD) };
        let id = be32(h, 5);
        let len = usize::from(l0) << 16 | usize::from(l1) << 8 | usize::from(l2);
        if len > FRAME_MAX {
            return Err(Error::Protocol("an HTTP/2 frame over the size the client allows"));
        }
        self.need(9 + len).await?;
        let s = self.head + 9;
        self.head = s + len;
        Ok((kind, flags, id & 0x7fff_ffff, (s, s + len)))
    }

    /// Writes what is in `out` and empties it.
    async fn flush(&mut self) -> Result<()> {
        let r = transport::write_all(&mut self.stream, &self.out).await.map_err(Error::Io);
        self.out.clear();
        r
    }

    /// Moves the control frames owed, and the window given back, into
    /// `out`.
    fn owe(&mut self) {
        // The window updates: one frame of 13 bytes per 2 GiB owed.
        room(&mut self.out, self.pending.len() + 13 * (1 + (self.owed >> 31) as usize));
        self.out.extend_from_slice(&self.pending);
        self.pending.clear();
        if self.owed > 0 {
            let mut left = self.owed;
            while left > 0 {
                let n = left.min(WINDOW_MAX as u64);
                frame_head(&mut self.out, 4, WINDOW_UPDATE, 0, 0);
                self.out.extend_from_slice(&(n as u32).to_be_bytes());
                left -= n;
            }
            self.owed = 0;
        }
    }

    /// Calls `path` with the encoded message `msg`; returns the range of
    /// the response message in [`H2::body`], at most `max` bytes. A status
    /// other than OK is [`Error::Db`].
    pub(crate) async fn call(&mut self, path: &[u8], msg: &[u8], max: usize) -> Result<(usize, usize)> {
        let packed = match &mut self.gzip {
            Some(g) if msg.len() >= COMPRESS_MIN => {
                self.zout.clear();
                g.pack(msg, &mut self.zout);
                // Sent packed only when that is smaller.
                self.zout.len() < msg.len()
            }
            _ => false,
        };
        if !packed {
            return self.send(path, msg, 0, max).await;
        }
        // Lent to the call and given back, so its room is kept.
        let z = std::mem::take(&mut self.zout);
        let r = self.send(path, &z, 1, max).await;
        self.zout = z;
        if self.zout.capacity() > BUF_KEEP {
            self.zout.clear();
            self.zout.shrink_to(READ_BUF);
        }
        r
    }

    /// Sends `msg`, packed if `flag` is 1, and reads the answer.
    async fn send(&mut self, path: &[u8], msg: &[u8], flag: u8, max: usize) -> Result<(usize, usize)> {
        if !self.usable() {
            return Err(Error::Closed);
        }
        self.interrupted = true;
        self.got = 0;
        self.refused = false;
        self.body.clear();
        self.message.clear();
        if self.body.capacity() > BUF_KEEP {
            self.body.shrink_to(READ_BUF);
        }
        let len = u32::try_from(msg.len()).map_err(|_| Error::Usage("a request over 4 GiB"))?;
        let id = self.next_id;
        self.next_id += 2;
        self.id = id;
        self.out.clear();
        self.owe();
        // The header block: POST, the scheme and path, then the fixed
        // fields.
        let b = &mut self.block;
        b.clear();
        hpack::indexed(b, hpack::METHOD_POST);
        hpack::indexed(b, if self.https { hpack::SCHEME_HTTPS } else { hpack::SCHEME_HTTP });
        hpack::literal_indexed_name(b, hpack::NAME_PATH, path);
        b.extend_from_slice(&self.fixed);
        // Everything the request writes: the header block and the message,
        // each in frames with 9-byte heads.
        let frames = (b.len() + 5 + msg.len()) / self.peer_frame.max(1) + 2;
        room(&mut self.out, b.len() + 5 + msg.len() + 9 * frames);
        let mut at = 0;
        let mut first = true;
        while at < b.len() || first {
            let n = (b.len() - at).min(self.peer_frame);
            let last = at + n == b.len();
            let kind = if first { HEADERS } else { CONTINUATION };
            frame_head(&mut self.out, n, kind, if last { END_HEADERS } else { 0 }, id);
            self.out.extend_from_slice(b.get(at..at + n).unwrap_or_default());
            at += n;
            first = false;
        }
        // The message, length-prefixed, in DATA frames as the windows
        // allow.
        self.stream_window = self.peer_window;
        let [l0, l1, l2, l3] = len.to_be_bytes();
        let prefix = [flag, l0, l1, l2, l3];
        let total = 5 + msg.len();
        let mut sent = 0;
        let mut resp = Resp::default();
        while sent < total {
            let room =
                (total - sent).min(self.peer_frame).min(self.conn_window.min(self.stream_window).max(0) as usize);
            if room == 0 {
                // Blocked by flow control: send what there is and read
                // until the server opens a window, or answers.
                self.flush().await?;
                let (kind, flags, stream, range) = self.read_frame().await?;
                if self.frame(kind, flags, stream, range, &mut resp, max)? {
                    self.owe();
                    self.flush().await?;
                }
                if resp.ended {
                    // Answered early: the rest is not wanted.
                    frame_head(&mut self.pending, 4, RST_STREAM, 0, id);
                    self.pending.extend_from_slice(&8u32.to_be_bytes());
                    break;
                }
                continue;
            }
            let end = sent + room == total;
            frame_head(&mut self.out, room, DATA, if end { END_STREAM } else { 0 }, id);
            let from_prefix = prefix.get(sent.min(5)..(sent + room).min(5)).unwrap_or_default();
            self.out.extend_from_slice(from_prefix);
            let m0 = sent.saturating_sub(5);
            let m1 = (sent + room).saturating_sub(5);
            self.out.extend_from_slice(msg.get(m0..m1).unwrap_or_default());
            sent += room;
            self.conn_window -= room as i64;
            self.stream_window -= room as i64;
        }
        if !self.out.is_empty() {
            self.flush().await?;
        }
        while !resp.ended {
            let (kind, flags, stream, range) = self.read_frame().await?;
            if self.frame(kind, flags, stream, range, &mut resp, max)? {
                self.owe();
                self.flush().await?;
            }
        }
        self.finish(&resp, max)
    }

    /// Handles a frame; returns whether something is owed the server now.
    fn frame(
        &mut self,
        kind: u8,
        flags: u8,
        stream: u32,
        (s, e): (usize, usize),
        resp: &mut Resp,
        max: usize,
    ) -> Result<bool> {
        let len = e - s;
        if let Some((open, _)) = resp.block {
            if kind != CONTINUATION || stream != open {
                return Err(Error::Protocol("an HTTP/2 header block cut by another frame"));
            }
        }
        match kind {
            DATA => {
                if stream == 0 {
                    return Err(BAD);
                }
                self.owed += len as u64;
                if stream == self.id && !resp.ended {
                    if !resp.headers {
                        return Err(Error::Protocol("HTTP/2 data before headers"));
                    }
                    let (s, e) = self.unpad(flags, s, e)?;
                    if self.body.len() + (e - s) > max.saturating_add(5) {
                        return Err(Error::Protocol("a response larger than the limit"));
                    }
                    room(&mut self.body, e - s);
                    self.body.extend_from_slice(self.buf.get(s..e).unwrap_or_default());
                    if flags & END_STREAM != 0 {
                        resp.ended = true;
                    }
                }
                Ok(self.owed >= 1 << 30)
            }
            HEADERS => {
                if stream == 0 {
                    return Err(BAD);
                }
                let (mut s, e) = self.unpad(flags, s, e)?;
                if flags & PRIORITY != 0 {
                    s += 5;
                    if s > e {
                        return Err(BAD);
                    }
                }
                self.block.clear();
                self.fragment(s, e)?;
                resp.block = Some((stream, flags & END_STREAM != 0));
                if flags & END_HEADERS != 0 {
                    self.end_block(resp)?;
                }
                Ok(false)
            }
            CONTINUATION => {
                if resp.block.is_none() {
                    return Err(BAD);
                }
                self.fragment(s, e)?;
                if flags & END_HEADERS != 0 {
                    self.end_block(resp)?;
                }
                Ok(false)
            }
            RST_STREAM => {
                if stream == 0 || len != 4 {
                    return Err(BAD);
                }
                if stream == self.id && !resp.ended {
                    let code = be32(&self.buf, s);
                    if code == 7 {
                        // REFUSED_STREAM: not processed.
                        self.refused = true;
                        return Err(Error::Io(io::ErrorKind::ConnectionReset.into()));
                    }
                    let grpc = match code {
                        8 => CANCELLED,
                        11 => UNAVAILABLE,
                        _ => INTERNAL,
                    };
                    resp.ended = true;
                    resp.headers = true;
                    resp.http_status = 200;
                    resp.grpc_status = Some(grpc);
                    self.message.clear();
                    self.message.extend_from_slice(b"the server reset the stream, HTTP/2 error ");
                    put_u32(&mut self.message, code);
                }
                Ok(false)
            }
            SETTINGS => {
                if stream != 0 {
                    return Err(BAD);
                }
                if flags & ACK != 0 {
                    return if len == 0 { Ok(false) } else { Err(BAD) };
                }
                self.settings(s, e)?;
                Ok(true)
            }
            PING => {
                if stream != 0 || len != 8 {
                    return Err(BAD);
                }
                if flags & ACK != 0 {
                    return Ok(false);
                }
                frame_head(&mut self.pending, 8, PING, ACK, 0);
                self.pending.extend_from_slice(self.buf.get(s..e).unwrap_or_default());
                Ok(true)
            }
            GOAWAY => {
                if stream != 0 || len < 8 {
                    return Err(BAD);
                }
                self.goaway = true;
                let last = be32(&self.buf, s) & 0x7fff_ffff;
                if self.id > last && !resp.ended {
                    // The call was not processed.
                    self.refused = true;
                    return Err(Error::Io(io::ErrorKind::ConnectionAborted.into()));
                }
                Ok(false)
            }
            WINDOW_UPDATE => {
                if len != 4 {
                    return Err(BAD);
                }
                let inc = i64::from(be32(&self.buf, s) & 0x7fff_ffff);
                if inc == 0 {
                    return Err(Error::Protocol("an HTTP/2 window update of 0"));
                }
                if stream == 0 {
                    self.conn_window += inc;
                    if self.conn_window > WINDOW_MAX {
                        return Err(Error::Protocol("an HTTP/2 window over the largest"));
                    }
                } else if stream == self.id {
                    self.stream_window += inc;
                    if self.stream_window > WINDOW_MAX {
                        return Err(Error::Protocol("an HTTP/2 window over the largest"));
                    }
                }
                Ok(false)
            }
            PUSH_PROMISE => Err(Error::Protocol("an HTTP/2 push the client turned off")),
            // PRIORITY and frames of unknown types are ignored.
            _ => Ok(false),
        }
    }

    /// The payload without its padding.
    fn unpad(&self, flags: u8, s: usize, e: usize) -> Result<(usize, usize)> {
        if flags & PADDED == 0 {
            return Ok((s, e));
        }
        if e <= s {
            return Err(BAD);
        }
        let pad = usize::from(*self.buf.get(s).ok_or(BAD)?);
        if pad > e - s - 1 {
            return Err(BAD);
        }
        Ok((s + 1, e - pad))
    }

    fn fragment(&mut self, s: usize, e: usize) -> Result<()> {
        if self.block.len() + (e - s) > BLOCK_MAX {
            return Err(Error::Protocol("HTTP/2 headers over 256 KiB"));
        }
        self.block.extend_from_slice(self.buf.get(s..e).unwrap_or_default());
        Ok(())
    }

    /// Reads a whole header block.
    fn end_block(&mut self, resp: &mut Resp) -> Result<()> {
        let Some((stream, end)) = resp.block.take() else { return Err(BAD) };
        if stream != self.id || resp.ended {
            // Another stream's: with no dynamic table, nothing to keep.
            return Ok(());
        }
        let trailers = resp.headers;
        if trailers && !end {
            return Err(Error::Protocol("HTTP/2 trailers that do not end the stream"));
        }
        let H2 { block, scratch, message, .. } = self;
        let mut http_status = resp.http_status;
        let mut grpc_status = resp.grpc_status;
        hpack::decode(block, scratch, |name, value| {
            match name {
                b":status" if !trailers => {
                    http_status = std::str::from_utf8(value).ok().and_then(|v| v.parse().ok()).ok_or(BAD)?;
                }
                b"grpc-status" => {
                    grpc_status = Some(std::str::from_utf8(value).ok().and_then(|v| v.parse().ok()).unwrap_or(2));
                }
                b"grpc-message" => {
                    message.clear();
                    message.extend_from_slice(value.get(..4096).unwrap_or(value));
                }
                _ => {}
            }
            Ok(())
        })?;
        resp.http_status = http_status;
        resp.grpc_status = grpc_status;
        resp.headers = true;
        if end {
            resp.ended = true;
        }
        Ok(())
    }

    /// The outcome of an ended response.
    fn finish(&mut self, resp: &Resp, max: usize) -> Result<(usize, usize)> {
        self.interrupted = false;
        self.served += 1;
        self.rest = Rest::new();
        if resp.http_status != 200 {
            // A proxy, or a server that is not gRPC.
            let code = match resp.http_status {
                400 => INTERNAL,
                401 => 16,
                403 => 7,
                404 => 12,
                429 | 502 | 503 | 504 => UNAVAILABLE,
                _ => 2,
            };
            let mut m = String::from("HTTP ");
            m.push_str(&resp.http_status.to_string());
            return Err(Error::Db(Box::new(DbError { code, message: m, ..Default::default() })));
        }
        match resp.grpc_status {
            None => Err(Error::Db(Box::new(DbError {
                code: INTERNAL,
                message: "the server sent no grpc-status".into(),
                ..Default::default()
            }))),
            Some(0) => {
                let b = &self.body;
                let Some((&[flag, a, b2, c, d], rest)) = b.split_first_chunk::<5>() else {
                    return Err(Error::Db(Box::new(DbError {
                        code: INTERNAL,
                        message: "the server sent no response message".into(),
                        ..Default::default()
                    })));
                };
                if u32::from_be_bytes([a, b2, c, d]) as usize != rest.len() {
                    return Err(Error::Protocol("a gRPC message whose length is not its prefix's"));
                }
                match flag {
                    0 => Ok((5, b.len())),
                    // gzip, the one encoding offered.
                    1 if self.gzip.is_some() => {
                        self.zin.clear();
                        if self.zin.capacity() > BUF_KEEP {
                            self.zin.shrink_to(READ_BUF);
                        }
                        gzip::gunzip(rest, max, &mut self.zin)
                            .map_err(|_| Error::Protocol("a gzip gRPC message that does not unpack"))?;
                        std::mem::swap(&mut self.body, &mut self.zin);
                        Ok((0, self.body.len()))
                    }
                    _ => Err(Error::Protocol("a compressed gRPC message, which was not asked for")),
                }
            }
            Some(code) => {
                let message = dbio_core::url::percent_decode(&String::from_utf8_lossy(&self.message), false)
                    .map(|m| m.into_owned())
                    .unwrap_or_else(|_| String::from_utf8_lossy(&self.message).into_owned());
                Err(Error::Db(Box::new(DbError { code, message, ..Default::default() })))
            }
        }
    }

    /// The bytes of the response body.
    pub(crate) fn slice(&self, (s, e): (usize, usize)) -> &[u8] {
        self.body.get(s..e).unwrap_or_default()
    }

    /// Whether the connection has nothing unread and the server has not
    /// closed it.
    pub(crate) fn idle_ok(&mut self) -> bool {
        self.usable() && self.head == self.tail && self.stream.idle_ok()
    }

    /// Closes the connection and gives back its buffers.
    pub(crate) fn close(mut self) -> Bufs {
        self.stream.shutdown();
        let mut bufs = Bufs {
            buf: std::mem::take(&mut self.buf),
            out: std::mem::take(&mut self.out),
            body: std::mem::take(&mut self.body),
        };
        for b in [&mut bufs.buf, &mut bufs.out, &mut bufs.body] {
            if b.capacity() > BUF_KEEP {
                b.truncate(READ_BUF);
                b.shrink_to(READ_BUF);
            }
        }
        bufs
    }
}

/// Appends a number's decimal digits.
fn put_u32(out: &mut Vec<u8>, n: u32) {
    let mut d = [0u8; 10];
    let mut i = d.len();
    let mut n = n;
    loop {
        i -= 1;
        if let Some(c) = d.get_mut(i) {
            *c = b'0' + (n % 10) as u8;
        }
        n /= 10;
        if n == 0 || i == 0 {
            break;
        }
    }
    out.extend_from_slice(d.get(i..).unwrap_or_default());
}
