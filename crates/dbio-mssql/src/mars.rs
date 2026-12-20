//! MARS: several sessions on one connection, through the Session
//! Multiplexing Protocol (SMP, MS-SMP).
//!
//! Each session is a [`Session`], a transport of its own for a connection
//! core of its own: what it writes goes out as SMP DATA frames of its
//! session id, one TDS packet a frame, and what it reads is what the
//! server sent that id. The sessions share the socket behind a mutex,
//! taken only inside a poll, never across a wait: whichever session reads
//! the socket hands frames for the others to their inboxes and wakes them.
//! Flow control is SMP's: a session sends up to the window the server
//! grants and grants the server a window that grows as it reads, as
//! ADO.NET's managed SNI does.

use crate::io::Wire;
use dbio_core::transport::Transport;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

const SMID: u8 = 0x53;
const SYN: u8 = 0x01;
const ACK: u8 = 0x02;
const FIN: u8 = 0x04;
const DATA: u8 = 0x08;
/// An SMP header's length.
pub(crate) const HDR: usize = 16;
/// The window either side starts with.
const START_WINDOW: u32 = 4;
/// How far the window granted may fall behind before an ACK raises it.
const ACK_THRESHOLD: u32 = 2;
/// The largest frame taken: a TDS packet is at most 32 KiB.
const MAX_FRAME: usize = HDR + 32 * 1024;
/// Read buffer kept between replies; one that grew past it shrinks back.
const READ_KEEP: usize = 64 * 1024;
/// What an idle inbox may hold on to.
const INBOX_KEEP: usize = 64 * 1024;

fn bad(m: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, m)
}

fn poisoned() -> io::Error {
    io::Error::other("a MARS session's lock was poisoned")
}

/// One session's state.
struct Sess {
    id: u16,
    /// The next sequence number to send.
    seq: u32,
    /// Frames may be sent while `seq` is below this.
    send_hw: u32,
    /// The window granted the server, raised with each frame read.
    recv_hw: u32,
    /// What the server was last told of `recv_hw`.
    last_ack: u32,
    /// What the server sent this session, not yet read.
    inbox: Vec<u8>,
    ir: usize,
    /// The server closed the session.
    fin: bool,
    /// A task waiting to read, or to send once the window opens.
    waker: Option<Waker>,
}

/// The socket and the sessions on it.
pub(crate) struct Mux<S> {
    wire: Wire<S>,
    sessions: Vec<Sess>,
    next_id: u16,
    /// Bytes read from the socket, frames not yet taken.
    rbuf: Vec<u8>,
    rr: usize,
    rw: usize,
    /// Frames to write, from `wpos`.
    wbuf: Vec<u8>,
    wpos: usize,
    /// The socket failed or closed: every session sees it.
    dead: Option<io::ErrorKind>,
    /// The session whose task the socket wakes, the last to wait on it.
    reader: Option<u16>,
}

impl<S> Mux<S> {
    fn sess(&mut self, id: u16) -> io::Result<&mut Sess> {
        self.sessions.iter_mut().find(|s| s.id == id).ok_or_else(|| bad("a MARS session that is closed"))
    }

    /// Adds a frame header (and `body`) for session `s` to the write buffer.
    fn frame(wbuf: &mut Vec<u8>, s: &mut Sess, flags: u8, body: &[u8]) {
        let seq = if flags & (ACK | FIN) != 0 {
            s.seq.wrapping_sub(1)
        } else {
            let q = s.seq;
            s.seq = s.seq.wrapping_add(1);
            q
        };
        s.last_ack = s.recv_hw;
        let len = (HDR + body.len()) as u32;
        let id = s.id.to_le_bytes();
        let mut h = [0u8; HDR];
        h[0] = SMID;
        h[1] = flags;
        h[2] = id[0];
        h[3] = id[1];
        h[4..8].copy_from_slice(&len.to_le_bytes());
        h[8..12].copy_from_slice(&seq.to_le_bytes());
        h[12..16].copy_from_slice(&s.recv_hw.to_le_bytes());
        wbuf.extend_from_slice(&h);
        wbuf.extend_from_slice(body);
    }
}

impl<S: Transport> Mux<S> {
    /// Writes out what the write buffer holds.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.wpos < self.wbuf.len() {
            let rest = self.wbuf.get(self.wpos..).unwrap_or_default();
            match self.wire.poll_write(cx, rest) {
                Poll::Ready(Ok(0)) => return Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                Poll::Ready(Ok(n)) => self.wpos += n,
                Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
                Poll::Ready(Err(e)) => {
                    self.dead = Some(e.kind());
                    return Poll::Ready(Err(e));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        self.wbuf.clear();
        self.wpos = 0;
        if self.wbuf.capacity() > READ_KEEP {
            self.wbuf.shrink_to(READ_KEEP);
        }
        self.wire.poll_flush(cx)
    }

    /// Reads from the socket and hands out the whole frames that came;
    /// ready once at least one did.
    fn poll_pump(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(k) = self.dead {
            return Poll::Ready(Err(k.into()));
        }
        // ACKs owed go out first: the server may be waiting on one.
        if self.wpos < self.wbuf.len() {
            if let Poll::Ready(Err(e)) = self.poll_drain(cx) {
                return Poll::Ready(Err(e));
            }
        }
        loop {
            if self.take_frames()? {
                return Poll::Ready(Ok(()));
            }
            if self.rr == self.rw {
                self.rr = 0;
                self.rw = 0;
                if self.rbuf.len() > READ_KEEP {
                    self.rbuf.truncate(READ_KEEP);
                    self.rbuf.shrink_to_fit();
                }
            } else if self.rr > 0 && self.rbuf.len() - self.rw < HDR {
                self.rbuf.copy_within(self.rr..self.rw, 0);
                self.rw -= self.rr;
                self.rr = 0;
            }
            // Room for the frame under way, as long as its header says.
            let need = match self.rbuf.get(self.rr + 4..self.rr + 8) {
                Some(&[a, b, c, d]) => (u32::from_le_bytes([a, b, c, d]) as usize).max(HDR),
                _ => HDR,
            };
            if self.rbuf.len() < self.rr + need {
                if self.rr > 0 {
                    self.rbuf.copy_within(self.rr..self.rw, 0);
                    self.rw -= self.rr;
                    self.rr = 0;
                }
                if self.rbuf.len() < need {
                    self.rbuf.resize(need, 0);
                }
            }
            let rw = self.rw;
            let spare = self.rbuf.get_mut(rw..).unwrap_or_default();
            match self.wire.poll_read(cx, spare) {
                Poll::Ready(Ok(0)) => {
                    self.dead = Some(io::ErrorKind::UnexpectedEof);
                    for s in &mut self.sessions {
                        s.fin = true;
                        if let Some(w) = s.waker.take() {
                            w.wake();
                        }
                    }
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Ok(n)) => self.rw += n,
                Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
                Poll::Ready(Err(e)) => {
                    if e.kind() != io::ErrorKind::TimedOut {
                        self.dead = Some(e.kind());
                    }
                    return Poll::Ready(Err(e));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    /// Takes the whole frames read; whether there were any.
    fn take_frames(&mut self) -> io::Result<bool> {
        let mut any = false;
        while let Some(h) = self.rbuf.get(self.rr..self.rr + HDR).filter(|_| self.rw - self.rr >= HDR) {
            let mut b = [0u8; HDR];
            b.copy_from_slice(h);
            let [smid, flags, i0, i1, l0, l1, l2, l3, _, _, _, _, w0, w1, w2, w3] = b;
            if smid != SMID {
                return Err(bad("not an SMP frame"));
            }
            let len = u32::from_le_bytes([l0, l1, l2, l3]) as usize;
            if !(HDR..=MAX_FRAME).contains(&len) {
                return Err(bad("an SMP frame of a length out of range"));
            }
            if self.rw - self.rr < len {
                break;
            }
            let id = u16::from_le_bytes([i0, i1]);
            let window = u32::from_le_bytes([w0, w1, w2, w3]);
            let (s, e) = (self.rr + HDR, self.rr + len);
            self.rr += len;
            any = true;
            let Some(sess) = self.sessions.iter_mut().find(|s| s.id == id) else {
                // A session already closed here: what it still gets is dropped.
                continue;
            };
            sess.send_hw = window;
            match flags {
                DATA => {
                    if sess.ir == sess.inbox.len() {
                        sess.inbox.clear();
                        sess.ir = 0;
                    }
                    sess.inbox.extend_from_slice(self.rbuf.get(s..e).unwrap_or_default());
                    sess.recv_hw = sess.recv_hw.wrapping_add(1);
                    if sess.recv_hw.wrapping_sub(sess.last_ack) > ACK_THRESHOLD {
                        Self::frame(&mut self.wbuf, sess, ACK, &[]);
                    }
                }
                ACK => {}
                FIN => sess.fin = true,
                _ => return Err(bad("an SMP frame of an unknown kind")),
            }
            if let Some(w) = sess.waker.take() {
                w.wake();
            }
        }
        Ok(any)
    }
}

/// One MARS session: a transport for a connection core.
pub(crate) struct Session<S> {
    mux: Arc<Mutex<Mux<S>>>,
    id: u16,
}

impl<S> Session<S> {
    fn lock(&self) -> io::Result<MutexGuard<'_, Mux<S>>> {
        self.mux.lock().map_err(|_| poisoned())
    }

    /// Runs `f` on the socket under the sessions.
    pub(crate) fn with_wire<T>(&self, f: impl FnOnce(&mut Wire<S>) -> T) -> io::Result<T> {
        Ok(f(&mut self.lock()?.wire))
    }
}

impl<S: Transport> Session<S> {
    /// Starts multiplexing the connection: the first session, opened.
    pub(crate) fn start(wire: Wire<S>) -> io::Result<Self> {
        let mux = Mux {
            wire,
            sessions: Vec::new(),
            next_id: 0,
            rbuf: vec![0; READ_KEEP],
            rr: 0,
            rw: 0,
            wbuf: Vec::with_capacity(8 * 1024),
            wpos: 0,
            dead: None,
            reader: None,
        };
        Self::open(&Arc::new(Mutex::new(mux)))
    }

    /// Opens another session beside this one.
    pub(crate) fn another(&self) -> io::Result<Self> {
        Self::open(&self.mux)
    }

    fn open(mux: &Arc<Mutex<Mux<S>>>) -> io::Result<Self> {
        let mut m = mux.lock().map_err(|_| poisoned())?;
        if let Some(k) = m.dead {
            return Err(k.into());
        }
        let mut id = m.next_id;
        let mut tries = 0u32;
        while m.sessions.iter().any(|s| s.id == id) {
            id = id.wrapping_add(1);
            tries += 1;
            if tries > u32::from(u16::MAX) {
                return Err(io::Error::other("every MARS session id is in use"));
            }
        }
        m.next_id = id.wrapping_add(1);
        let mut s = Sess {
            id,
            seq: 0,
            send_hw: START_WINDOW,
            recv_hw: START_WINDOW,
            last_ack: START_WINDOW,
            inbox: Vec::new(),
            ir: 0,
            fin: false,
            waker: None,
        };
        // The SYN goes out with the session's first request.
        Mux::<S>::frame(&mut m.wbuf, &mut s, SYN, &[]);
        m.sessions.push(s);
        drop(m);
        Ok(Session { mux: mux.clone(), id })
    }

    /// Whether no other session is open on the connection.
    pub(crate) fn alone(&self) -> bool {
        self.lock().is_ok_and(|m| m.sessions.len() <= 1)
    }

    /// Whether the session has nothing unread and the socket is sound.
    pub(crate) fn idle_ok(&self) -> bool {
        let Ok(mut m) = self.lock() else { return false };
        if m.dead.is_some() {
            return false;
        }
        let id = self.id;
        m.sess(id).is_ok_and(|s| s.ir == s.inbox.len() && !s.fin)
    }
}

impl<S> Session<S> {
    /// Ends this session: a FIN to the server, and nothing more read or
    /// sent for it. The socket is closed with the last session.
    pub(crate) fn close(&mut self, shutdown: impl FnOnce(&mut Wire<S>)) {
        let Ok(mut m) = self.mux.lock() else { return };
        let Some(i) = m.sessions.iter().position(|s| s.id == self.id) else { return };
        let mut s = m.sessions.swap_remove(i);
        if m.reader == Some(self.id) {
            // The socket wakes no one now: the sessions waiting poll again,
            // and one of them waits on it.
            m.reader = None;
            for o in &mut m.sessions {
                if let Some(w) = o.waker.take() {
                    w.wake();
                }
            }
        }
        if m.sessions.is_empty() {
            shutdown(&mut m.wire);
        } else if m.dead.is_none() {
            // The FIN goes out with the next frame any session sends.
            Mux::<S>::frame(&mut m.wbuf, &mut s, FIN, &[]);
        }
    }
}

impl<S> Drop for Session<S> {
    fn drop(&mut self) {
        self.close(|_| {});
    }
}

impl<S: Transport> Transport for Session<S> {
    const BLOCKING: bool = S::BLOCKING;

    fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        let id = self.id;
        let mut m = match self.lock() {
            Ok(m) => m,
            Err(e) => return Poll::Ready(Err(e)),
        };
        loop {
            let s = match m.sess(id) {
                Ok(s) => s,
                Err(e) => return Poll::Ready(Err(e)),
            };
            if s.ir < s.inbox.len() {
                let src = s.inbox.get(s.ir..).unwrap_or_default();
                let n = src.len().min(buf.len());
                if let (Some(d), Some(f)) = (buf.get_mut(..n), src.get(..n)) {
                    d.copy_from_slice(f);
                }
                s.ir += n;
                if s.ir == s.inbox.len() {
                    s.inbox.clear();
                    s.ir = 0;
                    if s.inbox.capacity() > INBOX_KEEP {
                        s.inbox.shrink_to(INBOX_KEEP);
                    }
                }
                return Poll::Ready(Ok(n));
            }
            if s.fin {
                return Poll::Ready(Ok(0));
            }
            match m.poll_pump(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {
                    m.reader = Some(id);
                    if let Ok(s) = m.sess(id) {
                        s.waker = Some(cx.waker().clone());
                    }
                    return Poll::Pending;
                }
            }
        }
    }

    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let id = self.id;
        let mut m = match self.lock() {
            Ok(m) => m,
            Err(e) => return Poll::Ready(Err(e)),
        };
        if let Some(k) = m.dead {
            return Poll::Ready(Err(k.into()));
        }
        // What is queued goes first, so that frames keep their order.
        match m.poll_drain(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        }
        // As many whole TDS packets as the window lets go, a frame each.
        let mut taken = 0;
        loop {
            let rest = buf.get(taken..).unwrap_or_default();
            if rest.is_empty() {
                break;
            }
            let open = match m.sess(id) {
                Ok(s) => s.send_hw.wrapping_sub(s.seq) as i32 > 0,
                Err(e) => return Poll::Ready(Err(e)),
            };
            if !open {
                if taken > 0 {
                    break;
                }
                // The window is shut: read until the server opens it.
                match m.poll_pump(cx) {
                    Poll::Ready(Ok(())) => continue,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        m.reader = Some(id);
                        if let Ok(s) = m.sess(id) {
                            s.waker = Some(cx.waker().clone());
                        }
                        return Poll::Pending;
                    }
                }
            }
            let n = match rest.get(2..4) {
                Some(&[a, b]) => (u16::from_be_bytes([a, b]) as usize).clamp(1, rest.len()),
                _ => rest.len(),
            };
            let Mux { wbuf, sessions, .. } = &mut *m;
            let Some(s) = sessions.iter_mut().find(|s| s.id == id) else {
                return Poll::Ready(Err(bad("a MARS session that is closed")));
            };
            Mux::<S>::frame(wbuf, s, DATA, rest.get(..n).unwrap_or_default());
            taken += n;
        }
        match m.poll_drain(cx) {
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            // Taken: what is still queued goes out with the flush.
            _ => Poll::Ready(Ok(taken)),
        }
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.lock() {
            Ok(mut m) => m.poll_drain(cx),
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// A transport that answers from a script and keeps what is written.
    #[derive(Default)]
    struct Script {
        input: VecDeque<u8>,
        output: Vec<u8>,
    }

    impl Transport for Script {
        const BLOCKING: bool = true;
        fn poll_read(&mut self, _: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
            let n = buf.len().min(self.input.len()).min(7);
            for b in buf.iter_mut().take(n) {
                *b = self.input.pop_front().unwrap_or(0);
            }
            Poll::Ready(Ok(n))
        }
        fn poll_write(&mut self, _: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            self.output.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn frame(flags: u8, id: u16, seq: u32, window: u32, body: &[u8]) -> Vec<u8> {
        let mut f = vec![SMID, flags];
        f.extend_from_slice(&id.to_le_bytes());
        f.extend_from_slice(&((HDR + body.len()) as u32).to_le_bytes());
        f.extend_from_slice(&seq.to_le_bytes());
        f.extend_from_slice(&window.to_le_bytes());
        f.extend_from_slice(body);
        f
    }

    fn cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    #[test]
    fn sessions_share_the_socket() {
        let mut a = Session::start(Wire::Plain(Script::default())).unwrap();
        let mut b = a.another().unwrap();
        // A packet each, then the SYNs go first.
        let pa = [4u8, 1, 0, 9, 0, 0, 1, 0, 0xaa];
        let pb = [4u8, 1, 0, 10, 0, 0, 1, 0, 0xbb, 0xcc];
        assert!(matches!(a.poll_write(&mut cx(), &pa), Poll::Ready(Ok(9))));
        assert!(matches!(b.poll_write(&mut cx(), &pb), Poll::Ready(Ok(10))));
        let out = a.with_wire(|w| match w {
            Wire::Plain(s) => std::mem::take(&mut s.output),
            _ => Vec::new(),
        });
        let mut want = frame(SYN, 0, 0, 4, &[]);
        want.extend(frame(SYN, 1, 0, 4, &[]));
        want.extend(frame(DATA, 0, 1, 4, &pa));
        want.extend(frame(DATA, 1, 1, 4, &pb));
        assert_eq!(out.unwrap(), want);

        // Replies for b then a, read by a: b's waits in its inbox.
        let mut input = frame(DATA, 1, 1, 5, b"for b");
        input.extend(frame(DATA, 0, 1, 6, b"for a"));
        a.with_wire(|w| {
            if let Wire::Plain(s) = w {
                s.input.extend(input);
            }
        })
        .unwrap();
        let mut buf = [0u8; 16];
        let Poll::Ready(Ok(n)) = a.poll_read(&mut cx(), &mut buf) else { panic!() };
        assert_eq!(&buf[..n], b"for a");
        let Poll::Ready(Ok(n)) = b.poll_read(&mut cx(), &mut buf) else { panic!() };
        assert_eq!(&buf[..n], b"for b");
    }

    #[test]
    fn a_shut_window_waits_for_the_server() {
        let mut a = Session::start(Wire::Plain(Script::default())).unwrap();
        let p = [4u8, 0, 0, 8, 0, 0, 1, 0];
        let mut four = Vec::new();
        for _ in 0..4 {
            four.extend_from_slice(&p);
        }
        // seq 0 went to the SYN: three DATA frames fit a window of four.
        assert!(matches!(a.poll_write(&mut cx(), &four), Poll::Ready(Ok(24))));
        // The rest waits for an ACK, which the server then sends.
        a.with_wire(|w| {
            if let Wire::Plain(s) = w {
                s.input.extend(frame(ACK, 0, 0, 8, &[]));
            }
        })
        .unwrap();
        assert!(matches!(a.poll_write(&mut cx(), &p), Poll::Ready(Ok(8))));
    }

    #[test]
    fn broken_frames_are_errors() {
        for input in [vec![0u8; 20], frame(DATA, 0, 1, 4, &[]).into_iter().take(10).collect(), {
            let mut f = frame(DATA, 0, 1, 4, &[]);
            f[4] = 3;
            f
        }] {
            let mut a = Session::start(Wire::Plain(Script::default())).unwrap();
            a.with_wire(|w| {
                if let Wire::Plain(s) = w {
                    s.input.extend(input);
                }
            })
            .unwrap();
            let mut buf = [0u8; 8];
            assert!(!matches!(a.poll_read(&mut cx(), &mut buf), Poll::Ready(Ok(n)) if n > 0));
        }
    }
}
