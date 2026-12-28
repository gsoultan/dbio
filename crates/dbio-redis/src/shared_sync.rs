//! One blocking connection shared by threads, their commands pipelined
//! without being asked: auto-pipelining for the blocking API.
//!
//! The threads take turns leading. A thread queues its command; if no
//! round trip is out, it takes the connection, writes every command queued
//! so far in one write, reads their replies, and hands each to its thread.
//! Commands queued while that round trip is out wait for the next leader,
//! one of their own threads, so a burst of threads costs a few round trips,
//! not one each.

use crate::blocking::Conn;
use crate::config::Config;
use crate::conn::error_of;
use crate::error::{Error, Result};
use crate::resp::{self, Args, FromReply, Reply};
use dbio_core::transport::block_on;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::Thread;

/// Spare reply buffers kept; a larger buffer than this is let go.
const SPARE_MAX: usize = 256;
const SPARE_KEEP: usize = 64 * 1024;

/// A connection the threads of a process share: each [`cmd`] queues its
/// command, and the commands queued while a round trip is out go together
/// in the next write, their replies read back in order and handed to
/// their threads. Many threads each running one command cost a few writes
/// and reads, not one round trip each.
///
/// It is cheap to clone, and `Send` and `Sync`: the clones share the
/// connection. Replies come back as owned values (`String`, `i64`,
/// `Vec<T>`, ...). Once warm, a command allocates nothing beyond what its
/// reply converts into.
///
/// ```no_run
/// # fn demo() -> dbio_redis::Result<()> {
/// use dbio_redis::SharedConn;
///
/// let conn = SharedConn::connect("redis://localhost:6379")?;
/// std::thread::scope(|s| {
///     for _ in 0..16 {
///         let c = conn.clone();
///         s.spawn(move || c.cmd::<i64, _>(&("INCR", "hits")));
///     }
/// });
/// # Ok(())
/// # }
/// ```
///
/// Blocking commands (`BLPOP`, `XREAD BLOCK`) and subscriptions hold up
/// the commands behind them: run those on a [`Conn`] of their own. A
/// failed read or write closes the connection; the commands waiting on it
/// get [`Error::Closed`], and later ones too.
///
/// [`cmd`]: SharedConn::cmd
#[derive(Clone)]
pub struct SharedConn {
    inner: Arc<Inner>,
}

struct Inner {
    st: Mutex<State>,
}

impl std::fmt::Debug for SharedConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.inner.st.try_lock() {
            Ok(s) => f
                .debug_struct("SharedConn")
                .field("in_flight", &s.slots.len())
                .field("closed", &s.broken)
                .finish_non_exhaustive(),
            Err(_) => f.debug_struct("SharedConn").finish_non_exhaustive(),
        }
    }
}

/// Where a command stands; a waiting thread leaves its handle, to be
/// woken alone when its reply is in or its turn to lead comes.
enum Slot {
    /// Queued, not yet written.
    Queued(Option<Thread>),
    /// Written; its reply is being read.
    Written(Option<Thread>),
    /// Its reply, read.
    Ready(Vec<u8>),
    /// Its thread took the reply, or gave up on a closed connection.
    Taken,
}

struct State {
    /// The connection, taken out by the thread leading a round trip.
    conn: Option<Conn>,
    /// Commands queued and not yet written.
    queued: Vec<u8>,
    /// The number of the first slot.
    base: u64,
    /// Each command from `base` on.
    slots: VecDeque<Slot>,
    /// Reply buffers to reuse.
    spare: Vec<Vec<u8>>,
    /// The leader's buffers for the replies of its round trip, and the
    /// threads it wakes: kept between round trips.
    staging: Vec<Vec<u8>>,
    wake: Vec<Thread>,
    broken: bool,
}

impl State {
    fn slot(&mut self, n: u64) -> Option<&mut Slot> {
        let i = usize::try_from(n.checked_sub(self.base)?).ok()?;
        self.slots.get_mut(i)
    }

    /// Drops the slots at the front whose replies were taken.
    fn trim(&mut self) {
        while matches!(self.slots.front(), Some(Slot::Taken)) {
            self.slots.pop_front();
            self.base += 1;
        }
    }

    fn give_back(&mut self, mut buf: Vec<u8>) {
        if self.spare.len() < SPARE_MAX && buf.capacity() <= SPARE_KEEP {
            buf.clear();
            self.spare.push(buf);
        }
    }

    /// The thread of the first command queued and not written, to lead
    /// the next round trip.
    fn next_leader(&mut self) -> Option<Thread> {
        self.slots.iter_mut().find_map(|s| match s {
            Slot::Queued(t) => Some(t.take()),
            _ => None,
        })?
    }

    /// Closes the connection: every waiting thread is woken to see it.
    fn close(&mut self, wake: &mut Vec<Thread>) {
        self.broken = true;
        self.conn = None;
        for s in self.slots.iter_mut() {
            if let Slot::Queued(t) | Slot::Written(t) = s {
                wake.extend(t.take());
            }
        }
    }
}

/// The connection taken out to lead a round trip: should the round trip
/// fail, the connection is closed and every waiting thread woken.
struct Leading<'a> {
    inner: &'a Inner,
    conn: Option<Conn>,
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else { return };
        drop(conn);
        let Ok(mut s) = self.inner.st.lock() else { return };
        let mut wake = std::mem::take(&mut s.wake);
        s.close(&mut wake);
        drop(s);
        for t in wake.drain(..) {
            t.unpark();
        }
    }
}

impl SharedConn {
    /// Connects with a URL, as [`Conn::connect`].
    pub fn connect(url: &str) -> Result<SharedConn> {
        Ok(SharedConn::new(Conn::connect(url)?))
    }

    /// Connects with a [`Config`].
    pub fn connect_config(config: &Config) -> Result<SharedConn> {
        Ok(SharedConn::new(Conn::connect_config(config)?))
    }

    /// Shares a connection.
    pub fn new(conn: Conn) -> SharedConn {
        SharedConn {
            inner: Arc::new(Inner {
                st: Mutex::new(State {
                    conn: Some(conn),
                    queued: Vec::new(),
                    base: 0,
                    slots: VecDeque::new(),
                    spare: Vec::new(),
                    staging: Vec::new(),
                    wake: Vec::new(),
                    broken: false,
                }),
            }),
        }
    }

    /// Whether the connection is closed.
    pub fn is_closed(&self) -> bool {
        self.inner.st.lock().map_or(true, |s| s.broken)
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.inner.st.lock().map_err(|_| Error::Closed)
    }

    /// Queues a command, waits for its reply and converts it. See
    /// [`Conn::cmd`].
    pub fn cmd<T: for<'a> FromReply<'a>, A: Args + ?Sized>(&self, args: &A) -> Result<T> {
        let mut s = self.lock()?;
        if s.broken {
            return Err(Error::Closed);
        }
        let mark = s.queued.len();
        if let Err(e) = resp::encode(&mut s.queued, &mut [], args) {
            s.queued.truncate(mark);
            return Err(e);
        }
        let n = s.base + s.slots.len() as u64;
        s.slots.push_back(Slot::Queued(None));
        loop {
            let broken = s.broken;
            let lead = !broken && s.conn.is_some();
            match s.slot(n) {
                Some(slot @ Slot::Ready(_)) => {
                    let Slot::Ready(buf) = std::mem::replace(slot, Slot::Taken) else { return Err(Error::Closed) };
                    s.trim();
                    drop(s);
                    let r = match error_of(&buf) {
                        Some(e) => Err(e),
                        None => T::from_reply(Reply::new(&buf)),
                    };
                    if let Ok(mut s) = self.inner.st.lock() {
                        s.give_back(buf);
                    }
                    return r;
                }
                Some(Slot::Queued(_)) if lead => s = self.lead(s)?,
                Some(Slot::Queued(t) | Slot::Written(t)) if !broken => {
                    if t.is_none() {
                        *t = Some(std::thread::current());
                    }
                    drop(s);
                    // Woken when the reply is in or it is this thread's
                    // turn to lead; a spurious wake only looks again.
                    std::thread::park();
                    s = self.lock()?;
                }
                _ => {
                    // Closed: this command's slot is let go.
                    if let Some(slot) = s.slot(n) {
                        *slot = Slot::Taken;
                    }
                    s.trim();
                    return Err(Error::Closed);
                }
            }
        }
    }

    /// Leads a round trip: writes every queued command, reads their
    /// replies, and hands each to its slot under one lock, waking only the
    /// threads whose replies came and the next leader.
    fn lead<'a>(&'a self, mut s: MutexGuard<'a, State>) -> Result<MutexGuard<'a, State>> {
        let Some(conn) = s.conn.take() else { return Ok(s) };
        let mut leading = Leading { inner: &self.inner, conn: Some(conn) };
        if leading.conn.as_ref().is_some_and(|c| !c.core.is_idle()) {
            // Work a plain connection left (a subscriber, replies unread):
            // done with before a command goes out, or its replies would be
            // taken for the command's.
            drop(s);
            if let Some(c) = leading.conn.as_mut() {
                block_on(c.core.check())?;
            }
            s = self.lock()?;
        }
        let from = s.base + s.slots.iter().take_while(|x| !matches!(x, Slot::Queued(_))).count() as u64;
        let to = s.base + s.slots.len() as u64;
        for n in from..to {
            if let Some(slot) = s.slot(n) {
                if let Slot::Queued(t) = slot {
                    *slot = Slot::Written(t.take());
                }
            }
        }
        if let Some(c) = leading.conn.as_mut() {
            c.core.io.wbuf.extend_from_slice(&s.queued);
        }
        s.queued.clear();
        // Buffers for the replies, from the spares.
        let mut staging = std::mem::take(&mut s.staging);
        for _ in from..to {
            staging.push(s.spare.pop().unwrap_or_default());
        }
        drop(s);
        let r = Self::round_trip(&mut leading, &mut staging);
        let mut s = self.lock()?;
        let mut wake = std::mem::take(&mut s.wake);
        if r.is_ok() {
            for (n, buf) in (from..to).zip(staging.drain(..)) {
                match s.slot(n) {
                    Some(slot @ Slot::Written(_)) => {
                        if let Slot::Written(Some(t)) = std::mem::replace(slot, Slot::Ready(buf)) {
                            wake.push(t);
                        }
                    }
                    _ => s.give_back(buf),
                }
            }
            s.conn = leading.conn.take();
            wake.extend(s.next_leader());
        } else {
            for buf in staging.drain(..) {
                s.give_back(buf);
            }
            drop(leading.conn.take());
            s.close(&mut wake);
        }
        s.staging = staging;
        drop(s);
        for t in wake.drain(..) {
            t.unpark();
        }
        let mut s = self.lock()?;
        s.wake = wake;
        r.map(|()| s)
    }

    /// Writes what is queued and reads one reply into each buffer.
    fn round_trip(leading: &mut Leading<'_>, staging: &mut [Vec<u8>]) -> Result<()> {
        let Some(conn) = leading.conn.as_mut() else { return Err(Error::Closed) };
        let core = &mut conn.core;
        block_on(async {
            if !core.io.wbuf.is_empty() {
                let w = core.io.flush().await;
                w.map_err(|e| core.fatal(e))?;
            }
            for buf in staging.iter_mut() {
                let (b, e) = core.read().await?;
                buf.extend_from_slice(core.io.body(b, e));
            }
            Ok(())
        })
    }
}
