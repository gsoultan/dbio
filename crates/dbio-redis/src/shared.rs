//! One connection shared by the tasks of a kinetio core, their commands
//! pipelined without being asked: auto-pipelining.

use crate::config::Config;
use crate::conn::error_of;
use crate::error::{Error, Result};
use crate::kinetio::Conn;
use crate::resp::{self, Args, FromReply, Reply};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

/// A connection the tasks of one kinetio core share: each [`cmd`] queues
/// its command, and the commands queued while a round trip is out go
/// together in the next write, their replies read back in order. Many
/// tasks each awaiting one command cost a few writes and reads, not one
/// round trip each.
///
/// It is cheap to clone: the clones share the connection. Replies come back
/// as owned values (`String`, `i64`, `Vec<T>`, ...), since the connection's
/// buffer moves on to the next task's reply.
///
/// ```no_run
/// # async fn demo() -> dbio_redis::Result<()> {
/// use dbio_redis::kinetio::SharedConn;
///
/// let conn = SharedConn::connect("redis://localhost:6379").await?;
/// let mut tasks = Vec::new();
/// for i in 0..100 {
///     let c = conn.clone();
///     tasks.push(kinetio::spawn(async move { c.cmd::<i64, _>(&("INCR", "hits")).await }));
/// }
/// for t in tasks {
///     let _ = t.await;
/// }
/// # Ok(())
/// # }
/// ```
///
/// A task dropped while it waits has its reply read and discarded when it
/// comes. A task dropped while it is the one reading closes the connection,
/// as a dropped command does on a [`Conn`]; the others get
/// [`Error::Closed`].
///
/// [`cmd`]: SharedConn::cmd
#[derive(Clone)]
pub struct SharedConn {
    st: Rc<RefCell<State>>,
}

impl std::fmt::Debug for SharedConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.st.try_borrow() {
            Ok(s) => f
                .debug_struct("SharedConn")
                .field("queued", &s.slots.len())
                .field("closed", &s.broken)
                .finish_non_exhaustive(),
            Err(_) => f.debug_struct("SharedConn").finish_non_exhaustive(),
        }
    }
}

/// Where a command stands, by its place after the next reply to read.
enum Slot {
    /// Queued, its task not yet waiting.
    Queued,
    /// Its task waits for its turn.
    Waiting(Waker),
    /// Its task was dropped: the reply is read and dropped.
    Abandoned,
}

struct State {
    /// The connection, taken by the task reading while it reads.
    core: Option<Conn>,
    /// Commands queued and not yet written.
    queued: Vec<u8>,
    /// The number the next command gets.
    next: u64,
    /// The number of the next reply to read: the first slot's.
    read: u64,
    /// Each command from `read` on.
    slots: VecDeque<Slot>,
    broken: bool,
}

impl State {
    /// Whether command `n`'s task may read: every earlier reply is read or
    /// abandoned.
    fn turn(&self, n: u64) -> bool {
        let i = n.saturating_sub(self.read) as usize;
        self.slots.iter().take(i).all(|s| matches!(s, Slot::Abandoned))
    }

    /// A reply read: the next slot is first.
    fn advance(&mut self) {
        self.slots.pop_front();
        self.read += 1;
    }

    /// Wakes the task whose turn it is, or every task if the connection
    /// is gone.
    fn wake(&mut self) {
        if self.broken {
            for s in self.slots.iter_mut() {
                if let Slot::Waiting(w) = std::mem::replace(s, Slot::Queued) {
                    w.wake();
                }
            }
            return;
        }
        if let Some(s) = self.slots.iter_mut().find(|s| !matches!(s, Slot::Abandoned)) {
            if let Slot::Waiting(w) = std::mem::replace(s, Slot::Queued) {
                w.wake();
            }
        }
    }
}

/// Marks a command abandoned if its task is dropped before its reply.
struct Ticket<'a> {
    st: &'a RefCell<State>,
    n: u64,
    done: bool,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if let Ok(mut s) = self.st.try_borrow_mut() {
            let n = self.n;
            if n < s.read {
                return;
            }
            let i = (n - s.read) as usize;
            if let Some(slot) = s.slots.get_mut(i) {
                *slot = Slot::Abandoned;
            }
            // If it was its turn, the next task reads past it.
            if s.core.is_some() && s.turn(n) {
                s.wake();
            }
        }
    }
}

/// The connection taken out to read; put back, or the connection closed,
/// however the task ends.
struct Reading<'a> {
    st: &'a RefCell<State>,
    conn: Option<Conn>,
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else { return };
        let Ok(mut s) = self.st.try_borrow_mut() else { return };
        if conn.core.broken || conn.core.io.interrupted {
            // Dropped mid-read, or failed: where the replies stand is
            // unknown. Dropping the connection closes it.
            s.broken = true;
        } else {
            s.core = Some(conn);
        }
        s.wake();
    }
}

impl SharedConn {
    /// Connects with a URL, as [`Conn::connect`].
    pub async fn connect(url: &str) -> Result<SharedConn> {
        Ok(SharedConn::new(Conn::connect(url).await?))
    }

    /// Connects with a [`Config`].
    pub async fn connect_config(config: &Config) -> Result<SharedConn> {
        Ok(SharedConn::new(Conn::connect_config(config).await?))
    }

    /// Shares a connection; one with work under way (a subscriber, replies
    /// unread) is settled by its first command.
    pub fn new(conn: Conn) -> SharedConn {
        SharedConn {
            st: Rc::new(RefCell::new(State {
                core: Some(conn),
                queued: Vec::new(),
                next: 0,
                read: 0,
                slots: VecDeque::new(),
                broken: false,
            })),
        }
    }

    /// Whether the connection is closed.
    pub fn is_closed(&self) -> bool {
        self.st.try_borrow().is_ok_and(|s| s.broken)
    }

    /// Queues a command, waits for its reply and converts it. See
    /// [`Conn::cmd`].
    pub async fn cmd<T: for<'a> FromReply<'a>, A: Args + ?Sized>(&self, args: &A) -> Result<T> {
        let n = {
            let mut s = self.st.try_borrow_mut().map_err(|_| Error::Closed)?;
            if s.broken {
                return Err(Error::Closed);
            }
            let mark = s.queued.len();
            if let Err(e) = resp::encode(&mut s.queued, &mut [], args) {
                s.queued.truncate(mark);
                return Err(e);
            }
            s.next += 1;
            s.slots.push_back(Slot::Queued);
            s.next - 1
        };
        let mut ticket = Ticket { st: &self.st, n, done: false };
        // Let the other tasks ready now queue theirs, to go in one write.
        let mut yielded = false;
        poll_fn(|cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
        let r = self.wait_and_read::<T>(n).await;
        ticket.done = true;
        r
    }

    /// Waits for command `n`'s turn, then writes what is queued and reads
    /// replies up to and including `n`'s.
    async fn wait_and_read<T: for<'a> FromReply<'a>>(&self, n: u64) -> Result<T> {
        let core = poll_fn(|cx| {
            let Ok(mut s) = self.st.try_borrow_mut() else { return Poll::Ready(Err(Error::Closed)) };
            if s.broken {
                return Poll::Ready(Err(Error::Closed));
            }
            if s.core.is_some() && s.turn(n) {
                return Poll::Ready(s.core.take().ok_or(Error::Closed));
            }
            let i = n.saturating_sub(s.read) as usize;
            match s.slots.get_mut(i) {
                Some(Slot::Waiting(w)) => w.clone_from(cx.waker()),
                Some(slot) => *slot = Slot::Waiting(cx.waker().clone()),
                None => return Poll::Ready(Err(Error::Closed)),
            }
            Poll::Pending
        })
        .await?;
        let mut reading = Reading { st: &self.st, conn: Some(core) };
        let Some(core) = reading.conn.as_mut().map(|c| &mut c.core) else { return Err(Error::Closed) };
        // Work a plain connection left; then the queued commands go out in
        // one write, this one among them.
        core.settle().await?;
        {
            let mut s = self.st.try_borrow_mut().map_err(|_| Error::Closed)?;
            core.io.wbuf.extend_from_slice(&s.queued);
            s.queued.clear();
        }
        if !core.io.wbuf.is_empty() {
            let w = core.io.flush().await;
            w.map_err(|e| core.fatal(e))?;
        }
        loop {
            let k = {
                let s = self.st.try_borrow().map_err(|_| Error::Closed)?;
                s.read
            };
            let (b, e) = core.read().await?;
            self.st.try_borrow_mut().map_err(|_| Error::Closed)?.advance();
            if k == n {
                let body = core.io.body(b, e);
                let r = match error_of(body) {
                    Some(err) => Err(err),
                    None => T::from_reply(Reply::new(body)),
                };
                self.skip_abandoned(&mut reading).await;
                return r;
            }
            // An abandoned command's reply: read and dropped.
        }
    }

    /// Reads the replies of abandoned commands that come next, so the next
    /// task's turn is not left to a task that is gone.
    async fn skip_abandoned(&self, reading: &mut Reading<'_>) {
        let Some(core) = reading.conn.as_mut().map(|c| &mut c.core) else { return };
        loop {
            let next = {
                let Ok(mut s) = self.st.try_borrow_mut() else { return };
                match s.slots.front() {
                    Some(Slot::Abandoned) => {
                        // It may not have been written yet.
                        core.io.wbuf.extend_from_slice(&s.queued);
                        s.queued.clear();
                        true
                    }
                    _ => false,
                }
            };
            if !next {
                return;
            }
            if !core.io.wbuf.is_empty() {
                let w = core.io.flush().await;
                if let Err(e) = w {
                    core.fatal(e);
                    return;
                }
            }
            if core.read().await.is_err() {
                return;
            }
            if let Ok(mut s) = self.st.try_borrow_mut() {
                s.advance();
            }
        }
    }
}
