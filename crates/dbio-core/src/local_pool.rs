//! A connection pool for one kinetio core (feature `kinetio`).
//!
//! kinetio runs a thread per core and its sockets never leave the core that
//! opened them, so each core keeps a pool of its own: no lock, no atomic,
//! nothing shared. Idle connections sit on a stack reserved for `max_size`,
//! most recently used on top, and a task that finds the pool exhausted
//! waits for a connection to come back. Handing a connection out and taking
//! it back allocate nothing.
//!
//! A [`LocalPooled`] owns its slot rather than borrowing the pool, so it can
//! be held across `.await` points and moved into tasks on the same core.

use crate::pool::{PoolConfig, PoolError};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::ops::{Deref, DerefMut};
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

/// What a [`LocalPool`] needs to know about its connections.
pub trait LocalManage: 'static {
    /// The connection type.
    type Conn: 'static;
    /// The error a failed connect returns.
    type Error;
    /// Opens a new connection.
    fn connect(&self) -> impl Future<Output = Result<Self::Conn, Self::Error>>;
    /// Readies an idle connection to be handed out, given how long it sat
    /// idle: reads replies still owed to work dropped unfinished, and checks
    /// the socket. `false` closes it. It should make no round trip of its
    /// own.
    fn recycle(&self, conn: &mut Self::Conn, idle: Duration) -> impl Future<Output = bool>;
    /// Whether a connection given back may go back on the idle stack.
    fn is_reusable(&self, conn: &mut Self::Conn) -> bool;
}

struct Idle<C> {
    conn: C,
    created: Instant,
    since: Instant,
}

struct Inner<M: LocalManage> {
    manager: M,
    config: PoolConfig,
    idle: RefCell<Vec<Idle<M::Conn>>>,
    /// Connections open, idle and lent together, plus those being dialled.
    open: Cell<usize>,
    waiters: RefCell<VecDeque<Waker>>,
    closed: Cell<bool>,
}

impl<M: LocalManage> Inner<M> {
    /// Wakes every waiter: one of them gets what came free, and the rest
    /// queue again. Waking only one would strand the rest if it had stopped
    /// waiting (timed out) in the meantime.
    fn wake_one(&self) {
        let mut waiters = self.waiters.borrow_mut();
        while let Some(w) = waiters.pop_front() {
            w.wake();
        }
    }

    fn put_back(&self, conn: M::Conn, created: Instant) {
        let mut idle = self.idle.borrow_mut();
        if self.closed.get() {
            drop(idle);
            self.open.set(self.open.get() - 1);
            drop(conn);
        } else {
            idle.push(Idle { conn, created, since: Instant::now() });
        }
        self.wake_one();
    }

    fn release_slot(&self) {
        self.open.set(self.open.get() - 1);
        self.wake_one();
    }
}

/// A pool of connections for the kinetio core it was made on.
pub struct LocalPool<M: LocalManage> {
    inner: Rc<Inner<M>>,
}

impl<M: LocalManage> Clone for LocalPool<M> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
    }
}

impl<M: LocalManage> LocalPool<M> {
    /// A pool that opens connections through `manager`.
    pub fn new(manager: M, config: PoolConfig) -> Self {
        let max = config.max_size.max(1);
        Self {
            inner: Rc::new(Inner {
                manager,
                idle: RefCell::new(Vec::with_capacity(max)),
                config: PoolConfig { max_size: max, ..config },
                open: Cell::new(0),
                waiters: RefCell::new(VecDeque::with_capacity(16)),
                closed: Cell::new(false),
            }),
        }
    }

    /// A connection: an idle one, a new one, or, with `max_size` open, the
    /// next one given back, waiting at most `acquire_timeout`.
    pub async fn get(&self) -> Result<LocalPooled<M>, PoolError<M::Error>> {
        let timeout = self.inner.config.acquire_timeout;
        match ::kinetio::time::timeout(timeout, self.acquire()).await {
            Ok(r) => r,
            Err(_) => Err(PoolError::Timeout),
        }
    }

    async fn acquire(&self) -> Result<LocalPooled<M>, PoolError<M::Error>> {
        let inner = &*self.inner;
        loop {
            if inner.closed.get() {
                return Err(PoolError::Closed);
            }
            let popped = inner.idle.borrow_mut().pop();
            if let Some(mut c) = popped {
                let now = Instant::now();
                let expired = inner.config.max_lifetime.is_some_and(|l| now.duration_since(c.created) >= l)
                    || inner.config.idle_timeout.is_some_and(|l| now.duration_since(c.since) >= l);
                if !expired && inner.manager.recycle(&mut c.conn, now.duration_since(c.since)).await {
                    return Ok(LocalPooled { conn: Some(c.conn), created: c.created, pool: self.inner.clone() });
                }
                inner.open.set(inner.open.get() - 1);
                continue;
            }
            if inner.open.get() < inner.config.max_size {
                inner.open.set(inner.open.get() + 1);
                return match inner.manager.connect().await {
                    Ok(conn) => Ok(LocalPooled { conn: Some(conn), created: Instant::now(), pool: self.inner.clone() }),
                    Err(e) => {
                        inner.release_slot();
                        Err(PoolError::Connect(e))
                    }
                };
            }
            // Wait for a connection to come back or a slot to free.
            let mut queued = false;
            poll_fn(|cx| {
                if queued {
                    return Poll::Ready(());
                }
                queued = true;
                inner.waiters.borrow_mut().push_back(cx.waker().clone());
                Poll::Pending
            })
            .await;
        }
    }

    /// Connections open, and of those idle.
    pub fn state(&self) -> (usize, usize) {
        (self.inner.open.get(), self.inner.idle.borrow().len())
    }

    /// Closes the idle connections, and every lent one as it comes back.
    pub fn close(&self) {
        self.inner.closed.set(true);
        let idle: Vec<_> = self.inner.idle.borrow_mut().drain(..).collect();
        self.inner.open.set(self.inner.open.get() - idle.len());
        drop(idle);
        for w in self.inner.waiters.borrow_mut().drain(..) {
            w.wake();
        }
    }
}

/// A connection lent by a [`LocalPool`], given back when dropped.
pub struct LocalPooled<M: LocalManage> {
    conn: Option<M::Conn>,
    created: Instant,
    pool: Rc<Inner<M>>,
}

impl<M: LocalManage> LocalPooled<M> {
    /// Takes the connection out of the pool for good, freeing its slot.
    pub fn detach(mut self) -> M::Conn {
        self.pool.release_slot();
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        self.conn.take().expect("present until dropped")
    }
}

impl<M: LocalManage> Deref for LocalPooled<M> {
    type Target = M::Conn;
    fn deref(&self) -> &M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        self.conn.as_ref().expect("present until dropped")
    }
}

impl<M: LocalManage> DerefMut for LocalPooled<M> {
    fn deref_mut(&mut self) -> &mut M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        self.conn.as_mut().expect("present until dropped")
    }
}

impl<M: LocalManage> Drop for LocalPooled<M> {
    fn drop(&mut self) {
        let Some(mut conn) = self.conn.take() else { return };
        if self.pool.manager.is_reusable(&mut conn) {
            self.pool.put_back(conn, self.created);
        } else {
            drop(conn);
            self.pool.release_slot();
        }
    }
}
