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
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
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
    /// The tasks waiting for a connection, the next to be served in front,
    /// each under the number its [`Wait`] took from `tickets`.
    waiters: RefCell<VecDeque<(u64, Waker)>>,
    tickets: Cell<u64>,
    /// Waiters woken that have not run yet. What came free is theirs: a
    /// task that gives a connection back and asks again at once would
    /// otherwise take it from under them every time.
    woken: Cell<usize>,
    closed: Cell<bool>,
}

impl<M: LocalManage> Inner<M> {
    /// Wakes the next waiter, for one connection or slot come free. A
    /// waiter that gives up takes itself off the queue, or, once woken,
    /// passes the wake on ([`Wait`]), so none is lost.
    fn wake_one(&self) {
        let next = self.waiters.borrow_mut().pop_front();
        if let Some((_, w)) = next {
            self.woken.set(self.woken.get() + 1);
            w.wake();
        }
    }

    /// Whether a connection or a slot is free beyond those that woken
    /// waiters are on their way to.
    fn has_spare(&self) -> bool {
        let free = self.idle.borrow().len() + self.config.max_size.saturating_sub(self.open.get());
        free > self.woken.get()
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

/// A slot counted in `open` while its connection is dialled or readied. A
/// `get` given up there (its timeout, or its future dropped) frees it.
struct Lease<'p, M: LocalManage> {
    inner: &'p Inner<M>,
}

impl<M: LocalManage> Lease<'_, M> {
    /// The slot stays taken, by the connection now lent.
    fn keep(self) {
        std::mem::forget(self);
    }
}

impl<M: LocalManage> Drop for Lease<'_, M> {
    fn drop(&mut self) {
        self.inner.release_slot();
    }
}

/// Waits in the queue until a connection or a slot is this task's to take,
/// which it must do before it awaits anything else.
struct Wait<'p, M: LocalManage> {
    inner: &'p Inner<M>,
    /// Its number in the queue, while a wake is still to come.
    ticket: Option<u64>,
}

impl<M: LocalManage> Wait<'_, M> {
    /// Its place in the queue; `None` once a wake took it off.
    fn place(&self) -> Option<usize> {
        self.inner.waiters.borrow().iter().position(|(n, _)| Some(*n) == self.ticket)
    }

    /// What a wake counted for this waiter is used, or passed on.
    fn arrived(&mut self) {
        self.ticket = None;
        self.inner.woken.set(self.inner.woken.get().saturating_sub(1));
    }
}

impl<M: LocalManage> Future for Wait<'_, M> {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.ticket.is_some() {
            let Some(i) = self.place() else {
                self.arrived();
                return Poll::Ready(());
            };
            // Polled for another reason, such as a timeout around it.
            if let Some((_, w)) = self.inner.waiters.borrow_mut().get_mut(i) {
                w.clone_from(cx.waker());
            }
            return Poll::Pending;
        }
        let t = self.inner.tickets.get();
        self.inner.tickets.set(t.wrapping_add(1));
        self.ticket = Some(t);
        self.inner.waiters.borrow_mut().push_back((t, cx.waker().clone()));
        Poll::Pending
    }
}

impl<M: LocalManage> Drop for Wait<'_, M> {
    fn drop(&mut self) {
        if self.ticket.is_none() {
            return;
        }
        match self.place() {
            Some(i) => {
                self.inner.waiters.borrow_mut().remove(i);
            }
            None => {
                // Woken, and gone before it looked: the next one's turn.
                self.arrived();
                self.inner.wake_one();
            }
        }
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
                tickets: Cell::new(0),
                woken: Cell::new(0),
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
        if !inner.closed.get() && !inner.has_spare() {
            Wait { inner, ticket: None }.await;
        }
        loop {
            if inner.closed.get() {
                return Err(PoolError::Closed);
            }
            let popped = inner.idle.borrow_mut().pop();
            if let Some(mut c) = popped {
                let lease = Lease { inner };
                let now = Instant::now();
                let expired = inner.config.max_lifetime.is_some_and(|l| now.duration_since(c.created) >= l)
                    || inner.config.idle_timeout.is_some_and(|l| now.duration_since(c.since) >= l);
                if !expired && inner.manager.recycle(&mut c.conn, now.duration_since(c.since)).await {
                    lease.keep();
                    return Ok(LocalPooled { conn: Some(c.conn), created: c.created, pool: self.inner.clone() });
                }
                continue;
            }
            if inner.open.get() < inner.config.max_size {
                inner.open.set(inner.open.get() + 1);
                let lease = Lease { inner };
                let conn = inner.manager.connect().await.map_err(PoolError::Connect)?;
                lease.keep();
                return Ok(LocalPooled { conn: Some(conn), created: Instant::now(), pool: self.inner.clone() });
            }
            // The one readied here was not fit, and its slot is taken.
            Wait { inner, ticket: None }.await;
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
        while !self.inner.waiters.borrow().is_empty() {
            self.inner.wake_one();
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A server that can go silent: a connect, or the reading of a reply
    /// still owed, that never ends.
    #[derive(Default)]
    struct Silent {
        connect: Cell<bool>,
        recycle: Cell<bool>,
    }
    impl LocalManage for Silent {
        type Conn = ();
        type Error = std::convert::Infallible;
        async fn connect(&self) -> Result<(), Self::Error> {
            if self.connect.get() {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
        async fn recycle(&self, _: &mut (), _: Duration) -> bool {
            if self.recycle.get() {
                std::future::pending::<()>().await;
            }
            true
        }
        fn is_reusable(&self, _: &mut ()) -> bool {
            true
        }
    }

    fn pool(max: usize) -> LocalPool<Silent> {
        let config = PoolConfig { max_size: max, acquire_timeout: Duration::from_millis(20), ..Default::default() };
        LocalPool::new(Silent::default(), config)
    }

    #[test]
    fn a_get_given_up_while_connecting_frees_its_slot() {
        ::kinetio::block_on(async {
            let p = pool(2);
            p.inner.manager.connect.set(true);
            for _ in 0..5 {
                assert!(matches!(p.get().await, Err(PoolError::Timeout)));
                assert_eq!(p.state(), (0, 0));
            }
            // The server is back: so is the pool.
            p.inner.manager.connect.set(false);
            let _a = p.get().await.unwrap();
            let _b = p.get().await.unwrap();
            assert_eq!(p.state(), (2, 0));
        });
    }

    #[test]
    fn a_get_given_up_while_recycling_frees_its_slot() {
        ::kinetio::block_on(async {
            let p = pool(1);
            drop(p.get().await.unwrap());
            assert_eq!(p.state(), (1, 1));
            p.inner.manager.recycle.set(true);
            assert!(matches!(p.get().await, Err(PoolError::Timeout)));
            assert_eq!(p.state(), (0, 0));
            p.inner.manager.recycle.set(false);
            assert!(p.get().await.is_ok());
        });
    }

    #[test]
    fn a_waiter_gets_the_slot_a_given_up_connect_frees() {
        ::kinetio::block_on(async {
            let p = LocalPool::new(
                Silent::default(),
                PoolConfig { max_size: 1, acquire_timeout: Duration::from_secs(20), ..Default::default() },
            );
            p.inner.manager.connect.set(true);
            let p2 = p.clone();
            let stuck = ::kinetio::spawn(async move {
                let r = ::kinetio::time::timeout(Duration::from_millis(50), p2.get()).await;
                p2.inner.manager.connect.set(false);
                r.is_err()
            });
            ::kinetio::time::sleep(Duration::from_millis(10)).await;
            assert!(::kinetio::time::timeout(Duration::from_secs(5), p.get()).await.is_ok(), "never woken");
            assert!(stuck.await.unwrap());
        });
    }

    #[test]
    fn waiters_that_give_up_leave_nothing_behind() {
        ::kinetio::block_on(async {
            let p = pool(1);
            let held = p.get().await.unwrap();
            for _ in 0..50 {
                assert!(::kinetio::time::timeout(Duration::from_millis(1), p.get()).await.is_err());
            }
            assert_eq!(p.inner.waiters.borrow().len(), 0);
            drop(held);
        });
    }

    /// Each connection given back wakes one waiter; one woken and gone
    /// before it looked passes the wake on.
    #[test]
    fn a_wake_is_never_lost() {
        ::kinetio::block_on(async {
            let config = PoolConfig { max_size: 1, acquire_timeout: Duration::from_secs(20), ..Default::default() };
            let p = LocalPool::new(Silent::default(), config);
            let held = p.get().await.unwrap();
            let mut gone = Box::pin(p.get());
            let mut next = std::pin::pin!(p.get());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(gone.as_mut().poll(&mut cx).is_pending());
            assert!(next.as_mut().poll(&mut cx).is_pending());
            drop(held); // wakes `gone`
            assert_eq!(p.inner.waiters.borrow().len(), 1);
            drop(gone);
            assert_eq!(p.inner.waiters.borrow().len(), 0, "the wake went no further");
            assert!(next.as_mut().poll(&mut cx).is_ready());
        });
    }

    /// A task that asks again as soon as it gives back does not keep the
    /// others waiting for ever.
    #[test]
    fn waiters_are_served_in_turn() {
        ::kinetio::block_on(async {
            let config = PoolConfig { max_size: 1, acquire_timeout: Duration::from_secs(20), ..Default::default() };
            let p = LocalPool::new(Silent::default(), config);
            let served = Rc::new(RefCell::new(Vec::new()));
            let tasks: Vec<_> = (0..4)
                .map(|i| {
                    let (p, served) = (p.clone(), served.clone());
                    ::kinetio::spawn(async move {
                        for _ in 0..5 {
                            let _c = p.get().await.unwrap();
                            ::kinetio::yield_now().await;
                            served.borrow_mut().push(i);
                        }
                    })
                })
                .collect();
            for t in tasks {
                t.await.unwrap();
            }
            for round in served.borrow().chunks(4) {
                let mut r = round.to_vec();
                r.sort_unstable();
                assert_eq!(r, [0, 1, 2, 3], "{:?}", served.borrow());
            }
        });
    }

    #[test]
    fn close_wakes_every_waiter() {
        ::kinetio::block_on(async {
            let config = PoolConfig { max_size: 1, acquire_timeout: Duration::from_secs(20), ..Default::default() };
            let p = LocalPool::new(Silent::default(), config);
            let held = p.get().await.unwrap();
            let tasks: Vec<_> = (0..5)
                .map(|_| {
                    let p = p.clone();
                    ::kinetio::spawn(async move { matches!(p.get().await, Err(PoolError::Closed)) })
                })
                .collect();
            ::kinetio::yield_now().await;
            p.close();
            for t in tasks {
                assert!(::kinetio::time::timeout(Duration::from_secs(2), t).await.unwrap().unwrap());
            }
            drop(held);
            assert_eq!(p.state(), (0, 0));
        });
    }

    #[test]
    fn many_tasks_share_one_connection() {
        ::kinetio::block_on(async {
            let config = PoolConfig { max_size: 1, acquire_timeout: Duration::from_secs(10), ..Default::default() };
            let p = LocalPool::new(Silent::default(), config);
            let mut tasks = Vec::new();
            for i in 0..200u64 {
                let p = p.clone();
                tasks.push(::kinetio::spawn(async move {
                    for _ in 0..20 {
                        if i % 3 == 0 {
                            // Gives up at some point of its wait.
                            let _ = ::kinetio::time::timeout(Duration::from_micros(i * 10), p.get()).await;
                        }
                        let c = p.get().await.unwrap();
                        ::kinetio::yield_now().await;
                        drop(c);
                    }
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
            assert_eq!(p.state(), (1, 1));
            assert_eq!(p.inner.waiters.borrow().len(), 0);
        });
    }
}
