//! A blocking connection pool.
//!
//! Idle connections sit on a stack whose capacity is reserved up front for
//! `max_size`, so acquiring and releasing never allocate: each is one
//! uncontended lock and a push or pop. The most recently used connection is
//! handed out first, which keeps its buffers and the server's caches warm, and
//! lets the ones at the bottom of the stack age out through `idle_timeout`.
//!
//! A connection is dialled outside the lock, so a slow server never blocks
//! callers that could be served from the idle stack. A connection whose
//! guard is dropped while broken (`Manage::is_broken`) is closed instead of
//! returned, and its slot freed.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// What a pool needs to know about its connections.
pub trait Manage: Send + Sync + 'static {
    /// The connection type.
    type Conn: Send + 'static;
    /// The error a failed connect returns.
    type Error;
    /// Opens a new connection.
    fn connect(&self) -> Result<Self::Conn, Self::Error>;
    /// Checks an idle connection before it is handed out, given how long it
    /// sat idle. It must not wait on the network: a check that makes a round
    /// trip doubles the latency of every short statement.
    fn is_valid(&self, conn: &mut Self::Conn, idle: Duration) -> bool;
    /// Whether a connection given back is unfit for reuse, such as one with
    /// an unfinished exchange or a transaction left open.
    fn is_broken(&self, conn: &mut Self::Conn) -> bool;
}

/// Pool settings.
#[derive(Clone, Debug)]
pub struct PoolConfig {
    /// The most connections open at once, idle and lent together.
    pub max_size: usize,
    /// How long `get` waits for a connection before failing with
    /// [`PoolError::Timeout`].
    pub acquire_timeout: Duration,
    /// A connection older than this is closed rather than handed out.
    pub max_lifetime: Option<Duration>,
    /// A connection idle longer than this is closed rather than handed out.
    pub idle_timeout: Option<Duration>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism().map_or(4, |n| n.get());
        Self {
            max_size: (cpus * 2).max(4),
            acquire_timeout: Duration::from_secs(30),
            max_lifetime: Some(Duration::from_secs(3600)),
            idle_timeout: Some(Duration::from_secs(600)),
        }
    }
}

/// Why `get` failed.
#[derive(Debug)]
pub enum PoolError<E> {
    /// No connection came free within `acquire_timeout`.
    Timeout,
    /// The pool was closed.
    Closed,
    /// Opening a new connection failed.
    Connect(E),
}

impl<E: std::fmt::Display> std::fmt::Display for PoolError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PoolError::Timeout => f.write_str("timed out waiting for a pooled connection"),
            PoolError::Closed => f.write_str("the pool is closed"),
            PoolError::Connect(e) => write!(f, "connecting: {e}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for PoolError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            PoolError::Connect(e) => Some(e),
            _ => None,
        }
    }
}

struct Slot<C> {
    conn: C,
    created: Instant,
    idle_since: Instant,
}

struct State<C> {
    idle: Vec<Slot<C>>,
    /// Connections open, idle and lent, plus those being dialled.
    open: usize,
    closed: bool,
}

struct Inner<M: Manage> {
    manager: M,
    config: PoolConfig,
    state: Mutex<State<M::Conn>>,
    freed: Condvar,
}

/// A pool of connections, cheap to clone and safe to share between threads.
pub struct Pool<M: Manage> {
    inner: Arc<Inner<M>>,
}

impl<M: Manage> Clone for Pool<M> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
    }
}

/// Counters describing a pool at one moment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStat {
    /// Connections open, idle and lent.
    pub open: usize,
    /// Connections idle in the pool.
    pub idle: usize,
    /// The configured maximum.
    pub max_size: usize,
}

impl<M: Manage> Pool<M> {
    /// A pool over `manager`. No connection is opened until one is asked for.
    pub fn new(manager: M, config: PoolConfig) -> Self {
        let max = config.max_size.max(1);
        let config = PoolConfig { max_size: max, ..config };
        Self {
            inner: Arc::new(Inner {
                manager,
                state: Mutex::new(State { idle: Vec::with_capacity(max), open: 0, closed: false }),
                freed: Condvar::new(),
                config,
            }),
        }
    }

    /// The manager the pool was built with.
    pub fn manager(&self) -> &M {
        &self.inner.manager
    }

    /// Current counters.
    pub fn stat(&self) -> PoolStat {
        let s = self.inner.lock();
        PoolStat { open: s.open, idle: s.idle.len(), max_size: self.inner.config.max_size }
    }

    /// Closes every idle connection and refuses further `get`s. Lent
    /// connections are closed as they come back.
    pub fn close(&self) {
        let idle = {
            let mut s = self.inner.lock();
            s.closed = true;
            s.open -= s.idle.len();
            std::mem::take(&mut s.idle)
        };
        drop(idle);
        self.inner.freed.notify_all();
    }

    /// Lends a connection, waiting up to `acquire_timeout` for one.
    pub fn get(&self) -> Result<Pooled<'_, M>, PoolError<M::Error>> {
        let slot = self.inner.acquire()?;
        Ok(Pooled { inner: &self.inner, slot: Some(slot) })
    }

    /// Lends a connection that owns a handle to the pool, for one that has to
    /// outlive the borrow of the pool, such as one moved to another thread.
    pub fn get_owned(&self) -> Result<PooledOwned<M>, PoolError<M::Error>> {
        let slot = self.inner.acquire()?;
        Ok(PooledOwned { inner: self.inner.clone(), slot: Some(slot) })
    }
}

impl<M: Manage> Inner<M> {
    fn lock(&self) -> MutexGuard<'_, State<M::Conn>> {
        // A panic while the lock is held cannot leave the state torn: every
        // critical section is a few field updates with no user code.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn expired(&self, slot: &Slot<M::Conn>, now: Instant) -> bool {
        self.config.max_lifetime.is_some_and(|d| now.duration_since(slot.created) >= d)
            || self.config.idle_timeout.is_some_and(|d| now.duration_since(slot.idle_since) >= d)
    }

    fn acquire(&self) -> Result<Slot<M::Conn>, PoolError<M::Error>> {
        let deadline = Instant::now() + self.config.acquire_timeout;
        let mut s = self.lock();
        loop {
            if s.closed {
                return Err(PoolError::Closed);
            }
            while let Some(mut slot) = s.idle.pop() {
                let now = Instant::now();
                if self.expired(&slot, now)
                    || !self.manager.is_valid(&mut slot.conn, now.duration_since(slot.idle_since))
                {
                    s.open -= 1;
                    // Close it without the lock held: a close can write to the socket.
                    drop(s);
                    drop(slot);
                    s = self.lock();
                    continue;
                }
                return Ok(slot);
            }
            if s.open < self.config.max_size {
                s.open += 1;
                drop(s);
                return match self.manager.connect() {
                    Ok(conn) => {
                        let now = Instant::now();
                        Ok(Slot { conn, created: now, idle_since: now })
                    }
                    Err(e) => {
                        self.lock().open -= 1;
                        self.freed.notify_one();
                        Err(PoolError::Connect(e))
                    }
                };
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(PoolError::Timeout);
            }
            s = self.freed.wait_timeout(s, deadline - now).unwrap_or_else(|e| e.into_inner()).0;
        }
    }

    fn release(&self, mut slot: Slot<M::Conn>) {
        let broken = self.manager.is_broken(&mut slot.conn);
        let mut s = self.lock();
        if broken || s.closed {
            s.open -= 1;
            drop(s);
            drop(slot);
        } else {
            slot.idle_since = Instant::now();
            s.idle.push(slot);
            drop(s);
        }
        self.freed.notify_one();
    }
}

/// A connection lent by [`Pool::get`], returned to the pool when dropped.
pub struct Pooled<'p, M: Manage> {
    inner: &'p Inner<M>,
    slot: Option<Slot<M::Conn>>,
}

impl<M: Manage> Pooled<'_, M> {
    /// Closes the connection instead of returning it to the pool.
    pub fn detach(mut self) -> M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        let slot = self.slot.take().expect("a pooled connection is present until dropped");
        self.inner.lock().open -= 1;
        self.inner.freed.notify_one();
        slot.conn
    }
}

impl<M: Manage> Deref for Pooled<'_, M> {
    type Target = M::Conn;
    #[inline(always)]
    fn deref(&self) -> &M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        &self.slot.as_ref().expect("a pooled connection is present until dropped").conn
    }
}

impl<M: Manage> DerefMut for Pooled<'_, M> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        &mut self.slot.as_mut().expect("a pooled connection is present until dropped").conn
    }
}

impl<M: Manage> Drop for Pooled<'_, M> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.inner.release(slot);
        }
    }
}

/// A connection lent by [`Pool::get_owned`], returned to the pool when dropped.
pub struct PooledOwned<M: Manage> {
    inner: Arc<Inner<M>>,
    slot: Option<Slot<M::Conn>>,
}

impl<M: Manage> Deref for PooledOwned<M> {
    type Target = M::Conn;
    #[inline(always)]
    fn deref(&self) -> &M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        &self.slot.as_ref().expect("a pooled connection is present until dropped").conn
    }
}

impl<M: Manage> DerefMut for PooledOwned<M> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut M::Conn {
        // The connection is taken only by `detach` and `Drop`, which consume or
        // end the guard, so it is always present here.
        #[allow(clippy::expect_used)]
        &mut self.slot.as_mut().expect("a pooled connection is present until dropped").conn
    }
}

impl<M: Manage> Drop for PooledOwned<M> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.inner.release(slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counter {
        made: AtomicUsize,
        broken: std::sync::atomic::AtomicBool,
    }
    impl Manage for Counter {
        type Conn = usize;
        type Error = std::convert::Infallible;
        fn connect(&self) -> Result<usize, Self::Error> {
            Ok(self.made.fetch_add(1, Ordering::SeqCst))
        }
        fn is_valid(&self, _: &mut usize, _: Duration) -> bool {
            true
        }
        fn is_broken(&self, _: &mut usize) -> bool {
            self.broken.load(Ordering::SeqCst)
        }
    }

    fn pool(max: usize) -> Pool<Counter> {
        Pool::new(
            Counter { made: AtomicUsize::new(0), broken: false.into() },
            PoolConfig { max_size: max, acquire_timeout: Duration::from_millis(50), ..Default::default() },
        )
    }

    #[test]
    fn reuses_lifo_and_times_out() {
        let p = pool(2);
        let a = p.get().unwrap();
        let b = p.get().unwrap();
        assert_eq!((*a, *b), (0, 1));
        assert!(matches!(p.get(), Err(PoolError::Timeout)));
        drop(a);
        assert_eq!(*p.get().unwrap(), 0);
        drop(b);
        assert_eq!(p.stat(), PoolStat { open: 2, idle: 2, max_size: 2 });
    }

    #[test]
    fn broken_is_closed() {
        let p = pool(1);
        p.manager().broken.store(true, Ordering::SeqCst);
        drop(p.get().unwrap());
        assert_eq!(p.stat().open, 0);
        p.manager().broken.store(false, Ordering::SeqCst);
        assert_eq!(*p.get().unwrap(), 1);
    }

    #[test]
    fn waiter_wakes_across_threads() {
        let p = Pool::new(
            Counter { made: AtomicUsize::new(0), broken: false.into() },
            PoolConfig { max_size: 1, acquire_timeout: Duration::from_secs(5), ..Default::default() },
        );
        let held = p.get_owned().unwrap();
        let p2 = p.clone();
        let t = std::thread::spawn(move || *p2.get().unwrap());
        std::thread::sleep(Duration::from_millis(20));
        drop(held);
        assert_eq!(t.join().unwrap(), 0);
    }

    #[test]
    fn closed_refuses() {
        let p = pool(1);
        drop(p.get().unwrap());
        p.close();
        assert!(matches!(p.get(), Err(PoolError::Closed)));
        assert_eq!(p.stat().open, 0);
    }
}
