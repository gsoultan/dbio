//! What a driver's protocol code reads from and writes to.
//!
//! Each driver writes its protocol once, as `async` code over a
//! [`Transport`]. The blocking API runs that code over a blocking
//! [`Stream`](crate::stream::Stream), whose polls never return `Pending`,
//! with [`block_on`]: one poll, no executor, no waker, and nothing
//! allocated. The kinetio API (feature `kinetio`) runs the same code over
//! [`KStream`](crate::kinetio::KStream), whose polls wait on kinetio's driver.

use std::future::{Future, poll_fn};
use std::io;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

/// A connected byte stream, polled the way `std::io` reads and writes,
/// from and into the caller's own buffers.
pub trait Transport {
    /// Whether every poll completes at once, as on a blocking socket.
    const BLOCKING: bool;

    /// Reads into `buf`; `Ok(0)` is the end of the stream.
    fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>>;

    /// Writes from `buf`, returning how much was taken.
    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>>;

    /// Sends whatever the transport itself still buffers (TLS records).
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}

/// Reads into `buf`, retrying on `Interrupted`.
#[inline]
pub async fn read<T: Transport + ?Sized>(t: &mut T, buf: &mut [u8]) -> io::Result<usize> {
    poll_fn(|cx| {
        loop {
            match t.poll_read(cx, buf) {
                Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
                r => return r,
            }
        }
    })
    .await
}

/// Writes all of `buf` and flushes.
#[inline]
pub async fn write_all<T: Transport + ?Sized>(t: &mut T, mut buf: &[u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match poll_fn(|cx| t.poll_write(cx, buf)).await {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => buf = buf.get(n..).unwrap_or_default(),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    poll_fn(|cx| t.poll_flush(cx)).await
}

/// Runs a future to completion on this thread. Protocol code over a
/// blocking transport never waits, so this is one poll on the stack; should
/// a future wait after all, the thread parks until it is woken, so nothing
/// panics or spins.
#[inline]
pub fn block_on<F: Future>(f: F) -> F::Output {
    let mut f = pin!(f);
    if let Poll::Ready(v) = f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        return v;
    }
    THREAD_WAKER.with(|w| {
        let mut cx = Context::from_waker(w);
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
            std::thread::park();
        }
    })
}

/// Unparks the thread that made it.
struct ThreadWake(std::thread::Thread);

impl std::task::Wake for ThreadWake {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    // Made once per thread, on the first wait, so waiting allocates nothing after.
    static THREAD_WAKER: Waker = Waker::from(std::sync::Arc::new(ThreadWake(std::thread::current())));
}

/// Polls a future once, for what must not wait, such as `Drop`: its output
/// if it finished, `None` if it would have waited.
#[inline]
pub fn poll_once<F: Future>(f: F) -> Option<F::Output> {
    let mut f = pin!(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => Some(v),
        Poll::Pending => None,
    }
}
