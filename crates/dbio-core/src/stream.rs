//! The socket a driver talks over: TCP, a Unix socket, or TLS over TCP.

use std::io::{Read, Write};
use std::net::TcpStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::time::Duration;

/// A connected socket.
#[allow(missing_docs)]
pub enum Stream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
    #[cfg(feature = "tls")]
    Tls(Box<crate::tls::TlsStream>),
}

impl Stream {
    /// Sets the read and write timeouts.
    pub fn set_timeouts(&self, d: Option<Duration>) -> std::io::Result<()> {
        match self {
            Stream::Tcp(s) => {
                s.set_read_timeout(d)?;
                s.set_write_timeout(d)
            }
            #[cfg(unix)]
            Stream::Unix(s) => {
                s.set_read_timeout(d)?;
                s.set_write_timeout(d)
            }
            #[cfg(feature = "tls")]
            Stream::Tls(s) => {
                s.sock.set_read_timeout(d)?;
                s.sock.set_write_timeout(d)
            }
        }
    }

    /// Whether the peer has closed the socket or sent something unasked,
    /// found without blocking. Used before lending an idle connection.
    pub fn idle_ok(&self) -> bool {
        let mut b = [0u8; 1];
        let peek = |nb: &dyn Fn(bool) -> std::io::Result<()>, r: std::io::Result<usize>| {
            let _ = nb(false);
            matches!(r, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
        };
        match self {
            Stream::Tcp(s) => {
                if s.set_nonblocking(true).is_err() {
                    return false;
                }
                peek(&|v| s.set_nonblocking(v), s.peek(&mut b))
            }
            #[cfg(unix)]
            Stream::Unix(s) => {
                if s.set_nonblocking(true).is_err() {
                    return false;
                }
                // UnixStream has no peek on stable; a non-blocking read of
                // nothing tells the same, and anything read means the
                // connection was sent something it did not ask for.
                peek(&|v| s.set_nonblocking(v), (&*s).read(&mut b))
            }
            #[cfg(feature = "tls")]
            Stream::Tls(s) => {
                let s = &s.sock;
                if s.set_nonblocking(true).is_err() {
                    return false;
                }
                peek(&|v| s.set_nonblocking(v), s.peek(&mut b))
            }
        }
    }

    /// Reads what has arrived without blocking: `WouldBlock` if nothing.
    pub fn try_read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => {
                s.set_nonblocking(true)?;
                let r = s.read(buf);
                s.set_nonblocking(false)?;
                r
            }
            #[cfg(unix)]
            Stream::Unix(s) => {
                s.set_nonblocking(true)?;
                let r = s.read(buf);
                s.set_nonblocking(false)?;
                r
            }
            #[cfg(feature = "tls")]
            Stream::Tls(s) => {
                s.sock.set_nonblocking(true)?;
                let r = s.read(buf);
                s.sock.set_nonblocking(false)?;
                r
            }
        }
    }

    /// Shuts the socket down, sending TLS close_notify first.
    pub fn shutdown(&mut self) {
        let _ = match self {
            Stream::Tcp(s) => s.shutdown(std::net::Shutdown::Both),
            #[cfg(unix)]
            Stream::Unix(s) => s.shutdown(std::net::Shutdown::Both),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => {
                s.conn.send_close_notify();
                let _ = s.conn.complete_io(&mut s.sock);
                s.sock.shutdown(std::net::Shutdown::Both)
            }
        };
    }
}

impl Read for Stream {
    #[inline]
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => s.read(buf),
            #[cfg(unix)]
            Stream::Unix(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.read(buf),
        }
    }
}

impl Write for Stream {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => s.write(buf),
            #[cfg(unix)]
            Stream::Unix(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.write(buf),
        }
    }
    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.flush(),
            _ => Ok(()),
        }
    }
}

thread_local! {
    /// The read slice of [`with_read_slice`], for this thread.
    static READ_SLICE: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` with each read of a blocking [`Stream`] on this thread waiting
/// at most `slice`: a read that times out is `Pending` instead of an error,
/// so a future polled by hand (not with
/// [`block_on`](crate::transport::block_on)) waits on one connection for a
/// while, then on another, and is polled again later where it stopped. It
/// races two requests on one thread with no poller: speculative
/// execution on a blocking API.
pub fn with_read_slice<R>(slice: Duration, f: impl FnOnce() -> R) -> R {
    let before = READ_SLICE.with(|c| c.replace(Some(slice.max(Duration::from_micros(1)))));
    let r = f();
    READ_SLICE.with(|c| c.set(before));
    r
}

impl Stream {
    fn read_timeout(&self) -> std::io::Result<Option<Duration>> {
        match self {
            Stream::Tcp(s) => s.read_timeout(),
            #[cfg(unix)]
            Stream::Unix(s) => s.read_timeout(),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.sock.read_timeout(),
        }
    }

    fn set_read_timeout(&self, d: Option<Duration>) -> std::io::Result<()> {
        match self {
            Stream::Tcp(s) => s.set_read_timeout(d),
            #[cfg(unix)]
            Stream::Unix(s) => s.set_read_timeout(d),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.sock.set_read_timeout(d),
        }
    }

    /// A read waiting at most `slice` (or the stream's own timeout, if
    /// shorter): `Pending` if nothing came in time.
    #[cold]
    fn read_sliced(&mut self, buf: &mut [u8], slice: Duration) -> std::task::Poll<std::io::Result<usize>> {
        use std::io::ErrorKind::{TimedOut, WouldBlock};
        let own = match self.read_timeout() {
            Ok(t) => t,
            Err(e) => return std::task::Poll::Ready(Err(e)),
        };
        if own.is_some_and(|t| t <= slice) {
            return std::task::Poll::Ready(self.read(buf).map_err(timed_out));
        }
        if let Err(e) = self.set_read_timeout(Some(slice)) {
            return std::task::Poll::Ready(Err(e));
        }
        let r = self.read(buf);
        if let Err(e) = self.set_read_timeout(own) {
            return std::task::Poll::Ready(Err(e));
        }
        match r {
            Err(e) if matches!(e.kind(), WouldBlock | TimedOut) => std::task::Poll::Pending,
            r => std::task::Poll::Ready(r),
        }
    }
}

/// Unix reports a blocking socket's timeout as `EAGAIN`, "Resource
/// temporarily unavailable"; Windows, and the kinetio API, as `TimedOut`.
#[inline]
fn timed_out(e: std::io::Error) -> std::io::Error {
    if e.kind() == std::io::ErrorKind::WouldBlock { std::io::ErrorKind::TimedOut.into() } else { e }
}

impl crate::transport::Transport for Stream {
    const BLOCKING: bool = true;

    #[inline]
    fn poll_read(&mut self, _: &mut std::task::Context<'_>, buf: &mut [u8]) -> std::task::Poll<std::io::Result<usize>> {
        match READ_SLICE.with(std::cell::Cell::get) {
            None => std::task::Poll::Ready(self.read(buf).map_err(timed_out)),
            Some(slice) => self.read_sliced(buf, slice),
        }
    }

    #[inline]
    fn poll_write(&mut self, _: &mut std::task::Context<'_>, buf: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(self.write(buf).map_err(timed_out))
    }

    #[inline]
    fn poll_flush(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(self.flush().map_err(timed_out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connect::Connect;
    use crate::transport::{Transport, block_on, write_all};
    use std::io::ErrorKind;
    use std::net::TcpListener;

    /// A blocking read or write that runs out of time says so, not that a
    /// "resource is temporarily unavailable".
    #[test]
    fn a_timeout_is_timed_out() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = server.local_addr().unwrap().port();
        let mut s = block_on(Stream::connect_tcp("127.0.0.1", port, None)).unwrap();
        s.set_timeouts(Some(Duration::from_millis(20))).unwrap();
        let mut b = [0; 8];
        let e = block_on(std::future::poll_fn(|cx| s.poll_read(cx, &mut b))).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::TimedOut);
        // Asking for what has arrived still tells "nothing" from a timeout.
        assert_eq!(Stream::try_read(&mut s, &mut b).unwrap_err().kind(), ErrorKind::WouldBlock);
        // More than the socket buffers hold, to a peer that reads nothing. In
        // pieces: Windows takes one send whole, whatever its size, while its
        // buffer has any room.
        let piece = vec![0; 1 << 20];
        let e = (0..64).find_map(|_| block_on(write_all(&mut s, &piece)).err()).expect("no write timed out");
        assert_eq!(e.kind(), ErrorKind::TimedOut);
    }
}
