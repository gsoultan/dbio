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

impl crate::transport::Transport for Stream {
    const BLOCKING: bool = true;

    #[inline]
    fn poll_read(&mut self, _: &mut std::task::Context<'_>, buf: &mut [u8]) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(self.read(buf))
    }

    #[inline]
    fn poll_write(&mut self, _: &mut std::task::Context<'_>, buf: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(self.write(buf))
    }

    #[inline]
    fn poll_flush(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(self.flush())
    }
}
