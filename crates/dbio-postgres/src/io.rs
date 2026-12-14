//! The socket and its two buffers.

use crate::error::{Error, Result};
use std::io::{Read, Write};
use std::net::TcpStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::time::Duration;

/// The read buffer's size. A DataRow of a typical OLTP row is well under a
/// kilobyte, so one read takes in hundreds of rows.
const READ_BUF: usize = 64 * 1024;
/// A read buffer grown past this for one large message is shrunk back once
/// it is empty, so one huge value does not pin its memory for the life of
/// a pooled connection.
const READ_BUF_KEEP: usize = 1024 * 1024;
/// The largest message accepted from the server, before and after login. A
/// length beyond it is a broken or hostile peer, and allocating for it is
/// what it would want.
const MAX_MESSAGE: usize = 1 << 30;
const MAX_LOGIN_MESSAGE: usize = 1 << 20;

pub(crate) enum Stream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
    #[cfg(feature = "tls")]
    Tls(Box<crate::tls::TlsStream>),
}

impl Stream {
    pub(crate) fn set_timeouts(&self, d: Option<Duration>) -> std::io::Result<()> {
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
    pub(crate) fn idle_ok(&self) -> bool {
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

    pub(crate) fn shutdown(&mut self) {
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

/// The socket, the bytes waiting to be written and the bytes read but not
/// yet consumed.
pub(crate) struct Io {
    pub(crate) stream: Stream,
    rbuf: Vec<u8>,
    rpos: usize,
    rend: usize,
    pub(crate) wbuf: Vec<u8>,
    max_message: usize,
}

impl Io {
    pub(crate) fn new(stream: Stream) -> Self {
        Self {
            stream,
            rbuf: vec![0; READ_BUF],
            rpos: 0,
            rend: 0,
            wbuf: Vec::with_capacity(8 * 1024),
            max_message: MAX_LOGIN_MESSAGE,
        }
    }

    pub(crate) fn logged_in(&mut self) {
        self.max_message = MAX_MESSAGE;
    }

    /// Writes out everything buffered.
    #[inline]
    pub(crate) fn flush(&mut self) -> Result<()> {
        let r = self.stream.write_all(&self.wbuf).and_then(|()| self.stream.flush());
        self.wbuf.clear();
        if self.wbuf.capacity() > READ_BUF_KEEP {
            self.wbuf.shrink_to(8 * 1024);
        }
        r.map_err(Error::Io)
    }

    /// Whether bytes already read are waiting to be consumed.
    pub(crate) fn has_buffered(&self) -> bool {
        self.rpos < self.rend
    }

    /// The next message: its tag and where its body sits in [`Io::buf`]. The
    /// body stays there until the next call.
    #[inline]
    pub(crate) fn read_msg(&mut self) -> Result<(u8, usize, usize)> {
        loop {
            let avail = self.rend - self.rpos;
            if avail >= 5 {
                let h = &self.rbuf[self.rpos..self.rpos + 5];
                let tag = h[0];
                let len = i32::from_be_bytes([h[1], h[2], h[3], h[4]]);
                if len < 4 || len as usize > self.max_message {
                    return Err(Error::Protocol("message length out of range"));
                }
                let total = 1 + len as usize;
                if avail >= total {
                    let start = self.rpos + 5;
                    self.rpos += total;
                    return Ok((tag, start, self.rpos));
                }
                self.fill(total)?;
            } else {
                self.fill(5)?;
            }
        }
    }

    #[inline]
    pub(crate) fn buf(&self) -> &[u8] {
        &self.rbuf
    }

    /// Reads until at least `need` bytes are buffered from `rpos`.
    #[cold]
    fn fill(&mut self, need: usize) -> Result<()> {
        if self.rpos == self.rend {
            self.rpos = 0;
            self.rend = 0;
            if self.rbuf.len() > READ_BUF_KEEP && need <= READ_BUF {
                self.rbuf.truncate(READ_BUF);
                self.rbuf.shrink_to_fit();
            }
        }
        if self.rbuf.len() - self.rpos < need {
            // Move what is left to the front, and grow if it still does not fit.
            self.rbuf.copy_within(self.rpos..self.rend, 0);
            self.rend -= self.rpos;
            self.rpos = 0;
            if self.rbuf.len() < need {
                self.rbuf.resize(need.next_power_of_two().max(READ_BUF), 0);
            }
        }
        while self.rend - self.rpos < need {
            match self.stream.read(&mut self.rbuf[self.rend..]) {
                Ok(0) => return Err(Error::Io(std::io::ErrorKind::UnexpectedEof.into())),
                Ok(n) => self.rend += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(Error::Io(e)),
            }
        }
        Ok(())
    }
}
