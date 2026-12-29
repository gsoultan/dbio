//! Sockets on the kinetio runtime (feature `kinetio`): Linux, macOS and
//! Windows.
//!
//! [`KStream`] reads and writes through kinetio's
//! [`PollStream`](::kinetio::io::PollStream): a `recv` or `send` straight
//! into or out of the driver's own buffers, and a readiness wait (io_uring,
//! epoll, kqueue or Windows' completion port) only when the socket has
//! nothing. Nothing is copied and nothing is
//! allocated per operation. TLS runs rustls's state machine over the same
//! socket.
//!
//! A `KStream`, and so a connection over one, belongs to the kinetio core
//! that opened it, like every kinetio socket.

use crate::connect::Connect;
use crate::transport::Transport;
use ::kinetio::io::PollStream;
use ::kinetio::net::TcpStream;
#[cfg(unix)]
use ::kinetio::net::UnixStream;
use ::kinetio::time::Sleep;
use std::future::Future;
#[cfg(feature = "tls")]
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::pin::Pin;
#[cfg(feature = "tls")]
use std::task::ready;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

enum Inner {
    Tcp(PollStream<TcpStream>),
    #[cfg(unix)]
    Unix(PollStream<UnixStream>),
    #[cfg(feature = "tls")]
    Tls(Box<tls::TlsIo>),
}

/// A connection on the kinetio runtime: TCP, a Unix socket, or TLS over TCP.
pub struct KStream {
    inner: Inner,
    timeout: Option<Duration>,
    /// The timer for `timeout`, made once and re-armed for each wait.
    sleep: Option<Sleep>,
    armed: bool,
}

impl std::fmt::Debug for KStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.inner {
            Inner::Tcp(_) => "tcp",
            #[cfg(unix)]
            Inner::Unix(_) => "unix",
            #[cfg(feature = "tls")]
            Inner::Tls(_) => "tls",
        };
        f.debug_struct("KStream").field("kind", &kind).finish_non_exhaustive()
    }
}

impl KStream {
    fn new(inner: Inner) -> Self {
        Self { inner, timeout: None, sleep: None, armed: false }
    }

    /// Runs one poll of the socket under the timeout: a wait longer than it
    /// fails with `TimedOut`.
    #[inline]
    fn timed<T>(
        &mut self,
        cx: &mut Context<'_>,
        f: impl FnOnce(&mut Inner, &mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        match f(&mut self.inner, cx) {
            Poll::Ready(r) => {
                if self.armed {
                    self.armed = false;
                    if let Some(s) = &mut self.sleep {
                        // Takes the timer off the wheel without arming it again.
                        Pin::new(s).reset(Instant::now());
                    }
                }
                Poll::Ready(r)
            }
            Poll::Pending => {
                let Some(t) = self.timeout else { return Poll::Pending };
                let sleep = self.sleep.get_or_insert_with(|| ::kinetio::time::sleep(t));
                if !self.armed {
                    Pin::new(&mut *sleep).reset(Instant::now() + t);
                    self.armed = true;
                }
                match Pin::new(sleep).poll(cx) {
                    Poll::Ready(()) => {
                        self.armed = false;
                        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }
}

impl Transport for KStream {
    const BLOCKING: bool = false;

    #[inline]
    fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        self.timed(cx, |s, cx| match s {
            Inner::Tcp(s) => s.poll_read(cx, buf),
            #[cfg(unix)]
            Inner::Unix(s) => s.poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => s.poll_read(cx, buf),
        })
    }

    #[inline]
    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.timed(cx, |s, cx| match s {
            Inner::Tcp(s) => s.poll_write(cx, buf),
            #[cfg(unix)]
            Inner::Unix(s) => s.poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => s.poll_write(cx, buf),
        })
    }

    #[inline]
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.timed(cx, |s, cx| match s {
            #[cfg(feature = "tls")]
            Inner::Tls(s) => s.poll_flush(cx),
            _ => {
                let _ = cx;
                Poll::Ready(Ok(()))
            }
        })
    }
}

/// The addresses `host` stands for. An address literal is read here. A name
/// is `look_up`'s, the system resolver's, which blocks for as long as the
/// name servers take to answer: a helper thread waits for it, not this core,
/// and the caller waits no longer than `timeout`.
async fn resolve(
    host: &str,
    port: u16,
    timeout: Option<Duration>,
    look_up: impl FnOnce(&str, u16) -> io::Result<Vec<SocketAddr>> + Send + 'static,
) -> io::Result<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let name = host.to_owned();
    let answer = ::kinetio::spawn_blocking(move || look_up(&name, port));
    match timeout {
        Some(t) => ::kinetio::time::timeout(t, answer).await.unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into())),
        None => answer.await,
    }
}

/// The system resolver's answer, waited for on the calling thread.
fn system_look_up(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    Ok((host, port).to_socket_addrs()?.collect())
}

impl Connect for KStream {
    async fn connect_tcp(host: &str, port: u16, timeout: Option<Duration>) -> io::Result<Self> {
        let mut last = None;
        for addr in resolve(host, port, timeout, system_look_up).await? {
            let mut r = Err(io::ErrorKind::AddrInUse.into());
            for _ in 0..crate::connect::PORT_TRIES {
                r = match timeout {
                    Some(t) => match ::kinetio::time::timeout(t, TcpStream::connect(addr)).await {
                        Ok(r) => r,
                        Err(_) => Err(io::ErrorKind::TimedOut.into()),
                    },
                    None => TcpStream::connect(addr).await,
                };
                if !crate::connect::port_clash(&r) {
                    break;
                }
            }
            match r {
                Ok(s) => {
                    s.set_nodelay(true)?;
                    return Ok(Self::new(Inner::Tcp(PollStream::new(s))));
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| io::ErrorKind::NotFound.into()))
    }

    async fn connect_tcp_from(host: &str, port: u16, local_port: u16, timeout: Option<Duration>) -> io::Result<Self> {
        let addrs = resolve(host, port, timeout, system_look_up).await?;
        let addr = *addrs.first().ok_or(io::ErrorKind::NotFound)?;
        let local: SocketAddr = if addr.is_ipv4() {
            (Ipv4Addr::UNSPECIFIED, local_port).into()
        } else {
            (Ipv6Addr::UNSPECIFIED, local_port).into()
        };
        let s = match timeout {
            Some(t) => match ::kinetio::time::timeout(t, TcpStream::connect_from(addr, local)).await {
                Ok(r) => r?,
                Err(_) => return Err(io::ErrorKind::TimedOut.into()),
            },
            None => TcpStream::connect_from(addr, local).await?,
        };
        s.set_nodelay(true)?;
        Ok(Self::new(Inner::Tcp(PollStream::new(s))))
    }

    async fn connect_unix(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self::new(Inner::Unix(PollStream::new(UnixStream::connect(path).await?))))
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    #[cfg(feature = "tls")]
    async fn start_tls(
        self,
        options: &crate::tls::TlsOptions,
        server_name: &str,
    ) -> Result<Self, crate::tls::TlsError> {
        self.start_tls_alpn(options, server_name, &[]).await
    }

    #[cfg(feature = "tls")]
    async fn start_tls_alpn(
        self,
        options: &crate::tls::TlsOptions,
        server_name: &str,
        alpn: &[&[u8]],
    ) -> Result<Self, crate::tls::TlsError> {
        let Self { inner: Inner::Tcp(sock), timeout, .. } = self else {
            return Err(crate::tls::TlsError::Config("TLS needs a TCP connection"));
        };
        let mut s = Self::new(Inner::Tls(Box::new(tls::TlsIo::new(options, server_name, sock, alpn)?)));
        s.timeout = timeout;
        poll_fn(|cx| {
            s.timed(cx, |i, cx| match i {
                Inner::Tls(t) => t.poll_handshake(cx),
                _ => Poll::Ready(Err(io::Error::other("TLS handshake on a plain socket"))),
            })
        })
        .await
        .map_err(|e| match e.get_ref().and_then(|i| i.downcast_ref::<rustls::Error>()) {
            Some(r) => crate::tls::TlsError::Handshake(r.to_string()),
            None => crate::tls::TlsError::Io(e),
        })?;
        Ok(s)
    }

    fn is_tcp(&self) -> bool {
        matches!(self.inner, Inner::Tcp(_))
    }

    #[cfg(feature = "tls")]
    fn peer_certificate(&self) -> Option<&[u8]> {
        match &self.inner {
            Inner::Tls(t) => t.peer_certificate(),
            _ => None,
        }
    }

    fn set_timeout(&mut self, d: Option<Duration>) -> io::Result<()> {
        self.timeout = d;
        Ok(())
    }

    fn idle_ok(&mut self) -> bool {
        // A read that would wait is the healthy answer. Anything read, or
        // the end of the stream, means the connection is unusable anyway.
        let mut b = [0u8; 1];
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let r = match &mut self.inner {
            Inner::Tcp(s) => s.poll_read(&mut cx, &mut b),
            #[cfg(unix)]
            Inner::Unix(s) => s.poll_read(&mut cx, &mut b),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => s.sock.poll_read(&mut cx, &mut b),
        };
        r.is_pending()
    }

    fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let r = match &mut self.inner {
            Inner::Tcp(s) => s.poll_read(&mut cx, buf),
            #[cfg(unix)]
            Inner::Unix(s) => s.poll_read(&mut cx, buf),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => s.poll_read(&mut cx, buf),
        };
        match r {
            Poll::Ready(r) => r,
            Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
        }
    }

    fn shutdown(&mut self) {
        let _ = match &mut self.inner {
            Inner::Tcp(s) => s.get_ref().shutdown(std::net::Shutdown::Both),
            #[cfg(unix)]
            Inner::Unix(s) => s.get_ref().shutdown(std::net::Shutdown::Both),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => {
                s.close_notify();
                s.sock.get_ref().shutdown(std::net::Shutdown::Both)
            }
        };
    }

    async fn sleep(d: Duration) {
        kinetio::time::sleep(d).await;
    }
}

#[cfg(feature = "tls")]
mod tls {
    use super::*;
    use rustls::ClientConnection;
    use rustls::pki_types::ServerName;
    use std::io::{Read, Write};

    /// rustls's client state machine over a kinetio socket.
    pub(super) struct TlsIo {
        conn: ClientConnection,
        pub(super) sock: PollStream<TcpStream>,
    }

    /// The socket as `std::io` for rustls: a poll that would wait is
    /// `WouldBlock`, and has registered the task's waker.
    struct Sock<'a, 'b> {
        sock: &'a mut PollStream<TcpStream>,
        cx: &'a mut Context<'b>,
    }

    impl Read for Sock<'_, '_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.sock.poll_read(self.cx, buf) {
                Poll::Ready(r) => r,
                Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
            }
        }
    }

    impl Write for Sock<'_, '_> {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match self.sock.poll_write(self.cx, buf) {
                Poll::Ready(r) => r,
                Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn data_err(e: rustls::Error) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, e)
    }

    fn pending_on_block<T>(r: io::Result<T>) -> Poll<io::Result<T>> {
        match r {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Poll::Pending,
            r => Poll::Ready(r),
        }
    }

    impl TlsIo {
        /// The server's certificate, once the handshake is done.
        pub(super) fn peer_certificate(&self) -> Option<&[u8]> {
            self.conn.peer_certificates().and_then(|c| c.first()).map(|c| c.as_ref())
        }

        pub(super) fn new(
            options: &crate::tls::TlsOptions,
            server_name: &str,
            sock: PollStream<TcpStream>,
            alpn: &[&[u8]],
        ) -> Result<Self, crate::tls::TlsError> {
            let name = ServerName::try_from(server_name.to_owned())
                .map_err(|_| crate::tls::TlsError::Config("invalid server name"))?;
            let conn = ClientConnection::new(crate::tls::client_config_alpn(options, alpn)?, name)
                .map_err(|_| crate::tls::TlsError::Config("cannot start the handshake"))?;
            Ok(Self { conn, sock })
        }

        /// Writes out every TLS record rustls holds.
        fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            while self.conn.wants_write() {
                ready!(pending_on_block(self.conn.write_tls(&mut Sock { sock: &mut self.sock, cx })))?;
            }
            Poll::Ready(Ok(()))
        }

        /// Reads TLS records into rustls and processes them; `Ok(0)` is the
        /// end of the stream.
        fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
            let n = ready!(pending_on_block(self.conn.read_tls(&mut Sock { sock: &mut self.sock, cx })))?;
            if n > 0 {
                self.conn.process_new_packets().map_err(data_err)?;
            }
            Poll::Ready(Ok(n))
        }

        pub(super) fn poll_handshake(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            loop {
                ready!(self.poll_send(cx))?;
                if !self.conn.is_handshaking() {
                    return Poll::Ready(Ok(()));
                }
                if ready!(self.poll_receive(cx))? == 0 {
                    return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                }
            }
        }

        pub(super) fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
            loop {
                match self.conn.reader().read(buf) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    r => return Poll::Ready(r),
                }
                // Alerts or key updates rustls produced go out first, without
                // waiting for them.
                if let Poll::Ready(Err(e)) = self.poll_send(cx) {
                    return Poll::Ready(Err(e));
                }
                if ready!(self.poll_receive(cx))? == 0 {
                    // The reader now reports a clean close or a truncation.
                    continue;
                }
            }
        }

        pub(super) fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            // Room first: what an earlier write left buffered goes out.
            ready!(self.poll_send(cx))?;
            let n = self.conn.writer().write(buf)?;
            if let Poll::Ready(Err(e)) = self.poll_send(cx) {
                return Poll::Ready(Err(e));
            }
            Poll::Ready(Ok(n))
        }

        pub(super) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.poll_send(cx)
        }

        pub(super) fn close_notify(&mut self) {
            self.conn.send_close_notify();
            let mut cx = Context::from_waker(std::task::Waker::noop());
            let _ = self.poll_send(&mut cx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn here(port: u16) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![(Ipv4Addr::LOCALHOST, port).into()])
    }

    /// The name servers answer only once another task of the same core ran.
    #[test]
    fn a_core_goes_on_while_a_name_is_looked_up() {
        ::kinetio::block_on(async {
            let (went_on, answer) = mpsc::channel();
            ::kinetio::spawn(async move { went_on.send(()).unwrap() });
            let found = resolve("db.example", 5432, None, move |name, port| {
                assert_eq!(name, "db.example");
                answer.recv_timeout(Duration::from_secs(10)).map_err(|_| io::ErrorKind::TimedOut)?;
                here(port)
            });
            assert_eq!(found.await.unwrap(), here(5432).unwrap());
        });
    }

    #[test]
    fn name_servers_that_say_nothing_are_given_up() {
        ::kinetio::block_on(async {
            let (over, silence) = mpsc::channel::<()>();
            let found = resolve("db.example", 5432, Some(Duration::from_millis(20)), move |_, port| {
                let _ = silence.recv();
                here(port)
            });
            assert_eq!(found.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
            drop(over);
        });
    }

    #[test]
    fn an_address_needs_no_look_up() {
        ::kinetio::block_on(async {
            for (host, ip) in
                [("127.0.0.1", IpAddr::from(Ipv4Addr::LOCALHOST)), ("::1", IpAddr::from(Ipv6Addr::LOCALHOST))]
            {
                let found = resolve(host, 5432, None, |_, _| Err(io::ErrorKind::NotFound.into())).await.unwrap();
                assert_eq!(found, [SocketAddr::new(ip, 5432)]);
            }
        });
    }

    #[test]
    fn a_name_connects() {
        let server = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = server.local_addr().unwrap().port();
        ::kinetio::block_on(async {
            KStream::connect_tcp("localhost", port, Some(Duration::from_secs(10))).await.unwrap();
            assert!(KStream::connect_tcp("no-such-host.invalid", port, Some(Duration::from_secs(10))).await.is_err());
        });
    }
}
