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
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::fd::{AsRawFd as AsRawSource, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket as AsRawSource, RawSocket};

enum Inner {
    Tcp(PollStream<TcpStream>),
    #[cfg(unix)]
    Unix(PollStream<UnixStream>),
    #[cfg(feature = "tls")]
    Tls(Box<tls::TlsIo>),
}

/// A socket lent to a `PollStream` other than its own.
struct Lent<'a, S>(&'a S);

#[cfg(unix)]
impl<S: AsRawSource> AsRawSource for Lent<'_, S> {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

#[cfg(windows)]
impl<S: AsRawSource> AsRawSource for Lent<'_, S> {
    fn as_raw_socket(&self) -> RawSocket {
        self.0.as_raw_socket()
    }
}

/// The socket of `s` for one read that doesn't wait.
///
/// Once a read has filled less than its buffer, `s` takes the socket for
/// empty: it asks the driver to say when more has come, and doesn't look
/// before that. A caller that can't wait would take this for "nothing has
/// come", even when the server closed the connection long ago. What this
/// gives looks at the socket itself.
fn look<S: AsRawSource>(s: &PollStream<S>) -> PollStream<Lent<'_, S>> {
    PollStream::new(Lent(s.get_ref()))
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
        let mut cx = Context::from_waker(Waker::noop());
        let r = match &self.inner {
            Inner::Tcp(s) => look(s).poll_read(&mut cx, &mut b),
            #[cfg(unix)]
            Inner::Unix(s) => look(s).poll_read(&mut cx, &mut b),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => look(&s.sock).poll_read(&mut cx, &mut b),
        };
        r.is_pending()
    }

    fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut cx = Context::from_waker(Waker::noop());
        let r = match &mut self.inner {
            Inner::Tcp(s) => look(s).poll_read(&mut cx, buf),
            #[cfg(unix)]
            Inner::Unix(s) => look(s).poll_read(&mut cx, buf),
            #[cfg(feature = "tls")]
            Inner::Tls(s) => s.poll_arrived(&mut cx, buf),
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
    struct Sock<'a, 'b, S: AsRawSource> {
        sock: &'a mut PollStream<S>,
        cx: &'a mut Context<'b>,
    }

    impl<S: AsRawSource> Read for Sock<'_, '_, S> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.sock.poll_read(self.cx, buf) {
                Poll::Ready(r) => r,
                Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
            }
        }
    }

    impl<S: AsRawSource> Write for Sock<'_, '_, S> {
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

    /// Reads TLS records into rustls and processes them; `Ok(0)` is the
    /// end of the stream.
    fn receive<S: AsRawSource>(
        conn: &mut ClientConnection,
        sock: &mut PollStream<S>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        let n = ready!(pending_on_block(conn.read_tls(&mut Sock { sock, cx })))?;
        if n > 0 {
            conn.process_new_packets().map_err(data_err)?;
        }
        Poll::Ready(Ok(n))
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

        fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
            receive(&mut self.conn, &mut self.sock, cx)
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
            self.poll_read_with(cx, buf, Self::poll_receive)
        }

        /// What has come, for a caller that can't wait: see [`look`].
        pub(super) fn poll_arrived(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
            self.poll_read_with(cx, buf, |s, cx| receive(&mut s.conn, &mut look(&s.sock), cx))
        }

        #[inline]
        fn poll_read_with(
            &mut self,
            cx: &mut Context<'_>,
            buf: &mut [u8],
            receive: impl Fn(&mut Self, &mut Context<'_>) -> Poll<io::Result<usize>>,
        ) -> Poll<io::Result<usize>> {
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
                if ready!(receive(self, cx))? == 0 {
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
            let mut cx = Context::from_waker(Waker::noop());
            let _ = self.poll_send(&mut cx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{read, write_all};
    use std::io::{Read as _, Write as _};
    use std::sync::mpsc;

    /// A connection that has had a short reply, which leaves its socket
    /// taken for empty, and the server's end of it.
    async fn answered() -> (KStream, std::net::TcpStream) {
        let server = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = server.local_addr().unwrap().port();
        let mut near = KStream::connect_tcp("127.0.0.1", port, None).await.unwrap();
        let mut far = server.accept().unwrap().0;
        far.write_all(b"reply").unwrap();
        let mut b = [0u8; 64];
        assert_eq!(read(&mut near, &mut b).await.unwrap(), 5);
        (near, far)
    }

    /// Whether `seen` holds within a second. What one end sends reaches the
    /// other a moment later on some systems. The runtime runs nothing in
    /// between, so it is a look at the socket that finds it.
    fn soon(mut seen: impl FnMut() -> bool) -> bool {
        (0..1000).any(|_| {
            let yes = seen();
            if !yes {
                std::thread::sleep(Duration::from_millis(1));
            }
            yes
        })
    }

    #[test]
    fn a_connection_the_server_closed_is_seen_at_the_first_look() {
        ::kinetio::block_on(async {
            let (mut near, far) = answered().await;
            drop(far);
            assert!(soon(|| !near.idle_ok()));

            // Also after a look that found it open.
            let (mut near, far) = answered().await;
            assert!(near.idle_ok());
            assert!(near.idle_ok());
            drop(far);
            assert!(soon(|| !near.idle_ok()));
        });
    }

    #[test]
    fn what_has_come_is_read_at_the_first_look() {
        ::kinetio::block_on(async {
            let (mut near, mut far) = answered().await;
            let mut b = [0u8; 64];
            assert_eq!(near.try_read(&mut b).unwrap_err().kind(), io::ErrorKind::WouldBlock);
            far.write_all(b"news").unwrap();
            assert!(soon(|| near.try_read(&mut b).is_ok_and(|n| n == 4)));
            assert_eq!(b.get(..4), Some(&b"news"[..]));

            // It goes on as before.
            write_all(&mut near, b"question").await.unwrap();
            far.read_exact(&mut [0u8; 8]).unwrap();
            far.write_all(b"answer").unwrap();
            assert_eq!(read(&mut near, &mut b).await.unwrap(), 6);
            drop(far);
            assert!(soon(|| near.try_read(&mut b).is_ok_and(|n| n == 0)));
        });
    }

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
