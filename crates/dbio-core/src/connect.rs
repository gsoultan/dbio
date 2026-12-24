//! Opening a [`Transport`]: TCP, a Unix socket, and the switch to TLS.

use crate::transport::Transport;
use std::future::Future;
use std::io;
use std::path::Path;
use std::time::Duration;

/// Connects tried in a row when the system refuses one with
/// [`io::ErrorKind::AddrInUse`]: Windows does, now and then, when the local
/// port it picks makes, with the address connected to, a pair still in
/// TIME_WAIT. The next try picks another port. Fails at once, so the tries
/// add no wait.
pub(crate) const PORT_TRIES: u32 = 3;

/// Whether a connect failed as [`PORT_TRIES`] tries again.
#[inline]
pub(crate) fn port_clash<T>(r: &io::Result<T>) -> bool {
    r.as_ref().is_err_and(|e| e.kind() == io::ErrorKind::AddrInUse)
}

/// A [`Transport`] the drivers can open and manage.
pub trait Connect: Transport + Sized {
    /// Connects over TCP, trying each address `host` resolves to, with
    /// Nagle's algorithm off.
    fn connect_tcp(host: &str, port: u16, timeout: Option<Duration>) -> impl Future<Output = io::Result<Self>>;

    /// Connects over TCP from local port `local_port`, bound before the
    /// connect, to the first address `host` resolves to: for ScyllaDB's
    /// shard-aware port, which picks a connection's shard by its source
    /// port. A port another socket holds fails with
    /// [`io::ErrorKind::AddrInUse`] or [`io::ErrorKind::AddrNotAvailable`];
    /// a transport that cannot bind first fails with
    /// [`io::ErrorKind::Unsupported`] (the blocking API without the
    /// `socket2` feature).
    fn connect_tcp_from(
        host: &str,
        port: u16,
        local_port: u16,
        timeout: Option<Duration>,
    ) -> impl Future<Output = io::Result<Self>>;

    /// Connects to a Unix socket.
    fn connect_unix(path: &Path) -> impl Future<Output = io::Result<Self>>;

    /// Makes the TLS handshake over this TCP connection.
    #[cfg(feature = "tls")]
    fn start_tls(
        self,
        options: &crate::tls::TlsOptions,
        server_name: &str,
    ) -> impl Future<Output = Result<Self, crate::tls::TlsError>>;

    /// [`Connect::start_tls`], offering the application protocols `alpn`
    /// (such as `h2`) in the handshake.
    #[cfg(feature = "tls")]
    fn start_tls_alpn(
        self,
        options: &crate::tls::TlsOptions,
        server_name: &str,
        alpn: &[&[u8]],
    ) -> impl Future<Output = Result<Self, crate::tls::TlsError>>;

    /// Whether this is a plain TCP connection, which TLS can start on.
    fn is_tcp(&self) -> bool;

    /// A second handle on a plain TCP connection's socket, for writing a
    /// cancel from another thread; `None` where there is none to give.
    fn try_clone_tcp(&self) -> Option<std::net::TcpStream> {
        None
    }

    /// The server's certificate (DER), once TLS is up: for channel
    /// binding (`tls-server-end-point`, RFC 5929). `None` without TLS.
    #[cfg(feature = "tls")]
    fn peer_certificate(&self) -> Option<&[u8]>;

    /// Fails reads and writes that wait longer than `d`.
    fn set_timeout(&mut self, d: Option<Duration>) -> io::Result<()>;

    /// Whether the peer has neither closed the connection nor sent anything
    /// unasked, found without waiting. Used before lending an idle connection.
    fn idle_ok(&mut self) -> bool;

    /// Reads what has arrived, without waiting: `WouldBlock` if nothing
    /// has, `Ok(0)` at the end of the stream. For messages a server sends
    /// unasked, such as a cache's invalidations.
    fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize>;

    /// Closes the connection without waiting, sending TLS close_notify
    /// first where it can.
    fn shutdown(&mut self);

    /// Waits `d`: the thread sleeps on a blocking socket, the task on an
    /// async one. For the pause between tries of a server search.
    fn sleep(d: Duration) -> impl Future<Output = ()>;
}

impl Connect for crate::stream::Stream {
    async fn connect_tcp(host: &str, port: u16, timeout: Option<Duration>) -> io::Result<Self> {
        use std::net::{TcpStream, ToSocketAddrs};
        let mut last = None;
        for addr in (host, port).to_socket_addrs()? {
            let mut r = Err(io::ErrorKind::AddrInUse.into());
            for _ in 0..PORT_TRIES {
                r = match timeout {
                    Some(t) => TcpStream::connect_timeout(&addr, t),
                    None => TcpStream::connect(addr),
                };
                if !port_clash(&r) {
                    break;
                }
            }
            match r {
                Ok(s) => {
                    s.set_nodelay(true)?;
                    return Ok(Self::Tcp(s));
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| io::ErrorKind::NotFound.into()))
    }

    async fn connect_tcp_from(host: &str, port: u16, local_port: u16, timeout: Option<Duration>) -> io::Result<Self> {
        #[cfg(feature = "socket2")]
        {
            use socket2::{Domain, Socket, Type};
            use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
            let addr = (host, port).to_socket_addrs()?.next().ok_or(io::ErrorKind::NotFound)?;
            let local: SocketAddr = if addr.is_ipv4() {
                (Ipv4Addr::UNSPECIFIED, local_port).into()
            } else {
                (Ipv6Addr::UNSPECIFIED, local_port).into()
            };
            let s = Socket::new(Domain::for_address(addr), Type::STREAM, None)?;
            // A port whose last connection is in TIME_WAIT may be used again;
            // on Windows the option would let another socket take the port.
            #[cfg(unix)]
            s.set_reuse_address(true)?;
            s.bind(&local.into())?;
            match timeout {
                Some(t) => s.connect_timeout(&addr.into(), t)?,
                None => s.connect(&addr.into())?,
            }
            let s: std::net::TcpStream = s.into();
            s.set_nodelay(true)?;
            Ok(Self::Tcp(s))
        }
        #[cfg(not(feature = "socket2"))]
        {
            let _ = (host, port, local_port, timeout);
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    async fn connect_unix(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self::Unix(std::os::unix::net::UnixStream::connect(path)?))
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
        match self {
            Self::Tcp(s) => Ok(Self::Tls(Box::new(crate::tls::connect_alpn(options, server_name, s, alpn)?))),
            _ => Err(crate::tls::TlsError::Config("TLS needs a TCP connection")),
        }
    }

    fn is_tcp(&self) -> bool {
        matches!(self, Self::Tcp(_))
    }

    fn try_clone_tcp(&self) -> Option<std::net::TcpStream> {
        match self {
            Self::Tcp(s) => s.try_clone().ok(),
            _ => None,
        }
    }

    #[cfg(feature = "tls")]
    fn peer_certificate(&self) -> Option<&[u8]> {
        match self {
            Self::Tls(s) => s.conn.peer_certificates().and_then(|c| c.first()).map(|c| c.as_ref()),
            _ => None,
        }
    }

    fn set_timeout(&mut self, d: Option<Duration>) -> io::Result<()> {
        self.set_timeouts(d)
    }

    fn idle_ok(&mut self) -> bool {
        crate::stream::Stream::idle_ok(self)
    }

    fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        crate::stream::Stream::try_read(self, buf)
    }

    fn shutdown(&mut self) {
        crate::stream::Stream::shutdown(self)
    }

    async fn sleep(d: Duration) {
        std::thread::sleep(d);
    }
}
