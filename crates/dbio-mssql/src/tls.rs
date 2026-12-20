//! TLS for TDS, over dbio-core's rustls setup.
//!
//! SQL Server's TLS handshake does not run on the bare socket: its records
//! travel inside PRELOGIN packets. So the driver drives rustls's state
//! machine itself, over any [`Transport`], framing what rustls writes during
//! the handshake and unframing what it reads; after the handshake the
//! records go over the socket as they are. With `encrypt=false`, TLS covers
//! the login alone and is then taken off ([`TlsLayer::into_inner`]).

use crate::config::Config;
use crate::error::{Error, Result};
use crate::io::{header, read_exact};
use crate::proto::{HEADER, PKT_PRELOGIN, STATUS_EOM};
use dbio_core::connect::Connect;
use dbio_core::tls::{TlsMode, TlsOptions};
use dbio_core::transport::{self, Transport};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, ClientConnection, DigitallySignedStruct, SignatureScheme};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::task::{Context, Poll, ready};

/// rustls's client state machine over a transport.
pub(crate) struct TlsLayer<S> {
    conn: ClientConnection,
    pub(crate) sock: S,
}

/// A blocking socket's own `WouldBlock` is its timeout running out: it
/// becomes `TimedOut`, so it is not taken for a wait and tried again for ever.
fn timed_out<T>(blocking: bool, r: io::Result<T>) -> io::Result<T> {
    match r {
        Err(e) if blocking && e.kind() == io::ErrorKind::WouldBlock => Err(io::ErrorKind::TimedOut.into()),
        r => r,
    }
}

/// The transport as `std::io` for rustls: a poll that would wait is
/// `WouldBlock`, and has registered the task's waker.
struct Sock<'a, 'b, S> {
    sock: &'a mut S,
    cx: &'a mut Context<'b>,
}

impl<S: Transport> Read for Sock<'_, '_, S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.sock.poll_read(self.cx, buf) {
            Poll::Ready(r) => timed_out(S::BLOCKING, r),
            Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
        }
    }
}

impl<S: Transport> Write for Sock<'_, '_, S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.sock.poll_write(self.cx, buf) {
            Poll::Ready(r) => timed_out(S::BLOCKING, r),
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

fn options(config: &Config) -> TlsOptions {
    let mode = if config.trust_server_certificate { TlsMode::Unverified } else { TlsMode::VerifyFull };
    TlsOptions { mode, root_cert: config.root_cert.clone(), client_cert: None, client_key: None }
}

/// What `TrustServerCertificate=true` checks: nothing of the certificate,
/// and the handshake's signature with its key where the certificate can be
/// read. SQL Server's own self-signed certificate, the one it makes when
/// none is installed, is X.509 version 1, which webpki does not read; a
/// client that trusts any certificate trusts any key, so taking the
/// signature on trust for such a certificate gives nothing away.
#[derive(Debug)]
struct Trusted(Arc<CryptoProvider>);

fn lenient(
    r: std::result::Result<HandshakeSignatureValid, rustls::Error>,
) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
    match r {
        Err(rustls::Error::InvalidCertificate(CertificateError::Other(_))) => Ok(HandshakeSignatureValid::assertion()),
        r => r,
    }
}

impl ServerCertVerifier for Trusted {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        lenient(rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms))
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        lenient(rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms))
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

fn handshake_err(e: rustls::Error) -> Error {
    match e {
        rustls::Error::InvalidCertificate(_) => Error::Auth(
            "TLS handshake failed: the server's certificate was refused (set TrustServerCertificate=true for a self-signed one)",
        ),
        _ => Error::Auth("TLS handshake failed"),
    }
}

impl<S: Connect> TlsLayer<S> {
    /// Makes the TLS handshake over `sock`, inside PRELOGIN packets.
    pub(crate) async fn handshake(config: &Config, mut sock: S) -> Result<Self> {
        let opts = options(config);
        let mut tls_config = dbio_core::tls::client_config(&opts).map_err(|e| match e {
            dbio_core::tls::TlsError::Config(m) => Error::Config(m),
            _ => Error::Config("TLS configuration"),
        })?;
        if config.trust_server_certificate {
            let mut c = (*tls_config).clone();
            let provider = c.crypto_provider().clone();
            c.dangerous().set_certificate_verifier(Arc::new(Trusted(provider)));
            tls_config = Arc::new(c);
        }
        let name = ServerName::try_from(config.host.clone()).map_err(|_| Error::Config("invalid server name"))?;
        let mut conn = ClientConnection::new(tls_config, name).map_err(|_| Error::Config("cannot start TLS"))?;
        let mut records = Vec::new();
        let mut framed = Vec::new();
        let mut payload = Vec::new();
        loop {
            while conn.wants_write() {
                records.clear();
                conn.write_tls(&mut records)?;
                // A packet of 4096 bytes at most, as the server's own default.
                let n = records.chunks(4096 - HEADER).len();
                for (i, chunk) in records.chunks(4096 - HEADER).enumerate() {
                    let status = if i + 1 == n { STATUS_EOM } else { 0 };
                    framed.extend_from_slice(&header(PKT_PRELOGIN, status, chunk.len() + HEADER, 1));
                    framed.extend_from_slice(chunk);
                }
            }
            if !framed.is_empty() {
                transport::write_all(&mut sock, &framed).await?;
                framed.clear();
            }
            if !conn.is_handshaking() {
                break;
            }
            let mut h = [0u8; HEADER];
            read_exact(&mut sock, &mut h).await?;
            let len = u16::from_be_bytes([h[2], h[3]]) as usize;
            if len < HEADER {
                return Err(Error::Protocol("a TLS handshake packet shorter than its header"));
            }
            payload.resize(len - HEADER, 0);
            read_exact(&mut sock, &mut payload).await?;
            let mut rest = payload.as_slice();
            while !rest.is_empty() {
                conn.read_tls(&mut rest)?;
                conn.process_new_packets().map_err(handshake_err)?;
            }
        }
        Ok(Self { conn, sock })
    }

    /// The socket, TLS taken off: after a login that alone was encrypted.
    pub(crate) fn into_inner(self) -> S {
        self.sock
    }

    pub(crate) fn idle_ok(&mut self) -> bool {
        self.sock.idle_ok()
    }

    pub(crate) fn shutdown(&mut self) {
        self.conn.send_close_notify();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let _ = self.poll_send(&mut cx);
        self.sock.shutdown();
    }
}

impl<S: Transport> TlsLayer<S> {
    /// Writes out every TLS record rustls holds.
    fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.conn.wants_write() {
            ready!(pending_on_block(self.conn.write_tls(&mut Sock { sock: &mut self.sock, cx })))?;
        }
        Poll::Ready(Ok(()))
    }

    /// Reads TLS records into rustls and processes them; `Ok(0)` is the end
    /// of the stream.
    fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        let n = ready!(pending_on_block(self.conn.read_tls(&mut Sock { sock: &mut self.sock, cx })))?;
        if n > 0 {
            self.conn.process_new_packets().map_err(data_err)?;
        }
        Poll::Ready(Ok(n))
    }

    pub(crate) fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        loop {
            match self.conn.reader().read(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                r => return Poll::Ready(r),
            }
            if let Poll::Ready(Err(e)) = self.poll_send(cx) {
                return Poll::Ready(Err(e));
            }
            if ready!(self.poll_receive(cx))? == 0 {
                // The reader now reports a clean close or a truncation.
                continue;
            }
        }
    }

    pub(crate) fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        ready!(self.poll_send(cx))?;
        let n = self.conn.writer().write(buf)?;
        if let Poll::Ready(Err(e)) = self.poll_send(cx) {
            return Poll::Ready(Err(e));
        }
        Poll::Ready(Ok(n))
    }

    pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_send(cx)
    }
}
