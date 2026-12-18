//! TLS through rustls, shared by the drivers (feature `tls`).
//!
//! The modes are libpq's, which MySQL's `ssl-mode` mirrors: `Prefer` and
//! `Require` encrypt without checking who answers (unless a root certificate
//! is given, which makes `Require` check the chain), `VerifyCa` checks the
//! chain, `VerifyFull` the chain and the host name.

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore, SignatureScheme, StreamOwned};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;

/// A TLS connection over TCP.
pub type TlsStream = StreamOwned<ClientConnection, TcpStream>;

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// How much to check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsMode {
    /// Encrypt; check nothing.
    Unverified,
    /// Check that the certificate chains to a trusted root.
    VerifyCa,
    /// Check the chain and that the certificate names the host.
    VerifyFull,
}

/// What a TLS connection is made with.
#[derive(Clone, Debug)]
pub struct TlsOptions {
    /// How much to check.
    pub mode: TlsMode,
    /// A PEM file of roots in place of the Mozilla ones.
    pub root_cert: Option<PathBuf>,
    /// A PEM client certificate chain.
    pub client_cert: Option<PathBuf>,
    /// Its PEM private key.
    pub client_key: Option<PathBuf>,
}

/// Why TLS failed. Messages never quote a path or a key.
#[derive(Debug)]
pub enum TlsError {
    /// A certificate, key or option could not be used.
    Config(&'static str),
    /// The handshake failed: the server's certificate was refused, or the server refused ours.
    Handshake(String),
    /// The socket failed.
    Io(std::io::Error),
}

impl std::fmt::Display for TlsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TlsError::Config(m) => write!(f, "TLS configuration: {m}"),
            TlsError::Handshake(m) => write!(f, "TLS handshake failed: {m}"),
            TlsError::Io(e) => write!(f, "TLS i/o: {e}"),
        }
    }
}

impl std::error::Error for TlsError {}

type Result<T> = std::result::Result<T, TlsError>;
#[allow(non_snake_case)]
fn Config(m: &'static str) -> TlsError {
    TlsError::Config(m)
}

fn roots(options: &TlsOptions) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    match &options.root_cert {
        Some(path) if path.as_os_str() != "system" => {
            for cert in CertificateDer::pem_file_iter(path).map_err(|_| Config("cannot read sslrootcert"))? {
                roots
                    .add(cert.map_err(|_| Config("sslrootcert is not valid PEM"))?)
                    .map_err(|_| Config("sslrootcert holds an unusable certificate"))?;
            }
        }
        _ => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
    }
    Ok(roots)
}

/// Checks the chain but not the name, as libpq's `verify-ca` does.
#[derive(Debug)]
struct ChainOnly(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for ChainOnly {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self.0.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
            Err(rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForName))
            | Err(rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForNameContext { .. })) => {
                Ok(ServerCertVerified::assertion())
            }
            r => r,
        }
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(m, c, d)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(m, c, d)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// Encrypts without checking who answers, as libpq's `prefer` and `require`
/// do when no root certificate is given. The handshake signature is still
/// checked against the certificate presented.
#[derive(Debug)]
struct Unverified(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for Unverified {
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
        rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// The rustls configuration for `options`.
pub fn client_config(options: &TlsOptions) -> Result<Arc<ClientConfig>> {
    client_config_alpn(options, &[])
}

/// The rustls configuration for `options`, offering the application
/// protocols `alpn`.
pub fn client_config_alpn(options: &TlsOptions, alpn: &[&[u8]]) -> Result<Arc<ClientConfig>> {
    let provider = provider();
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|_| Config("TLS: no usable protocol versions"))?;
    let builder = match options.mode {
        TlsMode::VerifyFull => builder.with_root_certificates(roots(options)?),
        TlsMode::VerifyCa => {
            let v = WebPkiServerVerifier::builder_with_provider(Arc::new(roots(options)?), provider)
                .build()
                .map_err(|_| Config("TLS: cannot build the certificate verifier"))?;
            builder.dangerous().with_custom_certificate_verifier(Arc::new(ChainOnly(v)))
        }
        _ => builder.dangerous().with_custom_certificate_verifier(Arc::new(Unverified(provider))),
    };
    let mut cfg = match (&options.client_cert, &options.client_key) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_file_iter(cert)
                .map_err(|_| Config("cannot read sslcert"))?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| Config("sslcert is not valid PEM"))?;
            let key = PrivateKeyDer::from_pem_file(key).map_err(|_| Config("cannot read sslkey"))?;
            builder.with_client_auth_cert(chain, key).map_err(|_| Config("sslcert and sslkey do not match"))?
        }
        _ => builder.with_no_client_auth(),
    };
    cfg.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    Ok(Arc::new(cfg))
}

/// Makes the TLS handshake on `sock` for `server_name`.
pub fn connect(options: &TlsOptions, server_name: &str, sock: TcpStream) -> Result<TlsStream> {
    connect_alpn(options, server_name, sock, &[])
}

/// [`connect`], offering the application protocols `alpn`.
pub fn connect_alpn(options: &TlsOptions, server_name: &str, mut sock: TcpStream, alpn: &[&[u8]]) -> Result<TlsStream> {
    let name = ServerName::try_from(server_name.to_owned()).map_err(|_| Config("invalid server name"))?;
    let mut conn = ClientConnection::new(client_config_alpn(options, alpn)?, name)
        .map_err(|_| Config("cannot start the handshake"))?;
    while conn.is_handshaking() {
        conn.complete_io(&mut sock).map_err(|e| match e.get_ref().and_then(|i| i.downcast_ref::<rustls::Error>()) {
            Some(r) => TlsError::Handshake(r.to_string()),
            None => TlsError::Io(e),
        })?;
    }
    Ok(StreamOwned::new(conn, sock))
}
