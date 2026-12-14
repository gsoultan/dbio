//! TLS through rustls.

use crate::config::{Config, SslMode};
use crate::error::{Error, Result};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore, SignatureScheme, StreamOwned};
use std::net::TcpStream;
use std::sync::Arc;

pub(crate) type TlsStream = StreamOwned<ClientConnection, TcpStream>;

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn roots(config: &Config) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    match &config.ssl_root_cert {
        Some(path) if path.as_os_str() != "system" => {
            for cert in CertificateDer::pem_file_iter(path).map_err(|_| Error::Config("cannot read sslrootcert"))? {
                roots
                    .add(cert.map_err(|_| Error::Config("sslrootcert is not valid PEM"))?)
                    .map_err(|_| Error::Config("sslrootcert holds an unusable certificate"))?;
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

pub(crate) fn client_config(config: &Config) -> Result<Arc<ClientConfig>> {
    let provider = provider();
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Config("TLS: no usable protocol versions"))?;
    // libpq treats require with a root certificate as verify-ca.
    let mode = match config.ssl_mode {
        SslMode::Require if config.ssl_root_cert.is_some() => SslMode::VerifyCa,
        m => m,
    };
    let builder = match mode {
        SslMode::VerifyFull => builder.with_root_certificates(roots(config)?),
        SslMode::VerifyCa => {
            let v = WebPkiServerVerifier::builder_with_provider(Arc::new(roots(config)?), provider)
                .build()
                .map_err(|_| Error::Config("TLS: cannot build the certificate verifier"))?;
            builder.dangerous().with_custom_certificate_verifier(Arc::new(ChainOnly(v)))
        }
        _ => builder.dangerous().with_custom_certificate_verifier(Arc::new(Unverified(provider))),
    };
    let cfg = match (&config.ssl_cert, &config.ssl_key) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_file_iter(cert)
                .map_err(|_| Error::Config("cannot read sslcert"))?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| Error::Config("sslcert is not valid PEM"))?;
            let key = PrivateKeyDer::from_pem_file(key).map_err(|_| Error::Config("cannot read sslkey"))?;
            builder.with_client_auth_cert(chain, key).map_err(|_| Error::Config("sslcert and sslkey do not match"))?
        }
        _ => builder.with_no_client_auth(),
    };
    Ok(Arc::new(cfg))
}

pub(crate) fn connect(config: &Config, host: &str, mut sock: TcpStream) -> Result<TlsStream> {
    let name = ServerName::try_from(host.to_owned()).map_err(|_| Error::Config("TLS: invalid server name"))?;
    let mut conn = ClientConnection::new(client_config(config)?, name)
        .map_err(|_| Error::Config("TLS: cannot start the handshake"))?;
    while conn.is_handshaking() {
        conn.complete_io(&mut sock).map_err(|e| match e.get_ref().and_then(|i| i.downcast_ref::<rustls::Error>()) {
            Some(_) => Error::Auth("TLS handshake failed: the server's certificate or the handshake was refused"),
            None => Error::Io(e),
        })?;
    }
    Ok(StreamOwned::new(conn, sock))
}
