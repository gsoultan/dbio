//! TLS for PostgreSQL, over dbio-core's rustls setup.

use crate::config::{Config, SslMode};
use crate::error::{Error, Result};
use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
use std::net::TcpStream;

pub(crate) use dbio_core::tls::TlsStream;

pub(crate) fn connect(config: &Config, host: &str, sock: TcpStream) -> Result<TlsStream> {
    let mode = match config.ssl_mode {
        SslMode::VerifyFull => TlsMode::VerifyFull,
        SslMode::VerifyCa => TlsMode::VerifyCa,
        // libpq treats require with a root certificate as verify-ca.
        SslMode::Require if config.ssl_root_cert.is_some() => TlsMode::VerifyCa,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions {
        mode,
        root_cert: config.ssl_root_cert.clone(),
        client_cert: config.ssl_cert.clone(),
        client_key: config.ssl_key.clone(),
    };
    dbio_core::tls::connect(&options, host, sock).map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => {
            Error::Auth("TLS handshake failed: the server's certificate or the handshake was refused")
        }
        TlsError::Io(e) => Error::Io(e),
    })
}
