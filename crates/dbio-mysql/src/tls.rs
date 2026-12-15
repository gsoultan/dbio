//! TLS for MySQL, over dbio-core's rustls setup.

use crate::config::{Config, SslMode};
use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::tls::{TlsError, TlsMode, TlsOptions};

pub(crate) async fn connect<S: Connect>(config: &Config, host: &str, sock: S) -> Result<S> {
    let mode = match config.ssl_mode {
        SslMode::VerifyIdentity => TlsMode::VerifyFull,
        SslMode::VerifyCa => TlsMode::VerifyCa,
        // As the mysql client does, a CA given with required means verify it.
        SslMode::Required if config.ssl_ca.is_some() => TlsMode::VerifyCa,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions {
        mode,
        root_cert: config.ssl_ca.clone(),
        client_cert: config.ssl_cert.clone(),
        client_key: config.ssl_key.clone(),
    };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => {
            Error::Auth("TLS handshake failed: the server's certificate or the handshake was refused")
        }
        TlsError::Io(e) => Error::Io(e),
    })
}
