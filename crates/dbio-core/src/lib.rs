//! Shared building blocks for the dbio database drivers.
//!
//! Nothing here knows a wire protocol. It holds what every driver needs and
//! needs to be cheap: byte-buffer encoding helpers that never reallocate once
//! warm ([`buf`]), a fast non-cryptographic hasher for statement caches keyed
//! by SQL text ([`hash`]), a connection pool that hands out connections
//! without allocating ([`pool`]), and percent-decoding for connection URLs
//! ([`url`]), and the base64 and operating-system randomness the logins
//! need ([`base64`], [`random`]). dbio uses no third-party crate except for
//! cryptography and TLS.
#![forbid(unsafe_code)]
// No panics in library code: what can fail returns an error.
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented,
        clippy::indexing_slicing
    )
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)]

pub mod base64;
pub mod buf;
pub mod cdc;
pub mod connect;
#[cfg(feature = "gssapi")]
pub mod gss;
pub mod gzip;
pub mod hash;
pub mod kept;
#[cfg(feature = "kinetio")]
pub mod kinetio;
#[cfg(feature = "kinetio")]
pub mod local_pool;
pub mod lz4;
pub mod pool;
pub mod random;
pub mod saslprep;
pub mod snappy;
pub mod stream;
#[cfg(feature = "tls")]
pub mod tls;
pub mod transport;
pub mod url;
pub mod zlib;
pub mod zstd;
