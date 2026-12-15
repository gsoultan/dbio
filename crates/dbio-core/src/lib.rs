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
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)]

pub mod base64;
pub mod buf;
pub mod connect;
pub mod hash;
#[cfg(all(feature = "kinetio", target_os = "linux"))]
pub mod kinetio;
#[cfg(all(feature = "kinetio", target_os = "linux"))]
pub mod local_pool;
pub mod pool;
pub mod random;
pub mod stream;
#[cfg(feature = "tls")]
pub mod tls;
pub mod transport;
pub mod url;
