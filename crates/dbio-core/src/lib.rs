//! Shared building blocks for the dbio database drivers.
//!
//! Nothing here knows a wire protocol. It holds what every driver needs and
//! needs to be cheap: byte-buffer encoding helpers that never reallocate once
//! warm ([`buf`]), a fast non-cryptographic hasher for statement caches keyed
//! by SQL text ([`hash`]), a connection pool that hands out connections
//! without allocating ([`pool`]), and percent-decoding for connection URLs
//! ([`url`]).
#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)]

pub mod buf;
pub mod hash;
pub mod pool;
pub mod stream;
#[cfg(feature = "tls")]
pub mod tls;
pub mod url;
