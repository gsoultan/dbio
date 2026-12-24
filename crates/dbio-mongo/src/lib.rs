//! A MongoDB driver written from the wire protocol up: OP_MSG, with BSON
//! read where it lies and written straight into the request.
//!
//! ```no_run
//! use dbio_mongo::{Conn, doc};
//!
//! let mut conn = Conn::connect("mongodb://user:pass@localhost:27017/shop")?;
//! let mut items = conn.collection("shop", "items");
//! items.insert_one(&doc! { "_id": 1, "name": "widget", "tags": ["a", "b"] })?;
//!
//! let mut cur = items.find(&doc! { "tags": "a" })?;
//! while let Some(d) = cur.next()? {
//!     let id: i32 = d.get("_id")?;
//!     let name: &str = d.get("name")?; // borrowed from the read buffer, no allocation
//!     println!("{id} {name}");
//! }
//! drop(cur);
//!
//! let n = items.update_many(&doc! {}, &doc! { "$inc": { "views": 1 } })?.modified;
//! # let _ = n;
//! # Ok::<(), dbio_mongo::Error>(())
//! ```
//!
//! Documents are written with the [`doc!`] and [`arr!`] macros, which
//! build them on the stack, or with a [`Document`](bson::Document)
//! implementation of your own; they are read as [`Doc`](bson::Doc)s, views
//! of the reply's bytes, or converted with [`FromDoc`](bson::FromDoc).
//!
//! # Blocking and async
//!
//! [`Conn`] blocks the calling thread. With the `kinetio` feature,
//! `kinetio::Conn` has the same methods as `async fn`s on the
//! [kinetio](https://github.com/gsoultan/kinetio) runtime. Both run one
//! protocol implementation, so they cost the same.
//!
//! # Servers
//!
//! MongoDB 4.2 and newer: a standalone server, a replica set, or a mongos,
//! from a `mongodb://` or `mongodb+srv://` URL. The connection searches the
//! members the servers list for one the read preference allows (the
//! writable primary by default) within `serverSelectionTimeoutMS`. Logins
//! are SCRAM-SHA-256 (with SASLprep), SCRAM-SHA-1, PLAIN and X.509.
//! Sessions and transactions, retryable writes and reads, snappy and zlib
//! wire compression, and GridFS are built in.
//!
//! # Performance
//!
//! Every command is one write and one read. A reply is read whole into the
//! connection's buffer and its documents served from there: a string, a
//! binary or a nested document is a slice of the buffer. A request is
//! written straight from the caller's values into a buffer kept for the
//! next. Inserts go as document sequences, as many to a message as the
//! server takes. Once a connection is warm, commands, cursors and writes
//! allocate nothing.
//!
//! # Change data capture
//!
//! [`Conn::watch`] (and `watch_database`, `watch_cluster`) turns a
//! connection into a [`ChangeStream`]: events read in place, each with the
//! resume token to save, and a stream that resumes on its own after a
//! resumable error. See [`watch`]. A replica set or a sharded cluster is
//! needed.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, and no
//! message larger than [`Config::max_message_size`] is read. The crate has
//! no `unsafe` code.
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
#![warn(missing_docs)]
#![allow(clippy::unnecessary_lazy_evaluations)]

#[macro_use]
mod api;
mod auth;
#[cfg(feature = "csfle")]
pub mod auto;
mod blocking;
pub mod bson;
mod config;
mod conn;
#[cfg(feature = "csfle")]
pub mod csfle;
mod error;
mod gridfs;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
#[cfg(feature = "csfle")]
pub mod kmip;
#[cfg(feature = "csfle")]
pub mod kms;
mod monitor;
mod options;
mod pool;
mod srv;
mod topology;
pub mod watch;

pub use blocking::{ChangeStream, Collection, Conn, Cursor, Download, GridFs, Transaction, Upload};
pub use config::{Compressor, Config, DEFAULT_MAX_MESSAGE_SIZE, Kerberos, Mechanism, ReadMode, ReadPreference, Tls, W};
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Labels, Result, WriteError, code};
pub use gridfs::DEFAULT_CHUNK_SIZE;
pub use monitor::{Monitor, ServerDescription, ServerKind};
pub use options::{FindOptions, ServerInfo, TransactionOptions, UpdateOptions, UpdateResult};
pub use pool::{Manager, Pool, PooledConn, pool, pool_monitored};
