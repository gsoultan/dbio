//! A MySQL and MariaDB driver written from the protocol up.
//!
//! ```no_run
//! use dbio_mysql::Conn;
//!
//! let mut conn = Conn::connect("mysql://app:secret@localhost/app")?;
//! let name: String = conn.query_scalar("SELECT name FROM users WHERE id = ?", &(42i64,))?;
//!
//! let mut rows = conn.query("SELECT id, name FROM users WHERE id > ?", &(0i64,))?;
//! while let Some(row) = rows.next()? {
//!     let id: i64 = row.get(0)?;
//!     let name: &str = row.get(1)?; // borrowed from the read buffer, no copy
//!     println!("{id} {name}");
//! }
//! # Ok::<(), dbio_mysql::Error>(())
//! ```
//!
//! # Blocking and async
//!
//! [`Conn`] blocks the calling thread. With the `kinetio` feature,
//! `kinetio::Conn` has the same methods as `async fn`s on
//! the [kinetio](https://github.com/gsoultan/kinetio) runtime. Both run one
//! protocol implementation, so they cost the same.
//!
//! # Performance
//!
//! A statement with parameters is prepared once and cached by its SQL text;
//! after that it costs one write, one round trip and no allocation:
//! parameters are encoded straight into the connection's write buffer with
//! no dynamic dispatch, the column definitions the server sends again with
//! each result are parsed in place over the cached ones, and rows are
//! decoded in place from the read buffer. A transaction's `BEGIN` rides in
//! the same write as its first statement, and a batch is one write and one
//! round trip.
//!
//! # Change data capture
//!
//! [`binlog`] reads the binary log as a replica does: call
//! [`Conn::binlog_stream`] with [`binlog::BinlogOptions`] and read
//! [`binlog::Event`]s from the [`BinlogStream`]. Each transaction's rows
//! come between its `Begin` and `Commit`; the commit's position (or the
//! stream's GTID set) is what to save to resume after it. The server needs
//! `log_bin` with `binlog_format = ROW`, and the user `REPLICATION SLAVE`
//! and `REPLICATION CLIENT`.
//!
//! # Safety
//!
//! Parameters are always bound on the server, never interpolated. Every
//! length the server sends is checked before it is used. A server's RSA key
//! is used only when the client asked for it, and cleartext passwords only
//! over TLS or a Unix socket, and only when allowed. The crate has no
//! `unsafe` code.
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
// `ok_or(Error::X)` builds the error on the path that succeeds too, and dropping
// it calls `Error`'s drop glue: measurable per row. `ok_or_else` builds nothing.
#![allow(clippy::unnecessary_lazy_evaluations)]

#[macro_use]
mod api;
mod auth;
mod batch;
pub mod binlog;
mod blocking;
mod cache;
mod config;
mod conn;
mod ed25519;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod pool;
mod proto;
mod row;
#[cfg(feature = "tls")]
mod tls;
mod tx;
pub mod types;

pub use blocking::{Batch, BatchResults, BinlogStream, Conn, Rows, Transaction};
pub use cache::Statement;
pub use config::{Compression, Config, DEFAULT_STATEMENT_CACHE, Host, SslMode};
pub use conn::{CancelToken, StatementRef, ToStatement};
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use proto::{STATUS_AUTOCOMMIT, STATUS_IN_TRANS};
pub use row::{Column, ColumnIndex, FromRow, Params, Row, Slots};
pub use tx::{IsolationLevel, TxOptions};
pub use types::{Date, DateTime, Decimal, FromSql, LongData, Time, ToSql};
