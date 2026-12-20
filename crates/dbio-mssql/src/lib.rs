//! A SQL Server and Azure SQL driver written from the protocol up: TDS 7.4.
//!
//! ```no_run
//! use dbio_mssql::Conn;
//!
//! let mut conn = Conn::connect("sqlserver://app:secret@localhost?database=app")?;
//! let name: String = conn.query_scalar("SELECT name FROM users WHERE id = @p1", &(42i32,))?;
//!
//! let mut rows = conn.query("SELECT id, name FROM users WHERE id > @p1", &(0i32,))?;
//! while let Some(row) = rows.next()? {
//!     let id: i32 = row.get(0)?;
//!     let name: &str = row.get(1)?; // converted once into a reused buffer, no allocation
//!     println!("{id} {name}");
//! }
//! # Ok::<(), dbio_mssql::Error>(())
//! ```
//!
//! Parameters are `@p1`, `@p2`, ... in the SQL, in the order given.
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
//! A statement with parameters is prepared once, with `sp_prepexec`, and
//! cached by its SQL text and the types of its parameters; after that it
//! costs one write, one round trip and no allocation: it runs with
//! `sp_execute` on its handle, parameters encoded straight into the
//! connection's write buffer with no dynamic dispatch. The column
//! descriptions the server sends again with each result are compared byte
//! for byte with the cached ones, not parsed. Rows are split in place in
//! the read buffer, and text, which TDS sends as UTF-16, is converted to
//! UTF-8 into a buffer the connection reuses. A transaction's `BEGIN`
//! rides in front of its first statement, and a batch is one request and
//! one round trip.
//!
//! # Encryption
//!
//! As SQL Server's own drivers do, the login is encrypted by default even
//! when the session is not (`encrypt=false`); `encrypt=true` encrypts the
//! whole session, and `encrypt=disable` nothing, for a server without TLS.
//! The server's certificate is verified unless `TrustServerCertificate=true`.
//!
//! # Change data capture
//!
//! [`Conn::cdc_stream`] turns a connection into a [`CdcStream`] over the
//! database's CDC tables: changes read in place in commit order, DDL, and
//! commits whose LSN is what to save to resume. See [`cdc`]. CDC must be on
//! for the database and its tables, and SQL Server Agent running.
//!
//! # Safety
//!
//! Parameters are always bound on the server, never interpolated. Every
//! length the server sends is checked before it is used, and no value
//! larger than [`Config::max_value_size`] is read. The crate has no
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

#[cfg(feature = "always-encrypted")]
pub mod ae;
#[macro_use]
mod api;
mod batch;
mod blocking;
mod browser;
mod bulk;
mod cache;
pub mod cdc;
mod codepage;
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod mars;
mod pool;
mod proto;
mod row;
mod spatial;
#[cfg(feature = "tls")]
mod tls;
mod tvp;
mod tx;
mod typed;
pub mod types;

pub use blocking::{Batch, BatchResults, BulkInsert, CancelToken, CdcStream, Conn, Rows, Transaction};
pub use bulk::BulkOptions;
pub use config::{Config, DEFAULT_STATEMENT_CACHE, Encrypt};
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result, number};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{Column, ColumnIndex, FromRow, Params, Row};
pub use spatial::{HierarchyId, Spatial};
pub use tvp::TableValue;
pub use tx::{IsolationLevel, TxOptions};
pub use typed::Typed;
pub use types::{
    Collation, Date, DateTime, DateTimeOffset, Decimal, FromSql, Guid, Kind, Param, Time, ToSql, TypeInfo,
};
