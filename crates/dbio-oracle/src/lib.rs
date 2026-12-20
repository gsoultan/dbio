//! An Oracle Database driver written from the protocol up: TNS and TTC,
//! Oracle Net as the database speaks it, with no Oracle client installed.
//!
//! ```no_run
//! use dbio_oracle::Conn;
//!
//! let mut conn = Conn::connect("oracle://app:secret@localhost:1521/FREEPDB1")?;
//! let name: String = conn.query_scalar("SELECT name FROM users WHERE id = :1", &(42i32,))?;
//!
//! let mut rows = conn.query("SELECT id, name FROM users WHERE id > :1", &(0i32,))?;
//! while let Some(row) = rows.next()? {
//!     let id: i64 = row.get(0)?;
//!     let name: &str = row.get(1)?; // borrowed from the read buffer, no allocation
//!     println!("{id} {name}");
//! }
//! # Ok::<(), dbio_oracle::Error>(())
//! ```
//!
//! Parameters are bound by position: `:1`, `:2`, ... or any names, in the
//! order they appear in the SQL.
//!
//! # Blocking and async
//!
//! [`Conn`] blocks the calling thread. With the `kinetio` feature,
//! `kinetio::Conn` has the same methods as `async fn`s on the
//! [kinetio](https://github.com/gsoultan/kinetio) runtime. Both run one
//! protocol implementation, so they cost the same.
//!
//! # Performance
//!
//! A statement is parsed once and its cursor cached by its SQL text and the
//! types of its parameters. After that a query runs again on its cursor
//! with its first rows in the same reply, and a change runs again with its
//! commit in the same request: one write, one round trip and no
//! allocation. Rows are read in place from the read buffer; text the
//! database stores in another character set than UTF-8 is converted into a
//! buffer the connection reuses. Cursors let go of are closed with the next
//! request, not in a round trip of their own.
//!
//! # Logon and encryption
//!
//! The logon is O5LOGON, the password never sent in clear, with the 11g
//! and 12c verifiers. TLS (`tls=verify`, the `tls` feature) wraps the whole
//! session; Oracle's own native network encryption is not supported.
//!
//! # Change data capture
//!
//! [`Conn::logminer_stream`] turns a connection into a [`LogMinerStream`]
//! that reads committed changes from the redo log with LogMiner, a
//! transaction at a time, each ending with the position to save. See
//! [`logminer`].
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
#![allow(clippy::unnecessary_lazy_evaluations)]

mod ano;
#[macro_use]
mod api;
mod auth;
mod blocking;
mod cache;
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
pub mod logminer;
mod nego;
pub mod object;
mod oson;
mod pool;
mod proto;
mod row;
mod tx;
mod typerep;
pub mod types;

pub use blocking::{Conn, Lob, LogMinerStream, Rows, Transaction};
pub use config::{Config, DEFAULT_PREFETCH_ROWS, DEFAULT_STATEMENT_CACHE, NativeSecurity, Purity, Role, Tls};
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{BatchError, ConversionError, DbError, Error, Result, code};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{Column, ColumnIndex, FromRow, Params, Row};
pub use tx::{IsolationLevel, TxOptions};
pub use types::{
    FromSql, IntervalDs, IntervalYm, Number, Out, Param, RefCursor, Timestamp, TimestampTz, ToSql, TypeInfo, Vector,
    VectorElement, VectorElements, VectorRef,
};
