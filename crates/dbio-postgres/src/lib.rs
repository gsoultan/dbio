//! A PostgreSQL driver written from the protocol up.
//!
//! ```no_run
//! use dbio_postgres::Conn;
//!
//! let mut conn = Conn::connect("postgres://app:secret@localhost/app?sslmode=disable")?;
//! let name: String = conn.query_scalar("SELECT name FROM users WHERE id = $1", &(42i64,))?;
//!
//! let mut rows = conn.query("SELECT id, name FROM users ORDER BY id", &())?;
//! while let Some(row) = rows.next()? {
//!     let id: i64 = row.get(0)?;
//!     let name: &str = row.get(1)?; // borrowed from the read buffer, no copy
//!     println!("{id} {name}");
//! }
//! # Ok::<(), dbio_postgres::Error>(())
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
//! A statement the connection has run before costs one write, one round
//! trip and no allocation: its server-side prepared statement and
//! description are cached by SQL text, parameters are encoded straight into
//! the connection's write buffer with no dynamic dispatch, and rows are
//! decoded in place from the read buffer. Columns of the common types arrive
//! in binary. A transaction's `BEGIN` rides with its first statement, a
//! batch is one write and one round trip, and a COPY sends its statement
//! with the first chunk of data.
//!
//! # Change data capture
//!
//! [`replication`] streams a logical replication slot through `pgoutput`:
//! open a connection with [`Config::replication`], call
//! [`Conn::start_replication`], and read [`replication::Event`]s from the
//! [`ReplicationStream`]. Each transaction's changes come between its
//! `Begin` and `Commit`; the commit's position is what to save and `ack`.
//!
//! # Safety
//!
//! Parameters are always bound on the server, never interpolated. Every
//! length the server sends is checked before it is used, and no count it
//! sends sizes an allocation the bytes could not fill. SCRAM-SHA-256 checks
//! the server's signature and bounds its iteration count. The crate has no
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
mod backup;
mod batch;
mod blocking;
mod cache;
mod config;
mod conn;
mod copy;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod pool;
mod proto;
pub mod replication;
mod row;
#[cfg(feature = "tls")]
mod tls;
mod tx;
pub mod types;

pub use backup::{BackupEvent, BaseBackupOptions, Tablespace};
pub use blocking::{
    BaseBackup, Batch, BatchResults, Conn, CopyIn, LargeObject, ReplicationStream, RowStream, Rows, Transaction,
};
pub use cache::Statement;
pub use config::{ChannelBinding, Config, Host, SslMode, TargetSessionAttrs};
pub use conn::{CancelToken, Notification, StatementRef, ToStatement};
pub use copy::quote_identifier;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{Column, ColumnIndex, FromRow, Params, Row};
pub use tx::{IsolationLevel, LoMode, TxAsOf, TxOptions};
pub use types::{FromSql, ToSql, Uuid};
