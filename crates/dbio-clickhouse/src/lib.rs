//! A ClickHouse driver written from the protocol up: the native TCP
//! protocol, with no HTTP in between.
//!
//! ```no_run
//! use dbio_clickhouse::Conn;
//!
//! let mut conn = Conn::connect("clickhouse://default:@localhost:9000/default")?;
//! let n: u64 = conn.query_scalar("SELECT count() FROM numbers(?)", &(1000,))?;
//!
//! let mut rows = conn.query("SELECT number, toString(number) FROM numbers(?)", &(10,))?;
//! while let Some(row) = rows.next()? {
//!     let id: u64 = row.get(0)?;
//!     let name: &str = row.get(1)?; // borrowed from the read buffer, no allocation
//!     println!("{id} {name}");
//! }
//! drop(rows);
//!
//! let mut insert = conn.insert("INSERT INTO events (id, name)")?;
//! for i in 0..10_000i64 {
//!     insert.append(&(i, "event"))?;
//! }
//! insert.end()?;
//! # let _ = n;
//! # Ok::<(), dbio_clickhouse::Error>(())
//! ```
//!
//! Parameters bind to the statement's `?` placeholders, in order. The
//! server binds them: a string goes as a query parameter, `{p1:String}`,
//! never into the SQL; a number, a bool or NULL takes its `?`'s place as a
//! literal, which carries nothing but itself.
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
//! ClickHouse sends a result as blocks of columns. A block is read whole
//! into the connection's buffer and its rows served from there: a fixed-size
//! value is read where it lies, a string is a slice of the buffer, and the
//! decoders of a column are kept for the next result of the same type. An
//! insert writes each value straight into its column's buffer, kept for the
//! next insert. Once a connection is warm, queries, rows and inserts
//! allocate nothing. Blocks travel compressed with LZ4 when `compress=lz4`
//! is set.
//!
//! # Safety
//!
//! Every length and count the server sends is checked before it is used,
//! compressed frames are checked against their checksums, and no block
//! larger than [`Config::max_block_size`] is read. The crate has no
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

#[macro_use]
mod api;
mod blocking;
pub mod cdc;
mod cityhash;
mod column;
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod lz4;
mod pool;
mod proto;
mod query;
mod row;
pub mod types;

pub use blocking::{Conn, Insert, PollStream, Rows};
pub use column::Column;
pub use config::{Config, DEFAULT_MAX_BLOCK_SIZE, Tls};
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result, code};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use query::{ExternalTable, Progress, ServerLog};
pub use row::{Binder, ColumnIndex, FromRow, InsertRow, Params, Row, RowWriter};
pub use types::{Array, Date, Decimal, Enc, FromSql, Json, Param, Timestamp, ToSql, Uuid, Value};
