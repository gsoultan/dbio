//! An Apache Hive and Spark Thrift Server driver written from the wire
//! protocol up: HiveServer2's TCLIService over Thrift's binary protocol,
//! on the socket (SASL PLAIN or NOSASL) or over HTTP ([`Transport::Http`]),
//! protocol versions 6 to 8.
//!
//! ```no_run
//! use dbio_hive::Conn;
//!
//! let mut conn = Conn::connect("hive://hive@db:10000/sales")?;
//! conn.execute("INSERT INTO users VALUES (?, ?)", &(1, "Ada"))?;
//!
//! let mut rows = conn.query("SELECT id, name FROM users WHERE id < ?", &(10,))?;
//! while let Some(row) = rows.next()? {
//!     let id: i32 = row.get(0)?;
//!     let name: &str = row.get("name")?; // borrowed from the reply, no allocation
//!     println!("{id} {name}");
//! }
//! # Ok::<(), dbio_hive::Error>(())
//! ```
//!
//! # Statements
//!
//! HiveServer2 takes no parameters of its own: each `?` outside quotes and
//! comments is replaced, on this side, by its value written as a SQL
//! literal ([`ToSql`]), straight into the request.
//!
//! [`Conn::execute`] runs a statement to its end in one round trip, in the
//! same write as the closing of the statement before. [`Conn::query`]
//! takes two: the statement, then its columns and first two batches asked
//! for together. While a batch's rows are read, the next one is asked
//! for. Rows borrow the batch they came in, read in place.
//!
//! [`Conn::submit`] starts a statement without waiting for it;
//! [`Conn::poll`], [`Conn::wait`] (with progress), [`Conn::logs`],
//! [`Conn::cancel`] and [`Conn::results`] follow it.
//! [`Config::query_timeout`] has the server stop statements that run too
//! long.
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
//! Replies are read into a buffer the connection keeps and parsed there
//! once; where each column's values lie is recorded in vectors the
//! connection keeps, and a cell is read from the reply when it is asked
//! for. Requests are written into another buffer kept for the next. Once
//! a connection is warm, statements, parameters and rows allocate nothing.
//!
//! # Safety
//!
//! Every size the server sends is checked against the bytes there are
//! before it is used, nesting is bounded, and no reply larger than 256 MiB
//! (by default) is read. The crate has no `unsafe` code.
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

#[macro_use]
mod api;
mod blocking;
mod compact;
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
pub mod poll;
mod pool;
mod row;
mod thrift;
mod value;

pub use blocking::{Conn, PollStream, Rows};
pub use config::{Auth, Config, DEFAULT_HTTP_PORT, DEFAULT_PORT, FETCH_SIZE, MAX_MESSAGE, Tls, Transport};
pub use conn::{OpState, OpStatus};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{Binder, Column, ColumnIndex, FromRow, Params, Row, type_id};
pub use value::{Date, FromValue, Timestamp, ToSql, Value};
