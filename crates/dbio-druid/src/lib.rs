//! An Apache Druid client written from the HTTP API up: Druid's SQL API,
//! over this crate's own HTTP/1.1 and JSON reader.
//!
//! ```no_run
//! use dbio_druid::Conn;
//!
//! let mut conn = Conn::connect("druid://localhost:8888?sqlTimeZone=UTC")?;
//! let mut rows = conn.query("SELECT channel, SUM(added) FROM wikipedia WHERE delta > ? GROUP BY 1", &(100,))?;
//! while let Some(row) = rows.next()? {
//!     let channel: &str = row.get("channel")?; // borrowed from the line, no allocation
//!     let added: i64 = row.get(1)?;
//!     println!("{channel} {added}");
//! }
//! # Ok::<(), dbio_druid::Error>(())
//! ```
//!
//! # Queries
//!
//! A query is posted to the router's (or a broker's) `/druid/v2/sql`, with
//! its parameters ([`ToSql`]) and the query context, and its rows are read
//! a line at a time as Druid streams them: a result of any size is read in
//! the memory of its longest row. Rows dropped before their end close the
//! connection and cancel the query before the client's next request.
//!
//! Besides SQL: native JSON queries ([`Conn::native`]), SQL-based
//! ingestion as a task ([`Conn::submit_sql_task`], [`Conn::wait_task`]),
//! and listing and dropping datasources.
//!
//! # Blocking and async
//!
//! [`Conn`] blocks the calling thread. With the `kinetio` feature,
//! `kinetio::Conn` has the same methods as `async fn`s on the
//! [kinetio](https://github.com/gsoultan/kinetio) runtime. Both run one
//! implementation, so they cost the same.
//!
//! # Performance
//!
//! A request is written into a buffer the client keeps and sent in one
//! write; a response is read into another and de-chunked in place as it
//! arrives, and each row's JSON read where it lies: its values are found
//! when it is read and converted when they are asked for, text with
//! escapes unescaped into a third buffer. Once a client is warm, queries,
//! parameters and rows allocate nothing.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, JSON nesting
//! is bounded, no row longer than 16 MiB nor other response larger than 64
//! MiB (by default) is read, and every read and write is bounded by a
//! timeout. The crate has no `unsafe` code.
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
mod config;
mod conn;
mod doc;
mod error;
mod http;
mod json;
#[cfg(feature = "kinetio")]
pub mod kinetio;
pub mod poll;
mod pool;
mod row;
mod value;

pub use blocking::{Conn, PollStream, Rows};
pub use config::{Config, MAX_RESPONSE, MAX_ROW, Tls};
pub use conn::{Statement, StatementState, Task};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use doc::Json;
pub use error::{ConversionError, DbError, Error, Result};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{Binder, Column, ColumnIndex, FromRow, Params, Row};
pub use value::{ArrayElem, FromValue, Timestamp, ToSql, Value};
