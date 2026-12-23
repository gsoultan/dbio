//! A Trino and PrestoDB client written from the protocol up: Trino's HTTP
//! client protocol, over this crate's own HTTP/1.1 and JSON reader.
//!
//! ```no_run
//! use dbio_trino::Conn;
//!
//! let mut conn = Conn::connect("trino://analyst@trino.example.com:8443/hive/sales")?;
//! let mut rows = conn.query("SELECT region, sum(total) FROM orders WHERE total > ? GROUP BY 1", &(100,))?;
//! while let Some(row) = rows.next()? {
//!     let region: &str = row.get("region")?; // borrowed from the page, no allocation
//!     let total: f64 = row.get(1)?;
//!     println!("{region} {total}");
//! }
//! # Ok::<(), dbio_trino::Error>(())
//! ```
//!
//! # Queries
//!
//! A query is posted to `/v1/statement` and its pages followed as the rows
//! are read. Parameters are sent with the query, prepared in the request's
//! headers and run with `EXECUTE ... USING`, each written as a SQL literal
//! ([`ToSql`]). Rows dropped before their end cancel the query before the
//! client's next request, and a dropped or closed client cancels the query
//! it was reading. A busy coordinator's 502, 503 and 504 are retried, as the
//! protocol asks.
//!
//! A [`Conn`] is one session: what `USE`, `SET SESSION`, `SET ROLE`,
//! `PREPARE` and `START TRANSACTION` change, the coordinator sends back, and
//! the client sends with every later query. Its HTTP connection is kept
//! alive between requests and opened again when the coordinator closes it.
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
//! A request is written into a buffer the client keeps and sent in one
//! write; a response is read into another, de-chunked in place, and its
//! JSON read where it lies: a row's values are found when it is read and
//! converted when they are asked for, text with escapes and varbinary
//! decoded into a third buffer. Once a client is warm, queries,
//! parameters and rows allocate nothing.
//!
//! # Safety
//!
//! Every length the coordinator sends is checked before it is used, JSON
//! nesting is bounded, no response larger than 64 MiB (by default) is
//! read, and every request is bounded by the poll timeout. The crate has no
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
pub use config::{Config, EXTERNAL_AUTH_TIMEOUT, MAX_RESPONSE, OpenUrl, Tls};
pub use conn::{QueryState, QueryStats};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use doc::Json;
pub use error::{ConversionError, DbError, Error, Result};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{Binder, Column, ColumnIndex, FromRow, Params, Row};
pub use value::{Date, Decimal, FromValue, Timestamp, TimestampTz, ToSql, Value};
