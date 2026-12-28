//! An Elasticsearch and OpenSearch client written from the REST API up,
//! over this crate's own HTTP/1.1 and JSON reader.
//!
//! ```no_run
//! use dbio_elastic::{Conn, Refresh};
//!
//! let mut conn = Conn::connect("http://elastic:secret@localhost:9200")?;
//! conn.index("books", "1", r#"{"title":"The Rust Book","year":2018}"#, Refresh::WaitFor)?;
//! let found = conn.search("books", r#"{"query":{"match":{"title":"rust"}}}"#)?;
//! for hit in found.hits() {
//!     println!("{} {:?} {}", hit.id, hit.score, hit.source); // borrowed from the response
//! }
//! let mut rows = conn.query("SELECT title FROM books WHERE year > ?", &(2000,))?;
//! while let Some(row) = rows.next()? {
//!     let title: &str = row.get("title")?;
//!     println!("{title}");
//! }
//! # Ok::<(), dbio_elastic::Error>(())
//! ```
//!
//! # What it does
//!
//! Documents ([`Conn::index`], [`Conn::get`], [`Conn::update`],
//! [`Conn::delete`]), indices, searches with the query DSL
//! ([`Conn::search`], [`Conn::count`], [`Conn::knn`] for vectors), scrolls
//! over every hit ([`Conn::scroll`]), bulk writes ([`Bulk`]), SQL with
//! parameters ([`Conn::query`]), and any other request ([`Conn::request`]).
//! Documents and queries are JSON as text, so any JSON writer will do; the
//! answers are JSON as text, borrowed until the client's next request.
//!
//! Elasticsearch (7 and 8) and OpenSearch (1 and 2) are both spoken: the
//! client asks the cluster which it is when it connects, for the two places
//! they differ, vector search and SQL.
//!
//! # Nodes
//!
//! A client keeps one connection, to one node; clients spread over the
//! nodes. A node that cannot be reached is passed over for the dead timeout
//! and the request sent to the next: any request whose connection never
//! opened, and a GET or HEAD also when its connection fails or
//! the node answers 502, 503 or 504. A write that may have
//! run is never sent twice.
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
//! write; a response is read into another and de-chunked in place, and read
//! where it lies: a search's hits and a bulk's items are found when it
//! arrives, as positions in buffers the client reuses, and handed out as
//! `&str`. Once a client is warm, documents, searches, bulks, scrolls and
//! SQL rows allocate nothing.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, JSON nesting
//! is bounded, no response larger than 256 MiB (by default) is read, and
//! every read and write is bounded by a timeout. The crate has no `unsafe`
//! code.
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
mod result;
mod row;
mod value;

pub use blocking::{Conn, PitSearch, PollStream, Rows, Scroll};
pub use config::{Config, MAX_RESPONSE, Tls};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use doc::Json;
pub use error::{ConversionError, DbError, Error, Result};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use result::{
    Bulk, BulkItem, BulkResult, Doc, Hit, Info, MgetResult, MultiSearch, MultiSearchResult, Refresh, SearchResult,
    WriteResult,
};
pub use row::{Binder, Column, ColumnIndex, FromRow, Params, Row};
pub use value::{FromValue, ToSql, Value};
