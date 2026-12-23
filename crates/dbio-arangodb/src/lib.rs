//! An ArangoDB client written from the HTTP API up, over this crate's own
//! HTTP/1.1 and JSON reader.
//!
//! ```no_run
//! use dbio_arangodb::{Conn, WriteOptions};
//!
//! let mut conn = Conn::connect("arangodb://root:secret@localhost:8529/shop")?;
//! let meta = conn.create_document("books", r#"{"_key":"rust","title":"The Rust Book","year":2018}"#, &WriteOptions::default())?;
//! println!("{} {}", meta.id, meta.rev); // borrowed from the response
//! let mut books = conn.query("FOR b IN books FILTER b.year > @y RETURN b", &(("y", 2000),))?;
//! while let Some(book) = books.next()? {
//!     let title: &str = book.get("title")?;
//!     println!("{title}");
//! }
//! # Ok::<(), dbio_arangodb::Error>(())
//! ```
//!
//! # What it does
//!
//! AQL queries with bind variables ([`Conn::query`]), read a batch at a
//! time by a cursor; documents ([`Conn::create_document`],
//! [`Conn::read_document`], [`Conn::replace_document`],
//! [`Conn::update_document`], [`Conn::remove_document`], with revisions
//! checked by `If-Match`); collections, databases and named graphs; and
//! any other request ([`Conn::request`]). Documents are JSON as text, so
//! any JSON writer will do; the answers are JSON as text, borrowed until the
//! client's next request.
//!
//! A result is a [`Row`]: an object's attributes are its values, by name or
//! by place; anything else, such as `RETURN b.title`, is one value.
//!
//! # VelocyPack
//!
//! With `format=velocypack` ([`Format::VelocyPack`]) the server answers in
//! VelocyPack, its binary JSON. A batch of results is then read where it
//! lies, with no parsing; what the client hands out as JSON (a whole
//! result, an array or object value, a document read, an error) is written
//! as JSON from it when asked for, into buffers the client keeps.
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
//! where it lies: a batch's results are found when it arrives, as positions
//! in buffers the client reuses, and handed out as `&str`. Once a client is
//! warm, queries, results and documents allocate nothing.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, JSON nesting
//! is bounded, no response larger than 64 MiB (by default) is read, and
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
mod vpack;

pub use blocking::{Conn, Cursor, PollStream};
pub use config::{Config, Format, MAX_RESPONSE, Tls};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use result::{
    Batched, CollectionInfo, CollectionOptions, Document, EdgeDefinition, ImportOptions, ImportStats, Meta,
    OnDuplicate, QueryOptions, TransactionOptions, ViewInfo, WriteOptions,
};
pub use row::{BindVars, Binder, ColumnIndex, FromRow, Row};
pub use value::{FromValue, Json, ToJson, Value};
