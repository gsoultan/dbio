//! A Milvus client written from the gRPC API up, over this crate's own
//! HTTP/2, HPACK and protocol buffers.
//!
//! ```no_run
//! use dbio_milvus::{CollectionOptions, Column, Conn, DataType, Field, Index, Schema, Search};
//!
//! let mut conn = Conn::connect("milvus://root:Milvus@localhost:19530")?;
//! let fields = [
//!     Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
//!     Field { name: "title", data_type: DataType::VARCHAR, max_length: 200, ..Default::default() },
//!     Field { name: "embedding", data_type: DataType::FLOAT_VECTOR, dim: 3, ..Default::default() },
//! ];
//! conn.create_collection(&Schema { name: "books", fields: &fields, ..Default::default() }, &CollectionOptions::default())?;
//! conn.create_index("books", "embedding", &Index { index_type: "HNSW", metric: "COSINE", ..Default::default() })?;
//! conn.load_collection("books")?;
//! conn.insert("books", "", &[
//!     Column::int64("id", &[1, 2]),
//!     Column::varchar("title", &["The Rust Book", "Programming Rust"]),
//!     Column::float_vector("embedding", 3, &[0.1, 0.2, 0.3, 0.3, 0.2, 0.1]),
//! ])?;
//! let query: &[f32] = &[0.1, 0.2, 0.3];
//! let search = Search { vectors: &[query], limit: 5, output_fields: &["title"], ..Default::default() };
//! let mut hits = conn.search("books", &search)?;
//! while let Some(hit) = hits.next() {
//!     let title: &str = hit.fields.get("title")?; // borrowed from the response
//!     println!("{} {} {title}", hit.id, hit.score);
//! }
//! # Ok::<(), dbio_milvus::Error>(())
//! ```
//!
//! # What it does
//!
//! Collections, schemas, partitions, databases and indexes
//! ([`Conn::create_collection`], [`Conn::describe_collection`],
//! [`Conn::create_index`], [`Conn::load_collection`]), writes column by
//! column ([`Conn::insert`], [`Conn::upsert`], [`Conn::delete`], every
//! scalar, array, JSON, dense, binary, half-precision and sparse vector
//! type, nullable fields and dynamic fields), [`Conn::query`],
//! nearest-neighbour [`Conn::search`] with filters, and any other call
//! ([`Conn::invoke`]). Columns are written from borrowed slices; results
//! are read where they lie, borrowed until the client's next call.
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
//! A call's frames are written into a buffer the client keeps and sent in
//! one write; the response is read into another and read where it lies:
//! ids, scores, strings and vectors are found as they are wanted and
//! handed out as `&str`, numbers and float iterators. Floats, doubles and
//! vectors are found by row at once; numbers packed as varints and strings
//! are walked to, so a large result reads fastest column by column
//! ([`ColumnRef::iter`]). The client sets HTTP/2's windows to their
//! largest and the server's HPACK table to size 0, so no window update or
//! header state costs a round trip. Once a client is warm, every call
//! allocates nothing.
//!
//! # Safety
//!
//! Every length and count the server sends is checked before it is used,
//! nesting is bounded, no response larger than 64 MiB (by default) is
//! read, every read and write is bounded by a timeout, and waiting for a
//! collection to load by the load timeout. The crate has no `unsafe` code.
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

mod admin;
#[macro_use]
mod api;
mod blocking;
mod config;
mod conn;
mod data;
mod error;
mod h2;
mod hpack;
mod import;
mod iter;
mod json;
#[cfg(feature = "kinetio")]
pub mod kinetio;
pub mod poll;
mod pool;
mod proto;
mod rg;
mod schema;

pub use admin::{Grant, Grants, Member, Members};
pub use blocking::{Conn, PollStream};
pub use config::{Config, DEFAULT_PORT, MAX_RESPONSE, Tls};
pub use conn::{Query, Search};
pub use data::{
    Column, ColumnRef, Data, FromValue, Hit, Hits, Id, Ids, IdsIter, Mutation, Results, Row, SparseRef, SparseVector,
    ValueRef, Values, ValuesIter, int8_bytes,
};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result, code_name};
pub use import::{Import, ImportJob, ImportJobs, ImportStatus};
pub use iter::{HybridSearch, QueryIterator, Ranker, SearchIterator};
pub use poll::{Changes, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use proto::Floats;
pub use rg::{LoadedReplicas, ResourceGroup, ResourceGroupConfig};
pub use schema::{
    CollectionInfo, CollectionOptions, ConsistencyLevel, DataType, Field, FieldInfo, Index, IndexInfo, Indexes,
    LoadState, Names, Pairs, Schema, SchemaInfo,
};
