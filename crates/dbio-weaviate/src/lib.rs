//! A Weaviate client written from the REST and GraphQL API up, over this
//! crate's own HTTP/1.1 and JSON reader.
//!
//! ```no_run
//! use dbio_weaviate::{Conn, GetRequest, NearVector, Object, Where};
//!
//! let mut conn = Conn::connect("weaviate://api-key@localhost:8080")?;
//! conn.create_class(r#"{"class":"Book","vectorizer":"none","properties":[{"name":"title","dataType":["text"]}]}"#)?;
//! let vector = [0.1, 0.2, 0.3];
//! conn.create(&Object { class: "Book", properties: r#"{"title":"The Rust Book"}"#, vector: &vector, ..Default::default() })?;
//! let filter = Where::like(&["title"], "*Rust*");
//! let req = GetRequest {
//!     class: "Book",
//!     properties: &["title"],
//!     additional: &["distance"],
//!     near_vector: Some(NearVector { vector: &vector, ..Default::default() }),
//!     filter: Some(&filter),
//!     limit: 5,
//!     ..Default::default()
//! };
//! let mut hits = conn.search(&req)?;
//! while let Some(hit) = hits.next()? {
//!     let title: &str = hit.get("title")?; // borrowed from the response
//!     println!("{} {:?} {title}", hit.id, hit.distance);
//! }
//! # Ok::<(), dbio_weaviate::Error>(())
//! ```
//!
//! # What it does
//!
//! Objects ([`Conn::create`], [`Conn::get`], [`Conn::exists`],
//! [`Conn::replace`], [`Conn::merge`], [`Conn::delete`]), batches
//! ([`Batch`], [`Conn::batch_create`], [`Conn::batch_delete`]), searches
//! near a vector or an object, by keywords (BM25) or both (hybrid), with
//! filters ([`Conn::search`], [`Where`]), counts, the schema and tenants,
//! GraphQL of your own ([`Conn::graphql`]) and any other request
//! ([`Conn::request`]). Properties and schemas are JSON as text, so any
//! JSON writer will do; answers are read where they lie, borrowed until the
//! client's next request.
//!
//! Searches are written as GraphQL from a [`GetRequest`], with names
//! checked and values quoted, so no value can change the query.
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
//! where it lies: a search's hits are found when it arrives, as positions in
//! buffers the client reuses, and handed out as `&str`. Once a client is
//! warm, objects, batches, searches and counts allocate nothing.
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

mod admin;
mod aggregate;
#[macro_use]
mod api;
mod blocking;
mod config;
mod conn;
mod error;
mod filter;
mod grpc;
mod http;
mod json;
#[cfg(feature = "kinetio")]
pub mod kinetio;
pub mod poll;
mod pool;
mod result;
mod row;
mod search;
mod value;

pub use admin::{BackupState, BackupStatus, RefProperty, Reference};
pub use aggregate::{Aggregate, Group, Groups, Metrics};
pub use blocking::{Conn, GrpcConn, PollStream};
pub use config::{Config, MAX_RESPONSE, Tls};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result};
pub use filter::{FilterValue, Op, Where};
pub use grpc::aggregate::{
    GrpcAggregate, GrpcAggregation, GrpcGroup, GrpcGroups, GrpcMetrics, GrpcNames, GrpcOccurrences, GrpcPropKind,
    GrpcReference,
};
pub use grpc::{
    DeleteMany, Deleted, Floats, FromGrpc, GrpcBatch, GrpcBatchReply, GrpcHit, GrpcHits, GrpcList, GrpcObject,
    GrpcObjects, GrpcProps, GrpcPropsIter, GrpcSearch, GrpcStrs, GrpcTenants, GrpcValue, Prop,
};
pub use poll::{Change, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use result::{Batch, BatchItem, BatchResult, Meta, Object, Stored, Vector};
pub use row::{ColumnIndex, FromRow, Row};
pub use search::{Bm25, Generate, GetRequest, Hit, Hits, Hybrid, NearObject, NearVector, Rerank};
pub use value::{FromValue, Value};
