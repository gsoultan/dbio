//! A Qdrant client written from the gRPC API up, over this crate's own
//! HTTP/2, HPACK and protocol buffers.
//!
//! ```no_run
//! use dbio_qdrant::{CollectionConfig, Condition, Conn, Distance, Filter, Point, Search, Value, VectorParams};
//!
//! let mut conn = Conn::connect("qdrant://localhost:6334")?;
//! conn.create_collection(&CollectionConfig {
//!     name: "books",
//!     vectors: Some(VectorParams { size: 3, distance: Distance::Cosine, ..Default::default() }),
//!     ..Default::default()
//! })?;
//! let payload = [("title", Value::from("The Rust Book")), ("year", Value::from(2018))];
//! conn.upsert("books", &[Point { id: 1.into(), vector: &[0.1, 0.2, 0.3], payload: &payload, ..Default::default() }], true)?;
//! let recent = [Condition::int("year", 2018)];
//! let filter = Filter { must: &recent, ..Default::default() };
//! let search = Search { vector: &[0.1, 0.2, 0.3], filter: Some(&filter), limit: 5, with_payload: true, ..Default::default() };
//! let mut hits = conn.search("books", &search)?;
//! while let Some(hit) = hits.next()? {
//!     let title: &str = hit.get("title")?; // borrowed from the response
//!     println!("{} {} {title}", hit.id, hit.score);
//! }
//! # Ok::<(), dbio_qdrant::Error>(())
//! ```
//!
//! # What it does
//!
//! Collections ([`Conn::create_collection`], [`Conn::collection`],
//! [`Conn::collections`], payload indexes), points ([`Conn::upsert`] and
//! [`Batch`], [`Conn::get`], [`Conn::delete`], [`Conn::delete_where`],
//! [`Conn::set_payload`]), nearest-neighbour search with filters
//! ([`Conn::search`], [`Filter`]), the universal query with prefetches,
//! fusion, recommend, discover, order by, batches and groups
//! ([`Conn::query`], [`Query`], [`Conn::query_batch`],
//! [`Conn::query_groups`]), aliases ([`Conn::update_aliases`]),
//! [`Conn::scroll`], [`Conn::count`], and any other call ([`Conn::invoke`]). Points, payloads and filters are
//! written from borrowed parts; answers are read where they lie, borrowed
//! until the client's next call.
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
//! one write; the response is read into another, its message gathered and
//! read where it lies: points, payloads and vectors are found as they are
//! wanted and handed out as `&str`, numbers and float iterators. The client
//! sets HTTP/2's windows to their largest and the server's HPACK table to
//! size 0, so no window update or header state costs a round trip. Once a
//! client is warm, every call allocates nothing.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, payload
//! nesting is bounded, no response larger than 64 MiB (by default) is read,
//! and every read and write is bounded by a timeout. The crate has no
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
mod collection;
mod config;
mod conn;
mod error;
mod filter;
mod h2;
mod hpack;
mod json;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod point;
pub mod poll;
mod pool;
mod proto;
mod query;
mod shard;
mod value;

pub use blocking::{Conn, PollStream};
pub use collection::{CollectionConfig, CollectionInfo, CollectionStatus, Distance, FieldType, Update, VectorParams};
pub use config::{Config, MAX_RESPONSE, Tls};
pub use conn::Names;
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result, code_name};
pub use filter::{Condition, Filter, Match, Range};
pub use point::{Batch, Point, PointId, PointRef, Points, Search, Vector, VectorRef, Vectors};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use proto::{Floats, Varints};
pub use query::{
    AliasChange, Aliases, Batches, Fusion, Group, GroupKey, Groups, Input, Prefetch, Query, QueryKind,
    RecommendStrategy,
};
pub use shard::{ShardKey, ShardKeyOptions, ShardKeys, Snapshot, Snapshots};
pub use value::{FromValue, List, Map, Value, ValueRef};
