//! An Apache Cassandra and ScyllaDB driver written from the native
//! protocol up (version 4: Cassandra 2.2 to 5, every ScyllaDB), for one
//! connection or a whole cluster.
//!
//! ```no_run
//! use dbio_cassandra::{Conn, Uuid};
//!
//! let mut conn = Conn::connect("cassandra://app:secret@db:9042/shop")?;
//! conn.execute("INSERT INTO users (id, name) VALUES (?, ?)", &(Uuid::new_v4(), "Ada"))?;
//!
//! let mut rows = conn.query("SELECT id, name FROM users", &())?;
//! while let Some(row) = rows.next()? {
//!     let id: Uuid = row.get(0)?;
//!     let name: &str = row.get("name")?; // borrowed from the read buffer, no allocation
//!     println!("{id} {name}");
//! }
//! # Ok::<(), dbio_cassandra::Error>(())
//! ```
//!
//! # Statements
//!
//! A statement with parameters is prepared once on the connection, cached
//! by its text, and executed by its id with the server asked to leave the
//! result's column metadata out: rows come as their values alone, decoded
//! by the metadata kept from the PREPARE. A statement the node forgot, or
//! whose table changed, is prepared again and run again. One without
//! parameters goes as a QUERY. Pages of a result are fetched as the rows
//! are read, and [`Conn::batch`] sends any number of statements as one
//! BATCH.
//!
//! # Sessions
//!
//! [`Session`] takes a whole cluster: it finds the nodes, follows their
//! events, keeps connections to each (to each shard, on ScyllaDB), and
//! sends each statement to a replica of its partition, passing over nodes
//! that fail. See [`session`].
//!
//! # Change data capture
//!
//! [`Conn::cdc_stream`] turns a connection into a [`CdcStream`] of the
//! changes ScyllaDB's CDC logs hold for the tables named: inserts, updates
//! and deletions with their pre- and post-images, in time order, each write
//! ended by a commit with the position to resume from. See [`cdc`].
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
//! Every statement is one write and one read. A frame is read whole into
//! the connection's buffer and its rows served from there: a string, a
//! blob or a collection is a slice of the buffer. A request is written
//! straight from the caller's values into a buffer kept for the next. With
//! `compression=lz4` frames are compressed both ways, into buffers kept
//! too. Once a connection is warm, statements, rows, pages and batches
//! allocate nothing.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, and no
//! frame larger than the protocol's 256 MiB, or [`Config::max_frame`], is
//! read. The crate has no `unsafe` code.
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
mod cache;
pub mod cdc;
mod codec;
mod commitlog;
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod lz4;
mod meta;
mod pool;
mod proto;
mod ring;
mod row;
mod segment;
pub mod session;
mod trace;
mod types;

pub use blocking::{Batch, CdcStream, CommitLogStream, Conn, NodeManager, Rows, Session, SessionConn};
pub use config::{Compressor, Config, DEFAULT_PORT, Tls};
pub use conn::BatchKind;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result, code};
#[doc(hidden)]
pub use meta::Meta;
pub use meta::{Column, Columns, Fields, Type, type_id};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use proto::Consistency;
pub use row::{ColumnIndex, FromRow, Params, Row};
pub use session::Node;
pub use trace::{Trace, TraceEvent};
pub use types::{CqlDuration, Date, Decimal, FromCql, IsNull, List, Map, RawValue, ToCql, Udt, Unset, Uuid, write_udt};
