//! A Neo4j and Memgraph driver written from the Bolt protocol up (Bolt 4.4
//! and 5.0 to 5.4: Neo4j 4.4, every 5.x and 2025.x, Memgraph 2.x).
//!
//! ```no_run
//! use dbio_neo4j::{Conn, Node};
//!
//! let mut conn = Conn::connect("bolt://neo4j:secret@db:7687")?;
//! conn.execute("CREATE (:Person {name: $name, born: $born})", &(("name", "Ada"), ("born", 1815)))?;
//!
//! let mut rows = conn.query("MATCH (p:Person) RETURN p, p.name AS name", &())?;
//! while let Some(row) = rows.next()? {
//!     let p: Node = row.get(0)?;
//!     let name: &str = row.get("name")?; // borrowed from the read buffer, no allocation
//!     println!("{} {name}", p.id);
//! }
//! # Ok::<(), dbio_neo4j::Error>(())
//! ```
//!
//! # Queries
//!
//! A query goes as RUN with the request for its first batch of records
//! (`fetch_size`, 1000 by default) in the same write; the next batch is
//! asked for when one is read. [`Conn::execute`] asks the server to
//! discard the records instead, and returns the query's [`Summary`].
//! Records not read when their [`Rows`] is dropped are read and let go,
//! or discarded by the server, with the next request: no round trip of
//! their own.
//!
//! # Transactions
//!
//! [`Conn::begin`] sends nothing: BEGIN goes out with the transaction's
//! first query. [`Conn::execute_write`] and [`Conn::execute_read`] run a
//! closure in a transaction and run it again after a transient error, as
//! the official drivers do. A transaction dropped without a commit rolls
//! back. After a commit, [`Conn::last_bookmark`] gives the bookmark that
//! makes another session's transaction see its writes.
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
//! Every query is one write and one read. A message is read whole into the
//! connection's buffer and its record's values found once; a string, a
//! list, a map, a node is then a view of the buffer. A request is written
//! straight from the caller's values into a buffer kept for the next. Once
//! a connection is warm, queries, records, batches and transactions
//! allocate nothing.
//!
//! # Safety
//!
//! Every size the server sends is checked before it is used, nesting is
//! bounded, and no message larger than 256 MiB is read. The crate has no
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
mod cluster;
mod config;
mod conn;
mod error;
mod info;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod packstream;
pub mod poll;
mod pool;
mod retry;
mod row;
mod types;

pub use blocking::{Cluster, Conn, PollStream, Rows, Transaction};
pub use cluster::AccessMode;
pub use config::{Config, DEFAULT_PORT, MAX_MESSAGE, Tls};
pub use conn::{QueryType, Summary, TxConfig};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result};
pub use info::{Notification, Plan, PlanArg, Position, Profile, RoutingTable, Severity};
pub use packstream::{List, ListIter, Map, MapIter, Struct, Value, Writer};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{ColumnIndex, Columns, FromRow, Params, Row};
pub use types::{
    Date, DateTime, Duration, FromBolt, LocalDateTime, LocalTime, Node, Path, Point2D, Point3D, Props, Relationship,
    Time, ToBolt, UnboundRelationship, ZonedDateTime,
};
