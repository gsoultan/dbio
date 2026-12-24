//! A NebulaGraph driver written from the wire protocol up: the graph
//! service's Thrift calls over the framed binary transport, NebulaGraph
//! 3.x.
//!
//! ```no_run
//! use dbio_nebula::{Conn, Vertex};
//!
//! let mut conn = Conn::connect("nebula://root:nebula@db:9669/social")?;
//! conn.execute("INSERT VERTEX person(name, age) VALUES $id:($name, $age)", &(("id", "ada"), ("name", "Ada"), ("age", 36)))?;
//!
//! let rs = conn.execute("MATCH (v:person) RETURN v, v.person.name AS name", &())?;
//! for row in rs.rows() {
//!     let v: Vertex = row.get(0)?;
//!     let name: &str = row.get("name")?; // borrowed from the reply, no allocation
//!     println!("{:?} {name}", v.id()?);
//! }
//! # Ok::<(), dbio_nebula::Error>(())
//! ```
//!
//! # Statements
//!
//! [`Conn::execute`] sends a statement, with its parameters if it has
//! any, in one write, and reads its reply whole. The [`ResultSet`] it
//! returns borrows the connection's buffer: its rows and values are views
//! of the reply, read as they are asked for, valid until the next call.
//! A session lost on the server (it timed out, or was killed) closes the
//! connection; a pool then opens another.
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
//! Every statement is one write and one reply. The reply is checked once,
//! as it comes, and where its values lie recorded in vectors the
//! connection keeps; a string, a vertex, a list or a map is then a view of
//! it. The request is written straight from the caller's values into a
//! buffer kept for the next. Once a connection is warm, statements,
//! parameters and rows allocate nothing.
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
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod meta;
mod plan;
pub mod poll;
mod pool;
mod row;
mod scan;
mod thrift;
mod value;

pub use blocking::{Conn, Meta, PollStream, Scan};
pub use config::{Config, DEFAULT_PORT, MAX_MESSAGE, Tls};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, DbError, Error, Result, code};
pub use meta::{ColumnInfo, HostInfo, HostKind, META_PORT, PartInfo, PropType, SchemaInfo, SpaceInfo};
pub use plan::{Plan, PlanNode, Profile};
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use row::{ColumnIndex, Columns, FromRow, Params, ResultSet, Row};
pub use scan::ScanOptions;
pub use thrift::Writer;
pub use value::{
    Coordinate, Coordinates, DataSet, Date, DateTime, Duration, Edge, FromValue, Geography, List, ListIter, Map,
    MapIter, NullKind, Path, Props, Rings, Step, Tag, Time, ToValue, Value, Vertex,
};
