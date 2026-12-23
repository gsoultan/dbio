//! A Gremlin driver written from the wire format up: GraphSON 3.0 or
//! GraphBinary 1.0 over a WebSocket, for TinkerPop's Gremlin Server and
//! the graphs that speak its protocol (JanusGraph, Amazon Neptune, ...).
//!
//! ```no_run
//! use dbio_gremlin::{Conn, Vertex};
//!
//! let mut conn = Conn::connect("gremlin://localhost:8182/gremlin")?;
//! conn.execute("g.addV('person').property('name', name).property('age', age)", &(("name", "Ada"), ("age", 36)))?;
//!
//! let mut results = conn.submit("g.V().hasLabel('person')", &())?;
//! while let Some(v) = results.next()? {
//!     let v: Vertex = v.get()?;
//!     let name: &str = v.value("name")?; // borrowed from the reply, no allocation
//!     println!("{:?} {name}", v.id()?);
//! }
//! # Ok::<(), dbio_gremlin::Error>(())
//! ```
//!
//! # Scripts
//!
//! [`Conn::submit`] sends a script, with its bindings, in one write, and
//! returns its results as a lending iterator: the server answers in
//! batches, and each batch is read whole into the connection's buffer
//! when the one before is used up. A [`Value`] is a view of the batch,
//! valid until the next call: a string, a vertex, a list or a map is read
//! where it lies. [`Conn::query_one`], [`Conn::query_all`],
//! [`Conn::for_each`] and [`Conn::execute`] are the usual shortcuts.
//!
//! A server that asks for a login is answered with SASL PLAIN, from the
//! URL's user and password.
//!
//! # Traversals, sessions and Neptune
//!
//! [`Bytecode`] sends a traversal's steps as data, as TinkerPop's own
//! language variants do: [`Conn::traverse`] and its shortcuts. Arguments
//! are any value, a predicate ([`P`]), an enum ([`Enum`]) or another
//! `Bytecode` as an anonymous traversal.
//!
//! [`Conn::begin_session`] runs the requests after it in one session on the
//! server, with [`Conn::commit`] and [`Conn::rollback`], until
//! [`Conn::end_session`].
//!
//! [`Config::neptune_iam`] signs the WebSocket upgrade with AWS Signature
//! Version 4, for Amazon Neptune's IAM authentication;
//! [`Config::sign_upgrade`] takes a signer of your own.
//!
//! # GraphBinary
//!
//! [`Config::serializer`] (or `?serializer=graphbinary` in the URL) has
//! requests and replies written in GraphBinary 1.0 instead of GraphSON
//! 3.0. The API is the same: a reply is checked whole when it comes and
//! read in place, and a request is written as GraphSON and rewritten as
//! GraphBinary before it goes. Custom types (`0x00`) and graphs are not
//! read.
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
//! A reply is checked once, as it comes, and the strings with escapes in
//! it unescaped into a buffer the connection keeps; values are then read
//! in place. The request is written straight from the caller's values into
//! a buffer kept for the next, and masked there. Once a connection is warm,
//! scripts, bindings and results allocate nothing.
//!
//! # Safety
//!
//! Every length the server sends is checked before it is used, nesting is
//! bounded, no message larger than 64 MiB (by default) is read, and the
//! items traversers stand for are bounded. The crate has no `unsafe` code.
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
mod bytecode;
mod config;
mod conn;
mod error;
mod graphbinary;
mod graphson;
mod io;
mod json;
#[cfg(feature = "kinetio")]
pub mod kinetio;
pub mod poll;
mod pool;
mod sigv4;

pub use blocking::{Conn, PollStream, Results};
pub use bytecode::{Bytecode, Enum, P};
pub use config::{Config, DEFAULT_PORT, MAX_MESSAGE, Serializer, Tls};
pub use dbio_core::cdc::poll::PollPosition;
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{ConversionError, Error, Result, ServerError, status};
pub use graphson::{
    Bindings, BulkSet, ByteBuffer, Bytes, Edge, FromValue, List, Map, Object, Path, Property, Props, RawJson, ToValue,
    Traverser, Typed, Uuid, Value, Vertex, VertexProperty,
};
pub use json::Str;
pub use poll::{Change, Op, PollOptions, Table};
pub use pool::{Manager, Pool, PooledConn, pool};
