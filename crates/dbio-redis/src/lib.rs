//! A Redis and Valkey client written from the protocol up: RESP3, or RESP2
//! for servers older than Redis 6.
//!
//! ```no_run
//! use dbio_redis::Conn;
//!
//! let mut conn = Conn::connect("redis://localhost:6379/0")?;
//! conn.set("user:42:name", "Ada")?;
//! let name: Option<&str> = conn.get("user:42:name")?; // read in place, no copy
//! println!("{name:?}"); // used before the next command, which reuses the buffer
//!
//! // Any command, its reply converted to what you ask for.
//! let n: i64 = conn.cmd(&("HSET", "user:42", "name", "Ada", "team", "core"))?;
//! for (field, value) in conn.cmd::<dbio_redis::Reply, _>(&("HGETALL", "user:42"))?.pairs() {
//!     println!("{:?} = {:?}", field.as_str(), value.as_str());
//! }
//!
//! // A pipeline: one write, one round trip.
//! let mut p = conn.pipeline()?;
//! p.cmd(&("INCR", "hits")).cmd(&("EXPIRE", "hits", 60));
//! let mut replies = p.send()?;
//! let hits: i64 = replies.next()?;
//! # let _ = (n, hits);
//! # Ok::<(), dbio_redis::Error>(())
//! ```
//!
//! # Clusters, sentinels and caching
//!
//! [`Cluster`] sends each command to the master of its key's slot and
//! follows the cluster as slots move and masters fail over. A
//! `redis+sentinel://` URL finds the master through Redis Sentinel.
//! [`Conn::enable_cache`] keeps replies on the client, dropped when the
//! server says their key changed, and `kinetio::SharedConn` pipelines the
//! commands of many tasks on one connection.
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
//! A command is written straight into the connection's write buffer from
//! its arguments, tuples with no dynamic dispatch, and sent in one write; a
//! value of 64 KiB or more is sent from where it lies, not copied. A reply
//! is scanned once as it arrives and then read in place: [`Reply`], `&str`
//! and `&[u8]` borrow the read buffer. Once warm, a command, a pipeline, a
//! transaction and a pub/sub message allocate nothing.
//!
//! # Safety
//!
//! Every length and count a server sends is checked before use, against
//! RESP's own limits (512 MiB strings, 2^24 elements, 64 levels of nesting,
//! 64 KiB lines) and the reply-size limit, and the read buffer grows as
//! bytes arrive, never to a size a server claims. A broken or hostile
//! server gets an error, not a panic. The crate has no `unsafe` code.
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
pub mod cluster;
mod config;
mod conn;
mod error;
mod io;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod pool;
pub mod resp;
pub mod search;
#[cfg(feature = "kinetio")]
mod shared;
mod shared_sync;

pub use blocking::{
    Cluster, ClusterPipeline, ClusterReplies, Conn, EntryStream, KeyspaceStream, Pipeline, Replies, Subscriber,
};
pub use cache::CacheStats;
pub use config::{Config, DEFAULT_MAX_REPLY, Host, Tls};
pub use conn::{Message, MessageKind};
pub use dbio_core::pool::{PoolConfig, PoolError, PoolStat};
pub use error::{Error, Result, ServerError};
pub use pool::{Manager, Pool, PooledConn, pool};
pub use resp::{Args, FromReply, Iter, Kind, Pairs, Reply, ToArg};
pub use shared_sync::SharedConn;
