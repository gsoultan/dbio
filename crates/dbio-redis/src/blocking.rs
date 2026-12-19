//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::config::Config;
use crate::conn::{Core, Message, RawReplies, SUB_CHANNELS, SUB_PATTERNS, SUB_SHARDS};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::resp::{ArgRef, Args, FromReply, ToArg};
use std::time::Duration;

#[allow(unused_imports)]
use crate::{conn::MessageKind, resp::Reply};

/// A connection to a Redis or Valkey server, over a blocking socket.
///
/// It speaks RESP3, or RESP2 to a server older than Redis 6. Every command
/// is one write and one round trip, its reply read in place in the
/// connection's buffer: a command allocates nothing once the connection is
/// warm. It is not shared between threads: give each its own, or use a
/// [`Pool`](crate::Pool).
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

/// Commands queued to go out in one write, built by [`Conn::pipeline`] or
/// [`Conn::transaction`]. Dropped unsent, it is forgotten.
pub struct Pipeline<'c> {
    conn: Option<&'c mut Conn>,
    mark: usize,
    n: u32,
    atomic: bool,
    err: Option<Error>,
}

impl<'c> Pipeline<'c> {
    pipeline_api!(; blocking);
}

impl Drop for Pipeline<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.core.io.wbuf.truncate(self.mark);
        }
    }
}

/// The replies of a sent [`Pipeline`], read in the order the commands were
/// queued. Dropping it reads and discards whatever is left.
pub struct Replies<'c> {
    raw: RawReplies<'c, Stream>,
}

impl Replies<'_> {
    replies_api!(; blocking);
}

impl Drop for Replies<'_> {
    fn drop(&mut self) {
        let _ = blocking!(self.raw.finish());
    }
}

/// A connection subscribed to channels, from [`Conn::subscriber`].
///
/// Messages are read in place, as replies are: one allocates nothing.
/// Dropping it unsubscribes from everything over RESP3; over RESP2, where a
/// subscribed connection can do nothing else, it closes the connection.
pub struct Subscriber<'c> {
    conn: &'c mut Conn,
}

impl Subscriber<'_> {
    subscriber_api!(; blocking);
}

impl Drop for Subscriber<'_> {
    fn drop(&mut self) {
        if self.conn.core.subscribed != 0 && blocking!(self.conn.core.settle()).is_err() {
            self.conn.core.broken = true;
        }
    }
}

#[allow(unused_imports)]
use {ArgRef as _, Args as _, FromReply as _, ToArg as _};
