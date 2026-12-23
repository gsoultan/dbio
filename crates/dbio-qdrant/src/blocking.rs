//! The blocking API: [`Conn`], over std sockets.

use crate::collection::{CollectionConfig, CollectionInfo, FieldType, Update};
use crate::config::Config;
use crate::conn::{Core, Names};
use crate::error::Result;
use crate::filter::Filter;
use crate::h2::Stream;
use crate::point::{Batch, Point, PointId, Points, Search};
use crate::query::{AliasChange, Aliases, Batches, Groups, Query};
use crate::shard::{ShardKey, ShardKeyOptions, ShardKeys, Snapshot, Snapshots};
use crate::value::Value;

/// A Qdrant client on a blocking socket.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.drop_close();
    }
}

/// A stream of a collection's points, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
