//! The blocking API: [`Conn`], over std sockets.

use crate::admin::{Grant, Grants, Members};
use crate::config::Config;
use crate::conn::Nap;
use crate::conn::{Core, Query, Search};
use crate::data::{Column, Hits, Mutation, Results};
use crate::error::Result;
use crate::h2::Stream;
use crate::import::{Import, ImportJob, ImportJobs};
use crate::iter::{HybridSearch, QueryIterator, SearchIterator};
use crate::rg::{ResourceGroup, ResourceGroupConfig};
use crate::schema::{CollectionInfo, CollectionOptions, Index, Indexes, LoadState, Names, Schema};
use std::time::Duration;

impl Nap for Stream {
    async fn nap(d: Duration) {
        std::thread::sleep(d);
    }
}

/// A Milvus client on a blocking socket.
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

/// A stream of a collection's rows, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
