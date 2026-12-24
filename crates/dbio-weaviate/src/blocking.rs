//! The blocking API: [`Conn`], over std sockets.

use crate::admin::{BackupStatus, Reference};
use crate::aggregate::{Aggregate, Groups};
use crate::config::Config;
use crate::conn::Core;
use crate::error::Result;
use crate::filter::Where;
use crate::grpc::aggregate::{GrpcAggregate, GrpcGroups, GrpcReference};
use crate::grpc::{DeleteMany, Deleted, GrpcBatch, GrpcBatchReply, GrpcCore, GrpcHits, GrpcSearch, GrpcTenants};
use crate::http::Stream;
use crate::result::{Batch, BatchResult, Meta, Object, Stored};
use crate::search::{GetRequest, Hits};

/// A Weaviate client on a blocking socket.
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

/// A client of Weaviate's gRPC API on a blocking socket: searches, batches
/// and deletes, faster than over REST and GraphQL.
#[derive(Debug)]
pub struct GrpcConn {
    pub(crate) core: GrpcCore<Stream>,
}

impl GrpcConn {
    grpc_api!(; blocking);
}

impl Drop for GrpcConn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

impl crate::conn::Pause for Stream {
    async fn pause(d: std::time::Duration) {
        std::thread::sleep(d);
    }
}

/// A stream of a class's objects, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
