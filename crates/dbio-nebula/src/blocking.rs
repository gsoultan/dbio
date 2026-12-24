//! The blocking API: [`Conn`] over std sockets.

use crate::config::Config;
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::meta::{HostInfo, HostKind, MetaCore, PartInfo, SchemaInfo, SpaceInfo};
use crate::row::{FromRow, Params, ResultSet, Row};
use crate::scan::{ScanCore, ScanOptions};
use crate::value::FromValue;

/// A NebulaGraph session on a blocking socket.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);
}

/// A connection to the meta service: the cluster's spaces, schemas, hosts
/// and partitions, and scans of a space straight from its storage hosts.
#[derive(Debug)]
pub struct Meta {
    pub(crate) core: MetaCore<Stream>,
    pub(crate) config: Config,
}

impl Meta {
    meta_api!(; blocking);
}

impl Drop for Meta {
    fn drop(&mut self) {
        self.core.close();
    }
}

/// A scan of a space's vertices or edges, a page at a time.
#[derive(Debug)]
pub struct Scan {
    pub(crate) core: ScanCore<Stream>,
}

impl Scan {
    scan_api!(; blocking);
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.core.close();
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.drop_close();
    }
}

/// A stream of a tag's vertices, or an edge type's edges, found by
/// polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
