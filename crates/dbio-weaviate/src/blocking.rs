//! The blocking API: [`Conn`], over std sockets.

use crate::admin::{BackupStatus, Reference};
use crate::aggregate::{Aggregate, Groups};
use crate::config::Config;
use crate::conn::Core;
use crate::error::Result;
use crate::filter::Where;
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

impl crate::conn::Pause for Stream {
    async fn pause(d: std::time::Duration) {
        std::thread::sleep(d);
    }
}
