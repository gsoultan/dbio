//! The blocking API: [`Conn`], over std sockets.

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
