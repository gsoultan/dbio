//! The blocking API: [`Conn`] over std sockets.

use crate::config::Config;
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::row::{FromRow, Params, ResultSet, Row};
use crate::value::FromValue;

/// A NebulaGraph session on a blocking socket.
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
