//! The blocking API: [`Conn`] over std sockets.

use crate::bytecode::Bytecode;
use crate::config::Config;
use crate::conn::{Core, Req};
use crate::error::{Error, Result};
use crate::graphson::{Bindings, FromValue, Value};
use crate::io::Stream;

/// A Gremlin Server connection on a blocking socket.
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

/// A script's results, read as they are asked for: see [`Conn::submit`].
#[derive(Debug)]
pub struct Results<'c> {
    core: &'c mut Core<Stream>,
}

impl Results<'_> {
    results_api!(; blocking);
}

/// A stream of a label's vertices or edges, found by polling; see
/// [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
