//! The connection pool.

use crate::blocking::Conn;
use crate::config::Config;
use crate::error::Error;
use dbio_core::pool::{self, Manage, PoolConfig};
use std::time::Duration;

/// Opens and checks connections for [`Pool`].
pub struct Manager {
    config: Config,
}

impl Manager {
    /// A manager that opens connections with `config`.
    pub fn new(config: Config) -> Self {
        Self { config }
    }
}

/// An idle connection is looked at on the socket, with no round trip, only
/// after this long: a server that hung up shows there, and checking every
/// time would cost two system calls per statement.
const CHECK_AFTER: Duration = Duration::from_secs(1);

impl Manage for Manager {
    type Conn = Conn;
    type Error = Error;

    fn connect(&self) -> Result<Conn, Error> {
        Conn::connect_config(&self.config)
    }

    fn is_valid(&self, conn: &mut Conn, idle: Duration) -> bool {
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_broken(&self, conn: &mut Conn) -> bool {
        // A connection still in a transaction could leak its locks and its
        // uncommitted work to the next borrower. A DRCP connection's
        // session goes back to the server's pool while it waits here.
        !conn.core.is_idle() || (conn.core.drcp && conn.release_session().is_err())
    }
}

/// A pool of Oracle connections.
pub type Pool = pool::Pool<Manager>;
/// A connection lent by a [`Pool`].
pub type PooledConn<'p> = pool::Pooled<'p, Manager>;

/// Builds a pool from a connection string.
pub fn pool(params: &str, config: PoolConfig) -> crate::Result<Pool> {
    Ok(Pool::new(Manager::new(params.parse()?), config))
}
