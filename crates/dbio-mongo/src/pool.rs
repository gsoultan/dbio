//! The connection pool.

use crate::blocking::Conn;
use crate::config::Config;
use crate::error::Error;
use crate::monitor::Monitor;
use dbio_core::pool::{self, Manage, PoolConfig};
use std::sync::Arc;
use std::time::Duration;

/// Opens and checks connections for [`Pool`].
pub struct Manager {
    config: Config,
    monitor: Option<Arc<Monitor>>,
}

impl Manager {
    /// A manager that opens connections with `config`.
    pub fn new(config: Config) -> Self {
        Self { config, monitor: None }
    }

    /// A manager that opens connections to the servers `monitor` picks,
    /// and closes, rather than lends, one to a server that is no longer
    /// one the read preference allows, as a primary that stepped down.
    pub fn monitored(monitor: Arc<Monitor>) -> Self {
        Self { config: monitor.config().clone(), monitor: Some(monitor) }
    }
}

/// An idle connection is looked at on the socket, with no round trip, only
/// after this long: a server that hung up shows there, and checking every
/// time would cost two system calls per command.
const CHECK_AFTER: Duration = Duration::from_secs(1);

impl Manage for Manager {
    type Conn = Conn;
    type Error = Error;

    fn connect(&self) -> Result<Conn, Error> {
        match &self.monitor {
            Some(m) => Conn::connect_monitored(m),
            None => Conn::connect_config(&self.config),
        }
    }

    fn is_valid(&self, conn: &mut Conn, idle: Duration) -> bool {
        !conn.is_closed()
            && self.monitor.as_ref().is_none_or(|m| m.is_selectable(&conn.core.server.address))
            && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_broken(&self, conn: &mut Conn) -> bool {
        let broken = conn.core.is_closed();
        if let (true, Some(m)) = (broken, &self.monitor) {
            m.request_check();
        }
        broken
    }
}

/// A pool of MongoDB connections.
pub type Pool = pool::Pool<Manager>;
/// A connection lent by a [`Pool`].
pub type PooledConn<'p> = pool::Pooled<'p, Manager>;

/// Builds a pool whose connections go to the servers `monitor` picks.
pub fn pool_monitored(monitor: Arc<Monitor>, config: PoolConfig) -> Pool {
    Pool::new(Manager::monitored(monitor), config)
}

/// Builds a pool from a connection string.
pub fn pool(params: &str, config: PoolConfig) -> crate::Result<Pool> {
    Ok(Pool::new(Manager::new(params.parse()?), config))
}
