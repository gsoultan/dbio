//! The routing state a cluster driver keeps, shared by both front ends:
//! the routing table of each database, idle connections by address, and
//! the bookmark that chains transactions run on different members.

use crate::config::Config;
use crate::error::{Error, Result};
use crate::info::RoutingTable;
use std::time::Instant;

/// Whether a transaction writes, so it goes to the leader, or only reads,
/// so a follower may serve it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessMode {
    /// To a reader.
    Read,
    /// To the writer.
    Write,
}

/// What [`Routing::pick`] found.
pub(crate) enum Pick {
    NoTable,
    NoMember,
    Member { list: AccessMode, index: usize, idle: Option<usize> },
}

/// At most this many databases' tables are kept; the oldest goes first.
const MAX_TABLES: usize = 64;

pub(crate) struct Routing<C> {
    pub(crate) seed: Config,
    /// Each database's table, and when it stops being good.
    tables: Vec<(String, RoutingTable, Instant)>,
    pub(crate) idle: Vec<C>,
    pub(crate) max_idle: usize,
    /// The last bookmark: each transaction sees the writes of the ones
    /// before it, whichever member ran them.
    pub(crate) bookmark: String,
    rr: usize,
}

impl<C> Routing<C> {
    pub(crate) fn new(seed: Config) -> Self {
        Routing { seed, tables: Vec::new(), idle: Vec::new(), max_idle: 16, bookmark: String::new(), rr: 0 }
    }

    /// The table of `db`, while it is good.
    pub(crate) fn table(&self, db: &str) -> Option<&RoutingTable> {
        let now = Instant::now();
        self.tables.iter().find(|(d, _, until)| d == db && *until > now).map(|(_, t, _)| t)
    }

    /// Where a `ROUTE` for `db` may go: its table's routers, then the seed.
    pub(crate) fn routers(&self, db: &str) -> Vec<String> {
        let mut out: Vec<String> =
            self.tables.iter().find(|(d, _, _)| d == db).map(|(_, t, _)| t.routers.clone()).unwrap_or_default();
        let seed = format!("{}:{}", self.seed.host, self.seed.port);
        if !out.contains(&seed) {
            out.push(seed);
        }
        out
    }

    pub(crate) fn store(&mut self, db: &str, table: RoutingTable) {
        let until = Instant::now() + table.ttl;
        self.tables.retain(|(d, _, _)| d != db);
        if self.tables.len() >= MAX_TABLES {
            self.tables.remove(0);
        }
        self.tables.push((db.to_string(), table, until));
    }

    /// Makes the next use of `db`'s table ask again.
    pub(crate) fn expire(&mut self, db: &str) {
        let now = Instant::now();
        for (d, _, until) in &mut self.tables {
            if d == db {
                *until = now;
            }
        }
    }

    /// Takes `addr` out of every table: it did not answer.
    pub(crate) fn forget(&mut self, addr: &str) {
        for (_, t, _) in &mut self.tables {
            t.readers.retain(|a| a != addr);
            t.writers.retain(|a| a != addr);
        }
    }

    /// Takes `addr` out of `db`'s writers: it is no longer the leader.
    pub(crate) fn forget_writer(&mut self, db: &str, addr: &str) {
        for (d, t, _) in &mut self.tables {
            if d == db {
                t.writers.retain(|a| a != addr);
            }
        }
    }

    /// The next server of `db`'s table for `mode`, in turn: where it is
    /// and, if one is idle, the index of an idle connection to it. Nothing
    /// is allocated.
    pub(crate) fn pick(&mut self, db: &str, mode: AccessMode, addr_of: impl Fn(&C) -> &str) -> Pick {
        let Some(t) = self.table(db) else { return Pick::NoTable };
        let list = match mode {
            AccessMode::Read if !t.readers.is_empty() => &t.readers,
            // A single instance, or a cluster whose readers are all gone:
            // the writer reads too.
            AccessMode::Read | AccessMode::Write => &t.writers,
        };
        if list.is_empty() {
            return Pick::NoMember;
        }
        let i = self.rr % list.len();
        let Some(addr) = list.get(i) else { return Pick::NoMember };
        let idle = self.idle.iter().rposition(|c| addr_of(c) == addr);
        self.rr = self.rr.wrapping_add(1);
        Pick::Member { list: mode, index: i, idle }
    }

    /// The address a [`Pick::Member`] names.
    pub(crate) fn picked(&self, db: &str, list: AccessMode, index: usize) -> Option<&str> {
        let t = self.table(db)?;
        let l = match list {
            AccessMode::Read if !t.readers.is_empty() => &t.readers,
            _ => &t.writers,
        };
        l.get(index).map(String::as_str)
    }

    /// The seed's settings, pointed at `addr` (`host:port` or
    /// `[v6]:port`).
    pub(crate) fn config_for(&self, addr: &str) -> Result<Config> {
        let (host, port) = addr.rsplit_once(':').ok_or(Error::Protocol("a routing table address without a port"))?;
        let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
        let port: u16 = port.parse().map_err(|_| Error::Protocol("a routing table address with a bad port"))?;
        if host.is_empty() {
            return Err(Error::Protocol("a routing table address without a host"));
        }
        let mut c = self.seed.clone();
        c.host = host.to_string();
        c.port = port;
        Ok(c)
    }
}

/// Whether `e` says the server it came from cannot take writes for now:
/// it is no longer the leader, or it is a follower.
pub(crate) fn lost_leader(e: &Error) -> bool {
    e.as_db().is_some_and(|d| {
        matches!(
            d.code.as_str(),
            "Neo.ClientError.Cluster.NotALeader" | "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase"
        )
    })
}

/// Whether `e` says the server or the database is gone for now: worth
/// another member.
pub(crate) fn unavailable(e: &Error) -> bool {
    e.is_fatal()
        || e.as_db().is_some_and(|d| {
            matches!(
                d.code.as_str(),
                "Neo.TransientError.General.DatabaseUnavailable" | "Neo.ClientError.Database.DatabaseNotFound"
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn tables_pick_and_forget() {
        let mut r: Routing<()> = Routing::new(Config::new());
        fn addr(_: &()) -> &str {
            ""
        }
        let pick = |r: &mut Routing<()>, m| match r.pick("", m, addr) {
            Pick::Member { list, index, .. } => r.picked("", list, index).map(str::to_string),
            _ => None,
        };
        assert!(pick(&mut r, AccessMode::Write).is_none());
        r.store(
            "",
            RoutingTable {
                database: "neo4j".into(),
                ttl: Duration::from_secs(300),
                writers: vec!["a:7687".into()],
                readers: vec!["b:7687".into(), "c:7687".into()],
                routers: vec!["a:7687".into()],
            },
        );
        assert_eq!(pick(&mut r, AccessMode::Write).as_deref(), Some("a:7687"));
        let reads: Vec<_> = (0..4).filter_map(|_| pick(&mut r, AccessMode::Read)).collect();
        assert!(reads.contains(&"b:7687".to_string()) && reads.contains(&"c:7687".to_string()));
        r.forget("b:7687");
        r.forget("c:7687");
        // Readers gone: the writer reads.
        assert_eq!(pick(&mut r, AccessMode::Read).as_deref(), Some("a:7687"));
        r.forget_writer("", "a:7687");
        assert!(pick(&mut r, AccessMode::Write).is_none());
        assert_eq!(r.routers(""), ["a:7687", "localhost:7687"]);
        r.expire("");
        assert!(r.table("").is_none());
        let c = r.config_for("[::1]:7688").unwrap();
        assert_eq!((c.host.as_str(), c.port), ("::1", 7688));
        assert!(r.config_for("nohost").is_err());
        assert!(r.config_for(":1").is_err());
    }
}
