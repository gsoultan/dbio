//! Finding the server to connect to: the members of a replica set, which
//! of them the read preference allows, and the fastest of those.
//!
//! Without a [`Monitor`](crate::Monitor), the topology is read when a
//! connection opens, and again when one is opened to retry a command that
//! failed as a primary stepped down or the network broke: a connection to
//! the primary of the moment, or to a member the read preference allows.
//! With one, a thread keeps it and connections go straight to the server
//! it picks.

use crate::bson::{Array, Bson, DateTime, Doc};
use crate::config::{Config, ReadMode, ReadPreference};
use crate::conn::Core;
use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use std::time::{Duration, Instant};

/// A secondary is taken to be as stale as this more than its last write
/// says, as the specification's heartbeat interval.
const HEARTBEAT: Duration = Duration::from_secs(10);
/// The pause between two searches for a server while there is none.
const PAUSE: Duration = Duration::from_millis(500);

/// What a hello said of the replica set, read when a connection opens.
#[derive(Default, Debug)]
pub(crate) struct Hello {
    /// The set's members that hold data, `hosts` and `passives`.
    pub(crate) members: Vec<(String, u16)>,
    /// Where the member thinks the primary is.
    pub(crate) primary: Option<(String, u16)>,
    pub(crate) secondary: bool,
    /// A hidden member or an arbiter, which serves no reads.
    pub(crate) unreadable: bool,
    pub(crate) tags: Vec<(String, String)>,
    /// The member's last write, milliseconds since the epoch.
    pub(crate) last_write: Option<i64>,
}

impl Hello {
    /// Reads the topology fields of a hello reply.
    pub(crate) fn read(&mut self, d: Doc<'_>) -> Result<()> {
        self.members.clear();
        for key in ["hosts", "passives"] {
            if let Some(a) = d.get::<Option<Array>>(key)? {
                for h in a.iter_as::<&str>() {
                    if let Some(hp) = host_port(h?) {
                        if !self.members.contains(&hp) {
                            self.members.push(hp);
                        }
                    }
                }
            }
        }
        self.primary = d.get::<Option<&str>>("primary")?.and_then(host_port);
        self.secondary = d.get::<Option<bool>>("secondary")?.unwrap_or(false);
        self.unreadable =
            d.get::<Option<bool>>("hidden")?.unwrap_or(false) || d.get::<Option<bool>>("arbiterOnly")?.unwrap_or(false);
        self.tags.clear();
        if let Some(t) = d.get::<Option<Doc>>("tags")? {
            for f in t.iter() {
                if let (k, Bson::String(v)) = f? {
                    self.tags.push((k.into(), v.into()));
                }
            }
        }
        self.last_write = match d.get::<Option<Doc>>("lastWrite")? {
            Some(l) => l.get::<Option<DateTime>>("lastWriteDate")?.map(|t| t.0),
            None => None,
        };
        Ok(())
    }
}

/// `host:port`, `[v6]:port` or a host alone, the host in lower case.
pub(crate) fn host_port(s: &str) -> Option<(String, u16)> {
    let (h, p) = if let Some(rest) = s.strip_prefix('[') {
        let (h, after) = rest.split_once(']')?;
        (h, after.strip_prefix(':'))
    } else {
        match s.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (s, None),
        }
    };
    let port = match p {
        Some(p) => p.parse().ok()?,
        None => 27017,
    };
    (!h.is_empty()).then(|| (h.to_ascii_lowercase(), port))
}

/// How a search for a server failed: whether a later one may succeed, as
/// one will once an election is over.
pub(crate) struct NotFound {
    pub(crate) error: Error,
    pub(crate) again: bool,
}

/// Picks a random index below `n`, from the clock: no generator to keep.
pub(crate) fn pick(n: usize) -> usize {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.subsec_nanos()).unwrap_or(0);
    if n == 0 { 0 } else { (t as usize ^ (t as usize >> 7)) % n }
}

/// Whether a member's tags hold every pair of `set`.
fn matches(tags: &[(String, String)], set: &[(String, String)]) -> bool {
    set.iter().all(|p| tags.contains(p))
}

impl<S: Connect> Core<S> {
    /// Finds a server for `config` among `seeds` and says hello to it: the
    /// first that answers with `directConnection`, a mongos, a standalone
    /// server, or the replica set member the read preference allows.
    pub(crate) async fn select(config: &Config, seeds: &[(String, u16)]) -> std::result::Result<Self, NotFound> {
        let rp = &config.read_preference;
        let mut hosts: Vec<(String, u16)> = seeds.to_vec();
        let mut found: Vec<Self> = Vec::new();
        let mut last = None;
        let mut in_set = false;
        let mut i = 0;
        while let Some((host, port)) = hosts.get(i).cloned() {
            i += 1;
            let c = match Self::open(config, &host, port).await {
                Ok(c) => c,
                Err(e) => {
                    last = Some(e);
                    continue;
                }
            };
            let s = &c.server;
            if config.direct || s.is_mongos {
                return Ok(c);
            }
            if !config.replica_set.is_empty() && s.set_name != config.replica_set {
                last = Some(Error::Config("a host that is not in the named replica set"));
                continue;
            }
            if s.set_name.is_empty() {
                // A standalone server serves every read.
                return Ok(c);
            }
            in_set = true;
            // The members it knows of are searched too; where it says the
            // primary is, next.
            for m in &c.topo.members {
                if !hosts.contains(m) {
                    hosts.push(m.clone());
                }
            }
            if let Some(p) = &c.topo.primary {
                if let Some(at) = hosts.iter().skip(i).position(|h| h == p) {
                    hosts.swap(i, i + at);
                }
            }
            let primary = c.server.writable;
            match rp.mode {
                ReadMode::Primary | ReadMode::PrimaryPreferred if primary => return Ok(c),
                ReadMode::Primary => {}
                _ if c.topo.unreadable || (!primary && !c.topo.secondary) => {}
                _ => found.push(c),
            }
        }
        if !found.is_empty() {
            if let Some(k) = choose(&found, rp, config.local_threshold) {
                if let Some(c) = found.into_iter().nth(k) {
                    return Ok(c);
                }
            }
        }
        let error = match last {
            Some(e) if !in_set => e,
            _ => Error::Unsupported(match rp.mode {
                ReadMode::Primary => "no host is the writable primary",
                _ => "no member of the replica set is one the read preference allows",
            }),
        };
        Err(NotFound { error, again: in_set })
    }

    /// Finds a server, searching again through an election, until
    /// `serverSelectionTimeoutMS`. A search in which no host answered
    /// fails at once.
    pub(crate) async fn select_until(config: &Config, seeds: &[(String, u16)]) -> Result<Self> {
        let deadline = Instant::now().checked_add(config.server_selection_timeout);
        loop {
            match Self::select(config, seeds).await {
                Ok(c) => return Ok(c),
                Err(NotFound { error, again }) => {
                    let left = deadline.map_or(Duration::ZERO, |d| d.saturating_duration_since(Instant::now()));
                    if !again || left.is_zero() {
                        return Err(error);
                    }
                    S::sleep(PAUSE.min(left)).await;
                }
            }
        }
    }
}

/// What the choice of a member reads of it: a connection that said hello,
/// or what the monitor last heard from a server.
pub(crate) trait Member {
    fn writable(&self) -> bool;
    fn tags(&self) -> &[(String, String)];
    fn rtt(&self) -> Duration;
    fn last_write(&self) -> Option<i64>;
    fn probed(&self) -> Instant;
}

impl<S> Member for Core<S> {
    fn writable(&self) -> bool {
        self.server.writable
    }
    fn tags(&self) -> &[(String, String)] {
        &self.topo.tags
    }
    fn rtt(&self) -> Duration {
        self.rtt
    }
    fn last_write(&self) -> Option<i64> {
        self.topo.last_write
    }
    fn probed(&self) -> Instant {
        self.probed
    }
}

impl<M: Member> Member for &M {
    fn writable(&self) -> bool {
        (*self).writable()
    }
    fn tags(&self) -> &[(String, String)] {
        (*self).tags()
    }
    fn rtt(&self) -> Duration {
        (*self).rtt()
    }
    fn last_write(&self) -> Option<i64> {
        (*self).last_write()
    }
    fn probed(&self) -> Instant {
        (*self).probed()
    }
}

/// Which of the members found (none the primary, for the modes that would
/// have taken it at once, but for `nearest` and `secondaryPreferred`) the
/// read preference picks.
pub(crate) fn choose<M: Member>(found: &[M], rp: &ReadPreference, threshold: Duration) -> Option<usize> {
    let primary = found.iter().position(|c| c.writable());
    let mut secondaries: Vec<usize> = (0..found.len()).filter(|&k| Some(k) != primary).collect();
    if let Some(max) = rp.max_staleness {
        let stale = |k: usize| staleness(found, k, primary);
        secondaries.retain(|&k| stale(k).is_none_or(|s| s <= max));
    }
    let by_tags = |mut v: Vec<usize>| -> Vec<usize> {
        if rp.tag_sets.is_empty() {
            return v;
        }
        for set in &rp.tag_sets {
            let m: Vec<usize> =
                v.iter().copied().filter(|&k| found.get(k).is_some_and(|c| matches(c.tags(), set))).collect();
            if !m.is_empty() {
                return m;
            }
        }
        v.clear();
        v
    };
    let eligible = match rp.mode {
        ReadMode::Primary => primary.into_iter().collect(),
        ReadMode::PrimaryPreferred => match primary {
            Some(p) => vec![p],
            None => by_tags(secondaries),
        },
        ReadMode::Secondary => by_tags(secondaries),
        ReadMode::SecondaryPreferred => {
            let s = by_tags(secondaries);
            if s.is_empty() { primary.into_iter().collect() } else { s }
        }
        ReadMode::Nearest => {
            secondaries.extend(primary);
            by_tags(secondaries)
        }
    };
    let fastest = eligible.iter().filter_map(|&k| found.get(k)).map(|c| c.rtt()).min()?;
    let window: Vec<usize> =
        eligible.into_iter().filter(|&k| found.get(k).is_some_and(|c| c.rtt() <= fastest + threshold)).collect();
    window.get(pick(window.len())).copied()
}

/// How far behind the primary (or the freshest secondary) member `k` is.
fn staleness<M: Member>(found: &[M], k: usize, primary: Option<usize>) -> Option<Duration> {
    let c = found.get(k)?;
    let lw = c.last_write()?;
    let ms = match primary.and_then(|p| found.get(p)) {
        Some(p) => {
            let plw = p.last_write()?;
            // (S.lastUpdate - S.lastWrite) - (P.lastUpdate - P.lastWrite)
            let s_seen = c.probed().saturating_duration_since(p.probed()).as_millis() as i64
                - p.probed().saturating_duration_since(c.probed()).as_millis() as i64;
            s_seen - lw + plw
        }
        None => {
            let max = found.iter().filter_map(|c| c.last_write()).max()?;
            max - lw
        }
    };
    Some(Duration::from_millis(ms.max(0) as u64) + HEARTBEAT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts() {
        assert_eq!(host_port("Db1:27018"), Some(("db1".into(), 27018)));
        assert_eq!(host_port("[::1]:5"), Some(("::1".into(), 5)));
        assert_eq!(host_port("[::1]"), Some(("::1".into(), 27017)));
        assert_eq!(host_port("h"), Some(("h".into(), 27017)));
        assert_eq!(host_port("h:x"), None);
        assert_eq!(host_port(":1"), None);
        assert_eq!(host_port("[::1"), None);
    }

    #[test]
    fn tags() {
        let t = vec![("dc".to_string(), "ny".to_string()), ("rack".to_string(), "1".to_string())];
        assert!(matches(&t, &[]));
        assert!(matches(&t, &[("dc".into(), "ny".into())]));
        assert!(!matches(&t, &[("dc".into(), "sf".into())]));
        assert!(pick(3) < 3 && pick(0) == 0);
    }
}
