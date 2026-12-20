//! A monitor of the servers, in the background.
//!
//! [`Monitor::start`] spawns a thread that keeps one connection to each
//! server of the deployment (the seeds, and the members a replica set
//! lists) and says hello on it every `heartbeatFrequencyMS` (10 seconds by
//! default), or at once when asked to. It keeps what each said: primary,
//! secondary, mongos or standalone, its round trip time (a moving
//! average), tags and last write. Those connections never log in and run
//! nothing else.
//!
//! [`Conn::connect_monitored`](crate::Conn::connect_monitored) then
//! connects straight to the server the read preference picks among them,
//! with no search, and a pool built with [`Manager::monitored`] lends no
//! connection to a server that is no longer one the read preference
//! allows, such as a primary that stepped down.

use crate::config::{Config, ReadMode};
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::topology::{Member, choose, pick};
use dbio_core::transport::block_on;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// The least time between two looks at the servers, however often one is
/// asked for.
const MIN_INTERVAL: Duration = Duration::from_millis(500);
/// The bound on a monitoring connection's connect and I/O when the
/// configuration sets none.
const IO_BOUND: Duration = Duration::from_secs(10);

/// What a server is, as the monitor last heard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ServerKind {
    /// Not heard from: down, or not looked at yet.
    Unknown,
    /// A server alone, not in a replica set.
    Standalone,
    /// A mongos router.
    Mongos,
    /// The writable primary of its replica set.
    Primary,
    /// A secondary of its replica set.
    Secondary,
    /// A member that serves no reads: an arbiter, a hidden member, one
    /// starting up or recovering.
    Other,
}

/// A server, as the monitor last heard from it.
#[derive(Clone, Debug)]
pub struct ServerDescription {
    /// `host:port`.
    pub address: String,
    /// What it is.
    pub kind: ServerKind,
    /// Its round trip time, a moving average; `None` while unknown.
    pub round_trip: Option<Duration>,
    /// Its replica set, if it is in one.
    pub set_name: String,
    /// Its tags.
    pub tags: Vec<(String, String)>,
    /// Why it is unknown, if it is.
    pub error: Option<String>,
}

#[derive(Clone)]
struct Server {
    host: String,
    port: u16,
    address: String,
    kind: ServerKind,
    rtt: Duration,
    probed: Instant,
    set_name: String,
    tags: Vec<(String, String)>,
    last_write: Option<i64>,
    error: Option<String>,
}

impl Member for Server {
    fn writable(&self) -> bool {
        self.kind == ServerKind::Primary
    }
    fn tags(&self) -> &[(String, String)] {
        &self.tags
    }
    fn rtt(&self) -> Duration {
        self.rtt
    }
    fn last_write(&self) -> Option<i64> {
        self.last_write
    }
    fn probed(&self) -> Instant {
        self.probed
    }
}

#[derive(Default)]
struct State {
    servers: Vec<Server>,
    /// How many looks at the servers are done.
    scans: u64,
    check: bool,
    stop: bool,
}

struct Shared {
    config: Config,
    state: Mutex<State>,
    wake: Condvar,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // The monitor's thread does not panic, but a poisoned lock is
        // taken all the same: the state is replaced whole.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Watches the servers of a deployment from a thread of its own. Dropped,
/// it stops the thread and waits for it, within the connect timeout.
pub struct Monitor {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for Monitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Monitor").field("servers", &self.servers()).finish()
    }
}

impl Monitor {
    /// Starts watching the servers `config` names (and, through SRV, the
    /// hosts DNS names, looked up again at each look).
    pub fn start(config: &Config) -> Result<Monitor> {
        let mut config = config.clone();
        // A monitoring connection is never left waiting without a bound.
        let bound = config.connect_timeout.unwrap_or(IO_BOUND);
        config.connect_timeout = Some(bound);
        let shared = Arc::new(Shared { config, state: Mutex::new(State::default()), wake: Condvar::new() });
        let s = shared.clone();
        let thread =
            std::thread::Builder::new().name("dbio-mongo-monitor".into()).spawn(move || run(&s)).map_err(Error::Io)?;
        Ok(Monitor { shared, thread: Some(thread) })
    }

    /// Starts watching the servers of a connection string.
    pub fn start_url(params: &str) -> Result<Monitor> {
        Monitor::start(&params.parse()?)
    }

    /// The configuration connections are opened with.
    pub fn config(&self) -> &Config {
        &self.shared.config
    }

    /// The servers as last heard from; empty before the first look ends.
    pub fn servers(&self) -> Vec<ServerDescription> {
        self.shared
            .lock()
            .servers
            .iter()
            .map(|s| ServerDescription {
                address: s.address.clone(),
                kind: s.kind,
                round_trip: (s.kind != ServerKind::Unknown).then_some(s.rtt),
                set_name: s.set_name.clone(),
                tags: s.tags.clone(),
                error: s.error.clone(),
            })
            .collect()
    }

    /// How many looks at the servers are done.
    pub fn scans(&self) -> u64 {
        self.shared.lock().scans
    }

    /// Asks for a look at the servers now rather than at the next
    /// heartbeat (no sooner than 500 ms after the last).
    pub fn request_check(&self) {
        self.shared.lock().check = true;
        self.shared.wake.notify_all();
    }

    /// Waits, up to `timeout`, for the first look at the servers to end.
    /// Whether it did.
    pub fn wait_ready(&self, timeout: Duration) -> bool {
        let deadline = Instant::now().checked_add(timeout);
        let mut st = self.shared.lock();
        while st.scans == 0 {
            let left = deadline.map_or(Duration::ZERO, |d| d.saturating_duration_since(Instant::now()));
            if left.is_zero() {
                return false;
            }
            st = match self.shared.wake.wait_timeout(st, left) {
                Ok((g, _)) => g,
                Err(e) => e.into_inner().0,
            };
        }
        true
    }

    /// The server the read preference picks among those last heard from.
    pub(crate) fn select(&self) -> Option<(String, u16)> {
        let st = self.shared.lock();
        select(&self.shared.config, &st.servers).map(|s| (s.host.clone(), s.port))
    }

    /// Whether `address` (`host:port`) is still a server a new connection
    /// could be opened to: lent from a pool, a connection to one that is
    /// not is closed. True before the first look ends. Takes the lock but
    /// allocates nothing.
    pub fn is_selectable(&self, address: &str) -> bool {
        let st = self.shared.lock();
        if st.scans == 0 {
            return true;
        }
        let Some(s) = st.servers.iter().find(|s| s.address == address) else { return false };
        let primary_only = self.shared.config.read_preference.mode == ReadMode::Primary;
        match s.kind {
            ServerKind::Unknown | ServerKind::Other => false,
            ServerKind::Secondary => !primary_only,
            ServerKind::Primary | ServerKind::Mongos | ServerKind::Standalone => true,
        }
    }

    /// Marks a server unknown, as a connection to it failed, and asks for
    /// a look.
    pub(crate) fn failed(&self, host: &str, port: u16) {
        {
            let mut st = self.shared.lock();
            if let Some(s) = st.servers.iter_mut().find(|s| s.host == host && s.port == port) {
                s.kind = ServerKind::Unknown;
                s.error = Some("a connection to it failed".into());
            }
            st.check = true;
        }
        self.shared.wake.notify_all();
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.shared.lock().stop = true;
        self.shared.wake.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// The server the read preference picks, as `Core::select` picks among
/// the connections it opened.
fn select<'a>(config: &Config, servers: &'a [Server]) -> Option<&'a Server> {
    let known = |s: &&Server| s.kind != ServerKind::Unknown;
    if config.direct {
        return servers.iter().find(known);
    }
    let in_set = |s: &&Server| config.replica_set.is_empty() || s.set_name == config.replica_set;
    let fastest_of = |v: Vec<&'a Server>| -> Option<&'a Server> {
        let min = v.iter().map(|s| s.rtt).min()?;
        let window: Vec<&Server> = v.into_iter().filter(|s| s.rtt <= min + config.local_threshold).collect();
        window.get(pick(window.len())).copied()
    };
    let mongos: Vec<&Server> = servers.iter().filter(|s| s.kind == ServerKind::Mongos).collect();
    if !mongos.is_empty() {
        return fastest_of(mongos);
    }
    if config.replica_set.is_empty() {
        if let Some(s) = servers.iter().find(|s| s.kind == ServerKind::Standalone) {
            return Some(s);
        }
    }
    let rp = &config.read_preference;
    let primary = servers.iter().filter(in_set).find(|s| s.kind == ServerKind::Primary);
    match (rp.mode, primary) {
        (ReadMode::Primary | ReadMode::PrimaryPreferred, Some(p)) => return Some(p),
        (ReadMode::Primary, None) => return None,
        _ => {}
    }
    let found: Vec<&Server> = servers
        .iter()
        .filter(in_set)
        .filter(|s| matches!(s.kind, ServerKind::Primary | ServerKind::Secondary))
        .collect();
    let k = choose(&found, rp, config.local_threshold)?;
    found.get(k).copied()
}

/// One server's monitoring connection.
struct Slot {
    host: String,
    port: u16,
    conn: Option<Core<Stream>>,
    /// The moving average of its round trip times.
    rtt: Option<Duration>,
}

/// The monitor's thread: a look at every server, then a wait.
fn run(shared: &Shared) {
    let config = &shared.config;
    let mut slots: Vec<Slot> = Vec::new();
    loop {
        let started = Instant::now();
        let servers = scan(config, &mut slots);
        {
            let mut st = shared.lock();
            st.servers = servers;
            st.scans += 1;
            st.check = false;
        }
        shared.wake.notify_all();
        let next = started + config.heartbeat;
        let soonest = started + MIN_INTERVAL;
        let mut st = shared.lock();
        loop {
            if st.stop {
                drop(st);
                for s in &mut slots {
                    if let Some(c) = s.conn.as_mut() {
                        c.close_now();
                    }
                }
                return;
            }
            let now = Instant::now();
            if now >= next || (st.check && now >= soonest) {
                break;
            }
            let until = if st.check { soonest } else { next };
            st = match shared.wake.wait_timeout(st, until.saturating_duration_since(now)) {
                Ok((g, _)) => g,
                Err(e) => e.into_inner().0,
            };
        }
    }
}

/// Says hello to every server: the seeds, those already known, and the
/// members each replica set member lists. Once a primary answers, the
/// servers are its set's members.
fn scan(config: &Config, slots: &mut Vec<Slot>) -> Vec<Server> {
    let mut hosts: Vec<(String, u16)> = Vec::new();
    if config.srv.is_empty() {
        hosts.extend(config.hosts.iter().cloned());
    } else {
        let mut resolved = config.clone();
        if crate::srv::resolve(&mut resolved).is_ok() {
            hosts.extend(resolved.hosts);
        }
    }
    for s in slots.iter() {
        let hp = (s.host.clone(), s.port);
        if !hosts.contains(&hp) {
            hosts.push(hp);
        }
    }
    let mut servers: Vec<Server> = Vec::with_capacity(hosts.len());
    let mut members_of_primary: Option<Vec<(String, u16)>> = None;
    let mut i = 0;
    while let Some((host, port)) = hosts.get(i).cloned() {
        i += 1;
        let k = match slots.iter().position(|s| s.host == host && s.port == port) {
            Some(k) => k,
            None => {
                slots.push(Slot { host: host.clone(), port, conn: None, rtt: None });
                slots.len() - 1
            }
        };
        let Some(slot) = slots.get_mut(k) else { continue };
        let server = probe(config, slot);
        if let Some(c) = slot.conn.as_ref() {
            if server.kind != ServerKind::Unknown {
                for m in &c.topo.members {
                    if !hosts.contains(m) {
                        hosts.push(m.clone());
                    }
                }
                if server.kind == ServerKind::Primary {
                    let mut m = c.topo.members.clone();
                    if !m.contains(&(host.clone(), port)) {
                        m.push((host.clone(), port));
                    }
                    members_of_primary = Some(m);
                }
            }
        }
        servers.push(server);
    }
    if let Some(members) = members_of_primary {
        // Servers the primary does not list are gone from the set.
        servers.retain(|s| members.contains(&(s.host.clone(), s.port)));
        slots.retain_mut(|s| {
            let keep = members.contains(&(s.host.clone(), s.port));
            if !keep {
                if let Some(c) = s.conn.as_mut() {
                    c.close_now();
                }
            }
            keep
        });
    }
    servers
}

/// Says hello to one server, on its monitoring connection or a new one: a
/// known server whose connection broke is tried once more at once, as a
/// network blip is not a server down.
fn probe(config: &Config, slot: &mut Slot) -> Server {
    let mut error = None;
    let mut sample = None;
    let mut tries = 0;
    while sample.is_none() && tries < 2 {
        tries += 1;
        match slot.conn.as_mut().filter(|c| !c.is_closed()) {
            Some(c) => {
                let t = Instant::now();
                match block_on(c.heartbeat(config)) {
                    Ok(()) => sample = Some(t.elapsed()),
                    Err(e) => {
                        c.close_now();
                        slot.conn = None;
                        error = Some(e.to_string());
                        if slot.rtt.is_none() {
                            break;
                        }
                    }
                }
            }
            None => match block_on(Core::<Stream>::open(config, &slot.host, slot.port)) {
                Ok(c) => {
                    sample = Some(c.rtt);
                    slot.conn = Some(c);
                }
                Err(e) => {
                    error = Some(e.to_string());
                    break;
                }
            },
        }
    }
    let address = format!("{}:{}", slot.host, slot.port);
    let (Some(sample), Some(c)) = (sample, slot.conn.as_ref()) else {
        slot.rtt = None;
        return Server {
            host: slot.host.clone(),
            port: slot.port,
            address,
            kind: ServerKind::Unknown,
            rtt: Duration::ZERO,
            probed: Instant::now(),
            set_name: String::new(),
            tags: Vec::new(),
            last_write: None,
            error,
        };
    };
    // The moving average the specification asks for: a fifth of the new.
    let rtt = match slot.rtt {
        Some(old) => (old * 4 + sample) / 5,
        None => sample,
    };
    slot.rtt = Some(rtt);
    let s = &c.server;
    let kind = if s.is_mongos {
        ServerKind::Mongos
    } else if s.set_name.is_empty() {
        ServerKind::Standalone
    } else if s.writable {
        ServerKind::Primary
    } else if s.secondary && !c.topo.unreadable {
        ServerKind::Secondary
    } else {
        ServerKind::Other
    };
    Server {
        host: slot.host.clone(),
        port: slot.port,
        address,
        kind,
        rtt,
        probed: Instant::now(),
        set_name: s.set_name.clone(),
        tags: c.topo.tags.clone(),
        last_write: c.topo.last_write,
        error: None,
    }
}

impl<S: dbio_core::connect::Connect> Core<S> {
    /// Connects to the server `monitor` picks, waiting through an
    /// election until `serverSelectionTimeoutMS`.
    pub(crate) async fn connect_monitored(monitor: &Monitor) -> Result<Self> {
        let config = monitor.config();
        let deadline = Instant::now().checked_add(config.server_selection_timeout);
        let mut last = None;
        loop {
            if let Some((host, port)) = monitor.select() {
                match Self::open(config, &host, port).await {
                    // The server may have changed since the monitor heard.
                    Ok(c) if config.read_preference.mode == ReadMode::Primary && !c.server.writable => {
                        let mut c = c;
                        c.close_now();
                        monitor.request_check();
                    }
                    Ok(mut c) => {
                        return match c.ready(config).await {
                            Ok(()) => Ok(c),
                            Err(e) => {
                                c.close_now();
                                Err(e)
                            }
                        };
                    }
                    Err(e) => {
                        monitor.failed(&host, port);
                        last = Some(e);
                    }
                }
            } else {
                monitor.request_check();
            }
            let left = deadline.map_or(Duration::ZERO, |d| d.saturating_duration_since(Instant::now()));
            if left.is_zero() {
                return Err(last.unwrap_or(Error::Unsupported(match config.read_preference.mode {
                    ReadMode::Primary => "no host is the writable primary",
                    _ => "no member of the replica set is one the read preference allows",
                })));
            }
            S::sleep(Duration::from_millis(25).min(left)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(host: &str, kind: ServerKind, rtt_ms: u64, set: &str) -> Server {
        Server {
            host: host.into(),
            port: 27017,
            address: format!("{host}:27017"),
            kind,
            rtt: Duration::from_millis(rtt_ms),
            probed: Instant::now(),
            set_name: set.into(),
            tags: Vec::new(),
            last_write: None,
            error: None,
        }
    }

    #[test]
    fn selects_as_the_read_preference_says() {
        let servers = vec![
            server("a", ServerKind::Secondary, 1, "rs"),
            server("b", ServerKind::Primary, 50, "rs"),
            server("c", ServerKind::Unknown, 0, ""),
            server("d", ServerKind::Other, 1, "rs"),
        ];
        let mut cfg: Config = "mongodb://a,b,c,d/?replicaSet=rs".parse().unwrap();
        assert_eq!(select(&cfg, &servers).unwrap().host, "b");
        cfg = "mongodb://a,b/?replicaSet=rs&readPreference=secondary".parse().unwrap();
        assert_eq!(select(&cfg, &servers).unwrap().host, "a");
        cfg = "mongodb://a,b/?replicaSet=rs&readPreference=nearest".parse().unwrap();
        assert_eq!(select(&cfg, &servers).unwrap().host, "a");
        cfg = "mongodb://a,b/?replicaSet=other".parse().unwrap();
        assert!(select(&cfg, &servers).is_none());
        // Without a primary, primary reads wait; secondaryPreferred does not.
        let no_primary = vec![server("a", ServerKind::Secondary, 1, "rs")];
        cfg = "mongodb://a/?replicaSet=rs".parse().unwrap();
        assert!(select(&cfg, &no_primary).is_none());
        cfg = "mongodb://a/?replicaSet=rs&readPreference=primaryPreferred".parse().unwrap();
        assert_eq!(select(&cfg, &no_primary).unwrap().host, "a");
        // Mongos routers: the fastest.
        let routers = vec![server("m1", ServerKind::Mongos, 40, ""), server("m2", ServerKind::Mongos, 1, "")];
        cfg = "mongodb://m1,m2/".parse().unwrap();
        assert_eq!(select(&cfg, &routers).unwrap().host, "m2");
        // directConnection: whatever answered.
        cfg = "mongodb://d/?directConnection=true".parse().unwrap();
        assert_eq!(select(&cfg, &servers[3..]).unwrap().host, "d");
        assert!(select(&cfg, &servers[2..3]).is_none());
    }
}
