//! A session over a whole cluster.
//!
//! ```no_run
//! use dbio_cassandra::Session;
//!
//! let s = Session::connect("cassandra://app:secret@10.0.0.1,10.0.0.2/shop?local_dc=dc1")?;
//! s.execute("INSERT INTO users (id, name) VALUES (?, ?)", &(7, "Ada"))?;
//! let name: String = s.query_scalar("SELECT name FROM users WHERE id = ?", &(7,))?;
//! # Ok::<(), dbio_cassandra::Error>(())
//! ```
//!
//! The session reads the cluster's nodes from `system.local` and
//! `system.peers` on its first connection, with their tokens and each
//! keyspace's replication, and registers there for topology, status and
//! schema events, which it reads as statements run, at most twice a
//! second. It keeps a pool of connections to each node, opened as they are
//! needed. On ScyllaDB the pool is split by shard: a connection lands on the
//! shard the node picks, and one for another shard is let go, up to a bound.
//!
//! A statement with parameters is prepared on the node it first runs on,
//! and from then on its partition key, hashed with Murmur3 as the cluster
//! does, picks the replicas to send it to, and on ScyllaDB the shard that
//! owns the key. A ScyllaDB table on tablets is routed by the tablets the
//! nodes name in their answers. Replicas are taken in turn, but for a
//! lightweight transaction, which always goes to them in the same order;
//! nodes in `local_dc` come before others, and nodes that failed lately
//! last.
//!
//! A node that cannot be reached is passed over and taken to be down for a
//! while, growing with each failure. A statement whose connection fails
//! after it was sent goes to the next node only if it is a read or the
//! config says writes are `idempotent`: otherwise it might be applied
//! twice. A statement that changes the schema returns once the nodes agree
//! on the new one, up to ten seconds.
//!
//! Once warm a statement through a session allocates nothing: its route
//! is kept by its text, and its key is written into a buffer kept by the
//! thread.

use crate::config::Config;
use crate::conn::{Core, Event};
use crate::error::{Error, Result, code};
use crate::meta::Meta;
use crate::ring::{
    MAX_TRIES, NodeInfo, Plan, Replication, Ring, Sharding, Tablet, Tablets, Target, murmur3, routing_key,
};
use crate::row::{Params, Row};
use crate::types::{List, Map, Uuid};
use dbio_core::connect::Connect;
use dbio_core::hash::FxHashMap;
use dbio_core::pool::PoolError;
use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::net::IpAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::Poll;
use std::time::{Duration, Instant};

/// One pool of connections to one node, or to one shard of it.
pub(crate) trait Lender: Sized {
    /// The transport.
    type S: Connect;
    /// A lent connection.
    type Lent;
    /// A pool opening connections with `config` (one host), to `shard`
    /// when one is asked for, through the node's shard-aware `port` when
    /// it has one.
    fn open(config: Config, shard: Option<u16>, port: Option<ShardPort>, size: usize) -> Self;
    /// Lends a connection.
    fn lend(&self) -> impl Future<Output = Result<Self::Lent>>;
    /// The connection's core.
    fn core(l: &mut Self::Lent) -> &mut Core<Self::S>;
    /// Closes the pool.
    fn close(&self);
}

/// A pool's error as the session's.
pub(crate) fn pool_error(e: PoolError<Error>) -> Error {
    match e {
        PoolError::Connect(e) => e,
        PoolError::Timeout => Error::Io(std::io::ErrorKind::TimedOut.into()),
        PoolError::Closed => Error::Closed,
    }
}

/// How many connections a connect for one shard may open looking for it
/// before it settles for the last: the node picks the shard.
pub(crate) fn shard_tries(shard: Option<u16>, shards: u16) -> usize {
    if shard.is_some() { 4 * shards.max(1) as usize } else { 1 }
}

/// A ScyllaDB node's shard-aware port, as its first connection found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShardPort {
    /// The port.
    pub(crate) port: u16,
    /// How many shards the node has: a connection's source port modulo
    /// this is the shard that serves it.
    pub(crate) shards: u16,
    /// The protocol version the node speaks.
    pub(crate) version: u8,
}

impl ShardPort {
    /// The node's shard-aware port, if `core` (a connection to it) found
    /// one.
    pub(crate) fn of<S>(core: &Core<S>) -> Option<ShardPort> {
        let (_, sh) = core.shard?;
        (core.shard_port != 0).then_some(ShardPort {
            port: core.shard_port,
            shards: sh.shards,
            version: core.io.version,
        })
    }
}

/// The source ports the shard-aware port is reached from: the top of the
/// range, which systems keep for such use and drivers share.
const LOCAL_PORTS: (u32, u32) = (49152, 65536);

/// How many source ports one connect tries before it falls back to the
/// normal port: a port is skipped when another socket holds it.
const PORT_TRIES: usize = 16;

/// The shard-aware port of one node, shared by the connects of one pool.
pub(crate) struct Door {
    port: Option<ShardPort>,
    /// Set once the port turned out unusable from here (a firewall, a NAT
    /// that rewrites source ports, or a blocking API built without
    /// `socket2`): connects go to the normal port from then on.
    shut: AtomicBool,
    /// Where the next source port is looked for.
    next: AtomicU32,
}

impl Door {
    pub(crate) fn new(port: Option<ShardPort>) -> Door {
        let mut seed = [0u8; 4];
        let _ = dbio_core::random::fill_random(&mut seed);
        Door { port, shut: AtomicBool::new(false), next: AtomicU32::new(u32::from_ne_bytes(seed)) }
    }

    /// The source port for the next try at `shard`: one in the range whose
    /// remainder is the shard. `None` if no port in the range has it.
    fn local_port(&self, shard: u16, shards: u16) -> Option<u16> {
        let n = u32::from(shards.max(1));
        let (lo, hi) = LOCAL_PORTS;
        let base = lo.div_ceil(n) * n;
        let slots = hi.checked_sub(base)? / n;
        if slots == 0 || u32::from(shard) >= n {
            return None;
        }
        let k = self.next.fetch_add(1, Ordering::Relaxed) % slots;
        u16::try_from(base + k * n + u32::from(shard)).ok()
    }
}

/// Whether a connect failed only because the source port was taken.
fn port_taken(e: &Error) -> bool {
    matches!(e, Error::Io(e) if matches!(e.kind(), std::io::ErrorKind::AddrInUse | std::io::ErrorKind::AddrNotAvailable))
}

/// Opens a connection to the node `config` names, to `shard` when one is
/// asked for. On ScyllaDB with a shard-aware port, the connection goes
/// there from a source port that names the shard, and lands on it the
/// first time. Otherwise the node picks the shard, the one with the
/// fewest connections: connections to others are held until one lands on
/// the shard wanted, then let go. Past a bound, any will do.
pub(crate) async fn open_on_shard<S: Connect>(config: &Config, shard: Option<u16>, door: &Door) -> Result<Core<S>> {
    if let (Some(want), Some(p), Some((host, _))) = (shard, door.port, config.hosts.first()) {
        if !door.shut.load(Ordering::Relaxed) {
            for _ in 0..PORT_TRIES {
                let Some(from) = door.local_port(want, p.shards) else { break };
                match Core::<S>::open_from(config, host, p.port, from, p.version).await {
                    Ok(c) if c.shard.map(|s| s.0) == Some(want) => return Ok(c),
                    // The node saw another source port: something on the way
                    // rewrites them.
                    Ok(_) => {
                        door.shut.store(true, Ordering::Relaxed);
                        break;
                    }
                    Err(e) if port_taken(&e) => {}
                    // The port cannot be reached, or bound to, from here: the
                    // normal port still serves.
                    Err(Error::Io(_)) => {
                        door.shut.store(true, Ordering::Relaxed);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
        }
    }
    let mut held = Vec::new();
    loop {
        let c = Core::<S>::connect_config(config).await?;
        let shards = c.shard.map_or(1, |s| s.1.shards);
        if shard.is_none() || c.shard.map(|s| s.0) == shard || held.len() + 1 >= shard_tries(shard, shards) {
            return Ok(c);
        }
        held.push(c);
    }
}

/// What the public API shows of a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// The address the session connects to.
    pub host: String,
    /// The native protocol port.
    pub port: u16,
    /// The node's datacenter.
    pub datacenter: String,
    /// The node's rack.
    pub rack: String,
    /// The node's host id.
    pub host_id: Uuid,
    /// Whether the session takes it to be up: no connection to it failed
    /// lately, or it said since that it is up.
    pub up: bool,
    /// On ScyllaDB, its shards, once the session has connected to it.
    pub shards: Option<u16>,
}

struct HostPools<L> {
    sharding: Option<Sharding>,
    pools: Vec<L>,
}

pub(crate) struct Host<L> {
    info: NodeInfo,
    pools: RwLock<Option<Arc<HostPools<L>>>>,
    /// Until when the node is taken to be down: milliseconds since the
    /// session's start, 0 if up.
    down_until: AtomicU64,
    failures: AtomicU32,
    next: AtomicUsize,
}

impl<L: Lender> Host<L> {
    fn new(info: NodeInfo) -> Self {
        Host {
            info,
            pools: RwLock::new(None),
            down_until: AtomicU64::new(0),
            failures: AtomicU32::new(0),
            next: AtomicUsize::new(0),
        }
    }

    fn pools(&self) -> Option<Arc<HostPools<L>>> {
        self.pools.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn close(&self) {
        if let Some(p) = self.pools.write().unwrap_or_else(|e| e.into_inner()).take() {
            p.pools.iter().for_each(L::close);
        }
    }
}

struct Topo<L> {
    hosts: Vec<Arc<Host<L>>>,
    ring: Ring,
    by_id: FxHashMap<[u8; 16], u16>,
    /// Whether the cluster hashes keys with Murmur3, the one partitioner
    /// the driver routes by.
    murmur3: bool,
}

/// What routes a statement: the keyspace and table its parameters bind,
/// the parameters that make up the partition key, and their types.
struct Route {
    keyspace: Box<str>,
    table: Box<str>,
    params: Meta,
    lwt: bool,
}

/// The most routes kept; past it they are learnt again.
const MAX_ROUTES: usize = 4096;
/// How often a request looks for events on the control connection.
const POLL_EVERY: Duration = Duration::from_millis(500);
/// How long the topology is left to settle after an event before it is
/// read again.
const SETTLE: Duration = Duration::from_secs(1);

pub(crate) struct Shared<L: Lender> {
    config: Config,
    topo: RwLock<Arc<Topo<L>>>,
    routes: RwLock<FxHashMap<Box<str>, Arc<Route>>>,
    tablets: RwLock<Tablets>,
    control: Mutex<Option<Core<L::S>>>,
    /// When the control connection was last looked at, and when it is to
    /// be dialled again if it is lost; milliseconds since `epoch`.
    polled: AtomicU64,
    redial_at: AtomicU64,
    redial_backoff: AtomicU64,
    /// When the topology is to be read again, 0 if not.
    refresh_at: AtomicU64,
    epoch: Instant,
    next: AtomicUsize,
    closed: AtomicBool,
    pub(crate) tracing: AtomicBool,
    /// How many statements went to a second node speculatively.
    pub(crate) speculative: AtomicU64,
}

thread_local! {
    /// The values of a statement written to find its partition, and its
    /// composite key: kept for the next, so routing allocates nothing.
    static SCRATCH: RefCell<(Vec<u8>, Vec<u8>)> = const { RefCell::new((Vec::new(), Vec::new())) };
}

/// Whether a statement only reads, so that it may be sent again.
fn is_read(cql: &str) -> bool {
    let t = cql.trim_start();
    t.get(..6).is_some_and(|k| k.eq_ignore_ascii_case("select"))
}

/// Whether a statement is a lightweight transaction, whose replicas are
/// tried in the same order every time so they do not contend over Paxos.
fn is_lwt(cql: &str) -> bool {
    cql.as_bytes()
        .windows(4)
        .any(|w| matches!(w, [b' ' | b'\n' | b'\t' | b')', b'I' | b'i', b'F' | b'f', b' ' | b'\n' | b'\t']))
}

/// A failure that another node may not have: the connection or the node.
fn node_failed(e: &Error) -> bool {
    matches!(e, Error::Io(_) | Error::Closed)
}

/// A refusal that leaves the statement unrun, so it is sent to the next
/// node: the node is overloaded, bootstrapping, or short of replicas.
fn try_next(e: &Error) -> bool {
    matches!(e.code(), Some(code::UNAVAILABLE | code::OVERLOADED | code::BOOTSTRAPPING))
}

impl<L: Lender> Shared<L> {
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    fn topo(&self) -> Arc<Topo<L>> {
        self.topo.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The config a node's connections use.
    fn host_config(&self, info: &NodeInfo) -> Config {
        let mut c = self.config.clone();
        c.hosts.clear();
        c.hosts.push((info.host.to_string(), info.port));
        c
    }

    /// Connects, reads the topology, and keeps the connection for events.
    pub(crate) async fn connect(config: &Config) -> Result<Shared<L>> {
        let shared = Shared {
            config: config.clone(),
            topo: RwLock::new(Arc::new(Topo {
                hosts: Vec::new(),
                ring: Ring::default(),
                by_id: FxHashMap::default(),
                murmur3: false,
            })),
            routes: RwLock::new(FxHashMap::default()),
            tablets: RwLock::new(Tablets::default()),
            control: Mutex::new(None),
            polled: AtomicU64::new(0),
            redial_at: AtomicU64::new(0),
            redial_backoff: AtomicU64::new(1000),
            refresh_at: AtomicU64::new(0),
            epoch: Instant::now(),
            next: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            tracing: AtomicBool::new(false),
            speculative: AtomicU64::new(0),
        };
        let mut last = None;
        for (host, port) in &config.hosts {
            match shared.dial_control(host, *port).await {
                Ok(()) => return Ok(shared),
                Err(e @ Error::Io(_)) => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or(Error::Config("no hosts")))
    }

    /// Opens the control connection to a node and reads the topology on it.
    async fn dial_control(&self, host: &str, port: u16) -> Result<()> {
        let mut c = self.config.clone();
        // Events come uncompressed, and the system tables need no keyspace.
        c.compression = None;
        c.keyspace.clear();
        c.io_timeout = c.io_timeout.or(c.connect_timeout);
        let mut core = Core::<L::S>::open(&c, host, port).await?;
        if self.config.discovery {
            core.register().await?;
        }
        self.refresh(&mut core, host, port).await?;
        *self.control.lock().unwrap_or_else(|e| e.into_inner()) = Some(core);
        Ok(())
    }

    /// Reads the nodes, their tokens and the keyspaces' replication, and
    /// makes them the session's topology. Nodes already known keep their
    /// connections; those gone are closed.
    async fn refresh(&self, core: &mut Core<L::S>, host: &str, port: u16) -> Result<()> {
        let mut nodes: Vec<NodeInfo> = Vec::new();
        let mut partitioner = String::new();
        let tokens_of = |row: &Row<'_>, i: usize| -> Result<Vec<i64>> {
            let mut out = Vec::new();
            if let Some(list) = row.get::<Option<List<'_, &str>>, _>(i)? {
                for t in list {
                    if let Ok(v) = t?.parse() {
                        out.push(v);
                    }
                }
            }
            Ok(out)
        };
        let text = |row: &Row<'_>, i: usize| -> Result<Box<str>> {
            Ok(row.get::<Option<&str>, _>(i)?.unwrap_or_default().into())
        };
        core.for_each(
            "SELECT data_center, rack, host_id, tokens, partitioner FROM system.local WHERE key = 'local'",
            &(),
            |row| {
                nodes.push(NodeInfo {
                    host: host.into(),
                    port,
                    dc: text(row, 0)?,
                    rack: text(row, 1)?,
                    id: row.get::<Option<Uuid>, _>(2)?.map_or([0; 16], |u| u.0),
                    tokens: tokens_of(row, 3)?,
                });
                partitioner = row.get::<Option<String>, _>(4)?.unwrap_or_default();
                Ok(())
            },
        )
        .await?;
        if self.config.discovery {
            core.for_each(
                "SELECT peer, rpc_address, data_center, rack, host_id, tokens FROM system.peers",
                &(),
                |row| {
                    let ip = match row.get::<Option<IpAddr>, _>(1)? {
                        Some(ip) if !ip.is_unspecified() => Some(ip),
                        _ => row.get::<Option<IpAddr>, _>(0)?,
                    };
                    if let Some(ip) = ip {
                        nodes.push(NodeInfo {
                            host: ip.to_string().into(),
                            port,
                            dc: text(row, 2)?,
                            rack: text(row, 3)?,
                            id: row.get::<Option<Uuid>, _>(4)?.map_or([0; 16], |u| u.0),
                            tokens: tokens_of(row, 5)?,
                        });
                    }
                    Ok(())
                },
            )
            .await?;
        } else {
            // The hosts given, and no others; with their tokens unknown,
            // statements go round them in turn.
            nodes.clear();
            for (h, p) in &self.config.hosts {
                nodes.push(NodeInfo { host: h.as_str().into(), port: *p, ..NodeInfo::default() });
            }
        }
        let mut keyspaces: Vec<(Box<str>, Replication)> = Vec::new();
        if self.config.discovery && self.config.token_aware {
            core.for_each("SELECT keyspace_name, replication FROM system_schema.keyspaces", &(), |row| {
                let name: &str = row.get(0)?;
                let mut pairs: Vec<(&str, &str)> = Vec::new();
                if let Some(m) = row.get::<Option<Map<'_, &str, &str>>, _>(1)? {
                    for kv in m {
                        pairs.push(kv?);
                    }
                }
                keyspaces.push((name.into(), Replication::parse(pairs.into_iter())));
                Ok(())
            })
            .await?;
        }
        let old = self.topo();
        let mut hosts: Vec<Arc<Host<L>>> = Vec::with_capacity(nodes.len());
        for n in &nodes {
            let same = old.hosts.iter().find(|h| h.info.host == n.host && h.info.port == n.port);
            hosts.push(match same {
                Some(h) if h.info.dc == n.dc && h.info.rack == n.rack && h.info.id == n.id => h.clone(),
                Some(h) => {
                    // Its place changed: keep its connections.
                    let fresh = Arc::new(Host::new(n.clone()));
                    *fresh.pools.write().unwrap_or_else(|e| e.into_inner()) = h.pools();
                    fresh
                }
                None => Arc::new(Host::new(n.clone())),
            });
        }
        for h in &old.hosts {
            if !hosts.iter().any(|n| n.info.host == h.info.host && n.info.port == h.info.port) {
                h.close();
            }
        }
        let mut by_id = FxHashMap::default();
        for (i, n) in nodes.iter().enumerate() {
            by_id.insert(n.id, i as u16);
        }
        let topo = Topo {
            ring: if self.config.token_aware { Ring::build(&nodes, &keyspaces) } else { Ring::default() },
            hosts,
            by_id,
            murmur3: partitioner.ends_with("Murmur3Partitioner"),
        };
        *self.topo.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(topo);
        Ok(())
    }

    /// Looks at the control connection, at most every half second: applies
    /// the events that came, reads the topology again once they settle,
    /// and dials a new control connection if it was lost.
    pub(crate) async fn maintain(&self) {
        let now = self.now_ms();
        let last = self.polled.load(Ordering::Relaxed);
        if now.saturating_sub(last) < POLL_EVERY.as_millis() as u64
            || self.polled.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_err()
            || self.closed.load(Ordering::Relaxed)
        {
            return;
        }
        // Taken out of the lock, so no guard is held across a wait.
        let taken = match self.control.try_lock() {
            Ok(mut g) => g.take(),
            Err(_) => return,
        };
        let Some(mut core) = taken else {
            self.redial(now).await;
            return;
        };
        let mut ok = true;
        for _ in 0..64 {
            if !core.event_ready() {
                break;
            }
            match core.read_event().await {
                Ok(Some(e)) => self.apply(e, now),
                Ok(None) => {}
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        let due = self.refresh_at.load(Ordering::Relaxed);
        if ok && due != 0 && now >= due {
            self.refresh_at.store(0, Ordering::Relaxed);
            let (host, port) = core_addr(&self.topo());
            ok = self.refresh(&mut core, &host, port).await.is_ok();
        }
        if ok && !core.is_closed() {
            *self.control.lock().unwrap_or_else(|e| e.into_inner()) = Some(core);
        } else {
            core.close_now();
            self.redial_at.store(now, Ordering::Relaxed);
        }
    }

    /// Dials a new control connection, to the nodes the session knows, when
    /// the backoff allows.
    async fn redial(&self, now: u64) {
        if now < self.redial_at.load(Ordering::Relaxed) {
            return;
        }
        let backoff = self.redial_backoff.load(Ordering::Relaxed);
        self.redial_at.store(now + backoff, Ordering::Relaxed);
        let topo = self.topo();
        let mut order: Vec<(Box<str>, u16)> = topo
            .hosts
            .iter()
            .filter(|h| h.down_until.load(Ordering::Relaxed) <= now)
            .map(|h| (h.info.host.clone(), h.info.port))
            .collect();
        order.extend(self.config.hosts.iter().map(|(h, p)| (h.as_str().into(), *p)));
        for (h, p) in order {
            if self.dial_control(&h, p).await.is_ok() {
                self.redial_backoff.store(1000, Ordering::Relaxed);
                return;
            }
        }
        self.redial_backoff.store((backoff * 2).min(60_000), Ordering::Relaxed);
    }

    fn apply(&self, e: Event, now: u64) {
        match e {
            Event::Status(ip, true) => {
                let topo = self.topo();
                for h in &topo.hosts {
                    if h.info.host.parse::<IpAddr>().ok() == Some(ip) {
                        h.down_until.store(0, Ordering::Relaxed);
                        h.failures.store(0, Ordering::Relaxed);
                    }
                }
            }
            // A node's view of another being down is its own: the session
            // finds out itself, should it fail to reach it.
            Event::Status(_, false) => {}
            Event::Topology => self.refresh_later(now),
            Event::Schema { keyspace, table } => {
                self.tablets.write().unwrap_or_else(|e| e.into_inner()).forget(&keyspace, table.as_deref());
                if table.is_none() {
                    self.refresh_later(now);
                }
            }
        }
    }

    fn refresh_later(&self, now: u64) {
        let _ =
            self.refresh_at.compare_exchange(0, now + SETTLE.as_millis() as u64, Ordering::Relaxed, Ordering::Relaxed);
    }

    fn mark_down(&self, host: &Host<L>) {
        let n = host.failures.fetch_add(1, Ordering::Relaxed).min(6);
        host.down_until.store(self.now_ms() + (1000u64 << n), Ordering::Relaxed);
    }

    fn mark_up(&self, host: &Host<L>) {
        if host.down_until.load(Ordering::Relaxed) != 0 {
            host.down_until.store(0, Ordering::Relaxed);
            host.failures.store(0, Ordering::Relaxed);
        }
    }

    /// The nodes to try for a statement, in order, and its token if known:
    /// the replicas of its partition first (spread over in turn, but for a
    /// lightweight transaction), then the rest in turn; the local
    /// datacenter before others, nodes down last.
    fn plan<P: Params + ?Sized>(&self, topo: &Topo<L>, cql: &str, params: &P) -> Plan {
        let mut plan = Plan::default();
        if topo.hosts.is_empty() {
            return plan;
        }
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        if let Some((route, token)) = self.token(topo, cql, params) {
            let tablets = self.tablets.read().unwrap_or_else(|e| e.into_inner());
            let mut reps: [Target; MAX_TRIES] = [Target::default(); MAX_TRIES];
            let mut k = 0;
            if let Some(t) = tablets.find(&route.keyspace, &route.table, token) {
                for (id, shard) in &t.replicas {
                    if let (Some(&h), Some(slot)) = (topo.by_id.get(id), reps.get_mut(k)) {
                        *slot = Target { host: h, shard: u16::try_from(*shard).ok() };
                        k += 1;
                    }
                }
            }
            drop(tablets);
            if k == 0 {
                for &h in topo.ring.replicas(&route.keyspace, token) {
                    let Some(slot) = reps.get_mut(k) else { break };
                    let shard = topo
                        .hosts
                        .get(h as usize)
                        .and_then(|h| h.pools())
                        .and_then(|p| p.sharding)
                        .map(|s| s.shard_of(token));
                    *slot = Target { host: h, shard };
                    k += 1;
                }
            }
            let reps = reps.get_mut(..k).unwrap_or_default();
            if !route.lwt && k > 1 {
                reps.rotate_left(n % k);
            }
            for t in reps.iter() {
                plan.push(*t);
            }
        }
        let len = topo.hosts.len();
        for i in 0..len {
            if plan.is_full() {
                break;
            }
            plan.push(Target { host: ((n + i) % len) as u16, shard: None });
        }
        let now = self.now_ms();
        let local = self.config.local_dc.as_str();
        plan.sort_by_rank(|h| {
            let Some(host) = topo.hosts.get(h as usize) else { return u8::MAX };
            let mut r = 0;
            if host.down_until.load(Ordering::Relaxed) > now {
                r += 4;
            }
            if !local.is_empty() && !host.info.dc.is_empty() && *host.info.dc != *local {
                r += 2;
            }
            // Within a rank the order stands: the replicas came first.
            r
        });
        plan
    }

    /// The statement's route and its partition's token, when the session
    /// has prepared it before and its key values are bound.
    fn token<P: Params + ?Sized>(&self, topo: &Topo<L>, cql: &str, params: &P) -> Option<(Arc<Route>, i64)> {
        if !topo.murmur3 || topo.ring.is_empty() || !self.config.token_aware {
            return None;
        }
        let count = params.count();
        if count == 0 {
            return None;
        }
        let route = self.routes.read().unwrap_or_else(|e| e.into_inner()).get(cql)?.clone();
        if route.params.pk.is_empty() || route.params.len() != count {
            return None;
        }
        let token = SCRATCH.with(|s| {
            let mut s = s.try_borrow_mut().ok()?;
            let (vals, key) = &mut *s;
            vals.clear();
            params.encode(&route.params, vals).ok()?;
            let t = routing_key(vals, count, &route.params.pk, key).map(murmur3);
            if vals.capacity() > 1 << 20 {
                *vals = Vec::new();
            }
            t
        })?;
        Some((route, token))
    }

    /// Remembers how to route `cql` from the connection that prepared it.
    fn learn(&self, core: &Core<L::S>, cql: &str) {
        if !self.config.token_aware || self.routes.read().unwrap_or_else(|e| e.into_inner()).contains_key(cql) {
            return;
        }
        let Some(meta) = core.prepared_params(cql) else { return };
        let Some(first) = meta.column(0) else { return };
        let mut params = Meta::default();
        params.copy_from(meta);
        let route = Route { keyspace: first.keyspace().into(), table: first.table().into(), params, lwt: is_lwt(cql) };
        let mut routes = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if routes.len() >= MAX_ROUTES {
            routes.clear();
        }
        routes.insert(cql.into(), Arc::new(route));
    }

    /// Records the tablet a reply's payload names.
    fn learn_tablet(&self, core: &Core<L::S>, cql: &str) {
        let Some(b) = core.tablet_payload() else { return };
        let Some(t) = Tablet::parse(b) else { return };
        let Some(route) = self.routes.read().unwrap_or_else(|e| e.into_inner()).get(cql).cloned() else { return };
        self.tablets.write().unwrap_or_else(|e| e.into_inner()).add(&route.keyspace, &route.table, t);
    }

    /// Lends a connection to the target: to its shard if it names one.
    async fn lend(&self, host: &Host<L>, shard: Option<u16>) -> Result<L::Lent> {
        let pools = match host.pools() {
            Some(p) => p,
            None => {
                // The first connection says how many shards the node has.
                let config = self.host_config(&host.info);
                let probe = Core::<L::S>::open(&config, &host.info.host, host.info.port).await?;
                let sharding = probe.shard.map(|s| s.1).filter(|_| self.config.shard_aware);
                let port = ShardPort::of(&probe).filter(|_| self.config.shard_aware);
                drop(probe);
                let shards = sharding.map_or(1, |s| s.shards as usize);
                let per = self.config.conns_per_host.div_ceil(shards).max(1);
                let pools = (0..shards)
                    .map(|i| L::open(config.clone(), sharding.map(|_| i as u16), port, per))
                    .collect::<Vec<_>>();
                let fresh = Arc::new(HostPools { sharding, pools });
                let mut g = host.pools.write().unwrap_or_else(|e| e.into_inner());
                match &*g {
                    Some(p) => p.clone(),
                    None => {
                        *g = Some(fresh.clone());
                        fresh
                    }
                }
            }
        };
        let n = pools.pools.len().max(1);
        let i = match shard {
            Some(s) if (s as usize) < n => s as usize,
            _ => host.next.fetch_add(1, Ordering::Relaxed) % n,
        };
        let pool = pools.pools.get(i).ok_or(Error::Closed)?;
        let mut lent = pool.lend().await?;
        L::core(&mut lent).tracing = self.tracing.load(Ordering::Relaxed);
        Ok(lent)
    }

    /// Runs `op` on a connection to the statement's best node, trying the
    /// next when a node fails: always if the statement was not sent, and
    /// for a read or an idempotent write if it was. With speculative
    /// execution on (kinetio), such a statement also goes to the next node
    /// when the first has not answered in time, and the first answer wins.
    pub(crate) async fn run<P: Params + ?Sized, O: Op<L::S>>(
        &self,
        cql: &str,
        params: &P,
        mut op: O,
    ) -> Result<O::Out> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(Error::Closed);
        }
        self.maintain().await;
        let topo = self.topo();
        let plan = self.plan(&topo, cql, params);
        let resend = self.config.idempotent || is_read(cql);
        let targets = plan.as_slice();
        let mut last = None;
        let mut from = 0;
        if let (Some(delay), true, [t0, t1, ..]) = (self.config.speculative_delay, resend && !is_lwt(cql), targets) {
            if let Some(mut op2) = op.twin() {
                let raced = if <L::S as dbio_core::transport::Transport>::BLOCKING {
                    self.speculate_sliced(&topo, (t0, t1), delay, cql, params, (&mut op, &mut op2))
                } else {
                    self.speculate(&topo, (t0, t1), delay, cql, params, (&mut op, &mut op2)).await
                };
                match raced {
                    Ok(Step::Done(r)) => return r,
                    Ok(Step::Next(e)) => {
                        last = Some(e);
                        from = 2;
                    }
                    Err(e) => {
                        // The first node failed before the delay was up: go on
                        // in order, from the second.
                        last = Some(e);
                        from = 1;
                    }
                }
            }
        }
        for t in targets.get(from..).unwrap_or_default() {
            match self.on_target(&topo, t, cql, params, &mut op, (resend, None)).await {
                Step::Done(r) => return r,
                Step::Next(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or(Error::Closed))
    }

    /// Runs `op` on `t0`, and once `delay` is up without an answer, `op2`
    /// on `t1` too; the first to finish wins and the other is dropped,
    /// closing its connection. `Err` is `t0` failing before the delay, for
    /// the caller to go on from `t1`; `Next` is both failing.
    async fn speculate<P: Params + ?Sized, O: Op<L::S>>(
        &self,
        topo: &Topo<L>,
        (t0, t1): (&Target, &Target),
        delay: Duration,
        cql: &str,
        params: &P,
        (op, op2): (&mut O, &mut O),
    ) -> Result<Step<O::Out>> {
        let mut a = pin!(self.on_target(topo, t0, cql, params, op, (true, None)));
        let mut timer = pin!(<L::S as Connect>::sleep(delay));
        let early = poll_fn(|cx| match a.as_mut().poll(cx) {
            Poll::Ready(s) => Poll::Ready(Some(s)),
            Poll::Pending => timer.as_mut().poll(cx).map(|()| None),
        })
        .await;
        match early {
            Some(Step::Next(e)) => return Err(e),
            Some(done) => return Ok(done),
            None => {}
        }
        self.speculative.fetch_add(1, Ordering::Relaxed);
        let mut b = pin!(self.on_target(topo, t1, cql, params, op2, (true, None)));
        let (mut ra, mut rb) = (None, None);
        let first = poll_fn(|cx| {
            if ra.is_none() {
                if let Poll::Ready(s) = a.as_mut().poll(cx) {
                    if let Step::Done(_) = s {
                        return Poll::Ready(Some(s));
                    }
                    ra = Some(s);
                }
            }
            if rb.is_none() {
                if let Poll::Ready(s) = b.as_mut().poll(cx) {
                    if let Step::Done(_) = s {
                        return Poll::Ready(Some(s));
                    }
                    rb = Some(s);
                }
            }
            if ra.is_some() && rb.is_some() { Poll::Ready(None) } else { Poll::Pending }
        })
        .await;
        Ok(match (first, rb) {
            (Some(s), _) => s,
            (None, Some(s)) => s,
            (None, None) => Step::Next(Error::Closed),
        })
    }

    /// [`speculate`](Self::speculate) on a blocking API, whose thread
    /// waits on one socket at a time: `t0`'s reads wait up to `delay`;
    /// past it, `op2` goes to `t1`, and the two are polled in turn, each
    /// read waiting a slice of the delay (a quarter, 100 µs to 2 ms), until
    /// one answers. The loser is dropped and its connection closed. The
    /// race as a whole is bounded by the connection's I/O timeout.
    fn speculate_sliced<P: Params + ?Sized, O: Op<L::S>>(
        &self,
        topo: &Topo<L>,
        (t0, t1): (&Target, &Target),
        delay: Duration,
        cql: &str,
        params: &P,
        (op, op2): (&mut O, &mut O),
    ) -> Result<Step<O::Out>> {
        let slice = std::cell::Cell::new(delay);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut a = pin!(self.on_target(topo, t0, cql, params, op, (true, Some(&slice))));
        match a.as_mut().poll(&mut cx) {
            Poll::Ready(Step::Next(e)) => return Err(e),
            Poll::Ready(done) => return Ok(done),
            Poll::Pending => {}
        }
        self.speculative.fetch_add(1, Ordering::Relaxed);
        let turn = (delay / 4).clamp(Duration::from_micros(100), Duration::from_millis(2));
        slice.set(turn);
        let limit = self.config.io_timeout.map(|t| Instant::now() + t);
        let mut b = pin!(self.on_target(topo, t1, cql, params, op2, (true, Some(&slice))));
        let (mut ra, mut rb) = (None, None);
        loop {
            if rb.is_none() {
                match b.as_mut().poll(&mut cx) {
                    Poll::Ready(s @ Step::Done(_)) => return Ok(s),
                    Poll::Ready(s) => {
                        rb = Some(s);
                        // Only `t0` is left: its reads wait whole.
                        slice.set(Duration::from_secs(3600));
                    }
                    Poll::Pending => {}
                }
            }
            if ra.is_none() {
                match a.as_mut().poll(&mut cx) {
                    Poll::Ready(s @ Step::Done(_)) => return Ok(s),
                    Poll::Ready(s) => {
                        ra = Some(s);
                        slice.set(Duration::from_secs(3600));
                    }
                    Poll::Pending => {}
                }
            }
            if ra.is_some() && rb.is_some() {
                return Ok(rb.or(ra).unwrap_or(Step::Next(Error::Closed)));
            }
            if limit.is_some_and(|l| Instant::now() >= l) {
                return Ok(Step::Next(Error::Io(std::io::ErrorKind::TimedOut.into())));
            }
        }
    }

    /// Runs `op` on one target: `Done` with its answer, or an error that
    /// ends the statement; `Next` when the next node is to be tried.
    async fn on_target<P: Params + ?Sized, O: Op<L::S>>(
        &self,
        topo: &Topo<L>,
        t: &Target,
        cql: &str,
        params: &P,
        op: &mut O,
        (resend, slice): (bool, Option<&std::cell::Cell<Duration>>),
    ) -> Step<O::Out> {
        let Some(host) = topo.hosts.get(t.host as usize) else { return Step::Next(Error::Closed) };
        let mut lent = match self.lend(host, t.shard).await {
            Ok(l) => l,
            Err(e) => {
                if node_failed(&e) {
                    self.mark_down(host);
                }
                return Step::Next(e);
            }
        };
        let core = L::core(&mut lent);
        let r = match slice {
            // Racing on a blocking API: the statement's reads wait a slice
            // at a time; the lend above waited as usual.
            Some(slice) => Sliced { f: pin!(op.call(core, cql, params)), slice }.await,
            None => op.call(core, cql, params).await,
        };
        match r {
            Ok(v) => {
                self.mark_up(host);
                self.learn(core, cql);
                self.learn_tablet(core, cql);
                if core.schema_changed {
                    // The next statement may go to another node: wait
                    // until every node has the new schema.
                    core.schema_changed = false;
                    agree(core, topo, self.now_ms()).await;
                }
                Step::Done(Ok(v))
            }
            Err(e) if node_failed(&e) => {
                self.mark_down(host);
                if !resend || !op.again() {
                    return Step::Done(Err(e));
                }
                Step::Next(e)
            }
            Err(e) if try_next(&e) && op.again() => Step::Next(e),
            Err(e) => {
                self.learn(core, cql);
                Step::Done(Err(e))
            }
        }
    }

    /// A connection to the statement's best node, to read its rows as they
    /// come or to send a batch on.
    pub(crate) async fn conn_for<P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<L::Lent> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(Error::Closed);
        }
        self.maintain().await;
        let topo = self.topo();
        let plan = self.plan(&topo, cql, params);
        let mut last = None;
        for t in plan.as_slice() {
            let Some(host) = topo.hosts.get(t.host as usize) else { continue };
            match self.lend(host, t.shard).await {
                Ok(l) => return Ok(l),
                Err(e) => {
                    if node_failed(&e) {
                        self.mark_down(host);
                    }
                    last = Some(e);
                }
            }
        }
        Err(last.unwrap_or(Error::Closed))
    }

    pub(crate) fn nodes(&self) -> Vec<Node> {
        let now = self.now_ms();
        self.topo()
            .hosts
            .iter()
            .map(|h| Node {
                host: h.info.host.to_string(),
                port: h.info.port,
                datacenter: h.info.dc.to_string(),
                rack: h.info.rack.to_string(),
                host_id: Uuid(h.info.id),
                up: h.down_until.load(Ordering::Relaxed) <= now,
                shards: h.pools().and_then(|p| p.sharding).map(|s| s.shards),
            })
            .collect()
    }

    /// The nodes that hold the partition `cql`'s parameters name, by the
    /// session's routing; empty if it cannot tell.
    pub(crate) fn replicas<P: Params + ?Sized>(&self, cql: &str, params: &P) -> Vec<Node> {
        let topo = self.topo();
        let Some((route, token)) = self.token(&topo, cql, params) else { return Vec::new() };
        let all = self.nodes();
        topo.ring.replicas(&route.keyspace, token).iter().filter_map(|&h| all.get(h as usize).cloned()).collect()
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
        for h in &self.topo().hosts {
            h.close();
        }
        if let Some(mut c) = self.control.lock().unwrap_or_else(|e| e.into_inner()).take() {
            c.close_now();
        }
    }
}

impl<L: Lender> Drop for Shared<L> {
    fn drop(&mut self) {
        self.close();
    }
}

/// How long a schema change waits for the nodes to agree on it.
const AGREEMENT: Duration = Duration::from_secs(10);

/// Waits, up to ten seconds, until the nodes up report one schema version.
async fn agree<S: Connect, L>(core: &mut Core<S>, topo: &Topo<L>, now: u64) {
    let start = Instant::now();
    while start.elapsed() < AGREEMENT {
        let mut versions: Vec<[u8; 16]> = Vec::new();
        let r = core
            .for_each("SELECT schema_version FROM system.local WHERE key = 'local'", &(), |row| {
                versions.extend(row.get::<Option<Uuid>, _>(0)?.map(|u| u.0));
                Ok(())
            })
            .await;
        let r = match r {
            Ok(_) => {
                core.for_each("SELECT host_id, schema_version FROM system.peers", &(), |row| {
                    let id = row.get::<Option<Uuid>, _>(0)?.map(|u| u.0);
                    // A node the session takes to be down cannot agree.
                    let up =
                        topo.hosts.iter().any(|h| Some(h.info.id) == id && h.down_until.load(Ordering::Relaxed) <= now);
                    if up {
                        if let Some(v) = row.get::<Option<Uuid>, _>(1)? {
                            versions.push(v.0);
                        }
                    }
                    Ok(())
                })
                .await
            }
            Err(e) => Err(e),
        };
        versions.sort_unstable();
        versions.dedup();
        if r.is_err() || versions.len() <= 1 {
            return;
        }
        S::sleep(Duration::from_millis(200)).await;
    }
}

/// The address of the node the control connection reads: the first node,
/// which the last refresh put first.
fn core_addr<L>(topo: &Topo<L>) -> (String, u16) {
    topo.hosts.first().map_or((String::new(), 0), |h| (h.info.host.to_string(), h.info.port))
}

/// What a session runs on the connection it picks.
/// What one node made of a statement.
pub(crate) enum Step<T> {
    /// The statement's outcome.
    Done(Result<T>),
    /// The node failed it in a way the next may not.
    Next(Error),
}

/// A future whose blocking reads wait a slice at a time; see
/// [`dbio_core::stream::with_read_slice`].
struct Sliced<'s, F> {
    f: F,
    slice: &'s std::cell::Cell<Duration>,
}

impl<F: Future + Unpin> Future for Sliced<'_, F> {
    type Output = F::Output;
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<F::Output> {
        let slice = self.slice.get();
        dbio_core::stream::with_read_slice(slice, || std::pin::Pin::new(&mut self.f).poll(cx))
    }
}

pub(crate) trait Op<S> {
    type Out;
    fn call<P: Params + ?Sized>(
        &mut self,
        core: &mut Core<S>,
        cql: &str,
        params: &P,
    ) -> impl Future<Output = Result<Self::Out>>;
    /// Whether it may run again on another node after a failure.
    fn again(&self) -> bool {
        true
    }
    /// A second of it, to run on another node at the same time: for
    /// speculative execution. `None` for one that cannot be run twice.
    fn twin(&self) -> Option<Self>
    where
        Self: Sized,
    {
        None
    }
}

pub(crate) struct Execute;

impl<S: Connect> Op<S> for Execute {
    type Out = bool;
    async fn call<P: Params + ?Sized>(&mut self, core: &mut Core<S>, cql: &str, params: &P) -> Result<bool> {
        core.execute(cql, params).await
    }
    fn twin(&self) -> Option<Self> {
        Some(Execute)
    }
}

pub(crate) struct QueryOpt<R>(pub(crate) std::marker::PhantomData<R>);

impl<S: Connect, R: crate::row::FromRow> Op<S> for QueryOpt<R> {
    type Out = Option<R>;
    async fn call<P: Params + ?Sized>(&mut self, core: &mut Core<S>, cql: &str, params: &P) -> Result<Option<R>> {
        core.query_opt(cql, params).await
    }
    fn twin(&self) -> Option<Self> {
        Some(QueryOpt(std::marker::PhantomData))
    }
}

pub(crate) struct QueryAll<R>(pub(crate) std::marker::PhantomData<R>);

impl<S: Connect, R: crate::row::FromRow> Op<S> for QueryAll<R> {
    type Out = Vec<R>;
    async fn call<P: Params + ?Sized>(&mut self, core: &mut Core<S>, cql: &str, params: &P) -> Result<Vec<R>> {
        core.query_all(cql, params).await
    }
    fn twin(&self) -> Option<Self> {
        Some(QueryAll(std::marker::PhantomData))
    }
}

/// Calls `f` on each row; once a row has been given to `f` the statement
/// is not run again elsewhere, which would give it the rows again.
pub(crate) struct ForEach<F> {
    pub(crate) f: F,
    pub(crate) seen: bool,
}

impl<S: Connect, F: FnMut(&Row<'_>) -> Result<()>> Op<S> for ForEach<F> {
    type Out = u64;
    async fn call<P: Params + ?Sized>(&mut self, core: &mut Core<S>, cql: &str, params: &P) -> Result<u64> {
        let (f, seen) = (&mut self.f, &mut self.seen);
        core.for_each(cql, params, |row| {
            *seen = true;
            f(row)
        })
        .await
    }
    fn again(&self) -> bool {
        !self.seen
    }
}

/// Runs a statement traced, returning its trace's id.
pub(crate) struct Traced;

impl<S: Connect> Op<S> for Traced {
    type Out = Option<[u8; 16]>;
    async fn call<P: Params + ?Sized>(
        &mut self,
        core: &mut Core<S>,
        cql: &str,
        params: &P,
    ) -> Result<Option<[u8; 16]>> {
        let was = core.tracing;
        core.tracing = true;
        let r = core.execute(cql, params).await;
        let id = core.trace_id;
        core.tracing = was;
        r.map(|_| id)
    }
}

/// Reads a trace.
pub(crate) struct ReadTrace(pub(crate) Uuid);

impl<S: Connect> Op<S> for ReadTrace {
    type Out = crate::trace::Trace;
    async fn call<P: Params + ?Sized>(&mut self, core: &mut Core<S>, _: &str, _: &P) -> Result<crate::trace::Trace> {
        core.trace(self.0).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_kinds() {
        assert!(is_read("  select * from t"));
        assert!(is_read("SELECT 1"));
        assert!(!is_read("INSERT INTO t"));
        assert!(!is_read("sel"));
        assert!(is_lwt("INSERT INTO t (a) VALUES (1) IF NOT EXISTS"));
        assert!(is_lwt("UPDATE t SET a = 1 WHERE k = 1 if a = 0"));
        assert!(!is_lwt("SELECT ifnull FROM t"));
    }

    #[test]
    fn local_ports_name_their_shard() {
        let d = Door::new(None);
        for shards in [1u16, 2, 3, 7, 64, 1000] {
            for shard in 0..shards.min(20) {
                for _ in 0..50 {
                    let p = d.local_port(shard, shards).unwrap();
                    assert!(u32::from(p) >= LOCAL_PORTS.0);
                    assert_eq!(p % shards, shard);
                }
            }
            assert_eq!(d.local_port(shards, shards), None);
        }
        // More shards than ports in the range: none fits.
        assert_eq!(d.local_port(0, u16::MAX), None);
    }

    /// Against SCYLLA_URL: a connection for each shard lands on it through
    /// the shard-aware port the first time.
    #[test]
    fn shard_aware_port() {
        let Some(u) = std::env::var("SCYLLA_URL").ok().filter(|u| !u.is_empty()) else { return };
        let config: Config = u.parse().unwrap();
        let probe = dbio_core::transport::block_on(Core::<dbio_core::stream::Stream>::connect_config(&config)).unwrap();
        let Some(port) = ShardPort::of(&probe) else { panic!("no shard-aware port") };
        assert!(port.shards > 1, "run ScyllaDB with --smp 2 or more");
        drop(probe);
        let door = Door::new(Some(port));
        let mut held = Vec::new();
        for _ in 0..2 {
            for shard in 0..port.shards {
                let c = dbio_core::transport::block_on(open_on_shard::<dbio_core::stream::Stream>(
                    &config,
                    Some(shard),
                    &door,
                ))
                .unwrap();
                assert_eq!(c.shard.map(|s| s.0), Some(shard));
                held.push(c);
            }
        }
        // Without socket2 the blocking transport cannot bind first, and
        // the normal port served.
        assert_eq!(door.shut.load(Ordering::Relaxed), !cfg!(feature = "socket2"));
        #[cfg(feature = "kinetio")]
        kinetio::block_on(async {
            let door = Door::new(Some(port));
            for shard in 0..port.shards {
                let c = open_on_shard::<dbio_core::kinetio::KStream>(&config, Some(shard), &door).await.unwrap();
                assert_eq!(c.shard.map(|s| s.0), Some(shard));
            }
            assert!(!door.shut.load(Ordering::Relaxed));
        });
    }
}
