//! Redis Cluster: keys hashed to 16,384 slots, each served by one master.
//!
//! The client learns which node serves which slot from `CLUSTER SLOTS`,
//! sends each command to the node of its key's slot, follows the `MOVED`
//! and `ASK` redirections a resharding or a failover brings, and asks for
//! the map again after one. A connection to a node is opened the first time
//! a command goes there, and kept.
//!
//! With [`replica_reads`](crate::Config::replica_reads), a read-only
//! command goes to a replica of its slot instead, in turn. A pipeline over
//! the cluster splits its commands by node: one write to each node, all
//! sent before any reply is read, the replies put back in order.

use crate::config::{Config, Host};
use crate::conn::{BIG_SLOTS, Core, Login, error_of};
use crate::error::{Error, Result};
use crate::resp::{self, Args, BIG_ARG, BIG_HEAD, Encoder, Reply};
use dbio_core::connect::Connect;
use std::time::Duration;

/// The slots of a cluster.
pub(crate) const SLOTS: usize = 16384;
/// No node known for a slot.
const NONE: u16 = u16::MAX;
/// How many times a command is sent before its error is returned: the
/// redirections and waits of a failover or a resharding fit in this.
const MAX_TRIES: u32 = 8;
/// The most nodes a cluster is taken to have.
const MAX_NODES: usize = 1024;

/// A connection to one node, as a front end holds it.
pub(crate) trait NodeConn: Sized {
    /// The socket.
    type S: Connect;
    /// The protocol core.
    fn core(&mut self) -> &mut Core<Self::S>;
    /// Wraps a core.
    fn wrap(core: Core<Self::S>) -> Self;
}

pub(crate) struct Node<N> {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) conn: Option<N>,
    /// Whether the last map gave it slots.
    pub(crate) master: bool,
    /// Whether the last map named it a replica: its connection is opened
    /// with `READONLY`.
    pub(crate) replica: bool,
    /// A master's replicas, as nodes.
    pub(crate) replicas: Vec<usize>,
}

pub(crate) struct ClusterCore<N> {
    config: Config,
    pub(crate) nodes: Vec<Node<N>>,
    /// The node of each slot.
    slots: Vec<u16>,
    /// The map is to be asked for again before the next command.
    stale: bool,
    /// Where a command is encoded to find its key; it then becomes the
    /// node connection's write buffer.
    scratch: Vec<u8>,
    /// The next replica to read from, in turn.
    turn: usize,
    /// A pipeline's commands and replies, kept between pipelines.
    pub(crate) batch: Batch,
}

/// One command of a cluster pipeline: where it lies in `Batch::cmds`, its
/// argument count, its slot and whether it only reads.
#[derive(Clone, Copy)]
pub(crate) struct Queued {
    start: usize,
    /// Where its arguments start, past the count's line.
    body: usize,
    end: usize,
    args: usize,
    slot: u16,
    read_only: bool,
    node: usize,
    /// Written to its node.
    sent: bool,
    /// To be run again alone: redirected, or its replica failed.
    again: bool,
}

/// The most a pipeline's buffers keep between pipelines.
const BATCH_KEEP: usize = 1 << 20;

/// A cluster pipeline: commands encoded one after another, then their
/// replies copied out of each node's buffer, in the order queued.
#[derive(Default)]
pub(crate) struct Batch {
    cmds: Vec<u8>,
    queued: Vec<Queued>,
    /// The distinct nodes, in the order first written to.
    order: Vec<usize>,
    out: Vec<u8>,
    spans: Vec<(usize, usize)>,
    /// Commands that got no reply, and why.
    errs: Vec<(usize, Error)>,
}

/// A command already encoded, sent again as it is.
struct Raw<'a> {
    args: usize,
    /// The arguments, after the count's line.
    body: &'a [u8],
}

impl Args for Raw<'_> {
    fn count(&self) -> usize {
        self.args
    }
    fn write_to<'a>(&'a self, e: &mut Encoder<'a, '_>) {
        e.buf.extend_from_slice(self.body);
    }
}

/// The commands that only read, which a replica may serve.
const READ_ONLY: [&str; 77] = [
    "BITCOUNT",
    "BITFIELD_RO",
    "BITPOS",
    "DUMP",
    "EVALSHA_RO",
    "EVAL_RO",
    "EXISTS",
    "EXPIRETIME",
    "FCALL_RO",
    "GEODIST",
    "GEOHASH",
    "GEOPOS",
    "GEORADIUSBYMEMBER_RO",
    "GEORADIUS_RO",
    "GEOSEARCH",
    "GET",
    "GETBIT",
    "GETRANGE",
    "HEXISTS",
    "HGET",
    "HGETALL",
    "HKEYS",
    "HLEN",
    "HMGET",
    "HRANDFIELD",
    "HSCAN",
    "HSTRLEN",
    "HVALS",
    "JSON.ARRINDEX",
    "JSON.ARRLEN",
    "JSON.GET",
    "JSON.MGET",
    "JSON.OBJKEYS",
    "JSON.OBJLEN",
    "JSON.STRLEN",
    "JSON.TYPE",
    "LCS",
    "LINDEX",
    "LLEN",
    "LPOS",
    "LRANGE",
    "MGET",
    "PEXPIRETIME",
    "PFCOUNT",
    "PTTL",
    "SCARD",
    "SDIFF",
    "SINTER",
    "SINTERCARD",
    "SISMEMBER",
    "SMEMBERS",
    "SMISMEMBER",
    "SORT_RO",
    "SRANDMEMBER",
    "SSCAN",
    "STRLEN",
    "SUBSTR",
    "SUNION",
    "TTL",
    "TYPE",
    "XLEN",
    "XRANGE",
    "XREVRANGE",
    "ZCARD",
    "ZCOUNT",
    "ZDIFF",
    "ZINTER",
    "ZINTERCARD",
    "ZLEXCOUNT",
    "ZMSCORE",
    "ZRANDMEMBER",
    "ZRANGE",
    "ZRANGEBYLEX",
    "ZRANGEBYSCORE",
    "ZRANK",
    "ZREVRANGE",
    "ZSCORE",
];

/// CRC16-CCITT (XMODEM), the hash of Redis Cluster's slots. Built at
/// compile time, where an index out of bounds fails the build rather than
/// a run: the one indexing the crate allows.
#[allow(clippy::indexing_slicing)]
const CRC16: [u16; 256] = {
    let mut t = [0u16; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = (i as u16) << 8;
        let mut k = 0;
        while k < 8 {
            c = if c & 0x8000 != 0 { (c << 1) ^ 0x1021 } else { c << 1 };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

fn crc16(b: &[u8]) -> u16 {
    let mut c = 0u16;
    for &x in b {
        let i = ((c >> 8) as u8 ^ x) as usize;
        c = (c << 8) ^ CRC16.get(i).copied().unwrap_or(0);
    }
    c
}

/// The slot of a key: the part in its first `{...}` if that is not empty,
/// so `{user1}.name` and `{user1}.mail` share one.
pub fn slot_of(key: &[u8]) -> u16 {
    let k = match key.iter().position(|&c| c == b'{') {
        Some(open) => {
            let rest = key.get(open + 1..).unwrap_or_default();
            match rest.iter().position(|&c| c == b'}') {
                Some(close) if close > 0 => rest.get(..close).unwrap_or(key),
                _ => key,
            }
        }
        None => key,
    };
    crc16(k) % SLOTS as u16
}

/// The arguments of an encoded command, from its RESP: each as its bytes,
/// or `None` for one sent from where it lies, too big to be a key.
pub(crate) struct Encoded<'b> {
    pub(crate) buf: &'b [u8],
    pub(crate) big: &'b [(usize, &'b [u8])],
}

impl<'b> Encoded<'b> {
    /// Argument `i`.
    pub(crate) fn arg(&self, i: usize) -> Option<&'b [u8]> {
        let (s, e) = self.arg_range(i)?;
        self.buf.get(s..e)
    }

    /// Where argument `i` lies in the buffer.
    pub(crate) fn arg_range(&self, i: usize) -> Option<(usize, usize)> {
        let b = self.buf;
        let line = |at: usize| -> Option<(usize, usize)> {
            let end = at + b.get(at..)?.iter().position(|&c| c == b'\r')?;
            let n = std::str::from_utf8(b.get(at + 1..end)?).ok()?.parse::<usize>().ok()?;
            Some((n, end + 2))
        };
        let (count, mut at) = line(0)?;
        if i >= count {
            return None;
        }
        for k in 0..=i {
            let (n, data) = line(at)?;
            let held = if n >= BIG_ARG && self.big.iter().any(|&(p, _)| p == data + BIG_HEAD) { BIG_HEAD } else { n };
            if k == i {
                return (held == n && data + n <= b.len()).then_some((data, data + n));
            }
            at = data + held + 2;
        }
        None
    }

    fn count(&self) -> usize {
        let b = self.buf;
        b.iter()
            .position(|&c| c == b'\r')
            .and_then(|e| std::str::from_utf8(b.get(1..e)?).ok()?.parse().ok())
            .unwrap_or(0)
    }

    /// The command's slot, if it has a key, and whether it only reads.
    pub(crate) fn route(&self) -> Result<(Option<u16>, bool)> {
        let slot = match self.key_index() {
            Some(i) => match self.arg(i) {
                Some(key) => Some(slot_of(key)),
                None => return Err(Error::Usage("a key of 64 KiB or more cannot be routed in a cluster")),
            },
            None => None,
        };
        let read_only = slot.is_some()
            && self.arg(0).is_some_and(|name| READ_ONLY.iter().any(|c| name.eq_ignore_ascii_case(c.as_bytes())));
        Ok((slot, read_only))
    }

    /// Which argument is the command's first key, if it has one.
    pub(crate) fn key_index(&self) -> Option<usize> {
        let name = self.arg(0)?;
        let is = |n: &str| name.eq_ignore_ascii_case(n.as_bytes());
        let num = |i: usize| self.arg(i).and_then(|b| std::str::from_utf8(b).ok()?.parse::<usize>().ok());
        let n = self.count();
        const KEYLESS: [&str; 44] = [
            "PING",
            "ECHO",
            "INFO",
            "TIME",
            "DBSIZE",
            "CLUSTER",
            "CONFIG",
            "CLIENT",
            "COMMAND",
            "SCRIPT",
            "FUNCTION",
            "ACL",
            "PUBLISH",
            "PUBSUB",
            "RANDOMKEY",
            "SCAN",
            "KEYS",
            "FLUSHALL",
            "FLUSHDB",
            "LASTSAVE",
            "SAVE",
            "BGSAVE",
            "BGREWRITEAOF",
            "WAIT",
            "WAITAOF",
            "READONLY",
            "READWRITE",
            "MULTI",
            "EXEC",
            "DISCARD",
            "UNWATCH",
            "HELLO",
            "AUTH",
            "SELECT",
            "QUIT",
            "LATENCY",
            "SLOWLOG",
            "MODULE",
            "SWAPDB",
            "ROLE",
            "MONITOR",
            "DEBUG",
            "SHUTDOWN",
            "MIGRATE",
        ];
        if KEYLESS.iter().any(|k| is(k)) {
            return None;
        }
        let at = if ["EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO"].iter().any(|k| is(k)) {
            if num(2)? == 0 {
                return None;
            }
            3
        } else if is("XREAD") || is("XREADGROUP") {
            (1..n).find(|&i| self.arg(i).is_some_and(|a| a.eq_ignore_ascii_case(b"STREAMS")))? + 1
        } else if ["ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD", "SINTERCARD", "LMPOP", "ZMPOP"].iter().any(|k| is(k)) {
            2
        } else if is("BLMPOP") || is("BZMPOP") {
            3
        } else if ["OBJECT", "MEMORY", "XINFO", "XGROUP", "BITOP"].iter().any(|k| is(k)) {
            2
        } else {
            1
        };
        (at < n).then_some(at)
    }
}

/// The node an error redirects to: `MOVED 3999 10.0.0.2:6381`.
fn redirect(message: &str) -> Option<(u16, String, u16)> {
    let mut parts = message.split_whitespace();
    let slot = parts.next()?.parse::<u16>().ok().filter(|&s| (s as usize) < SLOTS)?;
    let addr = parts.next()?;
    let (host, port) = addr.rsplit_once(':')?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    Some((slot, host.to_string(), port.parse().ok()?))
}

impl<N: NodeConn> ClusterCore<N> {
    /// Connects to the first seed that answers and learns the map.
    pub(crate) async fn connect(config: &Config) -> Result<Self> {
        if config.sentinel.is_some() {
            return Err(Error::Config("a cluster is found by its nodes, not by sentinels"));
        }
        let mut config = config.clone();
        // A cluster has database 0 alone.
        config.db = 0;
        let seeds = config.tcp_hosts();
        if seeds.is_empty() {
            return Err(Error::Config("a cluster needs a TCP host"));
        }
        let nodes = seeds
            .into_iter()
            .map(|(host, port)| Node { host, port, conn: None, master: false, replica: false, replicas: Vec::new() })
            .collect();
        let mut c = ClusterCore {
            config,
            nodes,
            slots: vec![NONE; SLOTS],
            stale: true,
            scratch: Vec::new(),
            turn: 0,
            batch: Batch::default(),
        };
        c.refresh().await?;
        Ok(c)
    }

    /// The node at `host:port`, added if new.
    fn node_index(&mut self, host: &str, port: u16) -> Result<usize> {
        if let Some(i) = self.nodes.iter().position(|n| n.port == port && n.host == host) {
            return Ok(i);
        }
        if self.nodes.len() >= MAX_NODES {
            return Err(Error::Protocol("a cluster of more nodes than the driver takes"));
        }
        self.nodes.push(Node {
            host: host.to_string(),
            port,
            conn: None,
            master: false,
            replica: false,
            replicas: Vec::new(),
        });
        Ok(self.nodes.len() - 1)
    }

    /// Node `i`'s connection, opened if it has none or a closed one.
    pub(crate) async fn conn(&mut self, i: usize) -> Result<&mut N> {
        let Some(node) = self.nodes.get_mut(i) else { return Err(Error::Closed) };
        if node.conn.as_mut().is_none_or(|c| c.core().is_closed()) {
            node.conn = None;
            let host = Host::Tcp(node.host.clone(), node.port);
            let mut core = Core::<N::S>::connect_at(&self.config, &host, Login::of(&self.config)).await?;
            if node.replica {
                // A replica serves reads of its master's slots only after this.
                core.command(&("READONLY",)).await?;
            }
            node.conn = Some(N::wrap(core));
        }
        node.conn.as_mut().ok_or(Error::Closed)
    }

    /// Asks a node for the slot map: the masters first, then any node.
    pub(crate) async fn refresh(&mut self) -> Result<()> {
        let mut order: Vec<usize> = (0..self.nodes.len()).collect();
        order.sort_by_key(|&i| self.nodes.get(i).map_or(2, |n| u8::from(!n.master) + u8::from(n.conn.is_none())));
        let mut last = Error::Config("no cluster node answered");
        for i in order {
            let ranges = match self.ask_slots(i).await {
                Ok(r) => r,
                Err(e) => {
                    if let Some(n) = self.nodes.get_mut(i) {
                        n.conn = None;
                    }
                    last = e;
                    continue;
                }
            };
            if ranges.is_empty() {
                last = Error::Config("the node serves no slots: is it in a cluster?");
                continue;
            }
            self.slots.iter_mut().for_each(|s| *s = NONE);
            for n in &mut self.nodes {
                n.master = false;
                n.replicas.clear();
            }
            let mut replica_of: Vec<(usize, usize)> = Vec::new();
            for (from, to, host, port, replicas) in ranges {
                let k = self.node_index(&host, port)?;
                if let Some(n) = self.nodes.get_mut(k) {
                    n.master = true;
                }
                for s in self.slots.get_mut(from as usize..=to as usize).unwrap_or_default() {
                    *s = k as u16;
                }
                for (h, p) in replicas {
                    let r = self.node_index(&h, p)?;
                    if !replica_of.contains(&(k, r)) {
                        replica_of.push((k, r));
                    }
                }
            }
            for (k, n) in self.nodes.iter_mut().enumerate() {
                let replica = !n.master && replica_of.iter().any(|&(_, r)| r == k);
                if replica != n.replica {
                    // A node that changed role: its connection was opened
                    // for the other (with or without READONLY).
                    n.conn = None;
                    n.replica = replica;
                }
            }
            for (m, r) in replica_of {
                if self.nodes.get(r).is_some_and(|n| n.replica) {
                    if let Some(n) = self.nodes.get_mut(m) {
                        n.replicas.push(r);
                    }
                }
            }
            self.stale = false;
            return Ok(());
        }
        Err(last)
    }

    /// `CLUSTER SLOTS` on node `i`: each range of slots, its master and
    /// its replicas.
    #[allow(clippy::type_complexity)]
    async fn ask_slots(&mut self, i: usize) -> Result<Vec<(u16, u16, String, u16, Vec<(String, u16)>)>> {
        let asked = self.nodes.get(i).map(|n| n.host.clone()).unwrap_or_default();
        let conn = self.conn(i).await?;
        let core = conn.core();
        let (s, e) = core.command(&("CLUSTER", "SLOTS")).await?;
        let r = Reply::new(core.io.body(s, e));
        let mut out = Vec::with_capacity(r.len());
        for range in r.iter() {
            let from = range.get(0).and_then(|v| v.as_i64());
            let to = range.get(1).and_then(|v| v.as_i64());
            let master = range.get(2);
            let (Some(from), Some(to), Some(master)) = (from, to, master) else {
                return Err(Error::Protocol("a CLUSTER SLOTS range of another shape"));
            };
            if !(0..SLOTS as i64).contains(&from) || !(from..SLOTS as i64).contains(&to) {
                return Err(Error::Protocol("a CLUSTER SLOTS range outside the slots"));
            }
            let host = master.get(0).and_then(|h| h.as_str()).unwrap_or_default();
            let port = master.get(1).and_then(|p| p.as_i64()).and_then(|p| u16::try_from(p).ok());
            let Some(port) = port.filter(|&p| p != 0) else {
                return Err(Error::Protocol("a CLUSTER SLOTS node without a port"));
            };
            // An empty or unknown address is the node asked.
            let host = if host.is_empty() || host == "?" { asked.clone() } else { host.to_string() };
            let mut replicas = Vec::new();
            for rep in range.iter().skip(3) {
                let h = rep.get(0).and_then(|h| h.as_str()).unwrap_or_default();
                let p = rep.get(1).and_then(|p| p.as_i64()).and_then(|p| u16::try_from(p).ok()).unwrap_or(0);
                // One whose address is unknown is not read from.
                if !h.is_empty() && h != "?" && p != 0 && replicas.len() < 16 {
                    replicas.push((h.to_string(), p));
                }
            }
            out.push((from as u16, to as u16, host, port, replicas));
        }
        Ok(out)
    }

    /// The node of `slot`, or any master for none, the map asked for again
    /// if it is stale or has no node for it.
    async fn target(&mut self, slot: Option<u16>) -> Result<usize> {
        if self.stale {
            // An old map still routes most commands right.
            let _ = self.refresh().await;
        }
        let pick = |c: &Self| match slot {
            Some(s) => c.slots.get(s as usize).copied().filter(|&n| n != NONE).map(usize::from),
            None => c
                .nodes
                .iter()
                .position(|n| n.master && n.conn.is_some())
                .or_else(|| c.nodes.iter().position(|n| n.master)),
        };
        if let Some(i) = pick(self) {
            return Ok(i);
        }
        self.refresh().await?;
        pick(self).ok_or(Error::Config("no node serves the key's slot: the cluster is down"))
    }

    /// Encodes `args` into the scratch buffer and finds its slot, and
    /// whether a replica may serve it.
    fn encode<'a, A: Args + ?Sized>(
        &mut self,
        args: &'a A,
        big: &mut [(usize, &'a [u8])],
    ) -> Result<(usize, Option<u16>, bool)> {
        self.scratch.clear();
        let nbig = resp::encode(&mut self.scratch, big, args)?;
        let e = Encoded { buf: &self.scratch, big: big.get(..nbig).unwrap_or_default() };
        let (slot, read_only) = e.route()?;
        Ok((nbig, slot, read_only && self.config.replica_reads))
    }

    /// One of `master`'s replicas, in turn, or `master` if it has none.
    fn replica_for(&mut self, master: usize) -> usize {
        self.turn = self.turn.wrapping_add(1);
        let turn = self.turn;
        self.nodes.get(master).and_then(|n| n.replicas.get(turn % n.replicas.len().max(1)).copied()).unwrap_or(master)
    }

    /// Runs a command on the node of its key, following redirections:
    /// that node and the reply's place in its buffer.
    pub(crate) async fn run<A: Args + ?Sized>(&mut self, args: &A) -> Result<(usize, usize, usize)> {
        let mut big: [(usize, &[u8]); BIG_SLOTS] = [(0, &[]); BIG_SLOTS];
        let (mut nbig, slot, read_only) = self.encode(args, &mut big)?;
        // Whether the scratch buffer holds the command, which sending it
        // takes away.
        let mut fresh = true;
        let mut master = self.target(slot).await?;
        let mut node = if read_only { self.replica_for(master) } else { master };
        let mut asking = false;
        let mut last = Error::Closed;
        for attempt in 0..MAX_TRIES {
            if !fresh && !asking {
                nbig = self.encode(args, &mut big)?.0;
                fresh = true;
            }
            let mut buf = std::mem::take(&mut self.scratch);
            let conn = match self.conn(node).await {
                Ok(c) => c,
                Err(_) if node != master => {
                    // A replica that cannot be reached: its master serves.
                    self.scratch = buf;
                    node = master;
                    continue;
                }
                Err(e) if e.is_fatal() => {
                    self.scratch = buf;
                    // A node gone: a failover may be under way. Nothing
                    // was sent, so trying again is safe.
                    last = e;
                    self.stale = true;
                    N::S::sleep(Duration::from_millis(50 << attempt.min(4))).await;
                    master = self.target(slot).await?;
                    node = master;
                    asking = false;
                    continue;
                }
                Err(e) => {
                    self.scratch = buf;
                    return Err(e);
                }
            };
            let core = conn.core();
            let r = if asking {
                core.command_asking(args).await
            } else {
                fresh = false;
                core.command_encoded(&mut buf, big.get(..nbig).unwrap_or_default()).await
            };
            self.scratch = buf;
            let err = match r {
                Ok((s, e)) => return Ok((node, s, e)),
                Err(e) => e,
            };
            if err.is_fatal() {
                if let Some(n) = self.nodes.get_mut(node) {
                    n.conn = None;
                }
                if node != master && !asking {
                    // A read on a replica that failed: the master serves,
                    // as reading twice is harmless.
                    node = master;
                    last = err;
                    continue;
                }
                // The command may have run: it is not sent again.
                self.stale = true;
                return Err(err);
            }
            let (kind, message) = match err.as_server() {
                Some(s) => (s.kind.as_str(), s.message.as_str()),
                None => return Err(err),
            };
            match kind {
                "MOVED" | "ASK" => {
                    let Some((s, host, port)) = redirect(message) else { return Err(err) };
                    let k = self.node_index(&host, port)?;
                    asking = kind == "ASK";
                    master = k;
                    if !asking {
                        // The slot has a new master; the rest of the map
                        // has likely changed too.
                        if let Some(x) = self.slots.get_mut(s as usize) {
                            *x = k as u16;
                        }
                        self.stale = true;
                    }
                    node = k;
                }
                "TRYAGAIN" | "CLUSTERDOWN" | "LOADING" | "MASTERDOWN" => {
                    N::S::sleep(Duration::from_millis(50 << attempt.min(4))).await;
                    if kind != "TRYAGAIN" {
                        self.stale = true;
                        master = self.target(slot).await?;
                        node = master;
                    }
                    asking = false;
                }
                _ => return Err(err),
            }
            last = err;
        }
        Err(last)
    }

    // ---- pipelines over the cluster ---------------------------------------------

    /// Starts a pipeline: forgets the last one, and lets go of what a large
    /// one grew.
    pub(crate) fn batch_start(&mut self) {
        let b = &mut self.batch;
        for v in [&mut b.cmds, &mut b.out] {
            v.clear();
            if v.capacity() > BATCH_KEEP {
                v.shrink_to(BATCH_KEEP);
            }
        }
        b.queued.clear();
        b.order.clear();
        b.spans.clear();
        b.errs.clear();
    }

    /// Queues a command, its arguments copied.
    pub(crate) fn batch_push<A: Args + ?Sized>(&mut self, args: &A) -> Result<()> {
        let replica_reads = self.config.replica_reads;
        let b = &mut self.batch;
        let start = b.cmds.len();
        let r = resp::encode(&mut b.cmds, &mut [], args).and_then(|_| {
            let buf = b.cmds.get(start..).unwrap_or_default();
            let e = Encoded { buf, big: &[] };
            let (slot, read_only) = e.route()?;
            let body = start + buf.iter().position(|&c| c == b'\n').map_or(0, |i| i + 1);
            Ok(Queued {
                start,
                body,
                end: b.cmds.len(),
                args: e.count(),
                slot: slot.unwrap_or(NONE),
                read_only: read_only && replica_reads,
                node: 0,
                sent: false,
                again: false,
            })
        });
        match r {
            Ok(q) => {
                b.queued.push(q);
                Ok(())
            }
            Err(e) => {
                b.cmds.truncate(start);
                Err(e)
            }
        }
    }

    /// Sends the queued commands: one write to each node, all before any
    /// reply is read, then the replies, copied out in the order queued.
    /// A command redirected, or read from a replica that failed, is run
    /// again alone. An error that ends a node's connection is that node's
    /// commands' error; the others' replies stand.
    pub(crate) async fn batch_send(&mut self) -> Result<()> {
        let n = self.batch.queued.len();
        self.batch.spans.clear();
        self.batch.spans.resize(n, (0, 0));
        for i in 0..n {
            let Some(q) = self.batch.queued.get(i).copied() else { break };
            let master = self.target((q.slot != NONE).then_some(q.slot)).await?;
            let node = if q.read_only { self.replica_for(master) } else { master };
            if let Some(q) = self.batch.queued.get_mut(i) {
                q.node = node;
            }
            if !self.batch.order.contains(&node) {
                self.batch.order.push(node);
            }
        }
        // Every node's write.
        let mut k = 0;
        while let Some(node) = self.batch.order.get(k).copied() {
            k += 1;
            if let Err(e) = self.batch_write(node).await {
                self.batch_fail(node, e);
            }
        }
        // Every node's replies.
        let mut k = 0;
        while let Some(node) = self.batch.order.get(k).copied() {
            k += 1;
            if let Err(e) = self.batch_read(node).await {
                if let Some(nd) = self.nodes.get_mut(node) {
                    nd.conn = None;
                }
                self.stale = true;
                self.batch_fail(node, e);
            }
        }
        // Those to run again, alone.
        for i in 0..n {
            let Some(q) = self.batch.queued.get(i).copied() else { break };
            if !q.again {
                continue;
            }
            let cmds = std::mem::take(&mut self.batch.cmds);
            let raw = Raw { args: q.args, body: cmds.get(q.body..q.end).unwrap_or_default() };
            let r = self.run(&raw).await;
            self.batch.cmds = cmds;
            match r {
                Ok((node, s, e)) => {
                    let body = match self.nodes.get_mut(node).and_then(|nd| nd.conn.as_mut()) {
                        Some(c) => c.core().io.body(s, e),
                        None => &[],
                    };
                    let b = &mut self.batch;
                    let from = b.out.len();
                    b.out.extend_from_slice(body);
                    if let Some(sp) = b.spans.get_mut(i) {
                        *sp = (from, b.out.len());
                    }
                }
                Err(e) => self.batch.errs.push((i, e)),
            }
        }
        Ok(())
    }

    /// Writes node `node`'s commands not yet sent, in one write.
    async fn batch_write(&mut self, node: usize) -> Result<()> {
        self.conn(node).await?;
        let ClusterCore { nodes, batch, .. } = self;
        let Some(conn) = nodes.get_mut(node).and_then(|n| n.conn.as_mut()) else { return Err(Error::Closed) };
        let core = conn.core();
        core.check().await?;
        let mut sent = 0;
        for q in batch.queued.iter_mut().filter(|q| q.node == node && !q.sent && !q.again) {
            core.io.wbuf.extend_from_slice(batch.cmds.get(q.start..q.end).unwrap_or_default());
            q.sent = true;
            sent += 1;
        }
        if sent == 0 {
            return Ok(());
        }
        let w = core.io.flush().await;
        w.map_err(|e| core.fatal(e))?;
        // Dropped while another node is written to or read, this one has
        // replies on their way that its next command must not take for its own.
        core.owed += sent;
        Ok(())
    }

    /// Reads node `node`'s replies, in the order its commands went out.
    async fn batch_read(&mut self, node: usize) -> Result<()> {
        let ClusterCore { nodes, batch, .. } = self;
        let Some(conn) = nodes.get_mut(node).and_then(|n| n.conn.as_mut()) else { return Ok(()) };
        let core = conn.core();
        for (i, q) in batch.queued.iter_mut().enumerate() {
            if q.node != node || !q.sent || q.again {
                continue;
            }
            // Read once only, should the node come up twice.
            q.sent = false;
            q.node = usize::MAX;
            let (s, e) = core.read().await?;
            core.owed = core.owed.saturating_sub(1);
            let body = core.io.body(s, e);
            if let Some(Error::Server(err)) = error_of(body) {
                if matches!(err.kind.as_str(), "MOVED" | "ASK" | "TRYAGAIN" | "CLUSTERDOWN" | "LOADING" | "MASTERDOWN")
                {
                    q.again = true;
                    continue;
                }
            }
            let from = batch.out.len();
            batch.out.extend_from_slice(body);
            if let Some(sp) = batch.spans.get_mut(i) {
                *sp = (from, batch.out.len());
            }
        }
        Ok(())
    }

    /// Node `node` failed: its reads from a replica are run again alone;
    /// its other commands fail with `e`, or with `Closed` after the first.
    fn batch_fail(&mut self, node: usize, e: Error) {
        let replica = self.nodes.get(node).is_some_and(|n| n.replica);
        let mut e = Some(e);
        let b = &mut self.batch;
        for (i, q) in b.queued.iter_mut().enumerate() {
            if q.node != node || q.again {
                continue;
            }
            q.node = usize::MAX;
            q.sent = false;
            if replica && q.read_only {
                q.again = true;
            } else {
                b.errs.push((i, e.take().unwrap_or(Error::Closed)));
            }
        }
    }

    /// Reply `i` of the last pipeline sent.
    pub(crate) fn batch_reply(&mut self, i: usize) -> Result<Reply<'_>> {
        let b = &mut self.batch;
        if let Some(k) = b.errs.iter().position(|&(j, _)| j == i) {
            return Err(b.errs.swap_remove(k).1);
        }
        let (s, e) = b.spans.get(i).copied().ok_or(Error::Usage("every reply was read already"))?;
        let body = b.out.get(s..e).unwrap_or_default();
        match error_of(body) {
            Some(err) => Err(err),
            None if s == e => Err(Error::Closed),
            None => Ok(Reply::new(body)),
        }
    }

    /// How many commands the last pipeline sent.
    pub(crate) fn batch_len(&self) -> usize {
        self.batch.spans.len()
    }

    /// How many commands are queued.
    pub(crate) fn batch_queued(&self) -> usize {
        self.batch.queued.len()
    }

    /// The node of `key`'s slot.
    pub(crate) async fn node_of_key(&mut self, key: &[u8]) -> Result<usize> {
        self.target(Some(slot_of(key))).await
    }

    /// The masters, as the last map gave them.
    pub(crate) fn masters(&self) -> Vec<(String, u16)> {
        self.nodes.iter().filter(|n| n.master).map(|n| (n.host.clone(), n.port)).collect()
    }

    /// The reply of `run`, by its place.
    pub(crate) fn reply(&mut self, node: usize, s: usize, e: usize) -> Reply<'_> {
        match self.nodes.get_mut(node).and_then(|n| n.conn.as_mut()) {
            Some(c) => Reply::new(c.core().io.body(s, e)),
            None => Reply::new(&[]),
        }
    }

    pub(crate) fn close(&mut self) {
        for n in &mut self.nodes {
            if let Some(c) = n.conn.as_mut() {
                c.core().close_now();
            }
            n.conn = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots() {
        // From the cluster specification and redis-cli's CLUSTER KEYSLOT.
        assert_eq!(crc16(b"123456789"), 0x31c3);
        assert_eq!(slot_of(b"foo"), 12182);
        assert_eq!(slot_of(b"{user1000}.following"), slot_of(b"user1000"));
        assert_eq!(slot_of(b"foo{}{bar}"), slot_of(b"foo{}{bar}"));
        assert_ne!(slot_of(b"foo{}{bar}"), slot_of(b"bar"));
        assert_eq!(slot_of(b"foo{{bar}}zap"), slot_of(b"{bar"));
        assert_eq!(slot_of(b"foo{bar}{zap}"), slot_of(b"bar"));
        assert_eq!(slot_of(b""), 0);
    }

    fn key<A: Args + ?Sized>(args: &A) -> Option<Vec<u8>> {
        let mut buf = Vec::new();
        let mut big = [(0, &b""[..]); 4];
        let n = resp::encode(&mut buf, &mut big, args).unwrap();
        let e = Encoded { buf: &buf, big: &big[..n] };
        e.key_index().map(|i| e.arg(i).unwrap_or(b"<big>").to_vec())
    }

    #[test]
    fn keys() {
        assert_eq!(key(&("GET", "k")), Some(b"k".to_vec()));
        assert_eq!(key(&("set", "k2", "v")), Some(b"k2".to_vec()));
        assert_eq!(key(&("PING",)), None);
        assert_eq!(key(&("INFO", "server")), None);
        assert_eq!(key(&("EVAL", "return 1", 0)), None);
        assert_eq!(key(&("EVALSHA", "abc", 2, "a", "b", "x")), Some(b"a".to_vec()));
        assert_eq!(key(&("XREAD", "COUNT", 2, "streams", "s1", "s2", "0", "0")), Some(b"s1".to_vec()));
        assert_eq!(key(&("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")), Some(b"s".to_vec()));
        assert_eq!(key(&("ZUNION", 2, "z1", "z2")), Some(b"z1".to_vec()));
        assert_eq!(key(&("BLMPOP", 1, 1, "l", "LEFT")), Some(b"l".to_vec()));
        assert_eq!(key(&("OBJECT", "ENCODING", "o")), Some(b"o".to_vec()));
        assert_eq!(key(&("BITOP", "AND", "d", "a")), Some(b"d".to_vec()));
        assert_eq!(key(&("TYPE",)), None);
        // A key after a large argument is still found.
        let v = vec![b'x'; 100_000];
        assert_eq!(key(&("EVAL", &v[..], 1, "after")), Some(b"after".to_vec()));
        let k = vec![b'k'; 100_000];
        assert_eq!(key(&("GET", &k[..])), Some(b"<big>".to_vec()));
        assert_eq!(redirect("3999 127.0.0.1:6381"), Some((3999, "127.0.0.1".into(), 6381)));
        assert_eq!(redirect("12 [::1]:7000"), Some((12, "::1".into(), 7000)));
        assert_eq!(redirect("99999 h:1"), None);
        assert_eq!(redirect("1"), None);
    }
}
