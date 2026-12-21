//! Connection settings and their parsing.

use crate::error::{Error, Result};
use crate::proto::Consistency;
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// Whether the connection runs over TLS, and what of the server's
/// certificate is checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Tls {
    /// No TLS.
    #[default]
    Off,
    /// TLS, the certificate checked against the roots and the host name.
    Verify,
    /// TLS, the certificate checked against the roots but not the name.
    VerifyCa,
    /// TLS to whoever answers: encrypted, nothing verified.
    Insecure,
}

/// How frames are compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compressor {
    /// LZ4, which every node offers.
    Lz4,
    /// Snappy: Cassandra up to 4.1 and ScyllaDB offer it.
    Snappy,
}

impl Compressor {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Compressor::Lz4 => "lz4",
            Compressor::Snappy => "snappy",
        }
    }
}

/// The default port of the native protocol.
pub const DEFAULT_PORT: u16 = 9042;

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL with `str::parse`:
///
/// ```text
/// cassandra://user:password@host1:9042,host2/keyspace?consistency=local_quorum&compression=lz4
/// ```
///
/// The schemes `cassandra`, `scylla`, `scylladb` and `cql` are the same.
/// A connection goes to the first host that answers; a
/// [`Session`](crate::Session) starts from them and finds the rest. The
/// options are `consistency`, `serial_consistency`, `page_size`,
/// `connect_timeout` and `timeout` (in seconds, or with a unit: `500ms`,
/// `2s`, `1m`), `compression` (`lz4`, `snappy` or `none`), `tls` (`true`,
/// `verify-ca` or `skip-verify`), `tls_server_name`, `tls_ca` (a PEM file)
/// and `statement_cache_size`; and for a session `local_dc`,
/// `conns_per_host`, `discovery`, `token_aware`, `shard_aware` and
/// `idempotent`. caduceus's `max_requests_per_conn` is accepted and
/// ignored: a connection here carries one request at a time. Any other
/// option is an error. `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) hosts: Vec<(String, u16)>,
    pub(crate) keyspace: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) consistency: Consistency,
    pub(crate) serial_consistency: Consistency,
    pub(crate) page_size: i32,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) compression: Option<Compressor>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) tls_server_name: String,
    pub(crate) statement_cache_size: usize,
    pub(crate) max_frame: usize,
    pub(crate) local_dc: String,
    pub(crate) conns_per_host: usize,
    pub(crate) discovery: bool,
    pub(crate) token_aware: bool,
    pub(crate) shard_aware: bool,
    pub(crate) idempotent: bool,
    /// The native protocol version: 4, 5, or 0 for the highest the node
    /// speaks of the two.
    pub(crate) protocol_version: u8,
    pub(crate) speculative_delay: Option<Duration>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("hosts", &self.hosts)
            .field("keyspace", &self.keyspace)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("consistency", &self.consistency)
            .field("serial_consistency", &self.serial_consistency)
            .field("page_size", &self.page_size)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("compression", &self.compression)
            .field("tls", &self.tls)
            .field("local_dc", &self.local_dc)
            .field("protocol_version", &self.protocol_version)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// The largest frame the protocol allows: 256 MiB.
pub(crate) const MAX_FRAME: usize = 256 << 20;

impl Config {
    /// Defaults: `localhost:9042`, no keyspace, no login, no TLS,
    /// `LOCAL_QUORUM`, pages of 5000 rows, a 10-second connect timeout.
    pub fn new() -> Self {
        Self {
            hosts: vec![("localhost".into(), DEFAULT_PORT)],
            keyspace: String::new(),
            user: String::new(),
            password: String::new(),
            consistency: Consistency::LocalQuorum,
            serial_consistency: Consistency::Serial,
            page_size: 5000,
            // A host that never answers cannot hang the caller.
            connect_timeout: Some(Duration::from_secs(10)),
            io_timeout: None,
            compression: None,
            tls: Tls::Off,
            tls_ca: None,
            tls_server_name: String::new(),
            statement_cache_size: 512,
            max_frame: MAX_FRAME,
            local_dc: String::new(),
            conns_per_host: 8,
            discovery: true,
            token_aware: true,
            shard_aware: true,
            idempotent: false,
            protocol_version: 4,
            speculative_delay: None,
        }
    }

    /// The one node to connect to, in place of any others.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts.clear();
        self.add_host(host, port)
    }
    /// The nodes to connect to, in order.
    pub fn hosts(&self) -> &[(String, u16)] {
        &self.hosts
    }
    /// Another node to try, should those before it not answer.
    pub fn add_host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts.push((host.trim_start_matches('[').trim_end_matches(']').into(), port));
        self
    }
    /// The keyspace to use, `USE`d once connected.
    pub fn keyspace(&mut self, keyspace: &str) -> &mut Self {
        self.keyspace = keyspace.into();
        self
    }
    /// The user to log in as, through `PasswordAuthenticator` or any
    /// authenticator that takes SASL PLAIN.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = password.into();
        self
    }
    /// The consistency level of every statement: `LOCAL_QUORUM` unless set.
    pub fn consistency(&mut self, c: Consistency) -> &mut Self {
        self.consistency = c;
        self
    }
    /// The serial consistency of lightweight transactions: `SERIAL` unless
    /// set.
    pub fn serial_consistency(&mut self, c: Consistency) -> &mut Self {
        self.serial_consistency = c;
        self
    }
    /// The rows a page holds, 5000 unless set; 0 or less asks for every row
    /// at once.
    pub fn page_size(&mut self, rows: i32) -> &mut Self {
        self.page_size = rows;
        self
    }
    /// How long connecting and logging in may take; `None` waits as long as
    /// the operating system does. Ten seconds unless set.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }
    /// How long a read or write may wait once connected; `None`, the
    /// default, waits as long as the server takes.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }
    /// The native protocol version: 4, the default, spoken by every
    /// Cassandra and ScyllaDB release; 5 (Cassandra 4 and newer), whose
    /// frames carry checksums and whose prepared statements follow a
    /// changed result's columns without preparing again; or 0, for 5 where
    /// the node speaks it and 4 elsewhere, at the cost of a second connect
    /// on a node that does not. Anything else is taken as 4.
    pub fn protocol_version(&mut self, v: u8) -> &mut Self {
        self.protocol_version = if v == 5 || v == 0 { v } else { 4 };
        self
    }
    /// Speculative execution: a read, or a write with
    /// [`idempotent`](Self::idempotent) set, that a node has not answered
    /// within `delay` goes to the next node of its plan as well, and the
    /// first answer is taken; the other request is dropped and its
    /// connection closed. Off (`None`) by default; never for a lightweight
    /// transaction. On the blocking [`Session`](crate::Session), whose
    /// thread waits on one socket at a time, the two are read in turn, a
    /// slice of the delay each (a quarter, 100 µs to 2 ms); a statement
    /// answered within the delay costs only its reads' timeouts set.
    pub fn speculative_execution(&mut self, delay: Option<Duration>) -> &mut Self {
        self.speculative_delay = delay;
        self
    }
    /// Compresses frames both ways with LZ4.
    pub fn compression(&mut self, on: bool) -> &mut Self {
        self.compression = on.then_some(Compressor::Lz4);
        self
    }
    /// Compresses frames both ways with `c`, or not at all.
    pub fn compressor(&mut self, c: Option<Compressor>) -> &mut Self {
        self.compression = c;
        self
    }
    /// A session's datacenter: its nodes are tried before the others.
    /// Unset, every datacenter is the same.
    pub fn local_dc(&mut self, dc: &str) -> &mut Self {
        self.local_dc = dc.into();
        self
    }
    /// The most connections a session keeps to one node, 8 unless set;
    /// on ScyllaDB they are spread over the node's shards, one at least
    /// to each.
    pub fn conns_per_host(&mut self, n: usize) -> &mut Self {
        self.conns_per_host = n.max(1);
        self
    }
    /// Whether a session finds the cluster's other nodes in `system.peers`
    /// and follows its topology events; on unless set. Off, it uses the
    /// hosts given alone.
    pub fn discovery(&mut self, on: bool) -> &mut Self {
        self.discovery = on;
        self
    }
    /// Whether a session sends a statement to a replica of the partition
    /// its parameters name; on unless set.
    pub fn token_aware(&mut self, on: bool) -> &mut Self {
        self.token_aware = on;
        self
    }
    /// Whether a session sends a statement, on ScyllaDB, to the shard
    /// that owns its partition; on unless set.
    pub fn shard_aware(&mut self, on: bool) -> &mut Self {
        self.shard_aware = on;
        self
    }
    /// Whether a session may send a write again to another node when the
    /// connection it was sent on fails: the write may then be applied
    /// twice. Off unless set; reads are always sent again, and so is any
    /// statement whose connection failed before it was sent.
    pub fn idempotent(&mut self, on: bool) -> &mut Self {
        self.idempotent = on;
        self
    }
    /// TLS (with the `tls` feature).
    pub fn tls(&mut self, tls: Tls) -> &mut Self {
        self.tls = tls;
        self
    }
    /// A PEM file of root certificates to verify the server against, in
    /// place of the Mozilla roots.
    pub fn tls_ca(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.tls_ca = Some(path.into());
        self
    }
    /// The name the server's certificate is checked against; the host
    /// unless set.
    pub fn tls_server_name(&mut self, name: &str) -> &mut Self {
        self.tls_server_name = name.into();
        self
    }
    /// How many prepared statements the connection keeps; 512 unless set.
    pub fn statement_cache_size(&mut self, n: usize) -> &mut Self {
        self.statement_cache_size = n.max(1);
        self
    }
    /// The largest frame the driver reads; 256 MiB, the protocol's own
    /// limit, unless set lower.
    pub fn max_frame(&mut self, bytes: usize) -> &mut Self {
        self.max_frame = bytes.clamp(1 << 16, MAX_FRAME);
        self
    }
}

fn duration(v: &str) -> Result<Duration> {
    let bad = || Error::Config("an invalid duration");
    let (num, unit) = v.find(|c: char| !c.is_ascii_digit()).map_or((v, ""), |i| v.split_at(i));
    let n: u64 = num.parse().map_err(|_| bad())?;
    Ok(match unit {
        "" | "s" => Duration::from_secs(n),
        "ms" => Duration::from_millis(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        _ => return Err(bad()),
    })
}

fn boolean(v: &str) -> Result<bool> {
    match v.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(Error::Config("an invalid boolean option")),
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) =
            url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as cassandra://"))?;
        if !["cassandra", "scylla", "scylladb", "cql"].iter().any(|s| s.eq_ignore_ascii_case(scheme)) {
            return Err(Error::Config("an unknown scheme"));
        }
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let mut c = Config::new();
        let hosts = match authority.rsplit_once('@') {
            Some((userinfo, hosts)) => {
                let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                c.user = decode(u, false)?;
                c.password = decode(p, false)?;
                hosts
            }
            None => authority,
        };
        c.hosts.clear();
        for h in hosts.split(',').map(str::trim).filter(|h| !h.is_empty()) {
            let (host, port) = match h.strip_prefix('[') {
                Some(v6) => {
                    let (host, after) = v6.split_once(']').ok_or(Error::Config("a malformed IPv6 host"))?;
                    (host, after.strip_prefix(':'))
                }
                None => match h.rsplit_once(':') {
                    Some((host, port)) => (host, Some(port)),
                    None => (h, None),
                },
            };
            let port = match port {
                Some(p) => p.parse().map_err(|_| Error::Config("an invalid port"))?,
                None => DEFAULT_PORT,
            };
            c.hosts.push((decode(host, false)?, port));
        }
        if c.hosts.is_empty() {
            return Err(Error::Config("the URL names no host"));
        }
        c.keyspace = decode(path.trim_end_matches('/'), false)?;
        let mut tls_mode = None;
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let v = decode(v, true)?;
            match k.to_ascii_lowercase().as_str() {
                "consistency" => {
                    c.consistency = Consistency::parse(&v).ok_or(Error::Config("an unknown consistency"))?
                }
                "serial_consistency" => {
                    c.serial_consistency = Consistency::parse(&v).ok_or(Error::Config("an unknown consistency"))?
                }
                "page_size" => c.page_size = v.parse().map_err(|_| Error::Config("an invalid page_size"))?,
                "connect_timeout" => c.connect_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "timeout" | "io_timeout" => c.io_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "compression" | "compressor" => {
                    c.compression = match v.to_ascii_lowercase().as_str() {
                        "lz4" => Some(Compressor::Lz4),
                        "snappy" => Some(Compressor::Snappy),
                        "" | "none" | "false" => None,
                        _ => return Err(Error::Config("an unsupported compression; the driver speaks lz4 and snappy")),
                    }
                }
                "tls" | "ssl" => tls_mode = Some(v.to_ascii_lowercase()),
                "tls_server_name" => c.tls_server_name = v,
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                "statement_cache_size" => {
                    c.statement_cache_size =
                        v.parse::<usize>().map_err(|_| Error::Config("an invalid statement_cache_size"))?.max(1)
                }
                "local_dc" => c.local_dc = v,
                "conns_per_host" => {
                    c.conns_per_host =
                        v.parse::<usize>().map_err(|_| Error::Config("an invalid conns_per_host"))?.clamp(1, 1024)
                }
                "max_requests_per_conn" => {}
                "discovery" => c.discovery = boolean(&v)?,
                "token_aware" => c.token_aware = boolean(&v)?,
                "shard_aware" => c.shard_aware = boolean(&v)?,
                "idempotent" => c.idempotent = boolean(&v)?,
                "speculative_delay_ms" | "speculative_delay" => {
                    let ms: u64 = v.parse().map_err(|_| Error::Config("speculative_delay_ms is not a number"))?;
                    c.speculative_delay = (ms > 0).then(|| Duration::from_millis(ms));
                }
                "protocol_version" | "protocol" => {
                    c.protocol_version = match v.to_ascii_lowercase().as_str() {
                        "4" | "v4" => 4,
                        "5" | "v5" => 5,
                        "auto" | "" => 0,
                        _ => return Err(Error::Config("a protocol version other than 4, 5 or auto")),
                    }
                }
                _ => return Err(Error::Config("an unknown option")),
            }
        }
        c.tls = match tls_mode.as_deref() {
            None | Some("" | "false" | "0" | "disable") => Tls::Off,
            Some("true" | "1" | "require" | "verify-full") => Tls::Verify,
            Some("verify-ca") => Tls::VerifyCa,
            Some("skip-verify" | "insecure") => Tls::Insecure,
            Some(_) => return Err(Error::Config("an invalid tls option")),
        };
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses() {
        let c: Config = "cassandra://us%40r:p%3Ass@h1:9043,[::1],h3/ks?consistency=one&page_size=100&compression=lz4&timeout=500ms&local_dc=dc1&tls=skip-verify"
            .parse()
            .unwrap();
        assert_eq!(c.user, "us@r");
        assert_eq!(c.password, "p:ss");
        assert_eq!(c.hosts, [("h1".into(), 9043), ("::1".into(), 9042), ("h3".into(), 9042)]);
        assert_eq!(c.keyspace, "ks");
        assert_eq!(c.consistency, Consistency::One);
        assert_eq!(c.page_size, 100);
        assert_eq!(c.compression, Some(Compressor::Lz4));
        assert_eq!(c.local_dc, "dc1");
        let c2: Config =
            "cql://h?compression=snappy&discovery=false&conns_per_host=3&token_aware=0&shard_aware=no&idempotent=true"
                .parse()
                .unwrap();
        assert_eq!(c2.compression, Some(Compressor::Snappy));
        assert!(!c2.discovery && !c2.token_aware && !c2.shard_aware && c2.idempotent);
        assert_eq!(c2.conns_per_host, 3);
        assert_eq!(c.io_timeout, Some(Duration::from_millis(500)));
        assert_eq!(c.tls, Tls::Insecure);
        assert!(!format!("{c:?}").contains("p:ss"));
        for bad in
            ["http://h", "cassandra://", "cassandra://h?nope=1", "cassandra://h?consistency=most", "cassandra://h:x"]
        {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
        let c: Config = "scylla://h".parse().unwrap();
        assert_eq!(c.keyspace, "");
        assert_eq!(c.consistency, Consistency::LocalQuorum);
    }
}
