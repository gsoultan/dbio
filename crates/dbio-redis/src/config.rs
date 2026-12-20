//! Connection settings and their parsing.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// Where a server listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Host {
    /// A host name or address, with its port.
    Tcp(String, u16),
    /// The path of a Unix socket.
    Unix(PathBuf),
}

/// How much of the server's certificate is checked, for `rediss://`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tls {
    /// No TLS.
    Off,
    /// TLS, the certificate chained to a trusted root and naming the host.
    Verify,
    /// TLS, the certificate chained to a trusted root, whatever host it names.
    VerifyCa,
    /// TLS, nothing checked: encrypted, but to whoever answers.
    Insecure,
}

/// How a connection finds its server through Redis Sentinel.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Sentinel {
    /// The name the sentinels monitor the master under.
    pub(crate) master: String,
    pub(crate) user: Option<String>,
    pub(crate) password: Option<String>,
    /// A replica rather than the master.
    pub(crate) replica: bool,
}

/// The largest reply accepted by default: 1 GiB.
pub const DEFAULT_MAX_REPLY: usize = 1 << 30;

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL with `str::parse`:
///
/// - `redis://[user[:password]@]host[:port][/db][?options]`
/// - `rediss://...` for TLS
/// - `unix://[user[:password]@]/path/to/redis.sock[?db=N&...]`
///
/// `redis://password@host` is the default user's password, as most clients
/// read it.
///
/// Several hosts, `redis://h1:6379,h2:6379`, are tried in turn by a
/// connection, and are the seeds of a [`Cluster`](crate::Cluster). With
/// `redis+sentinel://s1:26379,s2:26379/mymaster[/db]` (or `rediss+sentinel`)
/// the hosts are sentinels, asked where the master named `mymaster` is
/// (or a replica, with `sentinel_role=replica`); `sentinel_user` and
/// `sentinel_password` log in to them, the URL's own user and password to
/// the server. The options are `db`, `protocol` (`2` or `3`), `client_name`,
/// `connect_timeout` and `io_timeout` (`5s`, `250ms`, or seconds),
/// `tls` (`true` or `insecure`), `tls_ca`, `tls_cert`, `tls_key` and
/// `max_reply_size` (bytes); `pool_*` options are left to the pool.
///
/// `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) host: Host,
    /// Every host the URL names, the first being `host`.
    pub(crate) hosts: Vec<(String, u16)>,
    pub(crate) sentinel: Option<Sentinel>,
    pub(crate) user: Option<String>,
    pub(crate) password: Option<String>,
    pub(crate) db: u32,
    pub(crate) protocol: u8,
    pub(crate) client_name: Option<String>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) tls_cert: Option<PathBuf>,
    pub(crate) tls_key: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) max_reply: usize,
    /// In a cluster, read-only commands go to a replica of their slot.
    pub(crate) replica_reads: bool,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("hosts", &self.hosts)
            .field("sentinel", &self.sentinel.as_ref().map(|s| (&s.master, s.replica)))
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("db", &self.db)
            .field("protocol", &self.protocol)
            .field("client_name", &self.client_name)
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("max_reply", &self.max_reply)
            .field("replica_reads", &self.replica_reads)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:6379`, database 0, RESP3, no password, a 10 second connect
    /// timeout and no I/O timeout.
    pub fn new() -> Self {
        Config {
            host: Host::Tcp("localhost".into(), 6379),
            hosts: Vec::new(),
            sentinel: None,
            user: None,
            password: None,
            db: 0,
            protocol: 3,
            client_name: None,
            tls: Tls::Off,
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
            connect_timeout: Some(Duration::from_secs(10)),
            io_timeout: None,
            max_reply: DEFAULT_MAX_REPLY,
            replica_reads: false,
        }
    }

    /// The server's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = Host::Tcp(host.into(), port);
        self.hosts.clear();
        self
    }

    /// Several servers: a connection tries them in turn, and a
    /// [`Cluster`](crate::Cluster) starts from them. With
    /// [`sentinel`](Self::sentinel), the sentinels.
    pub fn hosts(&mut self, hosts: &[(&str, u16)]) -> &mut Self {
        self.hosts = hosts.iter().map(|&(h, p)| (h.to_string(), p)).collect();
        if let Some((h, p)) = self.hosts.first() {
            self.host = Host::Tcp(h.clone(), *p);
        }
        self
    }

    /// Finds the server through Redis Sentinel: the [`hosts`](Self::hosts)
    /// are sentinels, asked where the master they call `master` is. A
    /// connection checks with `ROLE` that the server it reaches is one.
    pub fn sentinel(&mut self, master: &str) -> &mut Self {
        let s = self.sentinel.get_or_insert_with(|| Sentinel {
            master: String::new(),
            user: None,
            password: None,
            replica: false,
        });
        s.master = master.to_string();
        self
    }

    /// The user and password the sentinels take, if they ask for one.
    pub fn sentinel_auth(&mut self, user: Option<&str>, password: &str) -> &mut Self {
        if let Some(s) = &mut self.sentinel {
            s.user = user.map(str::to_string);
            s.password = Some(password.to_string());
        }
        self
    }

    /// Connects to one of the master's replicas, picked at random among
    /// those the sentinels see up, rather than to the master.
    pub fn sentinel_replica(&mut self, replica: bool) -> &mut Self {
        if let Some(s) = &mut self.sentinel {
            s.replica = replica;
        }
        self
    }

    /// A Unix socket in place of TCP.
    pub fn unix_socket(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.host = Host::Unix(path.into());
        self
    }

    /// The ACL user; without one, the password is the default user's.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = Some(user.into());
        self
    }

    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = Some(password.into());
        self
    }

    /// The database number, selected at login.
    pub fn db(&mut self, db: u32) -> &mut Self {
        self.db = db;
        self
    }

    /// RESP3 (`3`, the default) or RESP2 (`2`). A server older than Redis 6
    /// speaks only RESP2, and is spoken to in it whatever this says.
    pub fn protocol(&mut self, protocol: u8) -> &mut Self {
        self.protocol = if protocol == 2 { 2 } else { 3 };
        self
    }

    /// The name `CLIENT LIST` shows.
    pub fn client_name(&mut self, name: &str) -> &mut Self {
        self.client_name = Some(name.into());
        self
    }

    /// TLS, and how much of the certificate is checked.
    pub fn tls(&mut self, tls: Tls) -> &mut Self {
        self.tls = tls;
        self
    }

    /// A PEM file of the roots to trust in place of the Mozilla ones.
    pub fn tls_ca(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.tls_ca = Some(path.into());
        self
    }

    /// A client certificate chain and its key, PEM.
    pub fn tls_client_cert(&mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> &mut Self {
        self.tls_cert = Some(cert.into());
        self.tls_key = Some(key.into());
        self
    }

    /// How long connecting and logging in may take; `None` waits forever.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }

    /// How long any one read or write may wait once connected; `None` waits
    /// forever. A command it interrupts closes the connection.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }

    /// The largest reply accepted, 1 GiB by default. A larger one closes the
    /// connection with [`Error::Protocol`].
    pub fn max_reply_size(&mut self, bytes: usize) -> &mut Self {
        self.max_reply = bytes.max(1024);
        self
    }

    /// In a [`Cluster`](crate::Cluster), sends read-only commands (`GET`,
    /// `HGETALL`, `ZRANGE`, `EVAL_RO` and the rest) to a replica of their
    /// key's slot, in turn, after `READONLY`; to the master when the slot
    /// has none or its replicas cannot be reached. A replica may be behind
    /// its master. URL: `read_from=replica`.
    pub fn replica_reads(&mut self, on: bool) -> &mut Self {
        self.replica_reads = on;
        self
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        match key {
            "db" => self.db = value.parse().map_err(|_| Error::Config("db is not a number"))?,
            "protocol" => {
                self.protocol = match value {
                    "2" => 2,
                    "3" => 3,
                    _ => return Err(Error::Config("protocol is 2 or 3")),
                }
            }
            "client_name" | "clientname" => {
                if value.bytes().any(|b| b <= b' ') {
                    return Err(Error::Config("a client name has no spaces"));
                }
                self.client_name = Some(value.into());
            }
            "connect_timeout" | "dial_timeout" => self.connect_timeout = duration(value)?,
            "io_timeout" | "timeout" | "read_timeout" | "write_timeout" => self.io_timeout = duration(value)?,
            "tls" | "ssl" => {
                self.tls = match value {
                    "true" | "1" | "verify" => Tls::Verify,
                    "verify_ca" | "verify-ca" => Tls::VerifyCa,
                    "insecure" | "skip-verify" => Tls::Insecure,
                    "false" | "0" => Tls::Off,
                    _ => return Err(Error::Config("tls is true, verify_ca, insecure or false")),
                }
            }
            "tls_ca" | "sslrootcert" => self.tls_ca = Some(value.into()),
            "tls_cert" | "sslcert" => self.tls_cert = Some(value.into()),
            "tls_key" | "sslkey" => self.tls_key = Some(value.into()),
            "max_reply_size" => {
                self.max_reply = value.parse::<usize>().map_err(|_| Error::Config("max_reply_size is not a number"))?;
                self.max_reply = self.max_reply.max(1024);
            }
            "sentinel_user" | "sentinel_username" => {
                if let Some(s) = &mut self.sentinel {
                    s.user = Some(value.into());
                }
            }
            "sentinel_password" => {
                if let Some(s) = &mut self.sentinel {
                    s.password = Some(value.into());
                }
            }
            "sentinel_role" => {
                let replica = match value {
                    "master" | "primary" => false,
                    "replica" | "slave" => true,
                    _ => return Err(Error::Config("sentinel_role is master or replica")),
                };
                if let Some(s) = &mut self.sentinel {
                    s.replica = replica;
                }
            }
            "read_from" | "readfrom" => {
                self.replica_reads = match value.to_ascii_lowercase().as_str() {
                    "master" | "primary" => false,
                    "replica" | "replica_preferred" | "slave" => true,
                    _ => return Err(Error::Config("read_from is master or replica")),
                }
            }
            k if k.starts_with("pool_") => {}
            _ => return Err(Error::Config("unknown option")),
        }
        Ok(())
    }
}

fn decode(s: &str) -> Result<String> {
    percent_decode(s, false).map(|c| c.into_owned()).map_err(|_| Error::Config("bad percent-encoding"))
}

/// `5s`, `250ms`, `2m`, `1h`, or a number of seconds; `0` is no timeout.
fn duration(v: &str) -> Result<Option<Duration>> {
    let bad = || Error::Config("a timeout is a number of seconds, or a number with ms, s, m or h");
    let (num, unit) = match v.find(|c: char| !c.is_ascii_digit() && c != '.') {
        Some(i) => (v.get(..i).ok_or_else(bad)?, v.get(i..).ok_or_else(bad)?),
        None => (v, "s"),
    };
    let n: f64 = num.parse().map_err(|_| bad())?;
    let secs = match unit {
        "ms" => n / 1000.0,
        "s" => n,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        _ => return Err(bad()),
    };
    if !secs.is_finite() || !(0.0..=1e9).contains(&secs) {
        return Err(bad());
    }
    Ok((secs > 0.0).then(|| Duration::from_secs_f64(secs)))
}

impl std::str::FromStr for Config {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        let (scheme, rest) =
            s.split_once("://").ok_or_else(|| Error::Config("a URL needs a scheme, such as redis://"))?;
        let mut c = Config::new();
        let mut sentinel = false;
        let unix = match scheme.to_ascii_lowercase().as_str() {
            "redis" | "valkey" => false,
            "rediss" | "valkeys" => {
                c.tls = Tls::Verify;
                false
            }
            "redis+sentinel" => {
                sentinel = true;
                false
            }
            "rediss+sentinel" => {
                sentinel = true;
                c.tls = Tls::Verify;
                false
            }
            "unix" | "redis+unix" => true,
            _ => return Err(Error::Config("the scheme is redis, rediss or unix")),
        };
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = if unix {
            match rest.rfind('@') {
                Some(at) => (rest.get(..at).unwrap_or_default(), rest.get(at + 1..).unwrap_or_default()),
                None => ("", rest),
            }
        } else {
            let (a, p) = rest.split_once('/').unwrap_or((rest, ""));
            match a.rfind('@') {
                Some(at) => {
                    let (userinfo, host) = (a.get(..at).unwrap_or_default(), a.get(at + 1..).unwrap_or_default());
                    c.userinfo(userinfo)?;
                    c.tcp_host(host)?;
                    ("", p)
                }
                None => {
                    c.tcp_host(a)?;
                    ("", p)
                }
            }
        };
        if unix {
            if !authority.is_empty() {
                c.userinfo(authority)?;
            }
            let path = decode(path)?;
            if !path.starts_with('/') {
                return Err(Error::Config("a Unix socket needs an absolute path"));
            }
            c.host = Host::Unix(path.into());
        } else {
            let p = path.trim_matches('/');
            if sentinel {
                // The master's name, then the database.
                let (name, db) = p.split_once('/').unwrap_or((p, ""));
                if name.is_empty() {
                    return Err(Error::Config("a sentinel URL names the master: redis+sentinel://host/name"));
                }
                c.sentinel(&decode(name)?);
                if !db.is_empty() {
                    c.db = db
                        .parse()
                        .map_err(|_| Error::Config("the path is the master's name and the database number"))?;
                }
            } else if !p.is_empty() {
                c.db = p.parse().map_err(|_| Error::Config("the path is the database number"))?;
            }
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            c.set(&decode(k)?, &percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?)?;
        }
        if unix && c.tls != Tls::Off {
            return Err(Error::Config("TLS needs a TCP connection"));
        }
        Ok(c)
    }
}

impl Config {
    fn userinfo(&mut self, s: &str) -> Result<()> {
        match s.split_once(':') {
            Some((u, p)) => {
                let u = decode(u)?;
                self.user = (!u.is_empty()).then_some(u);
                self.password = Some(decode(p)?);
            }
            // `redis://secret@host` is the default user's password.
            None if !s.is_empty() => self.password = Some(decode(s)?),
            None => {}
        }
        Ok(())
    }

    /// One host, or several separated by commas.
    fn tcp_host(&mut self, s: &str) -> Result<()> {
        self.hosts.clear();
        for h in s.split(',') {
            self.one_host(h)?;
            if let Host::Tcp(h, p) = &self.host {
                self.hosts.push((h.clone(), *p));
            }
        }
        if let Some((h, p)) = self.hosts.first() {
            self.host = Host::Tcp(h.clone(), *p);
        }
        if self.hosts.len() == 1 {
            self.hosts.clear();
        }
        Ok(())
    }

    /// Every host to try: the list, or the one host.
    pub(crate) fn tcp_hosts(&self) -> Vec<(String, u16)> {
        match (&self.host, self.hosts.is_empty()) {
            (_, false) => self.hosts.clone(),
            (Host::Tcp(h, p), true) => vec![(h.clone(), *p)],
            (Host::Unix(_), true) => Vec::new(),
        }
    }

    fn one_host(&mut self, s: &str) -> Result<()> {
        let parse = |p: &str| p.parse::<u16>().ok().filter(|&p| p != 0).ok_or_else(|| Error::Config("invalid port"));
        let (h, port) = if let Some(rest) = s.strip_prefix('[') {
            let (h, after) = rest.split_once(']').ok_or_else(|| Error::Config("unclosed [ in host"))?;
            match after.strip_prefix(':') {
                Some(p) => (h, parse(p)?),
                None if after.is_empty() => (h, 6379),
                None => return Err(Error::Config("junk after ] in host")),
            }
        } else {
            match s.rsplit_once(':') {
                Some((h, p)) => (h, parse(p)?),
                None => (s, 6379),
            }
        };
        if h.is_empty() || h.contains([',', ' ']) {
            return Err(Error::Config("invalid host"));
        }
        self.host = Host::Tcp(decode(h)?, port);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let c: Config = "redis://al%40ice:p%3Ass@db1:6380/2?client_name=app&io_timeout=250ms".parse().unwrap();
        assert_eq!(c.user.as_deref(), Some("al@ice"));
        assert_eq!(c.password.as_deref(), Some("p:ss"));
        assert_eq!(c.host, Host::Tcp("db1".into(), 6380));
        assert_eq!(c.db, 2);
        assert_eq!(c.client_name.as_deref(), Some("app"));
        assert_eq!(c.io_timeout, Some(Duration::from_millis(250)));
        assert!(!format!("{c:?}").contains("p:ss"));

        let c: Config = "redis://secret@[::1]".parse().unwrap();
        assert_eq!(c.user, None);
        assert_eq!(c.password.as_deref(), Some("secret"));
        assert_eq!(c.host, Host::Tcp("::1".into(), 6379));

        let c: Config = "rediss://h?tls=insecure&protocol=2&connect_timeout=3".parse().unwrap();
        assert_eq!(c.tls, Tls::Insecure);
        assert_eq!(c.protocol, 2);
        assert_eq!(c.connect_timeout, Some(Duration::from_secs(3)));

        let c: Config = "unix://:pw@/run/redis.sock?db=3".parse().unwrap();
        assert_eq!(c.host, Host::Unix("/run/redis.sock".into()));
        assert_eq!(c.db, 3);
        assert_eq!(c.password.as_deref(), Some("pw"));

        let c: Config = "redis://u:p@a:7000,b,[::1]:7002".parse().unwrap();
        assert_eq!(c.host, Host::Tcp("a".into(), 7000));
        assert_eq!(c.hosts, [("a".into(), 7000), ("b".into(), 6379), ("::1".into(), 7002)]);
        assert!(c.sentinel.is_none());

        let c: Config =
            "redis+sentinel://:pw@s1:26379,s2:26380/my%20master/2?sentinel_password=sp&sentinel_role=replica"
                .parse()
                .unwrap();
        let s = c.sentinel.as_ref().unwrap();
        assert_eq!((s.master.as_str(), s.password.as_deref(), s.replica), ("my master", Some("sp"), true));
        assert_eq!(c.hosts.len(), 2);
        assert_eq!((c.db, c.password.as_deref()), (2, Some("pw")));
        assert!("redis+sentinel://s1/".parse::<Config>().is_err());
        assert!("redis+sentinel://s1/m?sentinel_role=boss".parse::<Config>().is_err());
    }

    #[test]
    fn refusals_never_quote_the_string() {
        for bad in [
            "redis://u:hunter2@h/x",
            "redis://u:hunter2@h:0",
            "redis://u:hunter2@h?bogus=1",
            "http://u:hunter2@h",
            "unix://hunter2@relative.sock",
            "redis://u:hunter2@h?io_timeout=-1s",
        ] {
            let e = bad.parse::<Config>().unwrap_err();
            assert!(!e.to_string().contains("hunter2"), "{bad}");
        }
    }
}
