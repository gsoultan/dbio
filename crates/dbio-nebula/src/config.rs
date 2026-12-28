//! Connection settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// The graph service's default port.
pub const DEFAULT_PORT: u16 = 9669;

/// The largest reply the driver takes by default: a whole result. A broken
/// or hostile server cannot make it hold more.
pub const MAX_MESSAGE: usize = 256 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// No TLS (`nebula://`).
    #[default]
    Off,
    /// TLS with the server's certificate checked against the trusted roots
    /// and its name (`nebulas://`).
    Verify,
    /// TLS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a connection is made and which space its session starts in.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) hosts: Vec<(String, u16)>,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) space: String,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) max_message: usize,
    pub(crate) client_version: Option<String>,
    /// The host the next connection tries first, so connections spread
    /// over the hosts; shared by the config's clones.
    pub(crate) next: Arc<AtomicUsize>,
    /// Sessions whose connections could not sign out; shared as `next` is.
    pub(crate) left: Arc<Left>,
}

/// Sessions left open on the servers: a connection that broke, or was given
/// up part-way through an exchange, cannot sign out, and the server would
/// keep its session for hours and count it against how many it lets a client
/// have (300 by default). The next connection to the host signs them out.
#[derive(Debug, Default)]
pub(crate) struct Left(Mutex<Vec<(Arc<str>, u16, i64)>>);

/// The most sessions remembered; past it the oldest are forgotten.
const LEFT_MAX: usize = 1024;

impl Left {
    fn list(&self) -> MutexGuard<'_, Vec<(Arc<str>, u16, i64)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn add(&self, host: &Arc<str>, port: u16, session: i64) {
        let mut l = self.list();
        if l.len() >= LEFT_MAX {
            l.remove(0);
        }
        l.push((host.clone(), port, session));
    }

    /// The sessions left on a host. They stay listed until [`Left::gone`].
    pub(crate) fn on(&self, host: &str, port: u16) -> Vec<i64> {
        self.list().iter().filter(|(h, p, _)| &**h == host && *p == port).map(|l| l.2).collect()
    }

    pub(crate) fn gone(&self, host: &str, port: u16, sessions: &[i64]) {
        self.list().retain(|(h, p, s)| &**h != host || *p != port || !sessions.contains(s));
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:9669` as `root` with no password, no space, a 10-second
    /// connect timeout.
    pub fn new() -> Self {
        Config {
            hosts: vec![("localhost".into(), DEFAULT_PORT)],
            user: "root".into(),
            password: String::new(),
            space: String::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(10)),
            io_timeout: None,
            max_message: MAX_MESSAGE,
            client_version: None,
            next: Arc::new(AtomicUsize::new(0)),
            left: Arc::default(),
        }
    }

    /// Sends the client's version (`verifyClientVersion`) before logging
    /// in, for a graph service that lets only versions it lists in
    /// (`--enable_client_white_list`); `3.0.0` is the version the official
    /// clients send. `None`, the default, sends none: a round trip saved.
    pub fn client_version(&mut self, version: Option<&str>) -> &mut Self {
        self.client_version = version.map(str::to_owned);
        self
    }

    /// One graph service to connect to, in place of the others.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts = vec![(host.into(), port)];
        self
    }

    /// Another graph service, tried in turn when the ones before it do not
    /// answer.
    pub fn add_host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts.push((host.into(), port));
        self
    }

    /// The login.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// The graph space the session starts in; empty for none.
    pub fn space(&mut self, space: &str) -> &mut Self {
        self.space = space.into();
        self
    }

    /// TLS.
    pub fn tls(&mut self, tls: Tls) -> &mut Self {
        self.tls = tls;
        self
    }

    /// A PEM file of certificate authorities to trust, in place of the
    /// public roots.
    pub fn tls_ca(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.tls_ca = Some(path.into());
        self
    }

    /// How long connecting and logging in may take; `None` waits as long as
    /// the system does.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }

    /// How long a read or a write may wait once connected; `None` (the
    /// default) waits for as long as a statement runs.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }

    /// The largest reply taken, in bytes.
    pub fn max_message(&mut self, n: usize) -> &mut Self {
        // Offsets into a reply are kept in 32 bits.
        self.max_message = n.clamp(64, u32::MAX as usize - 16);
        self
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `nebula://user:pass@host1:9669,host2:9669/space?connect_timeout=5s`.
    /// `nebulas://` is TLS. The options are `connect_timeout`, `timeout`,
    /// `max_message_size`, `tls` (`true`, or `insecure` to skip checking the
    /// certificate), `tls_ca` and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as nebula://"))?;
        let mut c = Config::new();
        match scheme.to_ascii_lowercase().as_str() {
            "nebula" => {}
            "nebulas" => c.tls = Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        }
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let hosts = match authority.rsplit_once('@') {
            Some((userinfo, h)) => {
                let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                c.user = decode(u, false)?;
                c.password = decode(p, false)?;
                h
            }
            None => authority,
        };
        c.hosts.clear();
        for hostport in hosts.split(',') {
            let (host, port) = match hostport.strip_prefix('[') {
                Some(v6) => {
                    let (host, after) = v6.split_once(']').ok_or(Error::Config("a malformed IPv6 host"))?;
                    (host, after.strip_prefix(':'))
                }
                None => match hostport.rsplit_once(':') {
                    Some((h, p)) => (h, Some(p)),
                    None => (hostport, None),
                },
            };
            if host.is_empty() || host.contains(['/', ' ']) {
                return Err(Error::Config("an invalid host"));
            }
            let port = match port {
                Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
                None => DEFAULT_PORT,
            };
            c.hosts.push((decode(host, false)?, port));
        }
        c.space = decode(path.trim_matches('/'), false)?;
        if c.space.contains(['/', '`', '\r', '\n']) {
            return Err(Error::Config("an invalid space"));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "connect_timeout" => c.connect_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "timeout" | "io_timeout" => c.io_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "max_message_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_message_size"))?;
                    c.max_message(n);
                }
                "tls" => match v.as_str() {
                    "true" | "1" => {
                        if c.tls == Tls::Off {
                            c.tls = Tls::Verify;
                        }
                    }
                    "insecure" => c.tls = Tls::Insecure,
                    "false" | "0" if c.tls == Tls::Off => {}
                    _ => return Err(Error::Config("an invalid tls")),
                },
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                "client_version" => c.client_version = Some(v.clone()).filter(|v| !v.is_empty()),
                // The pool's settings, which the pool takes apart.
                "pool_max_conns" | "pool_min_conns" | "pool_max_conn_lifetime" | "pool_max_conn_idle_time" => {}
                _ => return Err(Error::Config("an unknown option")),
            }
        }
        Ok(c)
    }
}

/// A duration: a number of seconds, or a number and `ms`, `s` or `m`.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let c: Config = "nebulas://ada:p%40ss@a.example:9670,[::1],b/social?timeout=5s".parse().unwrap();
        assert_eq!(c.hosts, [("a.example".into(), 9670), ("::1".into(), DEFAULT_PORT), ("b".into(), DEFAULT_PORT)]);
        assert_eq!((c.user.as_str(), c.password.as_str()), ("ada", "p@ss"));
        assert_eq!(c.space, "social");
        assert_eq!(c.tls, Tls::Verify);
        assert_eq!(c.io_timeout, Some(Duration::from_secs(5)));
        let c: Config = "nebula://h?tls=insecure&max_message_size=1000".parse().unwrap();
        assert_eq!((c.tls, c.max_message, c.space.as_str()), (Tls::Insecure, 1000, ""));
        for bad in [
            "http://h",
            "h:9669",
            "nebula://h:x",
            "nebula://h:0",
            "nebula://h?x=1",
            "nebula://h/a`b",
            "nebula://h?tls=maybe",
            "nebula://%zz@h",
            "nebula://,h",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
