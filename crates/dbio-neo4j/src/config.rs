//! Connection settings and URLs.

use crate::error::{Error, Result};
use crate::info::Severity;
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// The default Bolt port.
pub const DEFAULT_PORT: u16 = 7687;

/// The largest message the driver takes from the server: a record with all
/// its values. A broken or hostile server cannot make it hold more.
pub const MAX_MESSAGE: usize = 256 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// No TLS (`bolt://`, `neo4j://`).
    #[default]
    Off,
    /// TLS with the server's certificate checked against the trusted roots
    /// and its name (`bolt+s://`, `neo4j+s://`).
    Verify,
    /// TLS without checking the certificate (`bolt+ssc://`, `neo4j+ssc://`):
    /// encrypted, but open to an impostor.
    Insecure,
}

/// How a connection is made and what its queries run against.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) realm: String,
    pub(crate) bearer: String,
    pub(crate) database: String,
    pub(crate) routing: Option<Vec<(String, String)>>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) fetch_size: i64,
    pub(crate) user_agent: String,
    pub(crate) max_retry_time: Duration,
    pub(crate) min_severity: Option<Severity>,
    pub(crate) disabled_classifications: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:7687`, no login, the server's default database, records
    /// fetched 1000 at a time, a 30-second connect timeout, retries for up
    /// to 30 seconds.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: DEFAULT_PORT,
            user: String::new(),
            password: String::new(),
            realm: String::new(),
            bearer: String::new(),
            database: String::new(),
            routing: None,
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            io_timeout: None,
            fetch_size: 1000,
            user_agent: concat!("dbio-neo4j/", env!("CARGO_PKG_VERSION")).into(),
            max_retry_time: Duration::from_secs(30),
            min_severity: None,
            disabled_classifications: Vec::new(),
        }
    }

    /// The server's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// A basic login.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// The realm of a basic login.
    pub fn realm(&mut self, realm: &str) -> &mut Self {
        self.realm = realm.into();
        self
    }

    /// A bearer token (single sign-on), in place of a user and password.
    pub fn bearer_token(&mut self, token: &str) -> &mut Self {
        self.bearer = token.into();
        self
    }

    /// The database queries run against; empty is the server's default.
    pub fn database(&mut self, database: &str) -> &mut Self {
        self.database = database.into();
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
    /// default) waits for as long as a query runs.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }

    /// How many records each PULL asks for; `-1` asks for all at once.
    pub fn fetch_size(&mut self, n: i64) -> &mut Self {
        self.fetch_size = if n <= 0 { -1 } else { n };
        self
    }

    /// What the driver calls itself to the server.
    pub fn user_agent(&mut self, agent: &str) -> &mut Self {
        self.user_agent = agent.into();
        self
    }

    /// How long `execute_read` and `execute_write` keep running a
    /// transaction again after transient errors.
    pub fn max_retry_time(&mut self, d: Duration) -> &mut Self {
        self.max_retry_time = d;
        self
    }
}

impl Config {
    /// Which notifications the server sends (Bolt 5.2 on): none below
    /// `min_severity`, none of the classifications named (`HINT`,
    /// `UNRECOGNIZED`, `UNSUPPORTED`, `PERFORMANCE`, `DEPRECATION`,
    /// `SECURITY`, `TOPOLOGY`, `SCHEMA`, `GENERIC`). `None` and an empty
    /// list leave the server's defaults.
    pub fn notifications(&mut self, min_severity: Option<Severity>, disabled_classifications: &[&str]) -> &mut Self {
        self.min_severity = min_severity;
        self.disabled_classifications = disabled_classifications.iter().map(|c| c.to_ascii_uppercase()).collect();
        self
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `bolt://`, `bolt+s://`, `bolt+ssc://` or the `neo4j` forms of
    /// them: `neo4j://user:pass@host:7687/database?fetch_size=500`. A
    /// `neo4j://` URL's other options are the routing context, sent to a
    /// server that routes on the client's behalf; the driver itself
    /// connects to the one host the URL names.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as neo4j://"))?;
        let mut c = Config::new();
        let routing = match scheme.to_ascii_lowercase().as_str() {
            "bolt" => false,
            "neo4j" => true,
            "bolt+s" => {
                c.tls = Tls::Verify;
                false
            }
            "neo4j+s" => {
                c.tls = Tls::Verify;
                true
            }
            "bolt+ssc" => {
                c.tls = Tls::Insecure;
                false
            }
            "neo4j+ssc" => {
                c.tls = Tls::Insecure;
                true
            }
            _ => return Err(Error::Config("an unknown scheme")),
        };
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let hostport = match authority.rsplit_once('@') {
            Some((userinfo, h)) => {
                let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                c.user = decode(u, false)?;
                c.password = decode(p, false)?;
                h
            }
            None => authority,
        };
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
        if host.is_empty() || host.contains([',', '/', ' ']) {
            return Err(Error::Config("an invalid host; one host, as the driver keeps no routing table"));
        }
        c.host = decode(host, false)?;
        c.port = match port {
            Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
            None => DEFAULT_PORT,
        };
        c.database = decode(path.trim_end_matches('/'), false)?;
        let mut context = Vec::new();
        if routing {
            context.push(("address".to_string(), format!("{}:{}", c.host, c.port)));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "connect_timeout" => c.connect_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "timeout" | "io_timeout" => c.io_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "fetch_size" => {
                    let n: i64 = v.parse().map_err(|_| Error::Config("an invalid fetch_size"))?;
                    if n == 0 {
                        return Err(Error::Config("an invalid fetch_size"));
                    }
                    c.fetch_size(n);
                }
                "user_agent" => c.user_agent = v,
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                "max_retry_time" => c.max_retry_time = duration(&v)?,
                "notifications_minimum_severity" => {
                    c.min_severity = Some(match v.to_ascii_uppercase().as_str() {
                        "INFORMATION" => Severity::Information,
                        "WARNING" => Severity::Warning,
                        "OFF" => Severity::Off,
                        _ => return Err(Error::Config("an invalid notifications_minimum_severity")),
                    })
                }
                "notifications_disabled_classifications" | "notifications_disabled_categories" => {
                    c.disabled_classifications =
                        v.split(',').filter(|x| !x.is_empty()).map(|x| x.trim().to_ascii_uppercase()).collect()
                }
                // The pool's settings, which the pool takes apart.
                "pool_max_conns" | "pool_min_conns" | "pool_max_conn_lifetime" | "pool_max_conn_idle_time" => {}
                "address" if routing => {
                    return Err(Error::Config("the routing context's address is the host's"));
                }
                _ if routing => context.push((k, v)),
                _ => return Err(Error::Config("an unknown option")),
            }
        }
        c.routing = routing.then_some(context);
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
        let c: Config = "neo4j+s://ada:p%40ss@db.example:7688/movies?fetch_size=500&region=eu".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port), ("db.example", 7688));
        assert_eq!((c.user.as_str(), c.password.as_str()), ("ada", "p@ss"));
        assert_eq!(c.database, "movies");
        assert_eq!(c.tls, Tls::Verify);
        assert_eq!(c.fetch_size, 500);
        assert_eq!(
            c.routing.unwrap(),
            [("address".to_string(), "db.example:7688".to_string()), ("region".into(), "eu".into())]
        );
        let c: Config = "bolt://[::1]".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("::1", DEFAULT_PORT, Tls::Off));
        assert!(c.routing.is_none());
        let c: Config =
            "bolt://h?notifications_minimum_severity=warning&notifications_disabled_classifications=hint,generic"
                .parse()
                .unwrap();
        assert_eq!(c.min_severity, Some(Severity::Warning));
        assert_eq!(c.disabled_classifications, ["HINT", "GENERIC"]);
        assert!("bolt://h?notifications_minimum_severity=loud".parse::<Config>().is_err());
        let c: Config = "bolt+ssc://h?fetch_size=-1&timeout=5s".parse().unwrap();
        assert_eq!((c.fetch_size, c.tls, c.io_timeout), (-1, Tls::Insecure, Some(Duration::from_secs(5))));
        for bad in [
            "http://h",
            "h:7687",
            "bolt://a,b",
            "bolt://h:x",
            "bolt://h:0",
            "bolt://h?region=eu",
            "neo4j://h?address=x",
            "bolt://h?fetch_size=0",
            "bolt://%zz@h",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
