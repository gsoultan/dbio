//! Client settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Every segment encoding, the smallest first.
const ALL_ENCODINGS: &str = "json+zstd,json+lz4,json";

/// The encodings to ask for when one is named.
fn encodings(e: &str) -> Result<&'static str> {
    match e {
        "json" => Ok("json"),
        "json+zstd" => Ok("json+zstd,json"),
        "json+lz4" => Ok("json+lz4,json"),
        _ => Err(Error::Config("an invalid spooling: true, false, json, json+zstd or json+lz4")),
    }
}

/// What is called with the URL a person opens in a browser to log in, for
/// OAuth 2's external login.
pub type OpenUrl = dyn Fn(&str) + Send + Sync;

/// OAuth 2's external login: how the person is sent to log in, and the
/// token it gave, shared by every client made from the same `Config`.
pub(crate) struct ExternalAuth {
    pub(crate) open: Box<OpenUrl>,
    pub(crate) timeout: Duration,
    /// The last token the coordinator gave; empty before the first login.
    pub(crate) token: Mutex<String>,
}

impl std::fmt::Debug for ExternalAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalAuth").field("timeout", &self.timeout).finish_non_exhaustive()
    }
}

/// How long a person has to log in by default.
pub const EXTERNAL_AUTH_TIMEOUT: Duration = Duration::from_secs(120);

/// The largest response body taken by default. A broken or hostile
/// coordinator cannot make the client hold more.
pub const MAX_RESPONSE: usize = 64 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// Plain HTTP (`ssl=false`, or an `http://` URL).
    Off,
    /// HTTPS with the coordinator's certificate checked against the trusted
    /// roots and its name: the default for `trino://`.
    #[default]
    Verify,
    /// HTTPS without checking the certificate (`ssl=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches the coordinator and how its session starts.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) access_token: String,
    pub(crate) catalog: String,
    pub(crate) schema: String,
    pub(crate) source: String,
    pub(crate) client_tags: Vec<String>,
    pub(crate) session: Vec<(String, String)>,
    pub(crate) time_zone: String,
    pub(crate) presto: bool,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) poll_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) external_auth: Option<Arc<ExternalAuth>>,
    pub(crate) spooling: bool,
    /// The segment encodings asked for, the preferred first.
    pub(crate) spool_encodings: &'static str,
    pub(crate) kerberos_service: String,
    pub(crate) kerberos_principal: String,
    pub(crate) kerberos_pattern: String,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:8080` over plain HTTP as `dbio`, a 30-second connect
    /// timeout and a minute for each request.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: 8080,
            user: "dbio".into(),
            password: String::new(),
            access_token: String::new(),
            catalog: String::new(),
            schema: String::new(),
            source: "dbio".into(),
            client_tags: Vec::new(),
            session: Vec::new(),
            time_zone: String::new(),
            presto: false,
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            poll_timeout: Duration::from_secs(60),
            max_response: MAX_RESPONSE,
            external_auth: None,
            spooling: false,
            spool_encodings: ALL_ENCODINGS,
            kerberos_service: String::new(),
            kerberos_principal: String::new(),
            kerberos_pattern: String::new(),
        }
    }

    /// The coordinator.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// Who queries run as, which Trino requires, and a password for HTTP
    /// basic authentication, which Trino takes only over HTTPS.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// Kerberos (SPNEGO, `http-server.authentication.type=KERBEROS`): each
    /// request carries `Authorization: Negotiate` with a fresh token for
    /// the coordinator's principal `service/host` (`service` is its
    /// `http-server.authentication.krb5.service-name`, usually `HTTP`),
    /// from the ticket in the credential cache (`kinit`). Needs the
    /// `gssapi` feature. Each request's token is made anew, which
    /// allocates: Kerberos is not on the zero-allocation path.
    pub fn kerberos(&mut self, service: &str) -> &mut Self {
        self.kerberos_service = service.into();
        self
    }

    /// The client principal to use, of those whose tickets are in the
    /// credential cache; empty, the default, is the cache's own.
    pub fn kerberos_principal(&mut self, principal: &str) -> &mut Self {
        self.kerberos_principal = principal.into();
        self
    }

    /// The service principal, when it is not `service/host`: `${SERVICE}`
    /// and `${HOST}` are replaced, and the JDBC driver's host-based form
    /// `${SERVICE}@${HOST}` is taken as `service/host`.
    pub fn kerberos_service_principal_pattern(&mut self, pattern: &str) -> &mut Self {
        self.kerberos_pattern = pattern.into();
        self
    }

    /// The coordinator's Kerberos principal, if Kerberos is on.
    #[cfg_attr(not(feature = "gssapi"), allow(dead_code))]
    pub(crate) fn kerberos_target(&self) -> Option<String> {
        if self.kerberos_service.is_empty() {
            return None;
        }
        let p = if self.kerberos_pattern.is_empty() { "${SERVICE}/${HOST}" } else { &self.kerberos_pattern };
        let host_based = p == "${SERVICE}@${HOST}";
        let p = if host_based { "${SERVICE}/${HOST}" } else { p };
        Some(p.replace("${SERVICE}", &self.kerberos_service).replace("${HOST}", &self.host))
    }

    /// A bearer token, as for OAuth 2 or a JWT, in place of a password.
    pub fn access_token(&mut self, token: &str) -> &mut Self {
        self.access_token = token.into();
        self
    }

    /// OAuth 2's external login, for a coordinator set up with
    /// `http-server.authentication.oauth2`: when it refuses a request and
    /// asks for a login, `open` is called with the URL the person must
    /// open in a browser, and the client waits up to `timeout` for the
    /// coordinator's token, then sends the request again with it. The
    /// token is kept and shared by every client made from this `Config`
    /// (and its clones, a pool's too), so the person logs in once; a
    /// token that expires is asked for again the same way.
    ///
    /// ```no_run
    /// # use dbio_trino::Config;
    /// let mut c = Config::new();
    /// c.host("trino.example.com", 443)
    ///     .external_auth(|url| eprintln!("Open {url} to log in"), std::time::Duration::from_secs(120));
    /// ```
    pub fn external_auth(&mut self, open: impl Fn(&str) + Send + Sync + 'static, timeout: Duration) -> &mut Self {
        self.external_auth =
            Some(Arc::new(ExternalAuth { open: Box::new(open), timeout, token: Mutex::new(String::new()) }));
        self
    }

    /// Asks for the spooling protocol (Trino 466 on): a large result comes
    /// as segments, small ones in the page and large ones in object
    /// storage, read with one GET each and acknowledged with another, so
    /// the coordinator does not carry the rows. The encodings asked for are
    /// `json+zstd`, `json+lz4` and `json`, in that order; the coordinator
    /// compresses a segment only where that makes it smaller. A coordinator
    /// without spooling set up answers as it always does.
    pub fn spooling(&mut self, on: bool) -> &mut Self {
        self.spooling = on;
        self.spool_encodings = ALL_ENCODINGS;
        self
    }

    /// Asks for the spooling protocol in one encoding: `json`, `json+zstd`
    /// or `json+lz4` (with `json` after a compressed one, for a
    /// coordinator without it).
    pub fn spooling_encoding(&mut self, encoding: &str) -> Result<&mut Self> {
        self.spool_encodings = encodings(encoding)?;
        self.spooling = true;
        Ok(self)
    }

    /// Where unqualified names resolve.
    pub fn catalog(&mut self, catalog: &str, schema: &str) -> &mut Self {
        self.catalog = catalog.into();
        self.schema = schema.into();
        self
    }

    /// The name the client goes by in the coordinator's query list.
    pub fn source(&mut self, source: &str) -> &mut Self {
        self.source = source.into();
        self
    }

    /// A tag for every query, for resource groups.
    pub fn client_tag(&mut self, tag: &str) -> &mut Self {
        self.client_tags.push(tag.into());
        self
    }

    /// A session property, such as `query_max_run_time`.
    pub fn session(&mut self, name: &str, value: &str) -> &mut Self {
        self.session.push((name.into(), value.into()));
        self
    }

    /// The session's time zone, an IANA name.
    pub fn time_zone(&mut self, zone: &str) -> &mut Self {
        self.time_zone = zone.into();
        self
    }

    /// Speaks the protocol with `X-Presto-` headers, for PrestoDB.
    pub fn presto(&mut self, presto: bool) -> &mut Self {
        self.presto = presto;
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

    /// How long connecting may take; `None` waits as long as the system
    /// does.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }

    /// How long each request may wait for its response, and how long a
    /// busy coordinator's 502, 503 and 504 are retried. Trino answers a
    /// request for results within a second or so whether or not it has
    /// any, so this bounds a coordinator gone silent, not a long query.
    pub fn poll_timeout(&mut self, d: Duration) -> &mut Self {
        self.poll_timeout = d.max(Duration::from_millis(1));
        self
    }

    /// The largest response body taken, in bytes.
    pub fn max_response(&mut self, n: usize) -> &mut Self {
        // Positions in a page are kept in 32 bits.
        self.max_response = n.clamp(1024, u32::MAX as usize >> 1);
        self
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `trino://user:pass@host:8443/catalog/schema?source=app`.
    /// `trino://` is HTTPS on port 443 by default; with `ssl=false`, or an
    /// `http://` URL, plain HTTP on port 8080. `presto://` is the same for
    /// PrestoDB. The options are `ssl` (`true`, `false`, or `insecure` to
    /// skip checking the certificate), `source`, `client_tags` (separated
    /// by commas), `session` (`name:value` pairs separated by commas),
    /// `time_zone`, `access_token`, `KerberosRemoteServiceName`,
    /// `KerberosPrincipal`, `KerberosServicePrincipalPattern`, `spooling` (`true` or `false`), `poll_timeout`, `connect_timeout`,
    /// `max_response_size`, `tls_ca` and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as trino://"))?;
        let mut c = Config::new();
        c.tls = Tls::Verify;
        match scheme.to_ascii_lowercase().as_str() {
            "trino" | "https" => {}
            "presto" => c.presto = true,
            "http" => c.tls = Tls::Off,
            _ => return Err(Error::Config("an unknown scheme")),
        }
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
        if host.is_empty() || host.contains(['/', ' ', ',']) {
            return Err(Error::Config("an invalid host"));
        }
        c.host = decode(host, false)?;
        let mut parts = path.trim_matches('/').split('/');
        c.catalog = decode(parts.next().unwrap_or_default(), false)?;
        c.schema = decode(parts.next().unwrap_or_default(), false)?;
        if parts.next().is_some() {
            return Err(Error::Config("the path is /catalog/schema"));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "ssl" | "tls" => {
                    c.tls = match v.as_str() {
                        "true" | "1" => Tls::Verify,
                        "false" | "0" => Tls::Off,
                        "insecure" => Tls::Insecure,
                        _ => return Err(Error::Config("ssl is true, false or insecure")),
                    }
                }
                "source" => c.source = v,
                "client_tags" => c.client_tags = v.split(',').filter(|t| !t.is_empty()).map(str::to_owned).collect(),
                "session" => {
                    for pair in v.split(',').filter(|p| !p.is_empty()) {
                        let (name, value) =
                            pair.split_once(':').ok_or(Error::Config("a session property is name:value"))?;
                        if name.is_empty() {
                            return Err(Error::Config("a session property is name:value"));
                        }
                        c.session.push((name.into(), value.into()));
                    }
                }
                "time_zone" => c.time_zone = v,
                "access_token" => c.access_token = v,
                // As the Trino JDBC driver names them. The host is used as
                // given, never canonicalized through DNS.
                "KerberosRemoteServiceName" | "kerberos_service" => c.kerberos_service = v,
                "KerberosPrincipal" | "kerberos_principal" => c.kerberos_principal = v,
                "KerberosServicePrincipalPattern" => c.kerberos_pattern = v,
                "KerberosUseCanonicalHostname" => {}
                "spooling" | "encoding" => match v.as_str() {
                    "true" => {
                        c.spooling = true;
                        c.spool_encodings = ALL_ENCODINGS;
                    }
                    "false" | "" => c.spooling = false,
                    e => {
                        c.spool_encodings = encodings(e)?;
                        c.spooling = true;
                    }
                },
                "poll_timeout" => {
                    let d = duration(&v)?;
                    if d.is_zero() {
                        return Err(Error::Config("an invalid poll_timeout"));
                    }
                    c.poll_timeout = d;
                }
                "connect_timeout" => c.connect_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "max_response_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_response_size"))?;
                    c.max_response(n);
                }
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                "pool_max_conns" | "pool_min_conns" | "pool_max_conn_lifetime" | "pool_max_conn_idle_time" => {}
                _ => return Err(Error::Config("an unknown option")),
            }
        }
        c.port = match port {
            Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
            None if c.tls == Tls::Off => 8080,
            None => 443,
        };
        if c.user.is_empty() {
            return Err(Error::Config("Trino needs a user"));
        }
        if !c.password.is_empty() && c.tls == Tls::Off {
            return Err(Error::Config("a password needs HTTPS, which Trino requires for it"));
        }
        Ok(c)
    }
}

/// A duration: a number of seconds, or a number and `ms`, `s`, `m` or `h`.
fn duration(v: &str) -> Result<Duration> {
    let bad = || Error::Config("an invalid duration");
    let (num, unit) = v.find(|c: char| !c.is_ascii_digit()).map_or((v, ""), |i| v.split_at(i));
    let n: u64 = num.parse().map_err(|_| bad())?;
    Ok(match unit {
        "" | "s" => Duration::from_secs(n),
        "ms" => Duration::from_millis(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        "h" => Duration::from_secs(n.saturating_mul(3600)),
        _ => return Err(bad()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let c: Config = "trino://ada:p%40ss@h.example:8443/hive/sales?source=app&session=a:1,b:x&client_tags=t1,t2"
            .parse()
            .unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("h.example", 8443, Tls::Verify));
        assert_eq!((c.user.as_str(), c.password.as_str()), ("ada", "p@ss"));
        assert_eq!((c.catalog.as_str(), c.schema.as_str()), ("hive", "sales"));
        assert_eq!(c.session, [("a".into(), "1".into()), ("b".into(), "x".into())]);
        assert_eq!(c.client_tags, ["t1", "t2"]);
        let c: Config = "trino://u@[::1]?ssl=false&poll_timeout=5s".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("::1", 8080, Tls::Off));
        assert_eq!(c.poll_timeout, Duration::from_secs(5));
        let c: Config = "presto://u@h/c".parse().unwrap();
        assert!(c.presto);
        assert_eq!((c.port, c.catalog.as_str(), c.schema.as_str()), (443, "c", ""));
        for bad in [
            "mysql://u@h",
            "h:8080",
            "trino://u@h:x",
            "trino://u@h:0",
            "trino://u@h/a/b/c",
            "trino://u@h?ssl=maybe",
            "trino://u@h?bogus=1",
            "trino://u@h?session=x",
            "trino://u@h?poll_timeout=0",
            "http://u:p@h",
            "trino://%zz@h",
            "trino://u@a,b",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
