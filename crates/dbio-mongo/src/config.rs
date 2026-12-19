//! Connection settings and their parsing.

use crate::error::{Error, Result};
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
    /// TLS, the certificate checked against the roots but not the name
    /// (`tlsAllowInvalidHostnames`).
    VerifyCa,
    /// TLS to whoever answers: encrypted, nothing verified (`tlsInsecure`).
    Insecure,
}

/// How a login proves who it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Mechanism {
    /// SCRAM with SHA-256, the password run through SASLprep.
    ScramSha256,
    /// SCRAM with SHA-1, over MongoDB's MD5 digest of the password.
    ScramSha1,
    /// The password in the clear, for LDAP (`$external`); use it over TLS.
    Plain,
    /// The client's TLS certificate (`$external`).
    X509,
}

/// What a write waits for before the server answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum W {
    /// This many members, 0 for none: `w: 1`.
    Nodes(u32),
    /// A majority of the voting members: `w: "majority"`.
    Majority,
    /// A tag set's name.
    Tag(String),
}

/// The largest message the driver reads before the server says its own
/// limit: 48 MB, what every server since 3.6 says.
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 48_000_000;

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL with `str::parse`:
///
/// ```text
/// mongodb://user:password@host1:27017,host2:27017/database?authSource=admin&replicaSet=rs0&tls=true
/// ```
///
/// With more than one host, the driver connects to the first that is
/// the writable primary, following a secondary's word on where the
/// primary is. `directConnection=true` takes the first host that answers,
/// whatever it is. `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) hosts: Vec<(String, u16)>,
    pub(crate) database: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) auth_source: String,
    pub(crate) mechanism: Option<Mechanism>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) tls_cert: Option<PathBuf>,
    pub(crate) tls_server_name: String,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) app_name: String,
    pub(crate) direct: bool,
    pub(crate) replica_set: String,
    pub(crate) w: Option<W>,
    pub(crate) journal: Option<bool>,
    pub(crate) w_timeout: Option<Duration>,
    pub(crate) read_concern: String,
    pub(crate) max_message_size: usize,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("hosts", &self.hosts)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("auth_source", &self.auth_source)
            .field("mechanism", &self.mechanism)
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("direct", &self.direct)
            .field("replica_set", &self.replica_set)
            .field("w", &self.w)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// Defaults: `localhost:27017`, no database (`test`), no login, no TLS.
    pub fn new() -> Self {
        Self {
            hosts: vec![("localhost".into(), 27017)],
            database: String::new(),
            user: String::new(),
            password: String::new(),
            auth_source: String::new(),
            mechanism: None,
            tls: Tls::Off,
            tls_ca: None,
            tls_cert: None,
            tls_server_name: String::new(),
            // A host that never answers cannot hang the caller.
            connect_timeout: Some(Duration::from_secs(10)),
            io_timeout: None,
            app_name: String::new(),
            direct: false,
            replica_set: String::new(),
            w: None,
            journal: None,
            w_timeout: None,
            read_concern: String::new(),
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        }
    }

    /// The one server to connect to, in place of any others.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts.clear();
        self.add_host(host, port)
    }
    /// Another server to try: the writable primary among them is used.
    pub fn add_host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts.push((host.trim_start_matches('[').trim_end_matches(']').into(), port));
        self
    }
    /// The default database, [`Conn::default_db`](crate::Conn::default_db):
    /// `test` unless set. Logins check against it unless
    /// [`auth_source`](Self::auth_source) is set, and against `admin` if
    /// neither is.
    pub fn database(&mut self, database: &str) -> &mut Self {
        self.database = database.into();
        self
    }
    /// The user to log in as.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = password.into();
        self
    }
    /// The database the user is defined in: the URL's database unless set,
    /// `admin` if it has none, `$external` for PLAIN and X.509.
    pub fn auth_source(&mut self, db: &str) -> &mut Self {
        self.auth_source = db.into();
        self
    }
    /// The login mechanism: SCRAM-SHA-256 if the server offers it for the
    /// user, SCRAM-SHA-1 otherwise, unless set.
    pub fn mechanism(&mut self, m: Mechanism) -> &mut Self {
        self.mechanism = Some(m);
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
    /// A PEM file holding the client's certificate and its key, for X.509
    /// logins.
    pub fn tls_cert(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.tls_cert = Some(path.into());
        self
    }
    /// The name the server's certificate is checked against; the host
    /// unless set.
    pub fn tls_server_name(&mut self, name: &str) -> &mut Self {
        self.tls_server_name = name.into();
        self
    }
    /// How long connecting to one host and logging in may take: 10 seconds
    /// unless set.
    pub fn connect_timeout(&mut self, d: Duration) -> &mut Self {
        self.connect_timeout = Some(d);
        self
    }
    /// How long one read or write on the socket may block; `None` waits for
    /// ever. A timeout closes the connection.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }
    /// The application's name, which the server logs and shows in
    /// `currentOp`.
    pub fn app_name(&mut self, name: &str) -> &mut Self {
        self.app_name = name.into();
        self
    }
    /// Whether to use the first host that answers, whatever its role.
    pub fn direct_connection(&mut self, on: bool) -> &mut Self {
        self.direct = on;
        self
    }
    /// The replica set the hosts must belong to; any set unless named.
    pub fn replica_set(&mut self, name: &str) -> &mut Self {
        self.replica_set = name.into();
        self
    }
    /// The write concern sent with every write: the server's default
    /// unless set.
    pub fn write_concern(&mut self, w: Option<W>, journal: Option<bool>, timeout: Option<Duration>) -> &mut Self {
        self.w = w;
        self.journal = journal;
        self.w_timeout = timeout;
        self
    }
    /// The read concern level sent with every read, such as `majority`:
    /// the server's default unless set.
    pub fn read_concern(&mut self, level: &str) -> &mut Self {
        self.read_concern = level.into();
        self
    }
    /// The largest message read from the server, bounding the memory a
    /// hostile one can make the driver take: 48 MB unless set, and never
    /// more than the server's own limit.
    pub fn max_message_size(&mut self, n: usize) -> &mut Self {
        self.max_message_size = n.clamp(1 << 16, i32::MAX as usize);
        self
    }

    /// Whether a write concern is set.
    pub(crate) fn has_write_concern(&self) -> bool {
        self.w.is_some() || self.journal.is_some() || self.w_timeout.is_some()
    }

    /// The database a login checks against.
    pub(crate) fn auth_db(&self) -> &str {
        match self.mechanism {
            _ if !self.auth_source.is_empty() => &self.auth_source,
            Some(Mechanism::Plain | Mechanism::X509) => "$external",
            _ if !self.database.is_empty() => &self.database,
            _ => "admin",
        }
    }

    /// The default database: the URL's, `test` if it has none.
    pub(crate) fn default_db(&self) -> &str {
        if self.database.is_empty() { "test" } else { &self.database }
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let ms = |v: &str| -> Result<Option<Duration>> {
            let d = v.parse::<u64>().map_err(|_| Error::Config("a timeout is not a number of milliseconds"))?;
            Ok((d != 0).then(|| Duration::from_millis(d)))
        };
        let boolean = |v: &str| match v.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            _ => Err(Error::Config("a setting is not true or false")),
        };
        // Option names are case-insensitive.
        match key.to_ascii_lowercase().as_str() {
            "authsource" => self.auth_source = value.into(),
            "authmechanism" => {
                self.mechanism = Some(match value.to_ascii_uppercase().as_str() {
                    "SCRAM-SHA-256" => Mechanism::ScramSha256,
                    "SCRAM-SHA-1" => Mechanism::ScramSha1,
                    "PLAIN" => Mechanism::Plain,
                    "MONGODB-X509" => Mechanism::X509,
                    _ => {
                        return Err(Error::Config(
                            "authMechanism is SCRAM-SHA-256, SCRAM-SHA-1, PLAIN or MONGODB-X509",
                        ));
                    }
                })
            }
            "tls" | "ssl" => {
                if boolean(value)? {
                    if self.tls == Tls::Off {
                        self.tls = Tls::Verify;
                    }
                } else {
                    self.tls = Tls::Off;
                }
            }
            "tlsinsecure" | "tlsallowinvalidcertificates" | "sslallowinvalidcertificates" => {
                if boolean(value)? {
                    self.tls = Tls::Insecure;
                }
            }
            "tlsallowinvalidhostnames" | "sslallowinvalidhostnames" => {
                if boolean(value)? && self.tls != Tls::Insecure {
                    self.tls = Tls::VerifyCa;
                }
            }
            "tlscafile" | "sslcafile" => self.tls_ca = Some(value.into()),
            "tlscertificatekeyfile" | "sslpemkeyfile" => self.tls_cert = Some(value.into()),
            "connecttimeoutms" => self.connect_timeout = ms(value)?,
            "sockettimeoutms" => self.io_timeout = ms(value)?,
            "appname" => self.app_name = value.into(),
            "directconnection" => self.direct = boolean(value)?,
            "replicaset" => self.replica_set = value.into(),
            "w" => {
                self.w = Some(match value.parse::<u32>() {
                    Ok(n) => W::Nodes(n),
                    Err(_) if value == "majority" => W::Majority,
                    Err(_) => W::Tag(value.into()),
                })
            }
            "journal" | "j" => self.journal = Some(boolean(value)?),
            "wtimeoutms" | "wtimeout" => self.w_timeout = ms(value)?,
            "readconcernlevel" => self.read_concern = value.into(),
            "compressors" => {
                // Compression is negotiated: a server is free to compress
                // nothing, and this driver asks for none.
            }
            // Settings for the pool, read by whatever builds it; for
            // discovery and retries, which a connection to the primary
            // does not need; and the read preference: reads go to the
            // primary, which serves every one of them.
            "maxpoolsize"
            | "minpoolsize"
            | "maxidletimems"
            | "waitqueuetimeoutms"
            | "maxconnecting"
            | "serverselectiontimeoutms"
            | "serverselectiontryonce"
            | "heartbeatfrequencyms"
            | "localthresholdms"
            | "retrywrites"
            | "retryreads"
            | "readpreference"
            | "readpreferencetags"
            | "maxstalenessseconds"
            | "authmechanismproperties"
            | "zlibcompressionlevel"
            | "uuidrepresentation"
            | "loadbalanced"
            | "srvmaxhosts"
            | "srvservicename"
            | "timeoutms" => {}
            _ => {
                // Unknown options are ignored, as the URI specification asks.
            }
        }
        Ok(())
    }

    fn parse_url(rest: &str) -> Result<Self> {
        let mut cfg = Config::new();
        cfg.hosts.clear();
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let hosts = match authority.rsplit_once('@') {
            Some((userinfo, hosts)) => {
                let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                cfg.user = dec(user)?.into_owned();
                cfg.password = dec(pass)?.into_owned();
                hosts
            }
            None => authority,
        };
        let db = dec(path)?;
        if !db.is_empty() {
            if db.contains(['/', '\\', ' ', '"', '$', '.']) {
                return Err(Error::Config("a database name holds a character MongoDB refuses"));
            }
            cfg.database = db.into_owned();
        }
        for h in hosts.split(',') {
            if h.is_empty() {
                return Err(Error::Config("an empty host"));
            }
            let (host, port) = split_host_port(h)?;
            cfg.hosts.push((dec(host)?.into_owned(), port.unwrap_or(27017)));
        }
        if cfg.hosts.is_empty() {
            cfg.hosts.push(("localhost".into(), 27017));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            cfg.set(&k, &v)?;
        }
        Ok(cfg)
    }
}

fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
    percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        if s.starts_with("mongodb+srv://") {
            return Err(Error::Unsupported("mongodb+srv:// needs DNS SRV lookups; list the hosts in a mongodb:// URL"));
        }
        match s.strip_prefix("mongodb://") {
            Some(rest) => Self::parse_url(rest),
            None => Err(Error::Config("a MongoDB URL starts with mongodb://")),
        }
    }
}

fn split_host_port(s: &str) -> Result<(&str, Option<u16>)> {
    let parse = |p: &str| p.parse::<u16>().map(Some).map_err(|_| Error::Config("port is not a number"));
    if let Some(rest) = s.strip_prefix('[') {
        let (h, after) = rest.split_once(']').ok_or_else(|| Error::Config("unclosed [ in host"))?;
        return match after.strip_prefix(':') {
            Some(p) => Ok((h, parse(p)?)),
            None if after.is_empty() => Ok((h, None)),
            None => Err(Error::Config("junk after ] in host")),
        };
    }
    match s.rsplit_once(':') {
        Some((h, p)) => Ok((h, parse(p)?)),
        None => Ok((s, None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url() {
        let c: Config = "mongodb://s%40a:p%3Ass@db1:27018,[::1],db3/shop?authSource=admin&replicaSet=rs0\
                         &socketTimeoutMS=5000&w=majority&journal=true&appName=demo&tls=true"
            .parse()
            .unwrap();
        assert_eq!(c.user, "s@a");
        assert_eq!(c.password, "p:ss");
        assert_eq!(c.hosts, vec![("db1".to_string(), 27018), ("::1".to_string(), 27017), ("db3".to_string(), 27017)]);
        assert_eq!(c.database, "shop");
        assert_eq!(c.auth_db(), "admin");
        assert_eq!(c.replica_set, "rs0");
        assert_eq!(c.io_timeout, Some(Duration::from_secs(5)));
        assert_eq!(c.w, Some(W::Majority));
        assert_eq!(c.journal, Some(true));
        assert_eq!(c.tls, Tls::Verify);
        assert!(!format!("{c:?}").contains("p:ss"));

        let c: Config = "mongodb://u:p@h/shop".parse().unwrap();
        assert_eq!(c.auth_db(), "shop");
        let c: Config = "mongodb://u:p@h".parse().unwrap();
        assert_eq!((c.default_db(), c.auth_db()), ("test", "admin"));
        let c: Config = "mongodb://u:p@h/?authMechanism=PLAIN".parse().unwrap();
        assert_eq!(c.auth_db(), "$external");
        let c: Config = "mongodb://h/?tls=true&tlsAllowInvalidHostnames=true".parse().unwrap();
        assert_eq!(c.tls, Tls::VerifyCa);
    }

    #[test]
    fn refusals_never_quote_the_url() {
        let e = "mongodb://u:hunter2@h:notaport/d".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("mongodb+srv://u:p@cluster.example.com/d".parse::<Config>().is_err());
        assert!("postgres://u:p@h/d".parse::<Config>().is_err());
        assert!("mongodb://u:p@a,,b/d".parse::<Config>().is_err());
        assert!("mongodb://h/d?authMechanism=GSSAPI".parse::<Config>().is_err());
        assert!("mongodb://h/a.b".parse::<Config>().is_err());
    }
}
