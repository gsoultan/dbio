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
    /// Kerberos (`$external`), with the ticket in the credential cache:
    /// MongoDB Enterprise. Needs the `gssapi` feature.
    Gssapi,
}

/// Where a Kerberos login finds the server's principal:
/// `authMechanismProperties` `SERVICE_NAME`, `SERVICE_HOST`,
/// `SERVICE_REALM`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kerberos {
    /// The service name, `mongodb` by default.
    pub service_name: String,
    /// The host in the principal, when not the one connected to.
    pub service_host: String,
    /// The realm, when not the default one.
    pub service_realm: String,
}

impl Default for Kerberos {
    fn default() -> Self {
        Kerberos { service_name: "mongodb".into(), service_host: String::new(), service_realm: String::new() }
    }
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

/// Which members of a replica set a connection may read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ReadMode {
    /// The primary only.
    #[default]
    Primary,
    /// The primary, a secondary when there is none.
    PrimaryPreferred,
    /// A secondary only.
    Secondary,
    /// A secondary, the primary when there is none.
    SecondaryPreferred,
    /// Whichever answers fastest, primary or secondary.
    Nearest,
}

impl ReadMode {
    pub(crate) fn name(self) -> &'static str {
        match self {
            ReadMode::Primary => "primary",
            ReadMode::PrimaryPreferred => "primaryPreferred",
            ReadMode::Secondary => "secondary",
            ReadMode::SecondaryPreferred => "secondaryPreferred",
            ReadMode::Nearest => "nearest",
        }
    }
}

/// Where reads go: a mode, the tag sets a secondary must match (the first
/// set any member matches wins; an empty set matches every member), and
/// how far behind the primary a secondary may be.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ReadPreference {
    /// Which members are eligible.
    pub mode: ReadMode,
    /// Tag sets, such as `[[("dc", "ny")], []]`.
    pub tag_sets: Vec<Vec<(String, String)>>,
    /// How stale a secondary may be: 90 seconds at least.
    pub max_staleness: Option<Duration>,
}

/// A wire compression the driver offers the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compressor {
    /// Snappy: fast, light on CPU.
    Snappy,
    /// zlib. Replies are inflated; requests go in stored blocks, which
    /// cost no CPU to make.
    Zlib,
    /// zstd. Replies are read; requests go in raw blocks, which cost no
    /// CPU to make.
    Zstd,
}

impl Compressor {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Compressor::Snappy => "snappy",
            Compressor::Zlib => "zlib",
            Compressor::Zstd => "zstd",
        }
    }
    pub(crate) fn id(self) -> u8 {
        match self {
            Compressor::Snappy => 1,
            Compressor::Zlib => 2,
            Compressor::Zstd => 3,
        }
    }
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
    pub(crate) kerberos: Kerberos,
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
    pub(crate) read_preference: ReadPreference,
    pub(crate) retry_writes: bool,
    pub(crate) retry_reads: bool,
    pub(crate) server_selection_timeout: Duration,
    pub(crate) local_threshold: Duration,
    /// How often a [`Monitor`](crate::Monitor) looks at each server.
    pub(crate) heartbeat: Duration,
    pub(crate) compressors: Vec<Compressor>,
    /// The host of a `mongodb+srv` URL, whose SRV records name the hosts.
    pub(crate) srv: String,
    pub(crate) srv_service_name: String,
    pub(crate) srv_max_hosts: usize,
    pub(crate) dns_servers: Vec<std::net::SocketAddr>,
    /// Whether the URL set these, which a DNS TXT record then may not.
    pub(crate) url_auth_source: bool,
    pub(crate) url_replica_set: bool,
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
            .field("read_preference", &self.read_preference)
            .field("retry_writes", &self.retry_writes)
            .field("compressors", &self.compressors)
            .field("srv", &self.srv)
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
            kerberos: Kerberos::default(),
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
            read_preference: ReadPreference::default(),
            retry_writes: true,
            retry_reads: true,
            server_selection_timeout: Duration::from_secs(30),
            local_threshold: Duration::from_millis(15),
            heartbeat: Duration::from_secs(10),
            compressors: Vec::new(),
            srv: String::new(),
            srv_service_name: "mongodb".into(),
            srv_max_hosts: 0,
            dns_servers: Vec::new(),
            url_auth_source: false,
            url_replica_set: false,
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
    /// Where a Kerberos login finds the server's principal.
    pub fn kerberos(&mut self, k: Kerberos) -> &mut Self {
        self.kerberos = k;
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

    /// Where reads go: the primary unless set. A mode other than primary
    /// connects to a member the mode allows, chosen among those that
    /// answer within [`local_threshold`](Self::local_threshold) of the
    /// fastest; writes on such a connection fail unless it is the primary.
    pub fn read_preference(&mut self, rp: ReadPreference) -> &mut Self {
        self.read_preference = rp;
        self
    }
    /// Whether a write that fails on the network, or as the primary steps
    /// down, is sent once more, on a new connection to the primary: on
    /// unless set. Needs a replica set or a sharded cluster; each write
    /// carries a session id and a transaction number, so the server never
    /// applies it twice.
    pub fn retry_writes(&mut self, on: bool) -> &mut Self {
        self.retry_writes = on;
        self
    }
    /// Whether a read that fails the same way is sent once more: on unless
    /// set.
    pub fn retry_reads(&mut self, on: bool) -> &mut Self {
        self.retry_reads = on;
        self
    }
    /// How long connecting may look for a server the read preference
    /// allows, through an election: 30 seconds unless set.
    pub fn server_selection_timeout(&mut self, d: Duration) -> &mut Self {
        self.server_selection_timeout = d;
        self
    }
    /// How much slower than the fastest a member may answer and still be
    /// chosen: 15 ms unless set.
    pub fn local_threshold(&mut self, d: Duration) -> &mut Self {
        self.local_threshold = d;
        self
    }
    /// How often a [`Monitor`](crate::Monitor) says hello to each server
    /// (`heartbeatFrequencyMS`): 10 seconds by default, 500 ms at least.
    pub fn heartbeat_frequency(&mut self, d: Duration) -> &mut Self {
        self.heartbeat = d.max(Duration::from_millis(500));
        self
    }
    /// The wire compressions to offer, in order of preference: none unless
    /// set. The server picks the first it also has.
    pub fn compressors(&mut self, c: &[Compressor]) -> &mut Self {
        self.compressors = c.to_vec();
        self
    }
    /// The DNS servers a `mongodb+srv` URL is resolved with, in place of
    /// those of `/etc/resolv.conf`.
    pub fn dns_servers(&mut self, servers: &[std::net::SocketAddr]) -> &mut Self {
        self.dns_servers = servers.to_vec();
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
            Some(Mechanism::Plain | Mechanism::X509 | Mechanism::Gssapi) => "$external",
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
            "authsource" => {
                self.auth_source = value.into();
                self.url_auth_source = true;
            }
            "authmechanism" => {
                self.mechanism = Some(match value.to_ascii_uppercase().as_str() {
                    "SCRAM-SHA-256" => Mechanism::ScramSha256,
                    "SCRAM-SHA-1" => Mechanism::ScramSha1,
                    "PLAIN" => Mechanism::Plain,
                    "MONGODB-X509" => Mechanism::X509,
                    "GSSAPI" => Mechanism::Gssapi,
                    _ => {
                        return Err(Error::Config(
                            "authMechanism is SCRAM-SHA-256, SCRAM-SHA-1, PLAIN, MONGODB-X509 or GSSAPI",
                        ));
                    }
                })
            }
            "authmechanismproperties" => {
                for pair in value.split(',').filter(|p| !p.is_empty()) {
                    let (k, v) =
                        pair.split_once(':').ok_or(Error::Config("an authMechanismProperties entry is key:value"))?;
                    match k {
                        "SERVICE_NAME" => self.kerberos.service_name = v.into(),
                        "SERVICE_HOST" => self.kerberos.service_host = v.into(),
                        "SERVICE_REALM" => self.kerberos.service_realm = v.into(),
                        // Host names are used as given.
                        "CANONICALIZE_HOST_NAME" if matches!(v, "false" | "none") => {}
                        _ => return Err(Error::Config("an authMechanismProperties entry this driver does not know")),
                    }
                }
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
            "replicaset" => {
                self.replica_set = value.into();
                self.url_replica_set = true;
            }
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
                // Those this driver does not have are left for the
                // server to pass over.
                self.compressors.clear();
                for c in value.split(',') {
                    match c.trim().to_ascii_lowercase().as_str() {
                        "snappy" => self.compressors.push(Compressor::Snappy),
                        "zlib" => self.compressors.push(Compressor::Zlib),
                        "zstd" => self.compressors.push(Compressor::Zstd),
                        _ => {}
                    }
                }
            }
            "serverselectiontimeoutms" => {
                self.server_selection_timeout = ms(value)?.unwrap_or(Duration::from_secs(30));
            }
            "heartbeatfrequencyms" => {
                let d = value.parse::<u64>().map_err(|_| Error::Config("heartbeatFrequencyMS is not a number"))?;
                if d < 500 {
                    return Err(Error::Config("heartbeatFrequencyMS below 500"));
                }
                self.heartbeat = Duration::from_millis(d);
            }
            "localthresholdms" => {
                let d = value.parse::<u64>().map_err(|_| Error::Config("localThresholdMS is not a number"))?;
                self.local_threshold = Duration::from_millis(d);
            }
            "retrywrites" => self.retry_writes = boolean(value)?,
            "retryreads" => self.retry_reads = boolean(value)?,
            "readpreference" => {
                self.read_preference.mode = match value.to_ascii_lowercase().as_str() {
                    "primary" => ReadMode::Primary,
                    "primarypreferred" => ReadMode::PrimaryPreferred,
                    "secondary" => ReadMode::Secondary,
                    "secondarypreferred" => ReadMode::SecondaryPreferred,
                    "nearest" => ReadMode::Nearest,
                    _ => return Err(Error::Config("an unknown readPreference")),
                }
            }
            "readpreferencetags" => {
                let mut set = Vec::new();
                for pair in value.split(',').filter(|p| !p.is_empty()) {
                    let (k, v) =
                        pair.split_once(':').ok_or(Error::Config("a read preference tag is not name:value"))?;
                    set.push((k.into(), v.into()));
                }
                self.read_preference.tag_sets.push(set);
            }
            "maxstalenessseconds" => {
                let n = value.parse::<i64>().map_err(|_| Error::Config("maxStalenessSeconds is not a number"))?;
                self.read_preference.max_staleness = match n {
                    -1 => None,
                    n if n >= 90 => Some(Duration::from_secs(n as u64)),
                    _ => return Err(Error::Config("maxStalenessSeconds is at least 90, or -1 for none")),
                };
            }
            "srvservicename" => self.srv_service_name = value.into(),
            "srvmaxhosts" => {
                self.srv_max_hosts = value.parse().map_err(|_| Error::Config("srvMaxHosts is not a number"))?;
            }
            "loadbalanced" => {
                if boolean(value)? {
                    return Err(Error::Unsupported("loadBalanced: connect to the load balancer's hosts directly"));
                }
            }
            // Settings for the pool, read by whatever builds it, and those
            // this driver has no use for.
            "maxpoolsize"
            | "minpoolsize"
            | "maxidletimems"
            | "waitqueuetimeoutms"
            | "maxconnecting"
            | "serverselectiontryonce"
            | "zlibcompressionlevel"
            | "uuidrepresentation"
            | "timeoutms" => {}
            _ => {
                // Unknown options are ignored, as the URI specification asks.
            }
        }
        Ok(())
    }

    fn parse_url(rest: &str, srv: bool) -> Result<Self> {
        let mut cfg = Config::new();
        cfg.hosts.clear();
        if srv {
            // TLS is on for a seed list from DNS, unless the URL turns it
            // off.
            cfg.tls = Tls::Verify;
        }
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
        if srv {
            let host = dec(hosts)?;
            if host.is_empty() || host.contains([',', ':']) {
                return Err(Error::Config("a mongodb+srv URL names one host, without a port"));
            }
            cfg.srv = host.trim_end_matches('.').to_ascii_lowercase();
        } else {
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
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            cfg.set(&k, &v)?;
        }
        if srv && cfg.direct {
            return Err(Error::Config("directConnection is not for a mongodb+srv URL"));
        }
        if !srv && (cfg.srv_max_hosts > 0 || cfg.srv_service_name != "mongodb") {
            return Err(Error::Config("srvMaxHosts and srvServiceName are for a mongodb+srv URL"));
        }
        Ok(cfg)
    }

    /// Applies the options of a DNS TXT record: `authSource`,
    /// `replicaSet` and `loadBalanced` only, and not over the URL's own.
    pub(crate) fn apply_txt(&mut self, txt: &str) -> Result<()> {
        for pair in txt.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding in a TXT record"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding in a TXT record"))?;
            match k.to_ascii_lowercase().as_str() {
                "authsource" if !self.url_auth_source => self.auth_source = v.into_owned(),
                "replicaset" if !self.url_replica_set => self.replica_set = v.into_owned(),
                "authsource" | "replicaset" => {}
                "loadbalanced" => self.set("loadbalanced", &v)?,
                _ => return Err(Error::Config("a DNS TXT record with an option other than authSource or replicaSet")),
            }
        }
        Ok(())
    }
}

fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
    percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        if let Some(rest) = s.strip_prefix("mongodb+srv://") {
            return Self::parse_url(rest, true);
        }
        match s.strip_prefix("mongodb://") {
            Some(rest) => Self::parse_url(rest, false),
            None => Err(Error::Config("a MongoDB URL starts with mongodb:// or mongodb+srv://")),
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

        let c: Config = "mongodb://h/?readPreference=secondaryPreferred&readPreferenceTags=dc:ny,rack:1\
                         &readPreferenceTags=&maxStalenessSeconds=120&retryWrites=false&compressors=zstd,snappy,zlib\
                         &serverSelectionTimeoutMS=5000&localThresholdMS=30"
            .parse()
            .unwrap();
        assert_eq!(c.read_preference.mode, ReadMode::SecondaryPreferred);
        assert_eq!(
            c.read_preference.tag_sets,
            vec![vec![("dc".to_string(), "ny".to_string()), ("rack".to_string(), "1".to_string())], vec![]]
        );
        assert_eq!(c.read_preference.max_staleness, Some(Duration::from_secs(120)));
        assert!(!c.retry_writes && c.retry_reads);
        assert_eq!(c.compressors, vec![Compressor::Zstd, Compressor::Snappy, Compressor::Zlib]);
        assert_eq!(c.server_selection_timeout, Duration::from_secs(5));
        assert_eq!(c.local_threshold, Duration::from_millis(30));

        let mut c: Config = "mongodb+srv://u:p@Cluster0.Example.com./shop?authSource=admin".parse().unwrap();
        assert_eq!(c.srv, "cluster0.example.com");
        assert_eq!(c.tls, Tls::Verify);
        assert!(c.hosts.is_empty());
        c.apply_txt("authSource=other&replicaSet=rs9").unwrap();
        assert_eq!((c.auth_source.as_str(), c.replica_set.as_str()), ("admin", "rs9"));
        assert!(c.apply_txt("w=2").is_err());
        let c: Config = "mongodb+srv://h.example.com/?tls=false&srvMaxHosts=2&srvServiceName=mdb".parse().unwrap();
        assert_eq!((c.tls, c.srv_max_hosts, c.srv_service_name.as_str()), (Tls::Off, 2, "mdb"));
    }

    #[test]
    fn refusals_never_quote_the_url() {
        let e = "mongodb://u:hunter2@h:notaport/d".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("mongodb+srv://u:p@a.example.com:27017/d".parse::<Config>().is_err());
        assert!("mongodb+srv://u:p@a.example.com,b.example.com/d".parse::<Config>().is_err());
        assert!("mongodb+srv://u:p@a.example.com/d?directConnection=true".parse::<Config>().is_err());
        assert!("mongodb://h/?srvMaxHosts=2".parse::<Config>().is_err());
        assert!("mongodb://h/?readPreference=fastest".parse::<Config>().is_err());
        assert!("mongodb://h/?maxStalenessSeconds=10".parse::<Config>().is_err());
        assert!("postgres://u:p@h/d".parse::<Config>().is_err());
        assert!("mongodb://u:p@a,,b/d".parse::<Config>().is_err());
        let c: Config =
            "mongodb://dbio%40EX.COM@h/d?authMechanism=GSSAPI&authMechanismProperties=SERVICE_NAME:mongo,SERVICE_REALM:EX.COM"
                .parse()
                .unwrap();
        assert_eq!(c.mechanism, Some(Mechanism::Gssapi));
        assert_eq!(c.auth_db(), "$external");
        assert_eq!(c.kerberos.service_name, "mongo");
        assert_eq!(c.kerberos.service_realm, "EX.COM");
        assert!("mongodb://h/d?authMechanism=GSSAPI&authMechanismProperties=NOPE:1".parse::<Config>().is_err());
        assert!("mongodb://h/d?authMechanism=NTLM".parse::<Config>().is_err());
        assert!("mongodb://h/a.b".parse::<Config>().is_err());
    }
}
