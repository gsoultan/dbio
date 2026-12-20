//! Connection settings and their parsing.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// The administrative privilege a session logs on with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Role {
    /// An ordinary session.
    #[default]
    None,
    /// `SYSDBA`.
    SysDba,
    /// `SYSOPER`.
    SysOper,
}

/// What a session that comes from Database Resident Connection Pooling
/// (DRCP) may hold over from its last user.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Purity {
    /// A fresh session, nothing kept: the default.
    #[default]
    New,
    /// A session of the same connection class as it was left, cursors and
    /// package state included.
    Reuse,
}

/// How much the client wants Oracle's native network encryption or data
/// integrity, as `SQLNET.ENCRYPTION_CLIENT` and
/// `SQLNET.CRYPTO_CHECKSUM_CLIENT` say it: the server's own setting decides
/// with it whether the service is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum NativeSecurity {
    /// Never.
    Rejected,
    /// If the server asks for it: the default.
    #[default]
    Accepted,
    /// If the server allows it.
    Requested,
    /// Always: the connection fails without it.
    Required,
}

/// Whether the connection runs over TLS (the listener's TCPS port), and
/// what of the server's certificate is checked.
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

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL with `str::parse`:
///
/// ```text
/// oracle://user:password@host:1521/service?prefetch_rows=256&tls=verify
/// ```
///
/// The path is the service name, such as `FREEPDB1`; `sid=` names an
/// instance instead, for old setups. `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) service: String,
    pub(crate) sid: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) role: Role,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) tls_server_name: String,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) prefetch_rows: u32,
    pub(crate) program: String,
    pub(crate) statement_cache_capacity: usize,
    pub(crate) max_value_size: usize,
    /// DRCP: a pooled server, with its connection class and purity.
    pub(crate) pooled: bool,
    pub(crate) cclass: String,
    pub(crate) purity: Purity,
    /// Native encryption (AES) and checksums (SHA-2), by the advanced
    /// negotiation.
    pub(crate) native_encryption: NativeSecurity,
    pub(crate) native_checksum: NativeSecurity,
    /// A Kerberos logon: the user is the ticket's, no password.
    pub(crate) kerberos: bool,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("service", &self.service)
            .field("sid", &self.sid)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("role", &self.role)
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("prefetch_rows", &self.prefetch_rows)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// The statement cache's default size. Each cached statement holds a
/// cursor open on the server, which counts against its `OPEN_CURSORS`
/// (300 by default).
pub const DEFAULT_STATEMENT_CACHE: usize = 64;

/// How many rows a query fetches in each round trip unless set.
pub const DEFAULT_PREFETCH_ROWS: u32 = 256;

impl Config {
    /// Defaults: `localhost:1521`, no service, user or password, no TLS.
    pub fn new() -> Self {
        Self {
            host: "localhost".into(),
            port: 1521,
            service: String::new(),
            sid: String::new(),
            user: String::new(),
            password: String::new(),
            role: Role::None,
            tls: Tls::Off,
            tls_ca: None,
            tls_server_name: String::new(),
            // A host that never answers cannot hang the caller.
            connect_timeout: Some(Duration::from_secs(15)),
            io_timeout: None,
            prefetch_rows: DEFAULT_PREFETCH_ROWS,
            program: "dbio".into(),
            statement_cache_capacity: DEFAULT_STATEMENT_CACHE,
            max_value_size: 256 << 20,
            pooled: false,
            cclass: String::new(),
            purity: Purity::New,
            native_encryption: NativeSecurity::Accepted,
            native_checksum: NativeSecurity::Accepted,
            kerberos: false,
        }
    }

    /// The listener's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.trim_start_matches('[').trim_end_matches(']').into();
        self.port = port;
        self
    }
    /// The service name the listener routes to, such as `FREEPDB1`.
    pub fn service(&mut self, service: &str) -> &mut Self {
        self.service = service.into();
        self
    }
    /// The instance's SID, for setups that predate service names; used only
    /// when no service is set.
    pub fn sid(&mut self, sid: &str) -> &mut Self {
        self.sid = sid.into();
        self
    }
    /// The user.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = password.into();
        self
    }
    /// The privilege to log on with.
    pub fn role(&mut self, role: Role) -> &mut Self {
        self.role = role;
        self
    }
    /// TLS, for the listener's TCPS port (with the `tls` feature).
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
    /// How long the connect and logon may take: 15 seconds unless set, so a
    /// host that never answers cannot hang the caller.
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
    /// How many rows a query fetches in each round trip: 256 unless set.
    pub fn prefetch_rows(&mut self, n: u32) -> &mut Self {
        self.prefetch_rows = n.clamp(1, 1 << 20);
        self
    }
    /// The program name the server records for the session.
    pub fn program(&mut self, name: &str) -> &mut Self {
        self.program = name.into();
        self
    }
    /// How many statements the connection keeps parsed on the server, each
    /// an open cursor; 0 keeps none, and every statement is parsed again.
    pub fn statement_cache_capacity(&mut self, n: usize) -> &mut Self {
        self.statement_cache_capacity = n;
        self
    }
    /// The largest message read from the server, a row with a large `LONG`
    /// or LOB above all: 256 MiB unless set. It bounds the memory a hostile
    /// server can make the driver take.
    pub fn max_value_size(&mut self, n: usize) -> &mut Self {
        self.max_value_size = n.clamp(64 * 1024, i32::MAX as usize);
        self
    }

    /// Connects to a pooled server of Database Resident Connection Pooling
    /// (DRCP, `(SERVER=POOLED)`), its sessions shared by the connection
    /// class `cclass` (empty for the server's default). The pool must be
    /// started on the server (`DBMS_CONNECTION_POOL.START_POOL`).
    pub fn drcp(&mut self, cclass: &str) -> &mut Self {
        self.pooled = true;
        self.cclass = cclass.into();
        self
    }
    /// Native network encryption: AES-256, -192 or -128, keyed by a
    /// Diffie-Hellman exchange; TLS (`tls`) is the other way to encrypt.
    pub fn native_encryption(&mut self, level: NativeSecurity) -> &mut Self {
        self.native_encryption = level;
        self
    }
    /// Native data integrity: a keyed SHA-256, -384 or -512 checksum on
    /// every packet.
    pub fn native_checksum(&mut self, level: NativeSecurity) -> &mut Self {
        self.native_checksum = level;
        self
    }
    /// Logs on with Kerberos (the `gssapi` feature): the ticket from the
    /// credential cache (`kinit`) or, on Windows, the logged-on user, for
    /// the service the server names (`SQLNET.AUTHENTICATION_KERBEROS5_SERVICE`);
    /// the user and password are not used. The database user is the
    /// principal, `IDENTIFIED EXTERNALLY`.
    pub fn kerberos(&mut self) -> &mut Self {
        self.kerberos = true;
        self
    }
    /// What a DRCP session may hold over from its last user.
    pub fn purity(&mut self, purity: Purity) -> &mut Self {
        self.purity = purity;
        self
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let secs = |v: &str| -> Result<Option<Duration>> {
            let d = v.parse::<u64>().map_err(|_| Error::Config("a timeout is not a number of seconds"))?;
            Ok((d != 0).then(|| Duration::from_secs(d)))
        };
        let number = |v: &str| v.parse::<usize>().map_err(|_| Error::Config("a setting is not a number"));
        match key.to_ascii_lowercase().as_str() {
            "sid" => self.sid = value.into(),
            "service" | "service_name" => self.service = value.into(),
            "role" => {
                self.role = match value.to_ascii_lowercase().as_str() {
                    "" | "none" => Role::None,
                    "sysdba" => Role::SysDba,
                    "sysoper" => Role::SysOper,
                    _ => return Err(Error::Config("unknown role")),
                }
            }
            "tls" | "ssl" => {
                self.tls = match value.to_ascii_lowercase().as_str() {
                    "" | "false" | "off" | "disable" => Tls::Off,
                    "true" | "on" | "require" | "verify" | "verify-full" => Tls::Verify,
                    "verify-ca" | "verify_ca" => Tls::VerifyCa,
                    "insecure" | "skip-verify" => Tls::Insecure,
                    _ => return Err(Error::Config("unknown tls setting")),
                }
            }
            "tls_ca" | "sslrootcert" => self.tls_ca = Some(value.into()),
            "tls_server_name" => self.tls_server_name = value.into(),
            "connect_timeout" | "dial_timeout" => self.connect_timeout = secs(value)?,
            "io_timeout" | "timeout" => self.io_timeout = secs(value)?,
            "prefetch_rows" => {
                let n = number(value)?;
                if n == 0 {
                    return Err(Error::Config("prefetch_rows must be at least 1"));
                }
                self.prefetch_rows = n.min(1 << 20) as u32;
            }
            "program" => self.program = value.into(),
            "statement_cache_capacity" | "statement_cache" => self.statement_cache_capacity = number(value)?,
            "max_value_size" => self.max_value_size = number(value)?.clamp(64 * 1024, i32::MAX as usize),
            "native_encryption" | "encryption_client" | "native_checksum" | "crypto_checksum_client" => {
                let level = match value.to_ascii_lowercase().as_str() {
                    "rejected" | "off" | "false" => NativeSecurity::Rejected,
                    "accepted" | "" => NativeSecurity::Accepted,
                    "requested" => NativeSecurity::Requested,
                    "required" | "on" | "true" => NativeSecurity::Required,
                    _ => return Err(Error::Config("unknown native security level")),
                };
                if key.to_ascii_lowercase().contains("encryption") {
                    self.native_encryption = level;
                } else {
                    self.native_checksum = level;
                }
            }
            "auth" | "authentication" | "authentication_services" => {
                self.kerberos = match value.to_ascii_lowercase().trim_matches(|c| c == '(' || c == ')') {
                    "kerberos" | "kerberos5" | "krb5" => true,
                    "" | "password" | "none" => false,
                    _ => return Err(Error::Config("unknown authentication")),
                }
            }
            "server" => {
                self.pooled = match value.to_ascii_lowercase().as_str() {
                    "pooled" => true,
                    "dedicated" | "" => false,
                    _ => return Err(Error::Config("unknown server type")),
                }
            }
            "pool_connection_class" | "cclass" => self.cclass = value.into(),
            "pool_purity" | "purity" => {
                self.purity = match value.to_ascii_lowercase().as_str() {
                    "new" => Purity::New,
                    "self" | "reuse" => Purity::Reuse,
                    _ => return Err(Error::Config("unknown purity")),
                }
            }
            // Pool settings, read by whatever builds the pool.
            k if k.starts_with("pool_") => {}
            _ => return Err(Error::Config("unknown connection setting")),
        }
        Ok(())
    }

    fn parse_url(rest: &str) -> Result<Self> {
        let mut cfg = Config::new();
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let host = match authority.rsplit_once('@') {
            Some((userinfo, host)) => {
                let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                cfg.user = dec(user)?.into_owned();
                cfg.password = dec(pass)?.into_owned();
                host
            }
            None => authority,
        };
        if !host.is_empty() {
            let (h, p) = split_host_port(host)?;
            cfg.host(&dec(h)?, p.unwrap_or(1521));
        }
        cfg.service = dec(path.trim_matches('/'))?.into_owned();
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            cfg.set(&k, &v)?;
        }
        if cfg.service.is_empty() && cfg.sid.is_empty() {
            return Err(Error::Config("the URL names no service (its path) and no sid"));
        }
        Ok(cfg)
    }

    /// The connect descriptor sent to the listener. Only characters that
    /// cannot end a descriptor value are let through from the settings.
    pub(crate) fn descriptor(&self, host: &str, port: u16, out: &mut String) -> Result<()> {
        use std::fmt::Write;
        let clean = |s: &str, what: &'static str| -> Result<()> {
            if s.bytes().any(|b| matches!(b, b'(' | b')' | b'=' | b'\\' | b'\'' | b'"') || b < 0x20) {
                return Err(Error::Config(what));
            }
            Ok(())
        };
        clean(host, "the host has a character a connect descriptor cannot hold")?;
        clean(&self.service, "the service has a character a connect descriptor cannot hold")?;
        clean(&self.sid, "the sid has a character a connect descriptor cannot hold")?;
        clean(&self.program, "the program has a character a connect descriptor cannot hold")?;
        clean(&self.cclass, "the connection class has a character a connect descriptor cannot hold")?;
        let proto = if self.tls == Tls::Off { "TCP" } else { "TCPS" };
        out.clear();
        let _ = write!(out, "(DESCRIPTION=(ADDRESS=(PROTOCOL={proto})(HOST={host})(PORT={port}))(CONNECT_DATA=");
        if self.service.is_empty() {
            let _ = write!(out, "(SID={})", self.sid);
        } else {
            let _ = write!(out, "(SERVICE_NAME={})", self.service);
        }
        if self.role != Role::None {
            out.push_str("(SERVER=DEDICATED)");
        } else if self.pooled {
            out.push_str("(SERVER=POOLED)");
        }
        let _ = write!(out, "(CID=(PROGRAM={})(HOST=localhost)(USER=dbio))))", self.program);
        Ok(())
    }
}

fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
    percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.strip_prefix("oracle://").or_else(|| s.strip_prefix("ora://")) {
            Some(rest) => Self::parse_url(rest),
            None => Err(Error::Config("an Oracle URL starts with oracle://")),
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
        let c: Config =
            "oracle://s%40a:p%3Ass@db1:1522/FREEPDB1?prefetch_rows=10&role=sysdba&statement_cache=8".parse().unwrap();
        assert_eq!(c.user, "s@a");
        assert_eq!(c.password, "p:ss");
        assert_eq!((c.host.as_str(), c.port), ("db1", 1522));
        assert_eq!(c.service, "FREEPDB1");
        assert_eq!(c.prefetch_rows, 10);
        assert_eq!(c.role, Role::SysDba);
        assert_eq!(c.statement_cache_capacity, 8);
        assert!(!format!("{c:?}").contains("p:ss"));
        let c: Config = "oracle://u:p@[::1]?sid=ORCL&tls=verify-ca".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.sid.as_str()), ("::1", 1521, "ORCL"));
        assert_eq!(c.tls, Tls::VerifyCa);
        let mut d = String::new();
        c.descriptor("::1", 1521, &mut d).unwrap();
        assert!(d.contains("(SID=ORCL)") && d.contains("PROTOCOL=TCPS"), "{d}");
    }

    #[test]
    fn refusals_never_quote_the_url() {
        let e = "oracle://u:hunter2@h/s?bogus=1".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("oracle://u:p@h:notaport/s".parse::<Config>().is_err());
        assert!("oracle://u:p@h".parse::<Config>().is_err());
        assert!("postgres://u:p@h/s".parse::<Config>().is_err());
        let c: Config = "oracle://u:p@h/s)(x=y".parse().unwrap();
        assert!(c.descriptor("h", 1521, &mut String::new()).is_err());
    }
}
