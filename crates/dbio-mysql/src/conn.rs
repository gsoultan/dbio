//! The connection: login, the text and binary protocols, and results.

use crate::auth;
use crate::cache::{Cache, Statement, StmtInfo};
use crate::config::{Compression, Config, Host, SslMode};
use crate::error::{DbError, Error, Result};
use crate::io::Io;
use crate::proto::*;
use crate::row::{Column, FromRow, Params, Row, Slots, Span, split_binary_row, split_text_row};
use crate::types::Format;
use dbio_core::connect::Connect;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

/// The capabilities asked for whatever the configuration.
const WANTED: u32 = CLIENT_LONG_PASSWORD
    | CLIENT_LONG_FLAG
    | CLIENT_PROTOCOL_41
    | CLIENT_TRANSACTIONS
    | CLIENT_SECURE_CONNECTION
    | CLIENT_MULTI_RESULTS
    | CLIENT_PS_MULTI_RESULTS
    | CLIENT_PLUGIN_AUTH
    | CLIENT_PLUGIN_AUTH_LENENC
    | CLIENT_DEPRECATE_EOF
    | CLIENT_CONNECT_ATTRS
    | CLIENT_LOCAL_FILES;

/// The largest packet the client says it will send, as the server caps it.
const MAX_PACKET: u32 = 1 << 30;

/// Error numbers after which a cached statement is prepared again.
const ER_UNKNOWN_STMT_HANDLER: u16 = 1243;
const ER_NEED_REPREPARE: u16 = 1615;

/// Where a result's columns are kept.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[doc(hidden)]
pub enum Source {
    /// A text query's, in the connection's own list.
    Text,
    /// A prepared statement's, in its cache slot.
    Stmt(u32),
}

/// The start of a result: done already, or this many columns to come.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[doc(hidden)]
pub enum Head {
    Done,
    Rows,
}

/// A handle that cancels the statement a connection is running, with
/// `KILL QUERY` over a connection of its own.
#[derive(Clone, Debug)]
pub struct CancelToken {
    pub(crate) config: Arc<Config>,
    connection_id: u32,
}

impl CancelToken {
    /// Asks the server to stop the running statement. It may already have
    /// finished; nothing tells which.
    pub fn cancel(&self) -> Result<()> {
        dbio_core::transport::block_on(self.send::<crate::io::Stream>())
    }

    /// Sends `KILL QUERY` over a new connection on `S`.
    pub(crate) async fn send<S: Connect>(&self) -> Result<()> {
        let mut c = Core::<S>::connect_config(&self.config).await?;
        let sql = format!("KILL QUERY {}", self.connection_id);
        let r = c.execute(StatementRef::Sql(&sql), &()).await;
        let _ = c.close().await;
        r.map(drop)
    }
}

/// Replies that work dropped unfinished still has coming, to be read and
/// discarded before the connection's next command.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
pub(crate) enum Owed {
    /// The rest of a result set whose rows were being read, then any
    /// results after it; the next packet carries `seq`.
    Rows { seq: u8 },
    /// A whole reply to a command, whose first packet carries `seq`; `src`
    /// knows its columns where the server leaves them out.
    Reply { seq: u8, src: Source },
}

/// The protocol state of a connection over a transport `S`: everything a
/// connection does, written once as `async` code. The blocking
/// [`Conn`](crate::Conn) runs it over a blocking socket; the kinetio one
/// over kinetio's.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    pub(crate) cache: Cache,
    pub(crate) spans: Vec<Span>,
    /// A text query's columns: the first `text_n` of them. The list is never
    /// shortened, so that the names' memory is reused.
    text_cols: Vec<Column>,
    text_n: usize,
    pub(crate) status: u16,
    pub(crate) broken: bool,
    pub(crate) tx_depth: u32,
    /// Set while a transaction's `BEGIN` waits to go out with its first statement.
    pub(crate) pending_begin: bool,
    /// The flags byte of the next COM_STMT_EXECUTE: 1 opens a cursor.
    exec_flags: u8,
    /// The statements that start the transaction: an optional `SET
    /// TRANSACTION`, then `START TRANSACTION`.
    pub(crate) isolation_sql: &'static str,
    pub(crate) begin_sql: &'static str,
    pub(crate) caps: u32,
    /// MariaDB's extended capabilities agreed: the metadata cache, or none.
    pub(crate) mariadb_caps: u32,
    /// The session's `resultset_metadata`, with optional metadata agreed:
    /// `Some(true)` FULL, `Some(false)` NONE, `None` not known.
    pub(crate) meta_full: Option<bool>,
    /// The `SET resultset_metadata` statements written in front of the
    /// command just written, whose OKs come before its reply.
    pub(crate) meta_sets: u8,
    affected_rows: u64,
    last_insert_id: u64,
    warnings: u16,
    connection_id: u32,
    server_version: String,
    mariadb: bool,
    pub(crate) config: Arc<Config>,
    pub(crate) batch_buf: Vec<u8>,
    /// Each queued statement's result source, its reply's sequence number,
    /// and the `SET resultset_metadata` OKs in front of it.
    pub(crate) batch_slots: Vec<(Source, u8, u8)>,
    /// The `resultset_metadata` the queued batch leaves the session in, as
    /// [`Core::meta_full`]; not known at its start, since statements
    /// prepared while it is built go out before it.
    pub(crate) batch_meta: Option<bool>,
    /// Where each queued statement's packets end in `batch_buf`.
    pub(crate) batch_ends: Vec<usize>,
    /// How much of `batch_buf` a batch that is being read has sent.
    pub(crate) batch_sent: usize,
    pub(crate) scratch: String,
    pub(crate) owed: VecDeque<Owed>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("server_version", &self.server_version)
            .field("connection_id", &self.connection_id)
            .field("status", &self.status)
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

async fn open<S: Connect>(host: &Host, timeout: Option<Duration>) -> Result<S> {
    match host {
        Host::Tcp(h, port) => Ok(S::connect_tcp(h, *port, timeout).await?),
        #[cfg(unix)]
        Host::Unix(path) => Ok(S::connect_unix(path).await?),
        #[cfg(not(unix))]
        Host::Unix(_) => Err(Error::Config("Unix sockets are not supported on this platform")),
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, host: &str, stream: S) -> Result<S> {
    crate::tls::connect(config, host, stream).await
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}

/// Where a login stands after the server's handshake.
struct Login {
    nonce: Vec<u8>,
    plugin: String,
    seq: u8,
    tls: bool,
    unix: bool,
}

/// The server's initial handshake.
struct Handshake {
    version: String,
    connection_id: u32,
    nonce: Vec<u8>,
    caps: u32,
    /// MariaDB's extended capabilities, which it sends where MySQL leaves
    /// zeros, telling them apart by clearing CLIENT_LONG_PASSWORD.
    mariadb_caps: u32,
    plugin: String,
}

/// `b` without its trailing NULs.
/// The connection attributes: dbio's own, then the caller's.
fn write_attributes(w: &mut Vec<u8>, config: &Config) {
    let pid = std::process::id().to_string();
    let own = [
        ("_client_name", "dbio"),
        ("_client_version", env!("CARGO_PKG_VERSION")),
        ("_os", std::env::consts::OS),
        ("_platform", std::env::consts::ARCH),
        ("_pid", pid.as_str()),
    ];
    let pairs = own.into_iter().chain(config.attributes.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    let mut body = Vec::new();
    for (k, v) in pairs {
        put_lenenc_bytes(&mut body, k.as_bytes());
        put_lenenc_bytes(&mut body, v.as_bytes());
    }
    put_lenenc_bytes(w, &body);
}

fn trim_nuls(b: &[u8]) -> &[u8] {
    b.get(..b.iter().rposition(|&c| c != 0).map_or(0, |i| i + 1)).unwrap_or_default()
}

fn parse_handshake(p: &[u8]) -> Result<Handshake> {
    let bad = || Error::Protocol("malformed handshake");
    if p.first() != Some(&10) {
        return Err(Error::Protocol("unsupported protocol version"));
    }
    let after = p.get(1..).unwrap_or_default();
    let end = after.iter().position(|&b| b == 0).ok_or_else(bad)?;
    let (version, after) = after.split_at(end);
    let version = String::from_utf8_lossy(version).into_owned();
    // id (4), nonce part 1 (8), filler (1), capabilities low (2).
    let Some((&[i0, i1, i2, i3, n0, n1, n2, n3, n4, n5, n6, n7, _, c0, c1], rest)) =
        after.get(1..).and_then(|r| r.split_first_chunk::<15>())
    else {
        return Err(bad());
    };
    let connection_id = u32::from_le_bytes([i0, i1, i2, i3]);
    let mut nonce = vec![n0, n1, n2, n3, n4, n5, n6, n7];
    let mut caps = u16::from_le_bytes([c0, c1]) as u32;
    let mut plugin = String::new();
    let mut mariadb_caps = 0;
    // charset (1), status (2), capabilities high (2), nonce length (1),
    // reserved (6), MariaDB's extended capabilities (4).
    if let Some((&[_, _, _, h0, h1, nonce_len, _, _, _, _, _, _, m0, m1, m2, m3], rest)) =
        rest.split_first_chunk::<16>()
    {
        if caps & CLIENT_LONG_PASSWORD == 0 {
            mariadb_caps = u32::from_le_bytes([m0, m1, m2, m3]);
        }
        caps |= (u16::from_le_bytes([h0, h1]) as u32) << 16;
        let mut rest = rest;
        if caps & CLIENT_SECURE_CONNECTION != 0 {
            let n = 13usize.max((nonce_len as usize).saturating_sub(8)).min(rest.len());
            let (part, tail) = rest.split_at(n);
            nonce.extend_from_slice(trim_nuls(part));
            rest = tail;
        }
        if caps & CLIENT_PLUGIN_AUTH != 0 {
            let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
            plugin = String::from_utf8_lossy(rest.get(..end).unwrap_or_default()).into_owned();
        }
    }
    Ok(Handshake { version, connection_id, nonce, caps, mariadb_caps, plugin })
}

impl<S: Connect> Core<S> {
    /// Connects with a [`Config`].
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut stream: S = open(&config.host, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        let mut conn = Core {
            io: Io::new(stream),
            cache: Cache::new(config.statement_cache_capacity),
            spans: Vec::with_capacity(16),
            text_cols: Vec::new(),
            text_n: 0,
            status: 0,
            broken: false,
            tx_depth: 0,
            pending_begin: false,
            exec_flags: 0,
            isolation_sql: "",
            begin_sql: "",
            caps: 0,
            mariadb_caps: 0,
            meta_full: None,
            meta_sets: 0,
            affected_rows: 0,
            last_insert_id: 0,
            warnings: 0,
            connection_id: 0,
            server_version: String::new(),
            mariadb: false,
            config: Arc::new(config.clone()),
            batch_buf: Vec::new(),
            batch_slots: Vec::new(),
            batch_meta: None,
            batch_ends: Vec::new(),
            batch_sent: 0,
            scratch: String::new(),
            owed: VecDeque::new(),
        };
        let login = match conn.greet(config).await {
            Ok(l) => l,
            Err(e) => {
                conn.io.stream.shutdown();
                return Err(e);
            }
        };
        if login.tls {
            if conn.io.has_buffered() {
                return Err(Error::Protocol("the server sent data before the TLS handshake"));
            }
            let host = match &config.host {
                Host::Tcp(h, _) => h.as_str(),
                Host::Unix(_) => "localhost",
            };
            let io = conn.io;
            let seq = io.seq;
            let stream = start_tls(config, host, io.stream).await?;
            conn = Core { io: Io::new(stream), ..conn };
            conn.io.seq = seq;
        }
        if let Err(e) = conn.login(config, login).await {
            conn.broken = true;
            conn.io.stream.shutdown();
            return Err(e);
        }
        conn.io.stream.set_timeout(config.io_timeout)?;
        conn.io.logged_in();
        if conn.caps & CLIENT_ZSTD_COMPRESSION_ALGORITHM != 0 {
            conn.io.compress(true);
        } else if conn.caps & CLIENT_COMPRESS != 0 {
            conn.io.compress(false);
        }
        Ok(conn)
    }

    /// Reads the server's handshake and agrees the capabilities, sending
    /// the SSL request if TLS is to start.
    async fn greet(&mut self, config: &Config) -> Result<Login> {
        self.io.seq = 0;
        let (s, e) = self.io.read_packet().await?;
        let p = self.io.body(s, e);
        if p.first() == Some(&ERR) {
            return Err(Error::Db(Box::new(DbError::parse(p))));
        }
        let h = parse_handshake(p)?;
        if h.caps & CLIENT_PROTOCOL_41 == 0 || h.caps & CLIENT_SECURE_CONNECTION == 0 {
            return Err(Error::Protocol("the server is older than 4.1, which this driver does not speak"));
        }
        self.connection_id = h.connection_id;
        self.mariadb = h.version.contains("MariaDB");
        self.server_version = h.version.strip_prefix("5.5.5-").unwrap_or(&h.version).to_owned();

        let mut caps = WANTED;
        if config.database.is_some() {
            caps |= CLIENT_CONNECT_WITH_DB;
        }
        if config.found_rows {
            caps |= CLIENT_FOUND_ROWS;
        }
        if config.optional_metadata && !h.version.contains("MariaDB") {
            caps |= CLIENT_OPTIONAL_RESULTSET_METADATA;
        }
        match config.compress {
            // zstd where the server has it (MySQL 8.0.18 and newer), else
            // zlib.
            Some(Compression::Zstd(_)) if h.caps & CLIENT_ZSTD_COMPRESSION_ALGORITHM != 0 => {
                caps |= CLIENT_ZSTD_COMPRESSION_ALGORITHM;
            }
            Some(_) => caps |= CLIENT_COMPRESS,
            None => {}
        }
        let unix = matches!(config.host, Host::Unix(_));
        let want_tls = !unix && config.ssl_mode != SslMode::Disabled && cfg!(feature = "tls");
        if want_tls && h.caps & CLIENT_SSL != 0 {
            caps |= CLIENT_SSL;
        }
        self.caps = caps & (h.caps | CLIENT_SSL);
        self.mariadb_caps = h.mariadb_caps & MARIADB_CLIENT_CACHE_METADATA;
        let required = !unix && config.ssl_mode != SslMode::Disabled && config.ssl_mode != SslMode::Preferred;
        if required && self.caps & CLIENT_SSL == 0 {
            return Err(if cfg!(feature = "tls") {
                Error::Config("TLS is required and the server does not offer it")
            } else {
                Error::Config("TLS is required and this build has no tls feature")
            });
        }
        let mut seq = 1u8;
        let tls = self.caps & CLIENT_SSL != 0;
        if tls {
            let at = self.io.begin();
            self.login_header();
            self.io.finish(at, seq);
            seq += 1;
            self.io.flush().await?;
        }
        let plugin = if h.plugin.is_empty() { auth::NATIVE.to_owned() } else { h.plugin };
        Ok(Login { nonce: h.nonce, plugin, seq, tls, unix })
    }

    /// Answers the handshake and authenticates.
    async fn login(&mut self, config: &Config, login: Login) -> Result<()> {
        let Login { nonce, plugin, seq, tls, unix } = login;
        let secure = unix || tls;
        let mut key_asked = false;
        let answer = self.auth_answer(config, &plugin, &nonce, secure, &mut key_asked)?;
        let at = self.io.begin();
        self.login_header();
        let w = &mut self.io.wbuf;
        w.extend_from_slice(config.user.as_bytes());
        w.push(0);
        if self.caps & CLIENT_PLUGIN_AUTH_LENENC != 0 {
            put_lenenc_bytes(w, &answer);
        } else {
            w.push(answer.len() as u8);
            w.extend_from_slice(&answer);
        }
        if self.caps & CLIENT_CONNECT_WITH_DB != 0 {
            w.extend_from_slice(config.database.as_deref().unwrap_or_default().as_bytes());
            w.push(0);
        }
        if self.caps & CLIENT_PLUGIN_AUTH != 0 {
            w.extend_from_slice(plugin.as_bytes());
            w.push(0);
        }
        if self.caps & CLIENT_CONNECT_ATTRS != 0 {
            write_attributes(w, config);
        }
        if self.caps & CLIENT_ZSTD_COMPRESSION_ALGORITHM != 0 {
            let level = match config.compress {
                Some(Compression::Zstd(l)) => l,
                _ => 3,
            };
            w.push(level);
        }
        self.io.finish(at, seq);
        self.io.flush().await?;
        self.authenticate(config, plugin, nonce, secure, key_asked).await
    }

    fn login_header(&mut self) {
        let w = &mut self.io.wbuf;
        w.extend_from_slice(&self.caps.to_le_bytes());
        w.extend_from_slice(&MAX_PACKET.to_le_bytes());
        w.push(self.config.collation);
        w.extend_from_slice(&[0; 19]);
        w.extend_from_slice(&self.mariadb_caps.to_le_bytes());
    }

    /// A plugin's first answer to the nonce.
    fn auth_answer(
        &self,
        config: &Config,
        plugin: &str,
        nonce: &[u8],
        secure: bool,
        key_asked: &mut bool,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        match plugin {
            auth::NATIVE => auth::scramble_native(nonce, &config.password, &mut out),
            auth::CACHING_SHA2 => auth::scramble_sha256(nonce, &config.password, &mut out),
            auth::SHA256 => {
                return self.full_answer(config, nonce, secure, true, key_asked).map(Option::unwrap_or_default);
            }
            auth::ED25519 => auth::sign_ed25519(nonce, &config.password, &mut out)?,
            // The salt is asked for with an empty packet; the answer follows it.
            auth::PARSEC => {}
            auth::CLEARTEXT => {
                if !config.allow_cleartext_passwords {
                    return Err(Error::Auth(
                        "the server asks for the password in cleartext; allow it with allow-cleartext-passwords",
                    ));
                }
                if !secure {
                    return Err(Error::Auth("the server asks for the password in cleartext, refused without TLS"));
                }
                out.extend_from_slice(config.password.as_bytes());
                out.push(0);
            }
            _ => return Err(Error::Auth("the server asks for an authentication plugin this driver does not know")),
        }
        Ok(out)
    }

    /// The whole password: as it is over a secure connection, else encrypted
    /// under the server's RSA key. `None` asks the server for its key.
    fn full_answer(
        &self,
        config: &Config,
        nonce: &[u8],
        secure: bool,
        ask_inline: bool,
        key_asked: &mut bool,
    ) -> Result<Option<Vec<u8>>> {
        if config.password.is_empty() {
            return Ok(Some(vec![0]));
        }
        if secure {
            let mut v = config.password.as_bytes().to_vec();
            v.push(0);
            return Ok(Some(v));
        }
        if let Some(path) = &config.server_public_key {
            let pem = std::fs::read(path).map_err(|_| Error::Config("cannot read the server public key file"))?;
            return auth::encrypt_password(nonce, &config.password, &pem).map(Some);
        }
        if !config.allow_public_key_retrieval {
            return Err(Error::Auth(
                "logging in without TLS needs the server's public key: use TLS, set server-public-key, or allow-public-key-retrieval",
            ));
        }
        *key_asked = true;
        Ok(if ask_inline { Some(vec![1]) } else { None })
    }

    async fn authenticate(
        &mut self,
        config: &Config,
        mut plugin: String,
        mut nonce: Vec<u8>,
        secure: bool,
        mut key_asked: bool,
    ) -> Result<()> {
        loop {
            let (s, e) = self.io.read_packet().await?;
            let p = self.io.body(s, e).to_vec();
            let reply = match p.first() {
                Some(&OK) => {
                    self.status = parse_ok(&p)?.status;
                    return Ok(());
                }
                Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(&p)))),
                Some(&EOF) => {
                    // AuthSwitchRequest: another plugin, with a fresh nonce.
                    let rest = p.get(1..).unwrap_or_default();
                    let end =
                        rest.iter().position(|&b| b == 0).ok_or_else(|| Error::Protocol("malformed auth switch"))?;
                    let (name, n) = rest.split_at(end);
                    plugin = String::from_utf8_lossy(name).into_owned();
                    // Kept whole: an Ed25519 or parsec nonce is random bytes,
                    // and a last one can be zero.
                    nonce = n.get(1..).unwrap_or_default().to_vec();
                    self.auth_answer(config, &plugin, &nonce, secure, &mut key_asked)?
                }
                Some(&AUTH_MORE) => {
                    let data = p.get(1..).unwrap_or_default();
                    match (plugin.as_str(), data) {
                        (auth::CACHING_SHA2, [3]) => continue, // fast path accepted; OK follows
                        (auth::CACHING_SHA2, [4]) => {
                            self.full_answer(config, &nonce, secure, false, &mut key_asked)?.unwrap_or_else(|| vec![2])
                        }
                        (auth::PARSEC, salt) => auth::parsec(&nonce, salt, &config.password)?,
                        (auth::CACHING_SHA2 | auth::SHA256, key) => {
                            // A key the client did not ask for is refused: whoever
                            // stands between the two could send their own and read
                            // the password.
                            if !key_asked {
                                return Err(Error::Auth("the server sent a public key the client did not ask for"));
                            }
                            key_asked = false;
                            auth::encrypt_password(&nonce, &config.password, key)?
                        }
                        _ => return Err(Error::Protocol("unexpected authentication data")),
                    }
                }
                _ => return Err(Error::Protocol("unexpected packet during login")),
            };
            let at = self.io.begin();
            self.io.wbuf.extend_from_slice(&reply);
            let seq = self.io.seq;
            self.io.finish(at, seq);
            self.io.flush().await?;
        }
    }

    // ---- plumbing --------------------------------------------------------

    /// Marks the connection unusable after an error that leaves it in an
    /// unknown state.
    #[cold]
    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.broken = true;
            self.io.stream.shutdown();
        }
        e
    }

    /// Fails on a closed connection; otherwise reads what dropped work
    /// still has coming, so a new command can be written.
    #[inline]
    pub(crate) async fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        if !self.owed.is_empty() {
            self.settle().await?;
        }
        Ok(())
    }

    /// Reads and discards every reply [`Core::owed`] lists, sending first
    /// whatever is queued.
    #[cold]
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if !self.io.wbuf.is_empty() {
            let seq = self.io.seq;
            if let Err(e) = self.io.flush().await {
                return Err(self.fatal(e));
            }
            self.io.seq = seq;
        }
        while let Some(o) = self.owed.pop_front() {
            match o {
                Owed::Rows { seq } => {
                    self.io.seq = seq;
                    self.skip_rows().await?;
                }
                Owed::Reply { seq, src } => {
                    self.io.seq = seq;
                    match self.read_head(src).await {
                        Ok(Head::Rows) => self.skip_rows().await?,
                        Ok(Head::Done) => {}
                        Err(e) if e.is_fatal() => return Err(e),
                        Err(_) => {}
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads to the end of a result set's rows, and any results after it.
    async fn skip_rows(&mut self) -> Result<()> {
        loop {
            let (s, e) = self.recv().await?;
            let p = self.io.body(s, e);
            if is_end(p) {
                let status = self.end_status(s, e)?;
                self.status = status;
                if status & STATUS_MORE_RESULTS != 0 {
                    let _ = self.drain_results().await;
                }
                return Ok(());
            }
            if p.first() == Some(&ERR) {
                return Ok(());
            }
        }
    }

    #[inline]
    pub(crate) async fn recv(&mut self) -> Result<(usize, usize)> {
        match self.io.read_packet().await {
            Ok(v) => Ok(v),
            Err(e) => Err(self.fatal(e)),
        }
    }

    /// Writes a COM_QUERY.
    #[inline]
    pub(crate) fn write_query(io: &mut Io<S>, sql: &[u8]) {
        let at = io.begin();
        io.wbuf.push(COM_QUERY);
        io.wbuf.extend_from_slice(sql);
        io.finish(at, 0);
    }

    /// Whether a result says whether its columns follow, in a byte after
    /// their count: MariaDB's metadata cache or MySQL's optional metadata.
    #[inline]
    fn meta_byte(&self) -> bool {
        self.mariadb_caps & MARIADB_CLIENT_CACHE_METADATA != 0 || self.caps & CLIENT_OPTIONAL_RESULTSET_METADATA != 0
    }

    /// With MySQL's optional metadata, switches the session to send result
    /// columns (`full`, for text queries and prepares) or to leave them out
    /// (executions, whose columns are cached), by a statement in front of
    /// the command about to be written, if it is not that way already.
    /// Counted in [`Core::meta_sets`].
    #[inline]
    pub(crate) fn write_meta(&mut self, full: bool) {
        if self.caps & CLIENT_OPTIONAL_RESULTSET_METADATA == 0 || self.meta_full == Some(full) {
            return;
        }
        let sql: &[u8] = if full { b"SET resultset_metadata = 'FULL'" } else { b"SET resultset_metadata = 'NONE'" };
        Self::write_query(&mut self.io, sql);
        self.meta_full = Some(full);
        self.meta_sets += 1;
    }

    /// With optional metadata, for the COM_STMT_EXECUTE written at `at`
    /// with `n` parameters: the columns are left out if an execution with
    /// the same parameter types read them, and asked for otherwise. A
    /// `SET resultset_metadata` goes in front of it where the session must
    /// switch. A statement with no result columns takes the session as it
    /// is.
    #[cold]
    fn choose_meta(&mut self, slot: u32, at: usize, n: usize) -> Result<()> {
        // The types follow the header, statement id, flags, iteration
        // count, NULL bitmap and the new-types byte.
        let types_at = at + 4 + 1 + 4 + 5 + n.div_ceil(8) + 1;
        let types = if n > 0 { self.io.wbuf.get(types_at..types_at + 2 * n).unwrap_or_default() } else { &[] };
        let info = self.cache.info_mut(slot)?;
        if info.columns.is_empty() {
            return Ok(());
        }
        let full = !(info.meta_ok && info.meta_types == types);
        if full {
            info.meta_ok = false;
            info.meta_types.clear();
            info.meta_types.extend_from_slice(types);
        }
        if self.meta_full != Some(full) {
            let sql: &[u8] = if full { b"SET resultset_metadata = 'FULL'" } else { b"SET resultset_metadata = 'NONE'" };
            let end = self.io.wbuf.len();
            let seq = self.io.seq;
            Self::write_query(&mut self.io, sql);
            self.io.seq = seq;
            let len = self.io.wbuf.len() - end;
            if let Some(w) = self.io.wbuf.get_mut(at..) {
                w.rotate_right(len);
            }
            self.meta_full = Some(full);
            self.meta_sets += 1;
        }
        Ok(())
    }

    /// Writes the deferred `BEGIN` in front of the command about to be
    /// written, returning how many replies it will draw.
    #[inline]
    pub(crate) fn write_begin(&mut self) -> u8 {
        if !self.pending_begin {
            return 0;
        }
        self.pending_begin = false;
        let mut n = 1;
        if !self.isolation_sql.is_empty() {
            Self::write_query(&mut self.io, self.isolation_sql.as_bytes());
            n += 1;
        }
        Self::write_query(&mut self.io, self.begin_sql.as_bytes());
        n
    }

    /// Sends what is buffered and reads the replies to the `BEGIN` sent in
    /// front of it, leaving the command's reply to be read.
    #[inline]
    pub(crate) async fn send(&mut self, begins: u8) -> Result<()> {
        // The reply carries the sequence number after the command's last
        // packet, which is not 1 when a large command was split.
        let seq = self.io.seq;
        if let Err(e) = self.io.flush().await {
            return Err(self.fatal(e));
        }
        self.read_begins(begins).await?;
        self.io.seq = seq;
        Ok(())
    }

    pub(crate) async fn read_begins(&mut self, begins: u8) -> Result<()> {
        for _ in 0..begins {
            self.io.seq = 1;
            let (s, e) = self.recv().await?;
            let p = self.io.body(s, e);
            match p.first() {
                Some(&OK) => self.status = parse_ok(p)?.status,
                Some(&ERR) => {
                    // The command behind it runs regardless, outside a
                    // transaction: nothing after it can be trusted.
                    self.broken = true;
                    self.io.stream.shutdown();
                    return Err(Error::TxNotBegun);
                }
                _ => return Err(self.fatal(Error::Protocol("unexpected reply to BEGIN"))),
            }
        }
        Ok(())
    }

    /// Records an OK packet.
    #[inline]
    fn set_ok(&mut self, ok: OkPacket) {
        self.affected_rows = ok.affected_rows;
        self.last_insert_id = ok.last_insert_id;
        self.status = ok.status;
        self.warnings = ok.warnings;
    }

    /// Reads the first packet of a result: an OK, an error, or the number of
    /// columns, whose definitions are then read into `src`.
    #[inline]
    pub(crate) async fn read_head(&mut self, src: Source) -> Result<Head> {
        let (s, e) = self.recv().await?;
        let p = self.io.body(s, e);
        match p.first() {
            Some(&OK) => {
                let ok = parse_ok(p).map_err(|e| self.fatal(e))?;
                self.set_ok(ok);
                if ok.status & STATUS_MORE_RESULTS != 0 {
                    self.drain_results().await?;
                }
                Ok(Head::Done)
            }
            Some(&ERR) => Err(Error::Db(Box::new(DbError::parse(p)))),
            Some(&LOCAL_INFILE) => Err(self.fatal(Error::Protocol("LOCAL INFILE was not asked for"))),
            Some(_) => {
                let mut at = 0;
                let n = match lenenc_int(p, &mut at) {
                    Ok(n) if n > 0 && n < 4096 => n as usize,
                    _ => return Err(self.fatal(Error::Protocol("malformed result header"))),
                };
                // With MariaDB's metadata cache, a byte says whether the
                // columns follow; a statement's come only when they change.
                let follows = match (self.meta_byte(), p.get(at..)) {
                    (false, Some([])) => true,
                    (true, Some([f])) => *f != 0,
                    _ => return Err(self.fatal(Error::Protocol("malformed result header"))),
                };
                if follows {
                    self.read_columns(n, src).await?;
                    if let Source::Stmt(slot) = src {
                        if let Ok(info) = self.cache.info_mut(slot) {
                            info.meta_ok = true;
                        }
                    }
                } else {
                    let known = match src {
                        Source::Stmt(slot) => self.cache.info_mut(slot).map(|i| i.columns.len()).unwrap_or(0),
                        Source::Text => 0,
                    };
                    if known != n {
                        return Err(self.fatal(Error::Protocol("cached result columns that do not match")));
                    }
                }
                Ok(Head::Rows)
            }
            None => Err(self.fatal(Error::Protocol("empty packet"))),
        }
    }

    /// Reads `n` column definitions into `src`'s list, reusing what it holds.
    async fn read_columns(&mut self, n: usize, src: Source) -> Result<()> {
        for i in 0..n {
            let (s, e) = self.recv().await?;
            let p = self.io.body(s, e);
            let cols = match src {
                Source::Text => &mut self.text_cols,
                Source::Stmt(slot) => match self.cache.info_mut(slot) {
                    Ok(info) => &mut info.columns,
                    Err(e) => return Err(self.fatal(e)),
                },
            };
            if cols.len() <= i {
                cols.push(Column::default());
            }
            let r = match cols.get_mut(i) {
                Some(c) => c.parse(p),
                None => Err(Error::Protocol("column list out of step")),
            };
            if let Err(e) = r {
                return Err(self.fatal(e));
            }
        }
        match src {
            Source::Text => self.text_n = n,
            Source::Stmt(slot) => self.cache.info_mut(slot)?.columns.truncate(n),
        }
        self.skip_eof().await
    }

    /// Reads the EOF after column definitions, which servers send unless
    /// CLIENT_DEPRECATE_EOF was agreed.
    #[inline]
    async fn skip_eof(&mut self) -> Result<()> {
        if self.caps & CLIENT_DEPRECATE_EOF == 0 {
            let (s, e) = self.recv().await?;
            if !is_end(self.io.body(s, e)) {
                return Err(self.fatal(Error::Protocol("expected EOF after column definitions")));
            }
        }
        Ok(())
    }

    /// Reads and discards the results that follow one flagged with
    /// SERVER_MORE_RESULTS_EXISTS, as a stored procedure's CALL sends.
    pub(crate) async fn drain_results(&mut self) -> Result<()> {
        loop {
            let (s, e) = self.recv().await?;
            let p = self.io.body(s, e);
            let more = match p.first() {
                Some(&OK) => parse_ok(p).map_err(|e| self.fatal(e))?.status,
                Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
                _ => {
                    let mut at = 0;
                    let parsed = lenenc_int(p, &mut at);
                    let cached = self.meta_byte() && p.get(at) == Some(&0);
                    let n = parsed.map_err(|e| self.fatal(e))?;
                    if !cached {
                        for _ in 0..n {
                            self.recv().await?;
                        }
                        self.skip_eof().await?;
                    }
                    loop {
                        let (s, e) = self.recv().await?;
                        let p = self.io.body(s, e);
                        if is_end(p) {
                            break self.end_status(s, e)?;
                        }
                        if p.first() == Some(&ERR) {
                            return Err(Error::Db(Box::new(DbError::parse(p))));
                        }
                    }
                }
            };
            self.status = more;
            if more & STATUS_MORE_RESULTS == 0 {
                return Ok(());
            }
        }
    }

    /// The status in the packet that ends a result set.
    #[inline]
    fn end_status(&mut self, s: usize, e: usize) -> Result<u16> {
        let p = self.io.body(s, e);
        if self.caps & CLIENT_DEPRECATE_EOF != 0 {
            match parse_ok(p) {
                Ok(ok) => {
                    self.warnings = ok.warnings;
                    Ok(ok.status)
                }
                Err(e) => Err(self.fatal(e)),
            }
        } else {
            Ok(parse_eof_status(p))
        }
    }

    // ---- statements ------------------------------------------------------

    /// Runs a text query, leaving its rows, if any, to be read.
    pub(crate) async fn run_text(&mut self, sql: &str) -> Result<Head> {
        self.check().await?;
        self.write_meta(true);
        let begins = self.write_begin() + std::mem::take(&mut self.meta_sets);
        Self::write_query(&mut self.io, sql.as_bytes());
        self.send(begins).await?;
        self.read_head(Source::Text).await
    }

    /// Runs a `LOAD DATA LOCAL INFILE` and sends `data` as the file, whatever
    /// file the statement names: the server reads nothing but what the
    /// caller hands over. Returns the rows loaded.
    pub(crate) async fn load_local(&mut self, sql: &str, data: &mut dyn std::io::Read) -> Result<u64> {
        /// What one packet of the file carries.
        const CHUNK: usize = 256 * 1024;
        self.check().await?;
        let begins = self.write_begin();
        Self::write_query(&mut self.io, sql.as_bytes());
        self.send(begins).await?;
        let (s, e) = self.recv().await?;
        let p = self.io.body(s, e);
        match p.first() {
            Some(&LOCAL_INFILE) => {}
            Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
            Some(&OK) => {
                let ok = parse_ok(p).map_err(|e| self.fatal(e))?;
                self.set_ok(ok);
                return Err(Error::Config("the statement is not a LOAD DATA LOCAL INFILE"));
            }
            _ => return Err(self.fatal(Error::Protocol("a result where LOAD DATA LOCAL INFILE was expected"))),
        }
        // The file, in packets, then an empty one. A read that fails still
        // ends the file, so that the server answers and the connection
        // stays in step; the error is returned after.
        let mut failed = None;
        loop {
            let at = self.io.begin();
            let start = self.io.wbuf.len();
            self.io.wbuf.resize(start + CHUNK, 0);
            let n = if failed.is_some() {
                0
            } else {
                loop {
                    match data.read(self.io.wbuf.get_mut(start..).unwrap_or_default()) {
                        Ok(n) => break n,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                        Err(e) => {
                            failed = Some(e);
                            break 0;
                        }
                    }
                }
            };
            self.io.wbuf.truncate(start + n);
            let seq = self.io.seq;
            self.io.finish(at, seq);
            if let Err(e) = self.io.flush().await {
                return Err(self.fatal(e));
            }
            if n == 0 {
                break;
            }
        }
        let (s, e) = self.recv().await?;
        let p = self.io.body(s, e);
        let rows = match p.first() {
            Some(&OK) => {
                let ok = parse_ok(p).map_err(|e| self.fatal(e))?;
                self.set_ok(ok);
                ok.affected_rows
            }
            Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
            _ => return Err(self.fatal(Error::Protocol("unexpected reply to LOAD DATA LOCAL INFILE"))),
        };
        match failed {
            Some(e) => Err(Error::Io(e)),
            None => Ok(rows),
        }
    }

    /// The cache slot for `sql`, prepared if it is not cached.
    #[inline]
    pub(crate) async fn slot_for(&mut self, sql: &str) -> Result<u32> {
        match self.cache.lookup(sql) {
            Some(slot) => Ok(slot),
            None => self.prepare_slot(sql, false).await,
        }
    }

    /// Writes a COM_STMT_CLOSE, which has no reply, to go out with the next
    /// command. It keeps the sequence number a reply still owed expects.
    pub(crate) fn write_close(&mut self, id: u32) {
        let seq = self.io.seq;
        let at = self.io.begin();
        self.io.wbuf.push(COM_STMT_CLOSE);
        self.io.wbuf.extend_from_slice(&id.to_le_bytes());
        self.io.finish(at, 0);
        self.io.seq = seq;
    }

    pub(crate) async fn prepare_slot(&mut self, sql: &str, pin: bool) -> Result<u32> {
        self.check().await?;
        if !pin {
            if let Some(id) = self.cache.evict() {
                self.write_close(id);
            }
        }
        self.write_meta(true);
        let begins = self.write_begin() + std::mem::take(&mut self.meta_sets);
        let at = self.io.begin();
        self.io.wbuf.push(COM_STMT_PREPARE);
        self.io.wbuf.extend_from_slice(sql.as_bytes());
        self.io.finish(at, 0);
        self.send(begins).await?;
        let (s, e) = self.recv().await?;
        let p = self.io.body(s, e);
        match p.first() {
            Some(&OK) if p.len() >= 9 => {}
            Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
            _ => return Err(self.fatal(Error::Protocol("malformed reply to a prepare"))),
        }
        let Some(&[_, i0, i1, i2, i3, c0, c1, p0, p1]) = p.get(..9) else {
            return Err(self.fatal(Error::Protocol("malformed reply to a prepare")));
        };
        let id = u32::from_le_bytes([i0, i1, i2, i3]);
        let ncols = u16::from_le_bytes([c0, c1]) as usize;
        let params = u16::from_le_bytes([p0, p1]) as usize;
        // With optional metadata a byte says whether the definitions follow;
        // they do, the session being switched to FULL for the prepare.
        if self.caps & CLIENT_OPTIONAL_RESULTSET_METADATA != 0 && p.get(12) == Some(&0) && (params > 0 || ncols > 0) {
            return Err(self.fatal(Error::Protocol("a prepare without its column definitions")));
        }
        if params > 0 {
            for _ in 0..params {
                self.recv().await?;
            }
            self.skip_eof().await?;
        }
        let mut columns = vec![Column::default(); ncols];
        for c in &mut columns {
            let (s, e) = self.recv().await?;
            if let Err(e) = c.parse(self.io.body(s, e)) {
                return Err(self.fatal(e));
            }
        }
        if ncols > 0 {
            self.skip_eof().await?;
        }
        Ok(self.cache.insert(
            StmtInfo { id, sql: sql.into(), params, columns, cursor: false, meta_ok: false, meta_types: Vec::new() },
            pin,
        ))
    }

    /// Writes a COM_STMT_EXECUTE for the statement in `slot`.
    #[inline]
    pub(crate) fn write_execute<P: Params + ?Sized>(&mut self, slot: u32, params: &P) -> Result<u8> {
        let info = self.cache.info(slot)?;
        let (id, n) = (info.id, info.params);
        if params.count() != n {
            return Err(Error::ParamCount { expected: n, got: params.count() });
        }
        let mark = self.io.wbuf.len();
        let begins = self.write_begin();
        let at = self.io.begin();
        let w = &mut self.io.wbuf;
        w.push(COM_STMT_EXECUTE);
        w.extend_from_slice(&id.to_le_bytes());
        // The flags (a cursor or none), then one iteration.
        w.extend_from_slice(&[std::mem::take(&mut self.exec_flags), 1, 0, 0, 0]);
        if n > 0 {
            let nulls = w.len();
            w.resize(nulls + n.div_ceil(8), 0);
            w.push(1); // types follow
            let types = w.len();
            w.resize(types + 2 * n, 0);
            if let Err(e) = params.encode(w, Slots::new(types, nulls)) {
                self.io.wbuf.truncate(mark);
                self.pending_begin |= begins > 0;
                return Err(e);
            }
        }
        self.io.finish(at, 0);
        if self.caps & CLIENT_OPTIONAL_RESULTSET_METADATA != 0 {
            self.choose_meta(slot, at, n)?;
        }
        Ok(begins)
    }

    /// Executes the statement in `slot` and reads the head of its result.
    #[inline]
    pub(crate) async fn exec<P: Params + ?Sized>(&mut self, slot: u32, params: &P) -> Result<Head> {
        let begins = self.write_execute(slot, params)? + std::mem::take(&mut self.meta_sets);
        self.send(begins).await?;
        self.read_head(Source::Stmt(slot)).await
    }

    /// Runs a statement: SQL without parameters as a text query, else
    /// prepared and executed, preparing it again once if the server lost it.
    #[inline]
    pub(crate) async fn run<P: Params + ?Sized>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
    ) -> Result<(Source, Head)> {
        let sql = match stmt {
            StatementRef::Sql(sql) => sql,
            StatementRef::Prepared(st) => {
                self.check().await?;
                let slot = self.cache.resolve(st).ok_or_else(|| Error::Config("the statement was closed"))?;
                return self.exec(slot, params).await.map(|h| (Source::Stmt(slot), h));
            }
        };
        if params.count() == 0 {
            return self.run_text(sql).await.map(|h| (Source::Text, h));
        }
        self.check().await?;
        let slot = self.slot_for(sql).await?;
        match self.exec(slot, params).await {
            Err(Error::Db(e)) if e.code == ER_NEED_REPREPARE || e.code == ER_UNKNOWN_STMT_HANDLER => {
                if let Some(id) = self.cache.remove(slot) {
                    if e.code == ER_NEED_REPREPARE {
                        self.write_close(id);
                    }
                }
                let slot = self.prepare_slot(sql, false).await?;
                self.exec(slot, params).await.map(|h| (Source::Stmt(slot), h))
            }
            r => r.map(|h| (Source::Stmt(slot), h)),
        }
    }

    // ---- what the public API runs -----------------------------------------

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, stmt: StatementRef<'_>, params: &P) -> Result<u64> {
        match self.run(stmt, params).await? {
            (_, Head::Done) => Ok(self.affected_rows),
            (src, Head::Rows) => RawRows::new(self, src).finish().await,
        }
    }

    pub(crate) async fn query<P: Params + ?Sized>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
    ) -> Result<RawRows<'_, S>> {
        let (src, head) = self.run(stmt, params).await?;
        let mut rows = RawRows::new(self, src);
        rows.done = head == Head::Done;
        Ok(rows)
    }

    pub(crate) async fn query_opt<T: FromRow, P: Params + ?Sized>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
    ) -> Result<Option<T>> {
        let mut rows = self.query(stmt, params).await?;
        let first = match rows.next().await? {
            Some(row) => Some(T::from_row(&row)),
            None => return Ok(None),
        };
        let more = rows.next().await?.is_some();
        rows.finish().await?;
        if more {
            return Err(Error::TooManyRows);
        }
        first.transpose()
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
        mut f: F,
    ) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(stmt, params).await?;
        let mut n = 0;
        let mut user_err = None;
        while let Some(row) = rows.next().await? {
            if user_err.is_none() {
                match f(&row) {
                    Ok(()) => n += 1,
                    Err(e) => user_err = Some(e),
                }
            }
        }
        user_err.map_or(Ok(n), Err)
    }

    pub(crate) async fn query_all<T: FromRow, P: Params + ?Sized>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
    ) -> Result<Vec<T>> {
        let mut out = Vec::new();
        let mut rows = self.query(stmt, params).await?;
        let mut err = None;
        while let Some(row) = rows.next().await? {
            if err.is_none() {
                match T::from_row(&row) {
                    Ok(v) => out.push(v),
                    Err(e) => err = Some(e),
                }
            }
        }
        err.map_or(Ok(out), Err)
    }

    pub(crate) async fn prepare(&mut self, sql: &str) -> Result<Statement> {
        let slot = self.prepare_slot(sql, true).await?;
        Ok(self.cache.handle(slot))
    }

    pub(crate) fn describe_statement(&self, stmt: Statement) -> Option<(usize, &[Column])> {
        let slot = self.cache.resolve(stmt)?;
        let info = self.cache.info(slot).ok()?;
        Some((info.params, &info.columns))
    }

    /// Sends bytes of parameter `param` of a prepared statement ahead of
    /// its execute (COM_STMT_SEND_LONG_DATA, which has no reply): calls
    /// append, and the execute, with [`LongData`](crate::LongData) in that
    /// place, uses them and starts the next value afresh. The bytes go out
    /// with the next command, or at once when much is buffered.
    pub(crate) async fn send_long_data(&mut self, stmt: Statement, param: usize, data: &[u8]) -> Result<()> {
        const CHUNK: usize = 1 << 20;
        self.check().await?;
        let slot = self.cache.resolve(stmt).ok_or(Error::Config("the statement was closed"))?;
        let info = self.cache.info(slot)?;
        let (id, n) = (info.id, info.params);
        let param = u16::try_from(param)
            .ok()
            .filter(|&p| usize::from(p) < n)
            .ok_or(Error::ParamCount { expected: n, got: param.saturating_add(1) })?;
        for chunk in data.chunks(CHUNK) {
            let seq = self.io.seq;
            let at = self.io.begin();
            let w = &mut self.io.wbuf;
            w.push(COM_STMT_SEND_LONG_DATA);
            w.extend_from_slice(&id.to_le_bytes());
            w.extend_from_slice(&param.to_le_bytes());
            w.extend_from_slice(chunk);
            self.io.finish(at, 0);
            self.io.seq = seq;
            if self.io.wbuf.len() >= CHUNK {
                if let Err(e) = self.io.flush().await {
                    return Err(self.fatal(e));
                }
            }
        }
        Ok(())
    }

    /// Executes a statement from `prepare` with a read-only cursor: the
    /// server keeps the result, `fetch_cursor` reads it a batch at a time,
    /// and the connection runs other statements in between.
    pub(crate) async fn open_cursor<P: Params + ?Sized>(&mut self, stmt: Statement, params: &P) -> Result<()> {
        if self.caps & CLIENT_DEPRECATE_EOF == 0 {
            return Err(Error::Config("cursors need a server that has CLIENT_DEPRECATE_EOF (MySQL 5.7, MariaDB 10.2)"));
        }
        self.check().await?;
        let slot = self.cache.resolve(stmt).ok_or(Error::Config("the statement was closed"))?;
        self.cache.info_mut(slot)?.cursor = false;
        self.exec_flags = CURSOR_TYPE_READ_ONLY;
        let r = self.exec(slot, params).await;
        self.exec_flags = 0;
        match r? {
            Head::Done => Err(Error::Config("a cursor needs a statement that returns rows")),
            Head::Rows => {
                // Only the columns come now; the result's end says whether
                // the server kept the rows behind a cursor.
                let extra = RawRows::new(self, Source::Stmt(slot)).finish().await?;
                if extra != 0 || self.status & STATUS_CURSOR_EXISTS == 0 {
                    return Err(Error::Protocol("the server sent rows in place of opening a cursor"));
                }
                self.cache.info_mut(slot)?.cursor = true;
                Ok(())
            }
        }
    }

    /// Asks the cursor of `stmt` for up to `rows` more rows: none once it
    /// has given them all.
    pub(crate) async fn fetch_cursor(&mut self, stmt: Statement, rows: u32) -> Result<RawRows<'_, S>> {
        self.check().await?;
        let slot = self.cache.resolve(stmt).ok_or(Error::Config("the statement was closed"))?;
        let info = self.cache.info(slot)?;
        if !info.cursor {
            let mut r = RawRows::new(self, Source::Stmt(slot));
            r.done = true;
            return Ok(r);
        }
        let id = info.id;
        let at = self.io.begin();
        let w = &mut self.io.wbuf;
        w.push(COM_STMT_FETCH);
        w.extend_from_slice(&id.to_le_bytes());
        w.extend_from_slice(&rows.max(1).to_le_bytes());
        self.io.finish(at, 0);
        self.send(0).await?;
        Ok(RawRows::new(self, Source::Stmt(slot)))
    }

    pub(crate) fn close_statement(&mut self, stmt: Statement) {
        if let Some(slot) = self.cache.resolve(stmt) {
            if let Some(id) = self.cache.remove(slot) {
                self.write_close(id);
            }
        }
    }

    pub(crate) fn clear_statement_cache(&mut self) {
        for id in self.cache.clear() {
            self.write_close(id);
        }
    }

    // ---- the session ----------------------------------------------------

    pub(crate) fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

    pub(crate) fn last_insert_id(&self) -> u64 {
        self.last_insert_id
    }

    pub(crate) fn warnings(&self) -> u16 {
        self.warnings
    }

    pub(crate) fn connection_id(&self) -> u32 {
        self.connection_id
    }

    pub(crate) fn server_version(&self) -> &str {
        &self.server_version
    }

    pub(crate) fn is_mariadb(&self) -> bool {
        self.mariadb
    }

    pub(crate) fn status_flags(&self) -> u16 {
        self.status
    }

    pub(crate) fn in_transaction(&self) -> bool {
        self.tx_depth > 0 || self.pending_begin || (self.status & STATUS_IN_TRANS != 0 && self.owed.is_empty())
    }

    pub(crate) fn cancel_token(&self) -> CancelToken {
        CancelToken { config: self.config.clone(), connection_id: self.connection_id }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    /// Whether the connection is idle, with no transaction, nothing queued
    /// and nothing unread: what a pool may lend again as it is.
    pub(crate) fn is_idle(&self) -> bool {
        !self.is_closed()
            && self.tx_depth == 0
            && !self.pending_begin
            && self.status & STATUS_IN_TRANS == 0
            && self.owed.is_empty()
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    pub(crate) async fn simple(&mut self, cmd: u8) -> Result<()> {
        self.check().await?;
        let at = self.io.begin();
        self.io.wbuf.push(cmd);
        self.io.finish(at, 0);
        self.send(0).await?;
        match self.read_head(Source::Text).await? {
            Head::Done => Ok(()),
            Head::Rows => Err(self.fatal(Error::Protocol("rows in reply to a command"))),
        }
    }

    pub(crate) async fn reset(&mut self) -> Result<()> {
        self.simple(COM_RESET_CONNECTION).await?;
        // The server closed every prepared statement itself, and the
        // session's variables are back to their defaults.
        self.cache.clear();
        self.meta_full = None;
        self.pending_begin = false;
        Ok(())
    }

    /// Sends what is queued if the socket takes it at once, as dropped
    /// values need: a rollback queued by a dropped transaction must reach
    /// the server now. A send that would wait leaves the connection closed.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn flush_now(&mut self) {
        if self.io.wbuf.is_empty() {
            return;
        }
        let seq = self.io.seq;
        if dbio_core::transport::poll_once(self.io.flush()).is_none() {
            self.broken = true;
        }
        self.io.seq = seq;
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        if self.is_closed() {
            self.broken = true;
            return Ok(());
        }
        self.broken = true;
        self.io.wbuf.clear();
        let at = self.io.begin();
        self.io.wbuf.push(COM_QUIT);
        self.io.finish(at, 0);
        let r = self.io.flush().await;
        self.io.stream.shutdown();
        r
    }

    /// Ends the session without waiting: what `Drop` can do.
    pub(crate) fn close_now(&mut self) {
        let _ = dbio_core::transport::poll_once(self.close());
    }
}

/// A statement to run, as [`ToStatement`] names it.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub enum StatementRef<'a> {
    /// SQL text, cached by the connection.
    Sql(&'a str),
    /// A statement from `prepare`.
    Prepared(Statement),
}

/// What can name a statement to run: SQL text, cached by the connection, or
/// a [`Statement`] from `prepare`.
pub trait ToStatement {
    #[doc(hidden)]
    fn statement(&self) -> StatementRef<'_>;
}

impl ToStatement for str {
    #[inline]
    fn statement(&self) -> StatementRef<'_> {
        StatementRef::Sql(self)
    }
}

impl ToStatement for String {
    #[inline]
    fn statement(&self) -> StatementRef<'_> {
        StatementRef::Sql(self)
    }
}

impl ToStatement for Statement {
    #[inline]
    fn statement(&self) -> StatementRef<'_> {
        StatementRef::Prepared(*self)
    }
}

/// The rows of a result over any transport, read as they are asked for.
pub(crate) struct RawRows<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    src: Source,
    pub(crate) done: bool,
    count: u64,
}

impl<'c, S: Connect> RawRows<'c, S> {
    pub(crate) fn new(conn: &'c mut Core<S>, src: Source) -> Self {
        Self { conn, src, done: false, count: 0 }
    }

    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.done {
            return Ok(None);
        }
        let (s, e) = match self.conn.recv().await {
            Ok(v) => v,
            Err(e) => {
                self.done = true;
                return Err(e);
            }
        };
        let conn = &mut *self.conn;
        if is_end(conn.io.body(s, e)) {
            self.done = true;
            let status = conn.end_status(s, e)?;
            conn.status = status;
            // A cursor's rows are all fetched, or this was no cursor's.
            if let Source::Stmt(slot) = self.src {
                if status & STATUS_CURSOR_EXISTS == 0 || status & STATUS_LAST_ROW_SENT != 0 {
                    if let Ok(info) = conn.cache.info_mut(slot) {
                        info.cursor = false;
                    }
                }
            }
            if status & STATUS_MORE_RESULTS != 0 {
                conn.drain_results().await?;
            }
            return Ok(None);
        }
        let body = conn.io.body(s, e);
        if body.first() == Some(&ERR) {
            self.done = true;
            return Err(Error::Db(Box::new(DbError::parse(body))));
        }
        let (columns, format, r) = match self.src {
            Source::Text => {
                let cols = conn.text_cols.get(..conn.text_n).unwrap_or_default();
                (cols, Format::Text, split_text_row(body, cols.len(), &mut conn.spans))
            }
            Source::Stmt(slot) => {
                let cols = &conn.cache.info(slot)?.columns[..];
                (cols, Format::Binary, split_binary_row(body, cols, &mut conn.spans))
            }
        };
        if let Err(err) = r {
            self.done = true;
            // The socket is shut when the connection is dropped.
            conn.broken = true;
            return Err(err);
        }
        self.count += 1;
        Ok(Some(Row { body, spans: &conn.spans, columns, format }))
    }

    pub(crate) fn columns(&self) -> &[Column] {
        match self.src {
            Source::Text => self.conn.text_cols.get(..self.conn.text_n).unwrap_or_default(),
            Source::Stmt(slot) => self.conn.cache.info(slot).map_or(&[], |i| &i.columns),
        }
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.count)
    }

    /// Reads the rest, ignoring errors other than the connection's own.
    pub(crate) async fn drain(&mut self) {
        while !self.done {
            if self.next().await.is_err() {
                break;
            }
        }
    }

    /// What dropping unread rows does without waiting: the rest of the
    /// result is read before the connection's next command.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.done {
            self.done = true;
            let seq = self.conn.io.seq;
            self.conn.owed.push_back(Owed::Rows { seq });
        }
    }
}
