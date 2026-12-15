//! The connection: login, the text and binary protocols, and results.

use crate::auth;
use crate::cache::{Cache, Statement, StmtInfo};
use crate::config::{Config, Host, SslMode};
use crate::error::{DbError, Error, Result};
use crate::io::{Io, Stream};
use crate::proto::*;
use crate::row::{Column, FromRow, Params, Row, Slots, Span, split_binary_row, split_text_row};
use crate::types::{Format, FromSql};
use std::net::{TcpStream, ToSocketAddrs};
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
    | CLIENT_DEPRECATE_EOF;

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
    config: Arc<Config>,
    connection_id: u32,
}

impl CancelToken {
    /// Asks the server to stop the running statement. It may already have
    /// finished; nothing tells which.
    pub fn cancel(&self) -> Result<()> {
        let mut c = Conn::connect_config(&self.config)?;
        let sql = format!("KILL QUERY {}", self.connection_id);
        c.execute(sql.as_str(), &())?;
        c.close()
    }
}

/// A connection to a MySQL or MariaDB server.
///
/// Statements with parameters are prepared once and cached by their SQL
/// text, then run with `COM_STMT_EXECUTE`, whose rows arrive in the binary
/// format; statements without parameters go as text queries, one round trip
/// with nothing to prepare.
pub struct Conn {
    pub(crate) io: Io,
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
    /// The statements that start the transaction: an optional `SET
    /// TRANSACTION`, then `START TRANSACTION`.
    pub(crate) isolation_sql: &'static str,
    pub(crate) begin_sql: &'static str,
    pub(crate) caps: u32,
    affected_rows: u64,
    last_insert_id: u64,
    warnings: u16,
    connection_id: u32,
    server_version: String,
    mariadb: bool,
    config: Arc<Config>,
    pub(crate) batch_buf: Vec<u8>,
    pub(crate) batch_slots: Vec<(Source, u8)>,
    pub(crate) scratch: String,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("server_version", &self.server_version)
            .field("connection_id", &self.connection_id)
            .field("status", &self.status)
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

fn open(host: &Host, timeout: Option<Duration>) -> Result<Stream> {
    match host {
        Host::Tcp(h, port) => {
            let mut last = None;
            for addr in (h.as_str(), *port).to_socket_addrs()? {
                let r = match timeout {
                    Some(t) => TcpStream::connect_timeout(&addr, t),
                    None => TcpStream::connect(addr),
                };
                match r {
                    Ok(s) => {
                        s.set_nodelay(true)?;
                        return Ok(Stream::Tcp(s));
                    }
                    Err(e) => last = Some(e),
                }
            }
            Err(Error::Io(last.unwrap_or_else(|| std::io::ErrorKind::NotFound.into())))
        }
        #[cfg(unix)]
        Host::Unix(path) => Ok(Stream::Unix(std::os::unix::net::UnixStream::connect(path)?)),
        #[cfg(not(unix))]
        Host::Unix(_) => Err(Error::Config("Unix sockets are not supported on this platform")),
    }
}

/// The server's initial handshake.
struct Handshake {
    version: String,
    connection_id: u32,
    nonce: Vec<u8>,
    caps: u32,
    plugin: String,
}

fn parse_handshake(p: &[u8]) -> Result<Handshake> {
    let bad = || Error::Protocol("malformed handshake");
    if p.first() != Some(&10) {
        return Err(Error::Protocol("unsupported protocol version"));
    }
    let end = p[1..].iter().position(|&b| b == 0).ok_or_else(bad)?;
    let version = String::from_utf8_lossy(&p[1..1 + end]).into_owned();
    let rest = p.get(2 + end..).ok_or_else(bad)?;
    if rest.len() < 4 + 8 + 1 + 2 {
        return Err(bad());
    }
    let connection_id = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]);
    let mut nonce = rest[4..12].to_vec();
    let mut caps = u16::from_le_bytes([rest[13], rest[14]]) as u32;
    let rest = &rest[15..];
    let mut plugin = String::new();
    if rest.len() >= 16 {
        caps |= (u16::from_le_bytes([rest[3], rest[4]]) as u32) << 16;
        let nonce_len = rest[5] as usize;
        let mut rest = &rest[16..];
        if caps & CLIENT_SECURE_CONNECTION != 0 {
            let n = 13usize.max(nonce_len.saturating_sub(8)).min(rest.len());
            let part = &rest[..n];
            let part = &part[..part.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1)];
            nonce.extend_from_slice(part);
            rest = &rest[n..];
        }
        if caps & CLIENT_PLUGIN_AUTH != 0 {
            let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
            plugin = String::from_utf8_lossy(&rest[..end]).into_owned();
        }
    }
    Ok(Handshake { version, connection_id, nonce, caps, plugin })
}

impl Conn {
    /// Connects with a URL (`mysql://user:pass@host:3306/db?ssl-mode=...`) or
    /// a Go DSN (`user:pass@tcp(host:3306)/db?...`).
    pub fn connect(params: &str) -> Result<Conn> {
        Self::connect_config(&params.parse()?)
    }

    /// Connects with a [`Config`].
    pub fn connect_config(config: &Config) -> Result<Conn> {
        let stream = open(&config.host, config.connect_timeout)?;
        stream.set_timeouts(config.connect_timeout)?;
        let mut conn = Conn {
            io: Io::new(stream),
            cache: Cache::new(config.statement_cache_capacity),
            spans: Vec::with_capacity(16),
            text_cols: Vec::new(),
            text_n: 0,
            status: 0,
            broken: false,
            tx_depth: 0,
            pending_begin: false,
            isolation_sql: "",
            begin_sql: "",
            caps: 0,
            affected_rows: 0,
            last_insert_id: 0,
            warnings: 0,
            connection_id: 0,
            server_version: String::new(),
            mariadb: false,
            config: Arc::new(config.clone()),
            batch_buf: Vec::new(),
            batch_slots: Vec::new(),
            scratch: String::new(),
        };
        if let Err(e) = conn.login(config) {
            conn.broken = true;
            conn.io.stream.shutdown();
            return Err(e);
        }
        conn.io.stream.set_timeouts(config.io_timeout)?;
        conn.io.logged_in();
        Ok(conn)
    }

    fn login(&mut self, config: &Config) -> Result<()> {
        self.io.seq = 0;
        let (s, e) = self.io.read_packet()?;
        let p = &self.io.buf()[s..e];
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
        let unix = matches!(config.host, Host::Unix(_));
        let want_tls = !unix && config.ssl_mode != SslMode::Disabled && cfg!(feature = "tls");
        if want_tls && h.caps & CLIENT_SSL != 0 {
            caps |= CLIENT_SSL;
        }
        self.caps = caps & (h.caps | CLIENT_SSL);
        let required = !unix && config.ssl_mode != SslMode::Disabled && config.ssl_mode != SslMode::Preferred;
        if required && self.caps & CLIENT_SSL == 0 {
            return Err(if cfg!(feature = "tls") {
                Error::Config("TLS is required and the server does not offer it")
            } else {
                Error::Config("TLS is required and this build has no tls feature")
            });
        }
        let mut seq = 1u8;
        if self.caps & CLIENT_SSL != 0 {
            let at = self.io.begin();
            self.login_header();
            self.io.finish(at, seq);
            seq += 1;
            self.io.flush()?;
            self.start_tls(config)?;
        }
        let secure = unix || self.caps & CLIENT_SSL != 0;

        let plugin = if h.plugin.is_empty() { auth::NATIVE.to_owned() } else { h.plugin };
        let mut key_asked = false;
        let answer = self.auth_answer(config, &plugin, &h.nonce, secure, &mut key_asked)?;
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
        self.io.finish(at, seq);
        self.io.flush()?;
        self.authenticate(config, plugin, h.nonce, secure, key_asked)
    }

    fn login_header(&mut self) {
        let w = &mut self.io.wbuf;
        w.extend_from_slice(&self.caps.to_le_bytes());
        w.extend_from_slice(&MAX_PACKET.to_le_bytes());
        w.push(self.config.collation);
        w.extend_from_slice(&[0; 23]);
    }

    #[cfg(feature = "tls")]
    fn start_tls(&mut self, config: &Config) -> Result<()> {
        if self.io.has_buffered() {
            return Err(Error::Protocol("the server sent data before the TLS handshake"));
        }
        let placeholder = Stream::Tcp(match &self.io.stream {
            Stream::Tcp(s) => s.try_clone()?,
            _ => return Err(Error::Protocol("TLS over a socket that is not TCP")),
        });
        let Stream::Tcp(sock) = std::mem::replace(&mut self.io.stream, placeholder) else { unreachable!() };
        let host = match &config.host {
            Host::Tcp(h, _) => h.as_str(),
            Host::Unix(_) => "localhost",
        };
        self.io.stream = Stream::Tls(Box::new(crate::tls::connect(config, host, sock)?));
        Ok(())
    }

    #[cfg(not(feature = "tls"))]
    fn start_tls(&mut self, _: &Config) -> Result<()> {
        Err(Error::Config("TLS needs this crate's tls feature"))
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

    fn authenticate(
        &mut self,
        config: &Config,
        mut plugin: String,
        mut nonce: Vec<u8>,
        secure: bool,
        mut key_asked: bool,
    ) -> Result<()> {
        loop {
            let (s, e) = self.io.read_packet()?;
            let p = self.io.buf()[s..e].to_vec();
            let reply = match p.first() {
                Some(&OK) => {
                    self.status = parse_ok(&p)?.status;
                    return Ok(());
                }
                Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(&p)))),
                Some(&EOF) => {
                    // AuthSwitchRequest: another plugin, with a fresh nonce.
                    let rest = &p[1..];
                    let end =
                        rest.iter().position(|&b| b == 0).ok_or_else(|| Error::Protocol("malformed auth switch"))?;
                    plugin = String::from_utf8_lossy(&rest[..end]).into_owned();
                    let n = &rest[end + 1..];
                    nonce = n[..n.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1)].to_vec();
                    self.auth_answer(config, &plugin, &nonce, secure, &mut key_asked)?
                }
                Some(&AUTH_MORE) => {
                    let data = &p[1..];
                    match (plugin.as_str(), data) {
                        (auth::CACHING_SHA2, [3]) => continue, // fast path accepted; OK follows
                        (auth::CACHING_SHA2, [4]) => {
                            self.full_answer(config, &nonce, secure, false, &mut key_asked)?.unwrap_or_else(|| vec![2])
                        }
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
            self.io.flush()?;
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

    #[inline]
    pub(crate) fn check(&self) -> Result<()> {
        if self.broken { Err(Error::Closed) } else { Ok(()) }
    }

    #[inline]
    pub(crate) fn recv(&mut self) -> Result<(usize, usize)> {
        match self.io.read_packet() {
            Ok(v) => Ok(v),
            Err(e) => Err(self.fatal(e)),
        }
    }

    /// Writes a COM_QUERY.
    #[inline]
    pub(crate) fn write_query(io: &mut Io, sql: &[u8]) {
        let at = io.begin();
        io.wbuf.push(COM_QUERY);
        io.wbuf.extend_from_slice(sql);
        io.finish(at, 0);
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
    pub(crate) fn send(&mut self, begins: u8) -> Result<()> {
        // The reply carries the sequence number after the command's last
        // packet, which is not 1 when a large command was split.
        let seq = self.io.seq;
        if let Err(e) = self.io.flush() {
            return Err(self.fatal(e));
        }
        self.read_begins(begins)?;
        self.io.seq = seq;
        Ok(())
    }

    pub(crate) fn read_begins(&mut self, begins: u8) -> Result<()> {
        for _ in 0..begins {
            self.io.seq = 1;
            let (s, e) = self.recv()?;
            let p = &self.io.buf()[s..e];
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
    pub(crate) fn read_head(&mut self, src: Source) -> Result<Head> {
        let (s, e) = self.recv()?;
        let p = &self.io.buf()[s..e];
        match p.first() {
            Some(&OK) => {
                let ok = parse_ok(p).map_err(|e| self.fatal(e))?;
                self.set_ok(ok);
                if ok.status & STATUS_MORE_RESULTS != 0 {
                    self.drain_results()?;
                }
                Ok(Head::Done)
            }
            Some(&ERR) => Err(Error::Db(Box::new(DbError::parse(p)))),
            Some(&LOCAL_INFILE) => Err(self.fatal(Error::Protocol("LOCAL INFILE was not asked for"))),
            Some(_) => {
                let mut at = 0;
                let n = match lenenc_int(p, &mut at) {
                    Ok(n) if at == p.len() && n > 0 && n < 4096 => n as usize,
                    _ => return Err(self.fatal(Error::Protocol("malformed result header"))),
                };
                self.read_columns(n, src)?;
                Ok(Head::Rows)
            }
            None => Err(self.fatal(Error::Protocol("empty packet"))),
        }
    }

    /// Reads `n` column definitions into `src`'s list, reusing what it holds.
    fn read_columns(&mut self, n: usize, src: Source) -> Result<()> {
        for i in 0..n {
            let (s, e) = self.recv()?;
            let p = &self.io.buf()[s..e];
            let cols = match src {
                Source::Text => &mut self.text_cols,
                Source::Stmt(slot) => &mut self.cache.info_mut(slot).columns,
            };
            if cols.len() <= i {
                cols.push(Column::default());
            }
            if let Err(e) = cols[i].parse(p) {
                return Err(self.fatal(e));
            }
        }
        match src {
            Source::Text => self.text_n = n,
            Source::Stmt(slot) => self.cache.info_mut(slot).columns.truncate(n),
        }
        self.skip_eof()
    }

    /// Reads the EOF after column definitions, which servers send unless
    /// CLIENT_DEPRECATE_EOF was agreed.
    #[inline]
    fn skip_eof(&mut self) -> Result<()> {
        if self.caps & CLIENT_DEPRECATE_EOF == 0 {
            let (s, e) = self.recv()?;
            if !is_end(&self.io.buf()[s..e]) {
                return Err(self.fatal(Error::Protocol("expected EOF after column definitions")));
            }
        }
        Ok(())
    }

    /// Reads and discards the results that follow one flagged with
    /// SERVER_MORE_RESULTS_EXISTS, as a stored procedure's CALL sends.
    pub(crate) fn drain_results(&mut self) -> Result<()> {
        loop {
            let (s, e) = self.recv()?;
            let p = &self.io.buf()[s..e];
            let more = match p.first() {
                Some(&OK) => parse_ok(p).map_err(|e| self.fatal(e))?.status,
                Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
                _ => {
                    let mut at = 0;
                    let n = lenenc_int(p, &mut at).map_err(|e| self.fatal(e))?;
                    for _ in 0..n {
                        self.recv()?;
                    }
                    self.skip_eof()?;
                    loop {
                        let (s, e) = self.recv()?;
                        let p = &self.io.buf()[s..e];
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
        let p = &self.io.buf()[s..e];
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
    pub(crate) fn run_text(&mut self, sql: &str) -> Result<Head> {
        self.check()?;
        let begins = self.write_begin();
        Self::write_query(&mut self.io, sql.as_bytes());
        self.send(begins)?;
        self.read_head(Source::Text)
    }

    /// The cache slot for `sql`, prepared if it is not cached.
    #[inline]
    pub(crate) fn slot_for(&mut self, sql: &str) -> Result<u32> {
        match self.cache.lookup(sql) {
            Some(slot) => Ok(slot),
            None => self.prepare_slot(sql, false),
        }
    }

    /// Writes a COM_STMT_CLOSE, which has no reply, to go out with the next command.
    pub(crate) fn write_close(&mut self, id: u32) {
        let at = self.io.begin();
        self.io.wbuf.push(COM_STMT_CLOSE);
        self.io.wbuf.extend_from_slice(&id.to_le_bytes());
        self.io.finish(at, 0);
    }

    pub(crate) fn prepare_slot(&mut self, sql: &str, pin: bool) -> Result<u32> {
        self.check()?;
        if !pin {
            if let Some(id) = self.cache.evict() {
                self.write_close(id);
            }
        }
        let begins = self.write_begin();
        let at = self.io.begin();
        self.io.wbuf.push(COM_STMT_PREPARE);
        self.io.wbuf.extend_from_slice(sql.as_bytes());
        self.io.finish(at, 0);
        self.send(begins)?;
        let (s, e) = self.recv()?;
        let p = &self.io.buf()[s..e];
        match p.first() {
            Some(&OK) if p.len() >= 9 => {}
            Some(&ERR) => return Err(Error::Db(Box::new(DbError::parse(p)))),
            _ => return Err(self.fatal(Error::Protocol("malformed reply to a prepare"))),
        }
        let id = u32::from_le_bytes([p[1], p[2], p[3], p[4]]);
        let ncols = u16::from_le_bytes([p[5], p[6]]) as usize;
        let params = u16::from_le_bytes([p[7], p[8]]) as usize;
        if params > 0 {
            for _ in 0..params {
                self.recv()?;
            }
            self.skip_eof()?;
        }
        let mut columns = vec![Column::default(); ncols];
        for c in &mut columns {
            let (s, e) = self.recv()?;
            if let Err(e) = c.parse(&self.io.buf()[s..e]) {
                return Err(self.fatal(e));
            }
        }
        if ncols > 0 {
            self.skip_eof()?;
        }
        Ok(self.cache.insert(StmtInfo { id, sql: sql.into(), params, columns }, pin))
    }

    /// Writes a COM_STMT_EXECUTE for the statement in `slot`.
    #[inline]
    pub(crate) fn write_execute<P: Params + ?Sized>(&mut self, slot: u32, params: &P) -> Result<u8> {
        let info = self.cache.info(slot);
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
        w.extend_from_slice(&[0, 1, 0, 0, 0]); // no cursor; one iteration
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
        Ok(begins)
    }

    /// Executes the statement in `slot` and reads the head of its result.
    #[inline]
    pub(crate) fn exec<P: Params + ?Sized>(&mut self, slot: u32, params: &P) -> Result<Head> {
        let begins = self.write_execute(slot, params)?;
        self.send(begins)?;
        self.read_head(Source::Stmt(slot))
    }

    /// Runs `sql`: as a text query without parameters, else prepared and
    /// executed, preparing it again once if the server lost it.
    #[inline]
    pub(crate) fn run<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<(Source, Head)> {
        if params.count() == 0 {
            return self.run_text(sql).map(|h| (Source::Text, h));
        }
        self.check()?;
        let slot = self.slot_for(sql)?;
        match self.exec(slot, params) {
            Err(Error::Db(e)) if e.code == ER_NEED_REPREPARE || e.code == ER_UNKNOWN_STMT_HANDLER => {
                if let Some(id) = self.cache.remove(slot) {
                    if e.code == ER_NEED_REPREPARE {
                        self.write_close(id);
                    }
                }
                let slot = self.prepare_slot(sql, false)?;
                self.exec(slot, params).map(|h| (Source::Stmt(slot), h))
            }
            r => r.map(|h| (Source::Stmt(slot), h)),
        }
    }

    // ---- the public statement API ---------------------------------------

    /// Runs a statement and returns the rows it affected. A statement that
    /// returns rows has them read and discarded.
    pub fn execute<S: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &S, params: &P) -> Result<u64> {
        match stmt.run(self, params)? {
            (_, Head::Done) => Ok(self.affected_rows),
            (src, Head::Rows) => Rows::new(self, src).finish(),
        }
    }

    /// Runs a query and returns its rows, read from the socket as they are
    /// asked for.
    pub fn query<S: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &S, params: &P) -> Result<Rows<'_>> {
        let (src, head) = stmt.run(self, params)?;
        let mut rows = Rows::new(self, src);
        rows.done = head == Head::Done;
        Ok(rows)
    }

    /// Runs a query that must return exactly one row.
    pub fn query_one<T: FromRow, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<T> {
        self.query_opt(stmt, params)?.ok_or_else(|| Error::NoRows)
    }

    /// Runs a query that returns at most one row.
    pub fn query_opt<T: FromRow, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<Option<T>> {
        let mut rows = self.query(stmt, params)?;
        let v = match rows.next()? {
            Some(row) => Some(T::from_row(&row)?),
            None => return Ok(None),
        };
        if rows.next()?.is_some() {
            return Err(Error::TooManyRows);
        }
        Ok(v)
    }

    /// Runs a query that returns exactly one row of one column.
    pub fn query_scalar<T: for<'a> FromSql<'a>, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<T> {
        self.query_one::<(T,), S, P>(stmt, params).map(|(v,)| v)
    }

    /// Calls `f` on each row, returning how many there were.
    pub fn for_each<S: ToStatement + ?Sized, P: Params + ?Sized, F>(
        &mut self,
        stmt: &S,
        params: &P,
        mut f: F,
    ) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(stmt, params)?;
        let mut n = 0;
        while let Some(row) = rows.next()? {
            f(&row)?;
            n += 1;
        }
        Ok(n)
    }

    /// Collects every row.
    pub fn query_all<T: FromRow, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<Vec<T>> {
        let mut out = Vec::new();
        let mut rows = self.query(stmt, params)?;
        while let Some(row) = rows.next()? {
            out.push(T::from_row(&row)?);
        }
        Ok(out)
    }

    /// Prepares a statement and keeps it until
    /// [`close_statement`](Conn::close_statement), outside the cache's LRU.
    pub fn prepare(&mut self, sql: &str) -> Result<Statement> {
        let slot = self.prepare_slot(sql, true)?;
        Ok(self.cache.handle(slot))
    }

    /// The parameter count and the columns of a prepared statement.
    pub fn describe_statement(&self, stmt: Statement) -> Option<(usize, &[Column])> {
        let slot = self.cache.resolve(stmt)?;
        let info = self.cache.info(slot);
        Some((info.params, &info.columns))
    }

    /// Closes a statement from [`Conn::prepare`] on the server.
    pub fn close_statement(&mut self, stmt: Statement) -> Result<()> {
        if let Some(slot) = self.cache.resolve(stmt) {
            if let Some(id) = self.cache.remove(slot) {
                self.write_close(id);
            }
        }
        Ok(())
    }

    /// Closes every cached statement on the server.
    pub fn clear_statement_cache(&mut self) -> Result<()> {
        for id in self.cache.clear() {
            self.write_close(id);
        }
        Ok(())
    }

    // ---- the session ----------------------------------------------------

    /// The rows the last statement affected.
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

    /// The AUTO_INCREMENT value the last INSERT generated.
    pub fn last_insert_id(&self) -> u64 {
        self.last_insert_id
    }

    /// The warnings the last statement raised.
    pub fn warnings(&self) -> u16 {
        self.warnings
    }

    /// The server's thread id for this connection.
    pub fn connection_id(&self) -> u32 {
        self.connection_id
    }

    /// The server's version, without MariaDB's `5.5.5-` prefix.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    /// Whether the server is MariaDB.
    pub fn is_mariadb(&self) -> bool {
        self.mariadb
    }

    /// The server status flags of the last reply, such as [`STATUS_IN_TRANS`].
    pub fn status_flags(&self) -> u16 {
        self.status
    }

    /// Whether the server is in a transaction.
    pub fn in_transaction(&self) -> bool {
        self.status & STATUS_IN_TRANS != 0 || self.pending_begin
    }

    /// A handle that cancels this connection's running statement.
    pub fn cancel_token(&self) -> CancelToken {
        CancelToken { config: self.config.clone(), connection_id: self.connection_id }
    }

    /// Whether the connection can no longer be used.
    pub fn is_closed(&self) -> bool {
        self.broken
    }

    /// Checks, without a round trip and without waiting, that the server has
    /// not closed the connection.
    pub fn check_conn(&mut self) -> bool {
        if self.broken || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    fn simple(&mut self, cmd: u8) -> Result<()> {
        self.check()?;
        let at = self.io.begin();
        self.io.wbuf.push(cmd);
        self.io.finish(at, 0);
        self.send(0)?;
        match self.read_head(Source::Text)? {
            Head::Done => Ok(()),
            Head::Rows => Err(self.fatal(Error::Protocol("rows in reply to a command"))),
        }
    }

    /// Makes a round trip.
    pub fn ping(&mut self) -> Result<()> {
        self.simple(COM_PING)
    }

    /// Resets the session: rolls back any transaction, drops temporary
    /// tables, user variables and prepared statements, as a fresh login
    /// would, without one.
    pub fn reset(&mut self) -> Result<()> {
        self.simple(COM_RESET_CONNECTION)?;
        // The server closed every prepared statement itself.
        self.cache.clear();
        self.pending_begin = false;
        Ok(())
    }

    /// Ends the session.
    pub fn close(mut self) -> Result<()> {
        self.quit()
    }

    fn quit(&mut self) -> Result<()> {
        if self.broken {
            return Ok(());
        }
        self.broken = true;
        self.io.wbuf.clear();
        let at = self.io.begin();
        self.io.wbuf.push(COM_QUIT);
        self.io.finish(at, 0);
        let r = self.io.flush();
        self.io.stream.shutdown();
        r
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        let _ = self.quit();
    }
}

/// What can name a statement to run: SQL text, cached by the connection, or
/// a [`Statement`] from [`Conn::prepare`].
pub trait ToStatement {
    #[doc(hidden)]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<(Source, Head)>;
}

impl ToStatement for str {
    #[inline]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<(Source, Head)> {
        conn.run(self, params)
    }
}

impl ToStatement for String {
    #[inline]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<(Source, Head)> {
        conn.run(self, params)
    }
}

impl ToStatement for Statement {
    #[inline]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<(Source, Head)> {
        conn.check()?;
        let slot = conn.cache.resolve(*self).ok_or_else(|| Error::Config("the statement was closed"))?;
        conn.exec(slot, params).map(|h| (Source::Stmt(slot), h))
    }
}

/// The rows of a query, read from the socket as they are asked for.
///
/// Dropping it before the end reads and discards the rest, so the
/// connection is ready for the next statement.
pub struct Rows<'c> {
    conn: &'c mut Conn,
    src: Source,
    pub(crate) done: bool,
    count: u64,
}

impl<'c> Rows<'c> {
    pub(crate) fn new(conn: &'c mut Conn, src: Source) -> Self {
        Self { conn, src, done: false, count: 0 }
    }

    /// The next row, or `None` after the last.
    #[inline]
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.done {
            return Ok(None);
        }
        let (s, e) = match self.conn.recv() {
            Ok(v) => v,
            Err(e) => {
                self.done = true;
                return Err(e);
            }
        };
        let conn = &mut *self.conn;
        if is_end(&conn.io.buf()[s..e]) {
            self.done = true;
            let status = conn.end_status(s, e)?;
            conn.status = status;
            if status & STATUS_MORE_RESULTS != 0 {
                conn.drain_results()?;
            }
            return Ok(None);
        }
        let body = &conn.io.buf()[s..e];
        if body.first() == Some(&ERR) {
            self.done = true;
            return Err(Error::Db(Box::new(DbError::parse(body))));
        }
        let (columns, format, r) = match self.src {
            Source::Text => {
                let cols = &conn.text_cols[..conn.text_n];
                (cols, Format::Text, split_text_row(body, cols.len(), &mut conn.spans))
            }
            Source::Stmt(slot) => {
                let cols = &conn.cache.info(slot).columns[..];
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

    /// The result's columns.
    pub fn columns(&self) -> &[Column] {
        match self.src {
            Source::Text => &self.conn.text_cols[..self.conn.text_n],
            Source::Stmt(slot) => &self.conn.cache.info(slot).columns,
        }
    }

    /// Reads to the end and returns how many rows there were.
    pub fn finish(mut self) -> Result<u64> {
        while self.next()?.is_some() {}
        Ok(self.count)
    }
}

impl Drop for Rows<'_> {
    fn drop(&mut self) {
        while !self.done {
            if self.next().is_err() {
                break;
            }
        }
    }
}
