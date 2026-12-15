//! The connection.

use crate::auth::{Scram, md5_password};
use crate::cache::{Cache, Statement, StmtInfo};
use crate::config::{Config, Host, SslMode};
use crate::error::{DbError, Error, Result};
use crate::io::{Io, Stream};
use crate::proto;
use crate::row::{Column, FromRow, Params, Row, Span, split_data_row};
use crate::tx::TxOptions;
use crate::types::{Format, FromSql, binary_result};
use dbio_core::buf::{BufMut, Reader};
use std::collections::VecDeque;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

/// A notification from `LISTEN`/`NOTIFY`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    /// The notifying backend's process ID.
    pub process_id: i32,
    /// The channel.
    pub channel: String,
    /// The payload.
    pub payload: String,
}

/// A handle that cancels the statement a connection is running, from any
/// thread, over a connection of its own.
#[derive(Clone, Debug)]
pub struct CancelToken {
    host: Host,
    process_id: i32,
    secret: Vec<u8>,
}

impl CancelToken {
    /// Sends the CancelRequest. Whether the statement is cancelled is up to
    /// the server; the statement then fails with SQLSTATE 57014.
    pub fn cancel(&self) -> Result<()> {
        let mut stream = open(&self.host, Some(Duration::from_secs(10)))?;
        let mut w = Vec::with_capacity(16 + self.secret.len());
        w.put_i32((12 + self.secret.len()) as i32);
        w.put_i32(80_877_102);
        w.put_i32(self.process_id);
        w.extend_from_slice(&self.secret);
        use std::io::{Read, Write};
        stream.write_all(&w)?;
        // The server closes the connection once it has the request.
        let _ = stream.read(&mut [0u8; 1]);
        Ok(())
    }
}

type NoticeHandler = Box<dyn FnMut(&DbError) + Send>;

/// A connection to a PostgreSQL server.
///
/// Every statement goes through the extended protocol with its parameters
/// bound on the server, never interpolated. A statement run for the first
/// time is described once and kept prepared on the server; every later run
/// is one write and one round trip, and allocates nothing. Columns of the
/// common types come back in binary.
///
/// A `Conn` is `Send`, not `Sync`: use it from one thread at a time, or take
/// connections from a [`Pool`](crate::Pool).
pub struct Conn {
    pub(crate) io: Io,
    pub(crate) cache: Cache,
    pub(crate) spans: Vec<Span>,
    pub(crate) formats: Vec<Format>,
    pub(crate) oids: Vec<crate::types::Oid>,
    pub(crate) copy_types: Vec<crate::types::Oid>,
    pub(crate) sql_scratch: String,
    pub(crate) batch_buf: Vec<u8>,
    pub(crate) batch_slots: Vec<u32>,
    /// The last ReadyForQuery status: `I`dle, in a `T`ransaction, or in a
    /// failed transaction (`E`).
    pub(crate) status: u8,
    pub(crate) broken: bool,
    pub(crate) tx_depth: u32,
    /// A `BEGIN` not yet sent: it travels in front of the transaction's
    /// first statement.
    pub(crate) pending_begin: Option<TxOptions>,
    pub(crate) begin_failed: bool,
    host: Host,
    io_timeout: Option<Duration>,
    process_id: i32,
    secret: Vec<u8>,
    parameters: Vec<(Box<str>, Box<str>)>,
    notifications: VecDeque<Notification>,
    notice_handler: Option<NoticeHandler>,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("host", &self.host)
            .field("process_id", &self.process_id)
            .field("status", &(self.status as char))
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
        Host::Unix(dir, port) => {
            let path = dir.join(format!(".s.PGSQL.{port}"));
            Ok(Stream::Unix(std::os::unix::net::UnixStream::connect(path)?))
        }
        #[cfg(not(unix))]
        Host::Unix(..) => Err(Error::Config("Unix sockets are not supported on this platform")),
    }
}

/// Asks for TLS where the mode wants it. TLS is never used on a Unix
/// socket, as in libpq.
fn negotiate_tls(config: &Config, host: &Host, stream: Stream) -> Result<Stream> {
    let must = matches!(config.ssl_mode, SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull);
    let Stream::Tcp(mut sock) = stream else { return Ok(stream) };
    if config.ssl_mode == SslMode::Disable {
        return Ok(Stream::Tcp(sock));
    }
    #[cfg(feature = "tls")]
    {
        use std::io::{Read, Write};
        let Host::Tcp(name, _) = host else { unreachable!("a TCP stream has a TCP host") };
        sock.write_all(&[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])?;
        // Exactly one byte: anything the server sent after it, before the
        // handshake, would otherwise be taken as if it came over TLS.
        let mut b = [0u8; 1];
        sock.read_exact(&mut b)?;
        match b[0] {
            b'S' => Ok(Stream::Tls(Box::new(crate::tls::connect(config, name, sock)?))),
            b'N' if !must => Ok(Stream::Tcp(sock)),
            b'N' => Err(Error::Config("the server does not accept TLS, and sslmode requires it")),
            _ => Err(Error::Protocol("unexpected answer to SSLRequest")),
        }
    }
    #[cfg(not(feature = "tls"))]
    {
        let _ = host;
        if must {
            return Err(Error::Config("sslmode requires TLS, and this build has no TLS: enable the tls feature"));
        }
        let _ = &mut sock;
        Ok(Stream::Tcp(sock))
    }
}

impl Conn {
    /// Connects with a URL or key=value connection string.
    pub fn connect(params: &str) -> Result<Conn> {
        Self::connect_config(&params.parse()?)
    }

    /// Connects with a [`Config`], trying its hosts in order. A refusal that
    /// another host would give too, a wrong password or a missing database,
    /// stops there.
    pub fn connect_config(config: &Config) -> Result<Conn> {
        let mut last = Error::Config("no hosts");
        for host in &config.hosts {
            match Self::connect_host(config, host) {
                Ok(c) => return Ok(c),
                Err(e) => {
                    let final_ = matches!(&e, Error::Auth(_) | Error::Config(_))
                        || e.code().is_some_and(|c| c.starts_with("28") || c == "3D000");
                    if final_ {
                        return Err(e);
                    }
                    last = e;
                }
            }
        }
        Err(last)
    }

    fn connect_host(config: &Config, host: &Host) -> Result<Conn> {
        let deadline = config.connect_timeout.map(|t| Instant::now() + t);
        let stream = open(host, config.connect_timeout)?;
        stream.set_timeouts(config.connect_timeout)?;
        let stream = negotiate_tls(config, host, stream)?;
        let mut conn = Conn {
            io: Io::new(stream),
            cache: Cache::new(config.statement_cache_capacity),
            spans: Vec::with_capacity(16),
            formats: Vec::with_capacity(16),
            oids: Vec::with_capacity(16),
            copy_types: Vec::new(),
            sql_scratch: String::new(),
            batch_buf: Vec::new(),
            batch_slots: Vec::new(),
            status: b'I',
            broken: false,
            tx_depth: 0,
            pending_begin: None,
            begin_failed: false,
            host: host.clone(),
            io_timeout: config.io_timeout,
            process_id: 0,
            secret: Vec::new(),
            parameters: Vec::new(),
            notifications: VecDeque::new(),
            notice_handler: None,
        };
        conn.login(config, deadline)?;
        conn.io.stream.set_timeouts(config.io_timeout)?;
        conn.io.logged_in();
        Ok(conn)
    }

    fn login(&mut self, config: &Config, deadline: Option<Instant>) -> Result<()> {
        let mut params: Vec<(&str, &str)> = vec![
            ("user", &config.user),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO"),
            ("IntervalStyle", "postgres"),
        ];
        if let Some(d) = &config.dbname {
            params.push(("database", d));
        }
        if let Some(a) = &config.application_name {
            params.push(("application_name", a));
        }
        if let Some(o) = &config.options {
            params.push(("options", o));
        }
        proto::startup(&mut self.io.wbuf, &params);
        self.flush()?;
        let password =
            || config.password.as_deref().ok_or_else(|| Error::Auth("the server asks for a password and none is set"));
        let mut scram: Option<Scram> = None;
        loop {
            if deadline.is_some_and(|d| Instant::now() > d) {
                return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
            }
            let (tag, s, e) = self.io.read_msg()?;
            let body = &self.io.buf()[s..e];
            match tag {
                b'R' => {
                    let mut r = Reader::new(body);
                    match r.i32().ok_or_else(|| Error::Protocol("short authentication request"))? {
                        0 => {}
                        3 => {
                            proto::password(&mut self.io.wbuf, password()?.as_bytes(), true);
                            self.flush()?;
                        }
                        5 => {
                            let salt = r.array::<4>().ok_or_else(|| Error::Protocol("short MD5 salt"))?;
                            let p = md5_password(config.user.as_bytes(), password()?.as_bytes(), salt);
                            proto::password(&mut self.io.wbuf, p.as_bytes(), true);
                            self.flush()?;
                        }
                        10 => {
                            let mut offered = false;
                            while let Some(m) = r.cstr() {
                                if m.is_empty() {
                                    break;
                                }
                                offered |= m == b"SCRAM-SHA-256";
                            }
                            if !offered {
                                return Err(Error::Auth("the server offers no SASL mechanism this client knows"));
                            }
                            password()?;
                            let (s, first) = Scram::start()?;
                            scram = Some(s);
                            proto::sasl_initial(&mut self.io.wbuf, "SCRAM-SHA-256", first.as_bytes());
                            self.flush()?;
                        }
                        11 => {
                            let s = scram
                                .as_mut()
                                .ok_or_else(|| Error::Protocol("SASL continue without a SASL exchange"))?;
                            let reply = s.finish(password()?.as_bytes(), r.rest())?;
                            proto::password(&mut self.io.wbuf, reply.as_bytes(), false);
                            self.flush()?;
                        }
                        12 => {
                            scram
                                .take()
                                .ok_or_else(|| Error::Protocol("SASL final without a SASL exchange"))?
                                .verify(r.rest())?;
                        }
                        2 | 7 | 8 | 9 => return Err(Error::Auth("Kerberos and SSPI are not supported yet")),
                        _ => return Err(Error::Auth("unknown authentication method")),
                    }
                }
                b'K' => {
                    let mut r = Reader::new(body);
                    self.process_id = r.i32().ok_or_else(|| Error::Protocol("short BackendKeyData"))?;
                    self.secret = r.rest().to_vec();
                }
                b'S' => self.parameter_status(s, e),
                b'N' => self.notice(s, e),
                b'v' => {} // NegotiateProtocolVersion: a minor version or options declined.
                b'E' => return Err(Error::Db(Box::new(DbError::parse(body)))),
                b'Z' => {
                    if scram.is_some() {
                        // A server that skips SASLFinal never proved it knew the password.
                        return Err(Error::Auth("SCRAM: the server never sent its signature"));
                    }
                    self.status = body.first().copied().unwrap_or(b'I');
                    return Ok(());
                }
                _ => return Err(Error::Protocol("unexpected message during login")),
            }
        }
    }

    // ---- plumbing ----------------------------------------------------------

    #[inline]
    pub(crate) fn flush(&mut self) -> Result<()> {
        self.io.flush().inspect_err(|_| self.broken = true)
    }

    /// The next message other than a notice, a notification or a parameter
    /// change, which are handled on the way.
    #[inline]
    pub(crate) fn recv(&mut self) -> Result<(u8, usize, usize)> {
        loop {
            let (tag, s, e) = match self.io.read_msg() {
                Ok(m) => m,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match tag {
                b'N' => self.notice(s, e),
                b'A' => self.notification(s, e),
                b'S' => self.parameter_status(s, e),
                _ => return Ok((tag, s, e)),
            }
        }
    }

    #[inline]
    pub(crate) fn body(&self, s: usize, e: usize) -> &[u8] {
        &self.io.buf()[s..e]
    }

    #[cold]
    fn notice(&mut self, s: usize, e: usize) {
        if let Some(h) = self.notice_handler.as_mut() {
            h(&DbError::parse(&self.io.buf()[s..e]));
        }
    }

    #[cold]
    fn notification(&mut self, s: usize, e: usize) {
        let mut r = Reader::new(&self.io.buf()[s..e]);
        let (Some(pid), Some(ch), Some(p)) = (r.i32(), r.cstr(), r.cstr()) else { return };
        self.notifications.push_back(Notification {
            process_id: pid,
            channel: String::from_utf8_lossy(ch).into_owned(),
            payload: String::from_utf8_lossy(p).into_owned(),
        });
    }

    #[cold]
    fn parameter_status(&mut self, s: usize, e: usize) {
        let mut r = Reader::new(&self.io.buf()[s..e]);
        let (Some(k), Some(v)) = (r.cstr(), r.cstr()) else { return };
        let (k, v) = (String::from_utf8_lossy(k), String::from_utf8_lossy(v));
        match self.parameters.iter_mut().find(|(n, _)| **n == *k) {
            Some(p) => p.1 = v.into(),
            None => self.parameters.push((k.into(), v.into())),
        }
    }

    /// Reads up to ReadyForQuery after an ErrorResponse at `(s, e)`, and
    /// returns that error.
    #[cold]
    pub(crate) fn fail(&mut self, s: usize, e: usize) -> Error {
        let err = DbError::parse(self.body(s, e));
        if let Err(io) = self.drain() {
            return io;
        }
        Error::Db(Box::new(err))
    }

    /// Reads up to and including ReadyForQuery.
    pub(crate) fn drain(&mut self) -> Result<()> {
        loop {
            let (tag, s, _) = self.recv()?;
            if tag == b'Z' {
                self.status = self.io.buf()[s..].first().copied().unwrap_or(b'I');
                return Ok(());
            }
        }
    }

    /// Expects `want`, failing on an error or anything else.
    #[inline]
    pub(crate) fn expect(&mut self, want: u8) -> Result<(usize, usize)> {
        let (tag, s, e) = self.recv()?;
        if tag == want {
            return Ok((s, e));
        }
        Err(self.unexpected(tag, s, e))
    }

    #[cold]
    pub(crate) fn unexpected(&mut self, tag: u8, s: usize, e: usize) -> Error {
        if tag == b'E' {
            return self.fail(s, e);
        }
        self.broken = true;
        Error::Protocol("unexpected message")
    }

    #[inline]
    pub(crate) fn check(&self) -> Result<()> {
        if self.broken {
            return Err(Error::Closed);
        }
        if self.begin_failed {
            return Err(Error::TxNotBegun);
        }
        Ok(())
    }

    // ---- statements --------------------------------------------------------

    /// The cached statement for `sql`, described and prepared first if new.
    #[inline]
    pub(crate) fn slot_for(&mut self, sql: &str) -> Result<u32> {
        match self.cache.lookup(sql) {
            Some(s) => Ok(s),
            None => self.describe(sql, false),
        }
    }

    #[cold]
    pub(crate) fn describe(&mut self, sql: &str, pin: bool) -> Result<u32> {
        self.check()?;
        let named = pin || self.cache.keeps_named();
        let evicted = if pin { None } else { self.cache.evict().flatten() };
        let name = self.cache.new_name(named);
        let w = &mut self.io.wbuf;
        if let Some(old) = &evicted {
            proto::close_statement(w, old);
        }
        proto::parse(w, &name, sql, &[]);
        proto::describe_statement(w, &name);
        w.extend_from_slice(proto::SYNC);
        self.flush()?;
        if evicted.is_some() {
            self.expect(b'3')?;
        }
        self.expect(b'1')?;
        let (s, e) = self.expect(b't')?;
        let params = {
            let mut r = Reader::new(self.body(s, e));
            let n = r.i16().ok_or_else(|| Error::Protocol("short ParameterDescription"))?;
            (0..n.max(0)).map(|_| r.u32()).collect::<Option<Box<[u32]>>>()
        };
        let params = params.ok_or_else(|| {
            self.broken = true;
            Error::Protocol("short ParameterDescription")
        })?;
        let (tag, s, e) = self.recv()?;
        let columns = match tag {
            b'n' => Box::default(),
            b'T' => match parse_row_description(self.body(s, e)) {
                Some(c) => c,
                None => {
                    self.broken = true;
                    return Err(Error::Protocol("malformed RowDescription"));
                }
            },
            _ => return Err(self.unexpected(tag, s, e)),
        };
        let (s, _) = self.expect(b'Z')?;
        self.status = self.io.buf()[s];
        let result_formats = StmtInfo::compact_formats(&columns);
        Ok(self.cache.insert(StmtInfo { name, sql: sql.into(), params, columns, result_formats }, pin))
    }

    /// Writes the transaction's deferred `BEGIN`, if one is waiting, into the
    /// same Sync as what follows, so that a refused `BEGIN` takes the
    /// statement down with it.
    #[inline]
    pub(crate) fn write_begin(&mut self) -> Option<TxOptions> {
        let opts = self.pending_begin.take()?;
        let w = &mut self.io.wbuf;
        w.put_u8(b'P');
        let at = w.reserve_len();
        w.put_u8(0);
        opts.write_begin(w);
        w.put_u8(0);
        w.put_i16(0);
        w.patch_len(at);
        w.extend_from_slice(proto::BIND_UNNAMED_EMPTY);
        w.extend_from_slice(proto::EXECUTE);
        Some(opts)
    }

    /// Reads the replies to a deferred `BEGIN`.
    pub(crate) fn read_begin(&mut self) -> Result<()> {
        for want in *b"12C" {
            let (tag, s, e) = self.recv()?;
            if tag != want {
                let err = self.unexpected(tag, s, e);
                if matches!(err, Error::Db(_)) {
                    self.begin_failed = true;
                }
                return Err(err);
            }
        }
        Ok(())
    }

    /// Writes Bind for the statement in `slot` with `params` into `w`.
    #[inline]
    pub(crate) fn write_bind<P: Params + ?Sized>(
        w: &mut Vec<u8>,
        formats: &mut Vec<Format>,
        info: &StmtInfo,
        params: &P,
    ) -> Result<()> {
        let n = info.params.len();
        if params.count() != n {
            return Err(Error::ParamCount { expected: n, got: params.count() });
        }
        if !info.named() {
            proto::parse(w, "", &info.sql, &info.params);
        }
        w.put_u8(b'B');
        let at = w.reserve_len();
        w.put_u8(0);
        w.put_cstr(info.name.as_bytes());
        w.put_i16(n as i16);
        let fmt_at = w.len();
        w.resize(fmt_at + 2 * n, 0);
        w.put_i16(n as i16);
        formats.clear();
        params.encode(&info.params, w, formats)?;
        for (i, f) in formats.iter().enumerate() {
            w[fmt_at + 2 * i..fmt_at + 2 * i + 2].copy_from_slice(&(*f as i16).to_be_bytes());
        }
        w.put_i16(info.result_formats.len() as i16);
        for &f in info.result_formats.iter() {
            w.put_i16(f);
        }
        w.patch_len(at);
        Ok(())
    }

    /// Sends the statement in `slot` and reads up to its BindComplete.
    #[inline]
    pub(crate) fn start<P: Params + ?Sized>(&mut self, slot: u32, params: &P) -> Result<()> {
        self.check()?;
        let begin = self.write_begin();
        let info = self.cache.info(slot);
        let named = info.named();
        if let Err(e) = Self::write_bind(&mut self.io.wbuf, &mut self.formats, info, params) {
            self.io.wbuf.clear();
            self.pending_begin = begin;
            return Err(e);
        }
        self.io.wbuf.extend_from_slice(proto::EXECUTE_SYNC);
        self.flush()?;
        if begin.is_some() {
            self.read_begin()?;
        }
        if !named {
            self.expect(b'1')?;
        }
        self.expect(b'2').map(drop)
    }

    /// Runs `sql`, retrying once with a fresh description if the server says
    /// the cached statement went stale, as after `DISCARD ALL` or a change to
    /// a table a `SELECT *` reads, when doing so cannot run anything twice.
    #[inline]
    pub(crate) fn run<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u32> {
        let slot = self.slot_for(sql)?;
        match self.start(slot, params) {
            Ok(()) => Ok(slot),
            Err(Error::Db(e)) if stale(&e) => {
                self.cache.forget(sql);
                if self.tx_depth > 0 || self.status != b'I' {
                    return Err(Error::Db(e));
                }
                let slot = self.describe(sql, false)?;
                self.start(slot, params).map(|()| slot)
            }
            Err(e) => Err(e),
        }
    }

    // ---- public API --------------------------------------------------------

    /// Runs a statement and returns how many rows it affected. Rows it
    /// returns are read and discarded.
    pub fn execute<S: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &S, params: &P) -> Result<u64> {
        let slot = stmt.run(self, params)?;
        Rows::new(self, slot).finish()
    }

    /// Runs a query and returns its rows, read from the socket one at a time
    /// as [`Rows::next`] asks for them.
    pub fn query<S: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &S, params: &P) -> Result<Rows<'_>> {
        let slot = stmt.run(self, params)?;
        Ok(Rows::new(self, slot))
    }

    /// Runs a query that returns exactly one row, and converts it.
    #[inline]
    pub fn query_one<T: FromRow, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<T> {
        self.query_opt(stmt, params)?.ok_or_else(|| Error::NoRows)
    }

    /// Runs a query that returns at most one row, and converts it.
    #[inline]
    pub fn query_opt<T: FromRow, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<Option<T>> {
        let mut rows = self.query(stmt, params)?;
        let first = match rows.next()? {
            Some(row) => Some(T::from_row(&row)),
            None => return Ok(None),
        };
        let more = rows.next()?.is_some();
        rows.finish()?;
        if more {
            return Err(Error::TooManyRows);
        }
        first.transpose()
    }

    /// Runs a query that returns one row of one column, and converts it.
    #[inline]
    pub fn query_scalar<T: for<'a> FromSql<'a>, S: ToStatement + ?Sized, P: Params + ?Sized>(
        &mut self,
        stmt: &S,
        params: &P,
    ) -> Result<T> {
        self.query_one::<(T,), _, _>(stmt, params).map(|(v,)| v)
    }

    /// Runs a query and calls `f` with each row, stopping at the first error
    /// `f` returns. Nothing is collected, so the rows cost no allocation.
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
        rows.finish()?;
        Ok(n)
    }

    /// Runs a query and collects every row converted to `T`.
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
        rows.finish()?;
        Ok(out)
    }

    /// Runs one or more statements separated by semicolons with the simple
    /// protocol, with no parameters, discarding any rows: for DDL and scripts.
    pub fn batch_execute(&mut self, sql: &str) -> Result<()> {
        self.check()?;
        let begin = self.pending_begin.take();
        match &begin {
            Some(o) => proto::query_after_begin(&mut self.io.wbuf, o, &[sql]),
            None => proto::query(&mut self.io.wbuf, &[sql]),
        }
        self.flush()?;
        let mut first_done = false;
        let mut err = None;
        loop {
            let (tag, s, e) = self.recv()?;
            match tag {
                b'C' | b'I' => first_done = true,
                b'T' | b'D' => {}
                b'E' => {
                    if begin.is_some() && !first_done {
                        self.begin_failed = true;
                    }
                    err = Some(DbError::parse(self.body(s, e)));
                }
                b'G' => {
                    // A COPY FROM STDIN has no data here: refuse it.
                    let w = &mut self.io.wbuf;
                    w.put_u8(b'f');
                    let at = w.reserve_len();
                    w.put_cstr(b"COPY FROM STDIN is not supported by batch_execute; use copy_in");
                    w.patch_len(at);
                    self.flush()?;
                }
                b'H' | b'd' | b'c' => {}
                b'Z' => {
                    self.status = self.body(s, e).first().copied().unwrap_or(b'I');
                    return match err {
                        Some(e) => Err(Error::Db(Box::new(e))),
                        None => Ok(()),
                    };
                }
                _ => return Err(self.unexpected(tag, s, e)),
            }
        }
    }

    /// Prepares a statement on the server and keeps it there until
    /// [`Conn::deallocate`], apart from the cache, which never evicts it.
    pub fn prepare(&mut self, sql: &str) -> Result<Statement> {
        let slot = self.describe(sql, true)?;
        Ok(self.cache.handle(slot))
    }

    /// The parameter types and result columns of a prepared statement.
    pub fn describe_statement(&self, stmt: Statement) -> Option<(&[u32], &[Column])> {
        let info = self.cache.info(self.cache.resolve(stmt)?);
        Some((&info.params, &info.columns))
    }

    /// Removes a prepared statement from the server.
    pub fn deallocate(&mut self, stmt: Statement) -> Result<()> {
        self.check()?;
        let Some(slot) = self.cache.resolve(stmt) else { return Ok(()) };
        if let Some(name) = self.cache.remove(slot) {
            proto::close_statement(&mut self.io.wbuf, &name);
            self.io.wbuf.extend_from_slice(proto::SYNC);
            self.flush()?;
            self.expect(b'3')?;
            self.expect(b'Z')?;
        }
        Ok(())
    }

    /// Closes every statement on the server and empties the cache.
    pub fn clear_statement_cache(&mut self) -> Result<()> {
        self.check()?;
        let names = self.cache.clear();
        if names.is_empty() {
            return Ok(());
        }
        for n in &names {
            proto::close_statement(&mut self.io.wbuf, n);
        }
        self.io.wbuf.extend_from_slice(proto::SYNC);
        self.flush()?;
        for _ in &names {
            self.expect(b'3')?;
        }
        self.expect(b'Z').map(drop)
    }

    /// Notifications received so far from `LISTEN`ed channels. They arrive
    /// with the replies to statements; [`Conn::wait_for_notification`]
    /// waits for one without running anything.
    pub fn notifications(&mut self) -> &mut VecDeque<Notification> {
        &mut self.notifications
    }

    /// Waits up to `timeout` for a notification. A timeout returns `None`
    /// and leaves the connection usable.
    pub fn wait_for_notification(&mut self, timeout: Duration) -> Result<Option<Notification>> {
        self.check()?;
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(n) = self.notifications.pop_front() {
                return Ok(Some(n));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(None);
            }
            // A partial message read before the timeout stays buffered, so
            // timing out here loses nothing.
            self.io.stream.set_timeouts(Some(left.max(Duration::from_millis(1))))?;
            let r = self.io.read_msg();
            self.io.stream.set_timeouts(self.io_timeout)?;
            let (tag, s, e) = match r {
                Ok(m) => m,
                Err(Error::Io(e))
                    if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
                {
                    return Ok(None);
                }
                Err(e) => {
                    self.broken = true;
                    return Err(e);
                }
            };
            match tag {
                b'A' => self.notification(s, e),
                b'N' => self.notice(s, e),
                b'S' => self.parameter_status(s, e),
                b'E' => {
                    // A FATAL error while idle: the server is ending the session.
                    let err = DbError::parse(self.body(s, e));
                    self.broken = true;
                    return Err(Error::Db(Box::new(err)));
                }
                _ => {
                    self.broken = true;
                    return Err(Error::Protocol("unexpected message while idle"));
                }
            }
        }
    }

    /// Calls `f` with every notice the server sends, such as `RAISE NOTICE`.
    pub fn set_notice_handler(&mut self, f: impl FnMut(&DbError) + Send + 'static) {
        self.notice_handler = Some(Box::new(f));
    }

    /// A server parameter as last reported, such as `server_version`.
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters.iter().find(|(k, _)| &**k == name).map(|(_, v)| &**v)
    }

    /// The backend's process ID.
    pub fn process_id(&self) -> i32 {
        self.process_id
    }

    /// A handle that cancels this connection's running statement.
    pub fn cancel_token(&self) -> CancelToken {
        CancelToken { host: self.host.clone(), process_id: self.process_id, secret: self.secret.clone() }
    }

    /// Whether the connection can no longer be used.
    pub fn is_closed(&self) -> bool {
        self.broken
    }

    /// The transaction status: `b'I'` idle, `b'T'` in a transaction, `b'E'`
    /// in a failed one.
    pub fn transaction_status(&self) -> u8 {
        if self.begin_failed { b'E' } else { self.status }
    }

    /// Checks, without a round trip and without waiting, that the server has
    /// not closed the connection or ended the session.
    pub fn check_conn(&mut self) -> bool {
        if self.broken || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    /// Makes a round trip.
    pub fn ping(&mut self) -> Result<()> {
        self.batch_execute("")
    }

    /// Ends the session.
    pub fn close(mut self) -> Result<()> {
        self.terminate()
    }

    fn terminate(&mut self) -> Result<()> {
        if self.broken {
            return Ok(());
        }
        self.broken = true;
        self.io.wbuf.clear();
        self.io.wbuf.extend_from_slice(proto::TERMINATE);
        let r = self.io.flush();
        self.io.stream.shutdown();
        r
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        let _ = self.terminate();
    }
}

fn stale(e: &DbError) -> bool {
    // 26000: the prepared statement is gone (DISCARD ALL, a pooler).
    // 0A000 with this message: the result's shape changed under a cached plan.
    e.code == "26000" || (e.code == "0A000" && e.message.contains("cached plan must not change result type"))
}

fn parse_row_description(body: &[u8]) -> Option<Box<[Column]>> {
    let mut r = Reader::new(body);
    let n = r.i16()?;
    let mut cols = Vec::with_capacity(n.max(0) as usize);
    for _ in 0..n.max(0) {
        let name = std::str::from_utf8(r.cstr()?).ok()?.into();
        let table_oid = r.u32()?;
        let column_id = r.i16()?;
        let type_oid = r.u32()?;
        let _typlen = r.i16()?;
        let _typmod = r.i32()?;
        let _format = r.i16()?;
        let format = if binary_result(type_oid) { Format::Binary } else { Format::Text };
        cols.push(Column { name, type_oid, table_oid, column_id, format });
    }
    Some(cols.into_boxed_slice())
}

/// What can name a statement to run: SQL text, cached by the connection, or
/// a [`Statement`] from [`Conn::prepare`].
pub trait ToStatement {
    #[doc(hidden)]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<u32>;
}

impl ToStatement for str {
    #[inline]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<u32> {
        conn.run(self, params)
    }
}

impl ToStatement for String {
    #[inline]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<u32> {
        conn.run(self, params)
    }
}

impl ToStatement for Statement {
    #[inline]
    fn run<P: Params + ?Sized>(&self, conn: &mut Conn, params: &P) -> Result<u32> {
        let slot = conn.cache.resolve(*self).ok_or_else(|| Error::Config("the statement was deallocated"))?;
        conn.start(slot, params).map(|()| slot)
    }
}

/// The rows of a query, read from the socket as they are asked for.
///
/// Dropping it before the end reads and discards the rest, so the
/// connection is ready for the next statement.
pub struct Rows<'c> {
    conn: &'c mut Conn,
    slot: u32,
    done: bool,
    affected: u64,
    err: Option<Error>,
}

impl<'c> Rows<'c> {
    pub(crate) fn new(conn: &'c mut Conn, slot: u32) -> Self {
        Self { conn, slot, done: false, affected: 0, err: None }
    }

    /// The next row, or `None` after the last. An error the server reports
    /// mid-result is returned once the result has been read through.
    #[inline]
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.done {
            return match self.err.take() {
                Some(e) => Err(e),
                None => Ok(None),
            };
        }
        loop {
            let (tag, s, e) = self.conn.recv()?;
            match tag {
                b'D' => {
                    let conn = &mut *self.conn;
                    let info = conn.cache.info(self.slot);
                    let body = &conn.io.buf()[s..e];
                    if let Err(err) = split_data_row(body, info.columns.len(), &mut conn.spans) {
                        conn.broken = true;
                        return Err(err);
                    }
                    return Ok(Some(Row { body, spans: &conn.spans, columns: &info.columns }));
                }
                b'C' => self.affected = proto::rows_affected(self.conn.body(s, e)),
                b'I' | b's' => {}
                b'E' => {
                    let err = DbError::parse(self.conn.body(s, e));
                    self.err = Some(Error::Db(Box::new(err)));
                }
                b'Z' => {
                    self.conn.status = self.conn.body(s, e).first().copied().unwrap_or(b'I');
                    self.done = true;
                    return match self.err.take() {
                        Some(e) => Err(e),
                        None => Ok(None),
                    };
                }
                _ => {
                    self.conn.broken = true;
                    return Err(Error::Protocol("unexpected message in a result"));
                }
            }
        }
    }

    /// The result's columns.
    pub fn columns(&self) -> &[Column] {
        &self.conn.cache.info(self.slot).columns
    }

    /// Reads to the end and returns the rows affected, as the command tag
    /// counts them.
    pub fn finish(mut self) -> Result<u64> {
        while self.next()?.is_some() {}
        Ok(self.affected)
    }

    /// The rows affected, known once the last row has been read.
    pub fn rows_affected(&self) -> u64 {
        self.affected
    }
}

impl Drop for Rows<'_> {
    fn drop(&mut self) {
        if !self.done {
            while let Ok(Some(_)) = self.next() {}
        }
    }
}
