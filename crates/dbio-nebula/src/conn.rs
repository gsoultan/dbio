//! The connection core: GraphService over framed Thrift, written once over
//! any transport.

use crate::config::{Config, Left, Tls};
use crate::error::{DbError, Error, Result, code};
use crate::io::Io;
use crate::row::{FromRow, Params, Res, ResultSet, Row};
use crate::thrift::{CALL, EXCEPTION, I32, I64, LIST, MAP, ONEWAY, REPLY, Reader, STRING, STRUCT, VERSION_1, Writer};
use crate::value::value;
use dbio_core::connect::Connect;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

/// A session on a server, 0 before the login. Dropped before it is signed
/// out, it is left for the config's next connection to sign out.
struct Session {
    id: i64,
    open: bool,
    host: Arc<str>,
    port: u16,
    left: Arc<Left>,
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.open {
            self.left.add(&self.host, self.port, self.id);
        }
    }
}

/// A connection's session and its last result.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    broken: bool,
    session: Session,
    seq: i32,
    time_zone: String,
    time_zone_offset: i32,
    /// The session's space, as the last statement left it.
    space: String,
    pub(crate) res: Res,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("session", &self.session.id)
            .field("space", &self.space)
            .field("closed", &self.broken)
            .finish_non_exhaustive()
    }
}

/// Puts `name` in backquotes, leaving out any backquote in it.
fn quoted(out: &mut String, name: &str) {
    out.push('`');
    out.extend(name.chars().filter(|&c| c != '`'));
    out.push('`');
}

impl<S: Connect> Core<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let n = config.hosts.len();
        if n == 0 {
            return Err(Error::Config("no host"));
        }
        let start = config.next.fetch_add(1, Ordering::Relaxed) % n;
        let mut last = Error::Config("no host");
        for i in 0..n {
            let Some((host, port)) = config.hosts.get((start + i) % n) else { continue };
            match Self::connect_host(config, host, *port).await {
                Ok(c) => return Ok(c),
                // A refused login or a bad setting is the same everywhere.
                Err(e @ (Error::Db(_) | Error::Config(_) | Error::Tls(_))) => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    async fn connect_host(config: &Config, host: &str, port: u16) -> Result<Self> {
        let deadline = config.connect_timeout.and_then(|d| Instant::now().checked_add(d));
        let mut stream = S::connect_tcp(host, port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, host, stream).await?;
        }
        let mut c = Core {
            io: Io::new(stream, config.max_message),
            broken: false,
            session: Session { id: 0, open: false, host: host.into(), port, left: config.left.clone() },
            seq: 0,
            time_zone: String::new(),
            time_zone_offset: 0,
            // Room for any space name, so a switch does not grow it.
            space: String::with_capacity(256),
            res: Res::default(),
        };
        c.io.deadline = deadline;
        let r = async {
            if let Some(v) = &config.client_version {
                c.verify_client_version(v).await?;
            }
            // Before the login, which they may be too many for.
            let left = config.left.on(host, port);
            for &session in &left {
                c.write_signout(session);
                c.io.send().await?;
            }
            c.authenticate(config).await?;
            if !left.is_empty() {
                config.left.gone(host, port, &left);
            }
            if !config.space.is_empty() {
                let mut stmt = String::with_capacity(config.space.len() + 6);
                stmt.push_str("USE ");
                quoted(&mut stmt, &config.space);
                c.execute(&stmt, &()).await?;
            }
            c.io.stream.set_timeout(config.io_timeout)?;
            c.io.deadline = None;
            Ok(())
        }
        .await;
        match r {
            Ok(()) => Ok(c),
            Err(e) => {
                c.close().await;
                Err(e)
            }
        }
    }

    /// Starts a call: the frame's room and the message header.
    fn call(&mut self, method: &str, kind: u8) -> Writer<'_> {
        self.seq = self.seq.wrapping_add(1);
        self.io.begin();
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.message(method, kind, self.seq);
        w
    }

    /// Tells the server the client's version, for a server that lets only
    /// versions it lists in (`--enable_client_white_list`).
    async fn verify_client_version(&mut self, version: &str) -> Result<()> {
        let mut w = self.call("verifyClientVersion", CALL);
        w.field(STRUCT, 1);
        w.field(STRING, 1);
        w.bytes(version.as_bytes())?;
        w.stop();
        w.stop();
        self.io.round_trip().await?;
        let seq = self.seq;
        let mut r = reply(self.io.payload(), "verifyClientVersion", seq)?;
        let (mut code, mut msg) = (0, &[][..]);
        while let Some((kind, id)) = r.field()? {
            match (id, kind) {
                (1, I32) => code = r.i32()?,
                (2, STRING) => msg = r.bytes()?,
                _ => r.skip(kind, 1)?,
            }
        }
        if code != 0 {
            return Err(db_error(code, msg));
        }
        Ok(())
    }

    /// Runs a statement and returns its results as the server writes them
    /// in JSON, borrowed from the reply.
    pub(crate) async fn execute_json<P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<&str> {
        self.check()?;
        self.res.clear();
        let with = params.count() > 0;
        let method = if with { "executeJsonWithParameter" } else { "executeJson" };
        let session = self.session.id;
        let mut w = self.call(method, CALL);
        w.field(I64, 1);
        w.i64(session);
        w.field(STRING, 2);
        w.bytes(stmt.as_bytes())?;
        if with {
            w.field(MAP, 3);
            params.encode(&mut w)?;
        }
        w.stop();
        w.stop();
        if let Err(e) = self.io.round_trip().await {
            return Err(self.fatal(e));
        }
        let seq = self.seq;
        match json_reply(self.io.payload(), method, seq) {
            Ok((s, e)) => Ok(std::str::from_utf8(self.io.payload().get(s..e).unwrap_or_default()).unwrap_or_default()),
            Err(e) => Err(self.fatal(e)),
        }
    }

    /// Logs in. The server names a session by the microsecond it opens in,
    /// so two logins in the same one collide: such a login is tried again,
    /// a few times at most.
    async fn authenticate(&mut self, config: &Config) -> Result<()> {
        let mut tries = 0;
        loop {
            match self.authenticate_once(config).await {
                Err(Error::Db(e)) if tries < 4 && e.message.starts_with("Insert session to local cache failed") => {
                    tries += 1;
                }
                r => return r,
            }
        }
    }

    async fn authenticate_once(&mut self, config: &Config) -> Result<()> {
        let mut w = self.call("authenticate", CALL);
        w.field(STRING, 1);
        w.bytes(config.user.as_bytes())?;
        w.field(STRING, 2);
        w.bytes(config.password.as_bytes())?;
        w.stop();
        w.stop();
        self.io.round_trip().await?;
        let seq = self.seq;
        let mut r = reply(self.io.payload(), "authenticate", seq)?;
        let (mut code, mut msg, mut session) = (0, &[][..], None);
        while let Some((kind, id)) = r.field()? {
            match (id, kind) {
                (1, I32) => code = r.i32()?,
                (2, STRING) => msg = r.bytes()?,
                (3, I64) => session = Some(r.i64()?),
                (4, I32) => self.time_zone_offset = r.i32()?,
                (5, STRING) => self.time_zone = String::from_utf8_lossy(r.bytes()?).into_owned(),
                _ => r.skip(kind, 1)?,
            }
        }
        if code != 0 {
            return Err(db_error(code, msg));
        }
        self.session.id = session.ok_or(Error::Protocol("a login without a session"))?;
        self.session.open = self.session.id != 0;
        Ok(())
    }

    /// Runs a statement and keeps its results in place.
    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<()> {
        self.check()?;
        self.res.clear();
        let with = params.count() > 0;
        let method = if with { "executeWithParameter" } else { "execute" };
        let session = self.session.id;
        let mut w = self.call(method, CALL);
        w.field(I64, 1);
        w.i64(session);
        w.field(STRING, 2);
        w.bytes(stmt.as_bytes())?;
        if with {
            w.field(MAP, 3);
            params.encode(&mut w)?;
        }
        w.stop();
        w.stop();
        if let Err(e) = self.io.round_trip().await {
            return Err(self.fatal(e));
        }
        let seq = self.seq;
        let r = response(self.io.payload(), method, seq, &mut self.res, &mut self.space);
        if r.is_err() {
            self.res.clear();
        }
        r.map_err(|e| self.fatal(e))
    }

    #[inline]
    pub(crate) fn result(&self) -> ResultSet<'_> {
        ResultSet { buf: self.io.payload(), res: &self.res, space: &self.space }
    }

    pub(crate) async fn query_opt<R: FromRow, P: Params + ?Sized>(
        &mut self,
        stmt: &str,
        params: &P,
    ) -> Result<Option<R>> {
        self.execute(stmt, params).await?;
        let rs = self.result();
        match rs.len() {
            0 => Ok(None),
            1 => rs.row(0).map(|r| R::from_row(&r)).transpose(),
            _ => Err(Error::TooManyRows),
        }
    }

    pub(crate) async fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<Vec<R>> {
        self.execute(stmt, params).await?;
        self.result().iter_as().collect()
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, stmt: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        self.execute(stmt, params).await?;
        let rs = self.result();
        for row in rs.rows() {
            f(&row)?;
        }
        Ok(rs.len() as u64)
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.execute("YIELD 1", &()).await
    }

    pub(crate) fn space(&self) -> &str {
        &self.space
    }

    pub(crate) fn time_zone(&self) -> (&str, i32) {
        (&self.time_zone, self.time_zone_offset)
    }

    pub(crate) fn session_id(&self) -> i64 {
        self.session.id
    }

    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.close_now();
        }
        e
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.close_now();
        }
        if self.broken {
            return Err(Error::Closed);
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || !self.io.stream.idle_ok() {
            self.close_now();
        }
        !self.broken
    }

    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.io.shutdown();
    }

    /// Writes a signout: a oneway call, with no reply.
    fn write_signout(&mut self, session: i64) {
        let mut w = self.call("signout", ONEWAY);
        w.field(I64, 1);
        w.i64(session);
        w.stop();
        w.stop();
    }

    /// Writes the session's own signout, if it can still be sent.
    fn signout(&mut self) -> bool {
        let can = self.session.open && !self.is_closed();
        if can {
            self.write_signout(self.session.id);
        }
        can
    }

    /// Signs out and closes.
    pub(crate) async fn close(&mut self) {
        if self.signout() && self.io.send().await.is_ok() {
            self.session.open = false;
        }
        self.close_now();
    }

    /// Signs out if the socket takes the call at once, so a dropped
    /// connection does not leave its session on the server, and closes.
    pub(crate) fn drop_close(&mut self) {
        if self.signout() && matches!(dbio_core::transport::poll_once(self.io.send()), Some(Ok(()))) {
            self.session.open = false;
        }
        self.close_now();
    }
}

pub(crate) fn db_error(code: i32, msg: &[u8]) -> Error {
    Error::Db(Box::new(DbError { code, message: String::from_utf8_lossy(msg).into_owned() }))
}

/// Reads a reply's header and returns a reader at its result struct's
/// fields.
pub(crate) fn reply<'a>(payload: &'a [u8], method: &str, seq: i32) -> Result<Reader<'a>> {
    let mut r = Reader::new(payload);
    let v = r.i32()? as u32;
    if v & 0xFFFF_0000 != VERSION_1 {
        return Err(Error::Protocol("a reply in another Thrift protocol"));
    }
    let kind = (v & 0xFF) as u8;
    let name = r.bytes()?;
    let s = r.i32()?;
    if kind == EXCEPTION {
        // TApplicationException{1: message, 2: type}.
        let mut msg = &[][..];
        while let Some((k, id)) = r.field()? {
            if id == 1 && k == STRING {
                msg = r.bytes()?;
            } else {
                r.skip(k, 1)?;
            }
        }
        return Err(Error::Application(String::from_utf8_lossy(msg).into()));
    }
    if kind != REPLY {
        return Err(Error::Protocol("a message that is not a reply"));
    }
    if name != method.as_bytes() || s != seq {
        return Err(Error::Protocol("a reply to another call"));
    }
    while let Some((k, id)) = r.field()? {
        if id == 0 && k == STRUCT {
            return Ok(r);
        }
        r.skip(k, 1)?;
    }
    Err(Error::Protocol("a reply without a result"))
}

/// Reads a reply whose result is a string: executeJson's.
fn json_reply(payload: &[u8], method: &str, seq: i32) -> Result<(usize, usize)> {
    let mut r = Reader::new(payload);
    let v = r.i32()? as u32;
    if v & 0xFFFF_0000 != VERSION_1 {
        return Err(Error::Protocol("a reply in another Thrift protocol"));
    }
    let kind = (v & 0xFF) as u8;
    let name = r.bytes()?;
    let s = r.i32()?;
    if kind == EXCEPTION {
        let mut msg = &[][..];
        while let Some((k, id)) = r.field()? {
            if id == 1 && k == STRING {
                msg = r.bytes()?;
            } else {
                r.skip(k, 1)?;
            }
        }
        return Err(Error::Application(String::from_utf8_lossy(msg).into()));
    }
    if kind != REPLY || name != method.as_bytes() || s != seq {
        return Err(Error::Protocol("a reply to another call"));
    }
    while let Some((k, id)) = r.field()? {
        if id == 0 && k == STRING {
            let s = at(payload, &r) as usize + 4;
            let b = r.bytes()?;
            std::str::from_utf8(b).map_err(|_| Error::Protocol("JSON not in UTF-8"))?;
            return Ok((s, s + b.len()));
        }
        r.skip(k, 1)?;
    }
    Err(Error::Protocol("a reply without a result"))
}

/// The offset of what `r` has left in `all`.
#[inline]
pub(crate) fn at(all: &[u8], r: &Reader<'_>) -> u32 {
    (all.len() - r.buf.len()) as u32
}

/// Reads an ExecutionResponse: checks it and its data set whole, and
/// records where the columns and values lie.
fn response(payload: &[u8], method: &str, seq: i32, res: &mut Res, space: &mut String) -> Result<()> {
    let mut r = reply(payload, method, seq)?;
    let mut code = 0;
    let mut message = (0, 0);
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, I32) => code = r.i32()?,
            (2, I64) => res.latency_us = r.i64()?,
            (3, STRUCT) => data_set(payload, &mut r, res)?,
            (4, STRING) => {
                let s = std::str::from_utf8(r.bytes()?).map_err(|_| Error::Protocol("a space name not in UTF-8"))?;
                if s != space.as_str() {
                    space.clear();
                    space.push_str(s);
                }
            }
            (5, STRING) => {
                let s = at(payload, &r) + 4;
                let b = r.bytes()?;
                message = (s, s + b.len() as u32);
            }
            (6, STRUCT) => {
                let s = at(payload, &r);
                r.skip(STRUCT, 1)?;
                res.plan = (s, at(payload, &r));
            }
            (7, STRING) => {
                let s = at(payload, &r) + 4;
                let b = r.bytes()?;
                res.comment = (s, s + b.len() as u32);
            }
            _ => r.skip(kind, 1)?,
        }
    }
    let msg = payload.get(message.0 as usize..message.1 as usize).unwrap_or_default();
    match code {
        0 => Ok(()),
        code::PARTIAL_SUCCEEDED => {
            res.partial = true;
            res.warning = message;
            Ok(())
        }
        _ => Err(db_error(code, msg)),
    }
}

/// Reads a DataSet{1: list<binary> column_names, 2: list<Row{1: list<Value>}>}.
pub(crate) fn data_set(all: &[u8], r: &mut Reader<'_>, res: &mut Res) -> Result<()> {
    let mut width = None;
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, LIST) => {
                let (elem, n) = r.list()?;
                if n > 0 && elem != STRING {
                    return Err(Error::Protocol("column names that are not strings"));
                }
                res.columns.clear();
                for _ in 0..n {
                    let s = at(all, r) + 4;
                    let b = r.bytes()?;
                    res.columns.push((s, s + b.len() as u32));
                }
            }
            (2, LIST) => {
                let (elem, n) = r.list()?;
                if n > 0 && elem != STRUCT {
                    return Err(Error::Protocol("rows that are not structs"));
                }
                res.cells.clear();
                res.rows = 0;
                for _ in 0..n {
                    let before = res.cells.len();
                    while let Some((k, i)) = r.field()? {
                        if i == 1 && k == LIST && res.cells.len() == before {
                            let (e, m) = r.list()?;
                            if m > 0 && e != STRUCT {
                                return Err(Error::Protocol("values that are not structs"));
                            }
                            for _ in 0..m {
                                let s = at(all, r);
                                value(r, 1)?;
                                res.cells.push((s, at(all, r)));
                            }
                        } else {
                            r.skip(k, 1)?;
                        }
                    }
                    let w = res.cells.len() - before;
                    if *width.get_or_insert(w) != w {
                        return Err(Error::Protocol("rows of different lengths"));
                    }
                    res.rows += 1;
                }
            }
            _ => r.skip(kind, 1)?,
        }
    }
    if res.rows > 0 && width != Some(res.columns.len()) {
        return Err(Error::Protocol("rows whose length is not the columns'"));
    }
    Ok(())
}

#[cfg(feature = "tls")]
pub(crate) async fn start_tls<S: Connect>(config: &Config, host: &str, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
pub(crate) async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}
