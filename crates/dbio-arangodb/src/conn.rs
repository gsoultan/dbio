//! The client core: ArangoDB's HTTP API, written once over any transport.
//!
//! A client keeps one kept-alive connection. Each response is read whole
//! into the connection's buffer and parsed where it lies; what the client
//! returns borrows it until the next request. A query's results come in
//! batches by a cursor: one whose results are dropped before their end owes
//! the server a DELETE of its cursor, sent before the client's next request.

use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result, server_text};
use crate::http::{Head, Io, path_escape, put_usize};
use crate::json;
use crate::result::{
    Batch, Batched, CollectionInfo, CollectionOptions, Document, EdgeDefinition, ImportOptions, ImportStats, Meta,
    MetaPos, OnDuplicate, QueryOptions, TransactionOptions, ViewInfo, WriteOptions, raw, string_list, version,
};
use crate::row::{BindVars, Binder, Cell, FromRow, Lazy, Row, split, split_vpack};
use crate::value::json_string;
use crate::vpack;
use dbio_core::connect::Connect;
use dbio_core::kept::hung_up;
use std::fmt::Write as _;
use std::time::Duration;

/// The most the buffer of JSON written from VelocyPack keeps between
/// responses.
const VJSON_KEEP: usize = 1 << 20;

/// The body of the last response, as JSON: the response itself, or the
/// JSON written from it.
fn page_of<'a, S: Connect>(io: &'a Option<Io<S>>, page: (usize, usize), vjson: &'a [u8], json: bool) -> &'a [u8] {
    if json { vjson } else { io.as_ref().map(|io| io.slice(page)).unwrap_or_default() }
}

/// How long closing a cursor may wait for the server.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest error body read.
const MAX_ERROR: usize = 64 << 10;

/// A client: its connection, and the results it lends.
pub(crate) struct Core<S> {
    config: Config,
    io: Option<Io<S>>,
    /// The read buffer of a connection let go, for the next.
    spare: Vec<u8>,
    /// The connection is to be closed before the next request: the server
    /// said so.
    reopen: bool,
    closed: bool,
    /// The `Authorization` and `Host` headers' values.
    auth: String,
    host: String,
    /// `/_db/{database}`, escaped.
    db_path: Vec<u8>,
    /// The request: its method, its path and query, an `If-Match`, and the
    /// request written whole.
    method: &'static str,
    target: Vec<u8>,
    if_match: Vec<u8>,
    req: Vec<u8>,
    /// A JSON body being written.
    body: Vec<u8>,
    /// The body of the last response, and what was found in it.
    page: (usize, usize),
    scratch: Vec<u8>,
    /// A query's cursor: its id, whether it has more, its count, its
    /// statistics, the results of the batch in hand and the next to read,
    /// and the values of the result read.
    cursor: String,
    /// The cursor is left open on the server: it is deleted before the
    /// next request.
    owes: bool,
    batch: Batch,
    rows: Vec<(u32, u32)>,
    next_row: usize,
    cells: Vec<Cell>,
    keys: Vec<(u32, u32)>,
    cell_scratch: Vec<u8>,
    /// Responses are asked for in VelocyPack.
    vpack: bool,
    /// The last response came in VelocyPack.
    got_vpack: bool,
    /// The page was written as JSON from VelocyPack, into `vjson`.
    page_json: bool,
    vjson: Vec<u8>,
    /// The batch in hand is VelocyPack, read where it lies.
    rows_vpack: bool,
    /// A VelocyPack result's JSON, and its batch's `extra`'s, when asked
    /// for.
    lazy: Lazy,
    extra: Lazy,
    /// Which coordinator the connection goes to: 0 the configuration's
    /// host, then its failover ones.
    at: usize,
    /// The stream transaction the requests run in; empty when none.
    trx: String,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("host", &self.host)
            .field("database", &self.config.database)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

/// Makes room in `v` for `extra` more bytes, to a power of two, so a
/// request a byte longer than the last does not reallocate.
fn reserve(v: &mut Vec<u8>, extra: usize) {
    let need = v.len().saturating_add(extra);
    if v.capacity() < need {
        v.reserve(need.next_power_of_two() - v.len());
    }
}

/// Whether a value can go in a header as it is.
fn header_safe(s: &str) -> bool {
    !s.bytes().any(|c| c == b'\r' || c == b'\n' || c == 0)
}

/// Refuses a name or key that is empty or holds a slash, which would
/// change the request's path.
fn check_name(s: &str) -> Result<()> {
    if s.is_empty() || s.contains('/') {
        return Err(Error::Usage("a collection, database or graph name, or a key, is empty or holds a /"));
    }
    Ok(())
}

/// Appends a path segment, escaped; `.` and `..` are escaped too.
fn seg(out: &mut Vec<u8>, s: &str) {
    if s == "." || s == ".." {
        for _ in 0..s.len() {
            out.extend_from_slice(b"%2E");
        }
    } else {
        path_escape(out, s.as_bytes());
    }
}

/// The server's error, from a status other than 2xx and its body.
pub(crate) fn refused(status: u16, b: &[u8]) -> Error {
    let mut e = DbError { status, ..DbError::default() };
    let start = json::ws(b, 0);
    let parsed = b.get(start) == Some(&b'{')
        && json::object(b, start, |k, s, end| {
            match k {
                b"errorNum" => {
                    e.num = b.get(s..end).and_then(json::int).and_then(|n| u32::try_from(n).ok()).unwrap_or(0)
                }
                b"errorMessage" if b.get(s) == Some(&b'"') => json::set_str(b, s, end, &mut e.message)?,
                _ => {}
            }
            Ok(())
        })
        .is_ok();
    e.message = if parsed && (e.num != 0 || !e.message.is_empty()) {
        server_text::<4000>(e.message.as_bytes())
    } else {
        server_text::<4000>(b)
    };
    Error::Db(Box::new(e))
}

impl<S: Connect> Core<S> {
    /// A client for `config`: connects and asks the server its version,
    /// which checks the login.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.version().await?;
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        let c = config;
        if [&c.user, &c.password, &c.host].iter().any(|s| !header_safe(s)) {
            return Err(Error::Config("a line break in a setting"));
        }
        let mut auth = String::new();
        if !c.user.is_empty() || !c.password.is_empty() {
            auth.push_str("Basic ");
            dbio_core::base64::encode(format!("{}:{}", c.user, c.password).as_bytes(), &mut auth);
        }
        let host =
            if c.host.contains(':') { format!("[{}]:{}", c.host, c.port) } else { format!("{}:{}", c.host, c.port) };
        let mut core = Core {
            config: config.clone(),
            io: None,
            spare: Vec::new(),
            reopen: false,
            closed: false,
            auth,
            host,
            db_path: Vec::new(),
            method: "GET",
            target: Vec::with_capacity(256),
            if_match: Vec::new(),
            req: Vec::with_capacity(1024),
            body: Vec::with_capacity(1024),
            page: (0, 0),
            scratch: Vec::new(),
            cursor: String::new(),
            owes: false,
            batch: Batch::default(),
            rows: Vec::new(),
            next_row: 0,
            cells: Vec::new(),
            keys: Vec::new(),
            cell_scratch: Vec::new(),
            vpack: config.format == crate::Format::VelocyPack,
            got_vpack: false,
            page_json: false,
            vjson: Vec::new(),
            rows_vpack: false,
            lazy: Lazy::default(),
            extra: Lazy::default(),
            at: 0,
            trx: String::new(),
        };
        core.set_database(&config.database.clone());
        Ok(core)
    }

    fn set_database(&mut self, name: &str) {
        let name = if name.is_empty() { "_system" } else { name };
        self.config.database = name.into();
        self.db_path.clear();
        self.db_path.extend_from_slice(b"/_db/");
        seg(&mut self.db_path, name);
    }

    // ---- the connection ---------------------------------------------------------

    /// Opens the connection to the coordinator in use, or, if it cannot be
    /// reached, to the next of the failover ones that can, in turn.
    async fn open(&mut self) -> Result<()> {
        let n = 1 + self.config.failover.len();
        let mut last = Error::Closed;
        for step in 0..n {
            let at = (self.at + step) % n;
            match self.open_at(at).await {
                Ok(()) => {
                    if at != self.at {
                        self.at = at;
                        let (host, port) = self.endpoint(at);
                        let host = host.to_owned();
                        self.host.clear();
                        if host.contains(':') {
                            let _ = write!(self.host, "[{host}]:{port}");
                        } else {
                            let _ = write!(self.host, "{host}:{port}");
                        }
                    }
                    return Ok(());
                }
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    fn endpoint(&self, at: usize) -> (&str, u16) {
        match at.checked_sub(1).and_then(|i| self.config.failover.get(i)) {
            Some((h, p)) => (h, *p),
            None => (&self.config.host, self.config.port),
        }
    }

    async fn open_at(&mut self, at: usize) -> Result<()> {
        let (host, port) = self.endpoint(at);
        let c = &self.config;
        let mut stream = S::connect_tcp(host, port, c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, host, stream).await?;
        }
        stream.set_timeout(Some(c.read_timeout))?;
        self.io = Some(Io::new(stream, std::mem::take(&mut self.spare)));
        self.reopen = false;
        Ok(())
    }

    /// Closes the connection; the next request opens another.
    fn drop_io(&mut self) {
        if let Some(io) = self.io.take() {
            self.spare = io.close();
        }
    }

    fn check(&mut self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.reopen || self.io.as_ref().is_some_and(|io| io.interrupted) {
            // The server asked for it, or a response was left part-read.
            self.drop_io();
        }
        Ok(())
    }

    // ---- requests ---------------------------------------------------------------

    /// Starts a request under the database: its method, and its path from
    /// the next calls.
    fn begin(&mut self, method: &'static str) -> &mut Vec<u8> {
        self.method = method;
        self.if_match.clear();
        self.target.clear();
        self.target.extend_from_slice(&self.db_path);
        &mut self.target
    }

    fn write_request(&mut self, body: Option<&[u8]>) {
        let r = &mut self.req;
        r.clear();
        let len = body.map_or(0, <[u8]>::len);
        reserve(r, len + self.auth.len() + self.target.len() + self.if_match.len() + 256);
        r.extend_from_slice(self.method.as_bytes());
        r.push(b' ');
        r.extend_from_slice(&self.target);
        r.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        r.extend_from_slice(self.host.as_bytes());
        r.extend_from_slice(if self.vpack {
            b"\r\nAccept: application/x-velocypack\r\n"
        } else {
            b"\r\nAccept: application/json\r\n"
        });
        if !self.auth.is_empty() {
            r.extend_from_slice(b"Authorization: ");
            r.extend_from_slice(self.auth.as_bytes());
            r.extend_from_slice(b"\r\n");
        }
        if !self.trx.is_empty() {
            r.extend_from_slice(b"x-arango-trx-id: ");
            r.extend_from_slice(self.trx.as_bytes());
            r.extend_from_slice(b"\r\n");
        }
        if !self.if_match.is_empty() {
            r.extend_from_slice(b"If-Match: \"");
            r.extend_from_slice(&self.if_match);
            r.extend_from_slice(b"\"\r\n");
        }
        match body {
            Some(body) => {
                r.extend_from_slice(b"Content-Type: application/json\r\nContent-Length: ");
                put_usize(r, body.len());
                r.extend_from_slice(b"\r\n\r\n");
                r.extend_from_slice(body);
            }
            None if matches!(self.method, "POST" | "PUT" | "PATCH") => {
                r.extend_from_slice(b"Content-Length: 0\r\n\r\n");
            }
            None => r.extend_from_slice(b"\r\n"),
        }
    }

    /// Sends the request begun, with `body`, and reads its response's head.
    /// On a kept-alive connection the server closed while idle, a request
    /// that changes nothing is sent once more: see [`dbio_core::kept`].
    async fn send(&mut self, body: Option<&[u8]>) -> Result<Head> {
        // A POST may have run already: it wrote something, or moved a
        // cursor on past rows no one has seen.
        let safe = matches!(self.method, "GET" | "HEAD");
        let mut stale_retry = true;
        self.write_request(body);
        loop {
            self.check()?;
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, req, method, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            if !safe && !fresh && io.rest.is_long() && !io.stream.idle_ok() {
                self.drop_io();
                continue;
            }
            io.reset();
            let served = io.served;
            let no_body = *method == "HEAD";
            let mut vp = false;
            let r = async {
                io.flush(req).await?;
                io.read_head(no_body, |name, value| {
                    if name.eq_ignore_ascii_case(b"content-type") {
                        const VP: &[u8] = b"application/x-velocypack";
                        vp = value.get(..VP.len()).is_some_and(|v| v.eq_ignore_ascii_case(VP));
                    }
                })
                .await
            }
            .await;
            self.got_vpack = vp;
            match r {
                Ok(h) => {
                    self.reopen = h.close;
                    return Ok(h);
                }
                Err(e) => {
                    let stale = safe && !fresh && served > 0 && io.got == 0 && matches!(&e, Error::Io(e) if hung_up(e));
                    self.drop_io();
                    if stale && stale_retry {
                        stale_retry = false;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    async fn rest(&mut self, max: usize) -> Result<(usize, usize)> {
        let io = self.io.as_mut().ok_or(Error::Closed)?;
        match io.rest(max).await {
            Ok(r) => Ok(r),
            Err(e) => {
                self.drop_io();
                Err(e)
            }
        }
    }

    /// The body of the last response, as JSON.
    fn body(&self) -> &[u8] {
        page_of(&self.io, self.page, &self.vjson, self.page_json)
    }

    /// Sends the request begun and reads its whole response; returns its
    /// status, its body kept as the page results are read from. A body in
    /// VelocyPack is written as JSON, unless it is a success the caller
    /// reads where it lies (`rows`).
    async fn exchange(&mut self, body: Option<&[u8]>, rows: bool) -> Result<u16> {
        self.page_json = false;
        self.rows_vpack = false;
        if self.vjson.capacity() > VJSON_KEEP {
            self.vjson = Vec::new();
        }
        let head = self.send(body).await?;
        let ok = (200..300).contains(&head.status);
        let max = if ok { self.config.max_response } else { MAX_ERROR };
        self.page = self.rest(max).await?;
        if self.got_vpack && !(rows && ok) {
            let Core { io, page, vjson, .. } = self;
            let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
            vjson.clear();
            if !b.is_empty() {
                vpack::json(b, 0, vjson)?;
            }
            self.page_json = true;
        }
        Ok(head.status)
    }

    /// Sends the request begun, with `self.body` if `with_body`, and reads
    /// its whole response, which must be a success.
    async fn call(&mut self, with_body: bool) -> Result<&[u8]> {
        self.call_as(with_body, false).await
    }

    /// [`call`](Self::call), keeping a success's body in VelocyPack if it
    /// comes so (`rows`): a batch of results, or a write's answer.
    async fn call_as(&mut self, with_body: bool, rows: bool) -> Result<&[u8]> {
        let body = std::mem::take(&mut self.body);
        let r = self.exchange(with_body.then_some(&body[..]), rows).await;
        self.body = body;
        let status = r?;
        let b = self.body();
        if (200..300).contains(&status) { Ok(b) } else { Err(refused(status, b)) }
    }

    /// Before a request: deletes a cursor left open.
    pub(crate) async fn settle(&mut self) {
        if !std::mem::replace(&mut self.owes, false) || self.closed || self.cursor.is_empty() {
            return;
        }
        self.begin("DELETE");
        self.target.extend_from_slice(b"/_api/cursor/");
        path_escape(&mut self.target, self.cursor.as_bytes());
        self.cursor.clear();
        let read_timeout = self.config.read_timeout;
        let short = read_timeout.min(CLOSE_TIMEOUT);
        self.config.read_timeout = short;
        let ok = match self.io.as_mut() {
            Some(io) => io.stream.set_timeout(Some(short)).is_ok(),
            None => true,
        };
        let r = if ok { self.call(false).await.map(drop) } else { Err(Error::Closed) };
        self.config.read_timeout = read_timeout;
        let restored = match self.io.as_mut() {
            Some(io) => io.stream.set_timeout(Some(read_timeout)).is_ok(),
            None => true,
        };
        if r.as_ref().is_err_and(Error::is_fatal) || !restored {
            self.drop_io();
        }
    }

    async fn ready(&mut self) -> Result<()> {
        self.settle().await;
        self.check()
    }

    // ---- the server -------------------------------------------------------------

    pub(crate) async fn version(&mut self) -> Result<String> {
        self.ready().await?;
        self.begin("GET").extend_from_slice(b"/_api/version");
        version(self.call(false).await?)
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.ready().await?;
        self.begin("GET").extend_from_slice(b"/_api/version");
        self.call(false).await.map(drop)
    }

    pub(crate) async fn request(&mut self, method: &str, path: &str, body: &str) -> Result<&str> {
        let method = match method {
            "GET" => "GET",
            "HEAD" => "HEAD",
            "POST" => "POST",
            "PUT" => "PUT",
            "PATCH" => "PATCH",
            "DELETE" => "DELETE",
            _ => return Err(Error::Usage("an unknown HTTP method")),
        };
        if !path.starts_with('/') || path.bytes().any(|c| c <= b' ' || c == 0x7f) {
            return Err(Error::Usage("a path starts with / and has no spaces or control characters"));
        }
        self.ready().await?;
        self.begin(method).extend_from_slice(path.as_bytes());
        let status = self.exchange((!body.is_empty()).then_some(body.as_bytes()), false).await?;
        let b = self.body();
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    pub(crate) fn database(&self) -> &str {
        &self.config.database
    }

    pub(crate) async fn use_database(&mut self, name: &str) -> Result<()> {
        check_name(name)?;
        self.settle().await;
        self.set_database(name);
        Ok(())
    }

    // ---- queries ----------------------------------------------------------------

    pub(crate) async fn query_start<B: BindVars + ?Sized>(
        &mut self,
        aql: &str,
        bind: &B,
        opts: &QueryOptions,
    ) -> Result<()> {
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        reserve(b, aql.len() + aql.len() / 8 + 128);
        b.extend_from_slice(b"{\"query\":");
        json_string(b, aql);
        if bind.count() > 0 {
            b.extend_from_slice(b",\"bindVars\":{");
            bind.encode(&mut Binder { out: b, n: 0 })?;
            b.push(b'}');
        }
        let batch = if opts.batch_size > 0 { opts.batch_size } else { self.config.batch_size };
        if batch > 0 {
            b.extend_from_slice(b",\"batchSize\":");
            put_usize(b, batch as usize);
        }
        if opts.count {
            b.extend_from_slice(b",\"count\":true");
        }
        if !opts.ttl.is_zero() {
            b.extend_from_slice(b",\"ttl\":");
            put_secs(b, opts.ttl);
        }
        if opts.memory_limit > 0 {
            b.extend_from_slice(b",\"memoryLimit\":");
            put_usize(b, usize::try_from(opts.memory_limit).unwrap_or(usize::MAX));
        }
        if opts.full_count || opts.stream || !opts.max_runtime.is_zero() {
            b.extend_from_slice(b",\"options\":{");
            let mut first = true;
            let mut sep = |b: &mut Vec<u8>| {
                if !std::mem::replace(&mut first, false) {
                    b.push(b',');
                }
            };
            if opts.full_count {
                sep(b);
                b.extend_from_slice(b"\"fullCount\":true");
            }
            if opts.stream {
                sep(b);
                b.extend_from_slice(b"\"stream\":true");
            }
            if !opts.max_runtime.is_zero() {
                sep(b);
                b.extend_from_slice(b"\"maxRuntime\":");
                put_secs(b, opts.max_runtime);
            }
            b.push(b'}');
        }
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_api/cursor");
        self.batch_page(true).await
    }

    /// Sends the request begun and reads its answer as a batch of results.
    async fn batch_page(&mut self, with_body: bool) -> Result<()> {
        self.lazy.reset();
        self.extra.reset();
        self.call_as(with_body, true).await?;
        let vp = self.got_vpack && !self.page_json;
        let Core { io, page, rows, cursor, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        let count = self.batch.count;
        let mut batch = if vp {
            let r = Batch::parse_vpack(b, rows, cursor);
            self.rows_vpack = true;
            r?
        } else {
            Batch::parse(b, rows, cursor)?
        };
        if batch.count.is_none() {
            batch.count = count;
        }
        self.batch = batch;
        self.next_row = 0;
        self.owes = batch.more;
        Ok(())
    }

    /// Reads the next result, or the end.
    /// Whether a result of the batch in hand is left to read.
    pub(crate) fn has_row(&self) -> bool {
        self.next_row < self.rows.len()
    }

    pub(crate) async fn row(&mut self) -> Result<Option<Row<'_>>> {
        if self.next_row >= self.rows.len() {
            if !self.batch.more || !self.owes {
                return Ok(None);
            }
            self.owes = false;
            self.check()?;
            self.begin("POST");
            self.target.extend_from_slice(b"/_api/cursor/");
            path_escape(&mut self.target, self.cursor.as_bytes());
            if let Err(e) = self.batch_page(false).await {
                self.batch.more = false;
                self.rows.clear();
                return Err(e);
            }
            if self.rows.is_empty() {
                // A batch with no results is the end, whatever it says.
                self.settle().await;
                self.batch.more = false;
                return Ok(None);
            }
        }
        let at = self.next_row;
        self.next_row += 1;
        self.lazy.reset();
        let Core { io, page, rows, cells, keys, cell_scratch, rows_vpack, lazy, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        let (s, e) = rows.get(at).copied().unwrap_or_default();
        if *rows_vpack {
            split_vpack(b, s as usize, cells, keys, cell_scratch)?;
            return Ok(Some(Row { page: b, scratch: cell_scratch, cells, keys, whole: (s, e), lazy: Some(lazy) }));
        }
        split(b, s as usize, e as usize, cells, keys, cell_scratch)?;
        Ok(Some(Row { page: b, scratch: cell_scratch, cells, keys, whole: (s, e), lazy: None }))
    }

    pub(crate) async fn query<B: BindVars + ?Sized>(
        &mut self,
        aql: &str,
        bind: &B,
        opts: &QueryOptions,
    ) -> Result<RawCursor<'_, S>> {
        self.batch.count = None;
        self.query_start(aql, bind, opts).await?;
        Ok(RawCursor { core: self, n: 0 })
    }

    pub(crate) async fn execute<B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<()> {
        self.query(aql, bind, &QueryOptions::default()).await?;
        // A cursor left with results is deleted now.
        self.settle().await;
        Ok(())
    }

    pub(crate) async fn query_opt<R: FromRow, B: BindVars + ?Sized>(
        &mut self,
        aql: &str,
        bind: &B,
    ) -> Result<Option<R>> {
        let mut cur = self.query(aql, bind, &QueryOptions::default()).await?;
        let first = match cur.next().await? {
            Some(r) => R::from_row(&r)?,
            None => return Ok(None),
        };
        if cur.next().await?.is_some() {
            return Err(Error::TooManyRows);
        }
        Ok(Some(first))
    }

    pub(crate) async fn query_all<R: FromRow, B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<Vec<R>> {
        let mut cur = self.query(aql, bind, &QueryOptions::default()).await?;
        let mut out = Vec::new();
        while let Some(r) = cur.next().await? {
            out.push(R::from_row(&r)?);
        }
        Ok(out)
    }

    pub(crate) async fn for_each<B: BindVars + ?Sized, F>(&mut self, aql: &str, bind: &B, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut cur = self.query(aql, bind, &QueryOptions::default()).await?;
        while let Some(r) = cur.next().await? {
            f(&r)?;
        }
        Ok(cur.n)
    }

    // ---- documents --------------------------------------------------------------

    /// Begins a request to `/_api/document/{collection}[/{key}]`.
    fn begin_document(&mut self, method: &'static str, collection: &str, key: Option<&str>) -> Result<()> {
        check_name(collection)?;
        if let Some(k) = key {
            check_name(k)?;
        }
        let t = self.begin(method);
        t.extend_from_slice(b"/_api/document/");
        seg(t, collection);
        if let Some(k) = key {
            t.push(b'/');
            seg(t, k);
        }
        Ok(())
    }

    fn write_options(&mut self, opts: &WriteOptions<'_>) -> Result<()> {
        let mut sep = b'?';
        let t = &mut self.target;
        if opts.wait_for_sync {
            t.push(sep);
            t.extend_from_slice(b"waitForSync=true");
            sep = b'&';
        }
        if opts.return_new {
            t.push(sep);
            t.extend_from_slice(b"returnNew=true");
            sep = b'&';
        }
        if !opts.if_match.is_empty() {
            if !header_safe(opts.if_match) || opts.if_match.contains('"') {
                return Err(Error::Usage("a revision with a quote or line break"));
            }
            self.if_match.extend_from_slice(opts.if_match.as_bytes());
            t.push(sep);
            t.extend_from_slice(b"ignoreRevs=false");
        }
        Ok(())
    }

    async fn write(&mut self, doc: Option<&str>) -> Result<Meta<'_>> {
        if let Some(doc) = doc {
            self.body.clear();
            reserve(&mut self.body, doc.len());
            self.body.extend_from_slice(doc.as_bytes());
        }
        self.call_as(doc.is_some(), true).await?;
        let vp = self.got_vpack && !self.page_json;
        let Core { io, page, scratch, vjson, page_json, .. } = self;
        let b = page_of(io, *page, vjson, *page_json);
        let m = if vp { MetaPos::parse_vpack(b, scratch)? } else { MetaPos::parse(b, scratch)? };
        Ok(m.get(b, scratch))
    }

    pub(crate) async fn create_document(
        &mut self,
        collection: &str,
        doc: &str,
        opts: &WriteOptions<'_>,
    ) -> Result<Meta<'_>> {
        self.ready().await?;
        self.begin_document("POST", collection, None)?;
        self.write_options(opts)?;
        self.write(Some(doc)).await
    }

    pub(crate) async fn replace_document(
        &mut self,
        collection: &str,
        key: &str,
        doc: &str,
        opts: &WriteOptions<'_>,
    ) -> Result<Meta<'_>> {
        self.ready().await?;
        self.begin_document("PUT", collection, Some(key))?;
        self.write_options(opts)?;
        self.write(Some(doc)).await
    }

    pub(crate) async fn update_document(
        &mut self,
        collection: &str,
        key: &str,
        patch: &str,
        opts: &WriteOptions<'_>,
    ) -> Result<Meta<'_>> {
        self.ready().await?;
        self.begin_document("PATCH", collection, Some(key))?;
        self.write_options(opts)?;
        self.write(Some(patch)).await
    }

    pub(crate) async fn remove_document(
        &mut self,
        collection: &str,
        key: &str,
        opts: &WriteOptions<'_>,
    ) -> Result<Meta<'_>> {
        self.ready().await?;
        self.begin_document("DELETE", collection, Some(key))?;
        self.write_options(opts)?;
        self.write(None).await
    }

    pub(crate) async fn read_document(&mut self, collection: &str, key: &str) -> Result<Document<'_>> {
        self.ready().await?;
        self.begin_document("GET", collection, Some(key))?;
        self.call_as(false, true).await?;
        if self.got_vpack && !self.page_json {
            // The revision where it lies, the document written as JSON.
            let Core { io, page, scratch, vjson, .. } = self;
            let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
            let m = MetaPos::parse_vpack(b, scratch)?;
            vjson.clear();
            vpack::json(b, 0, vjson)?;
            let json = std::str::from_utf8(vjson).map_err(|_| Error::Protocol("a response that is not UTF-8"))?;
            return Ok(Document { json, rev: m.get(b, scratch).rev });
        }
        let Core { io, page, scratch, vjson, page_json, .. } = self;
        let b = page_of(io, *page, vjson, *page_json);
        let m = MetaPos::parse(b, scratch)?;
        let json = std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))?.trim();
        Ok(Document { json, rev: m.get(b, scratch).rev })
    }

    // ---- collections, databases and graphs --------------------------------------

    pub(crate) async fn create_collection(&mut self, name: &str, opts: &CollectionOptions) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        b.extend_from_slice(b"{\"name\":");
        json_string(b, name);
        b.extend_from_slice(if opts.edge { b",\"type\":3" } else { b",\"type\":2" });
        if opts.wait_for_sync {
            b.extend_from_slice(b",\"waitForSync\":true");
        }
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_api/collection");
        self.call(true).await.map(drop)
    }

    pub(crate) async fn drop_collection(&mut self, name: &str) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let t = self.begin("DELETE");
        t.extend_from_slice(b"/_api/collection/");
        seg(t, name);
        self.call(false).await.map(drop)
    }

    pub(crate) async fn truncate_collection(&mut self, name: &str) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let t = self.begin("PUT");
        t.extend_from_slice(b"/_api/collection/");
        seg(t, name);
        t.extend_from_slice(b"/truncate");
        self.call(false).await.map(drop)
    }

    pub(crate) async fn collections(&mut self) -> Result<Vec<CollectionInfo>> {
        self.ready().await?;
        self.begin("GET").extend_from_slice(b"/_api/collection?excludeSystem=true");
        CollectionInfo::parse_list(self.call(false).await?)
    }

    /// Begins a request under `_system`.
    fn begin_system(&mut self, method: &'static str) -> &mut Vec<u8> {
        self.method = method;
        self.if_match.clear();
        self.target.clear();
        self.target.extend_from_slice(b"/_db/_system");
        &mut self.target
    }

    pub(crate) async fn create_database(&mut self, name: &str) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        b.extend_from_slice(b"{\"name\":");
        json_string(b, name);
        b.push(b'}');
        self.begin_system("POST").extend_from_slice(b"/_api/database");
        self.call(true).await.map(drop)
    }

    pub(crate) async fn drop_database(&mut self, name: &str) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let t = self.begin_system("DELETE");
        t.extend_from_slice(b"/_api/database/");
        seg(t, name);
        self.call(false).await.map(drop)
    }

    pub(crate) async fn databases(&mut self) -> Result<Vec<String>> {
        self.ready().await?;
        self.begin_system("GET").extend_from_slice(b"/_api/database/user");
        string_list(self.call(false).await?)
    }

    pub(crate) async fn create_graph(
        &mut self,
        name: &str,
        edges: &[EdgeDefinition<'_>],
        orphans: &[&str],
    ) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        b.extend_from_slice(b"{\"name\":");
        json_string(b, name);
        b.extend_from_slice(b",\"edgeDefinitions\":[");
        let list = |b: &mut Vec<u8>, l: &[&str]| {
            b.push(b'[');
            for (i, s) in l.iter().enumerate() {
                if i > 0 {
                    b.push(b',');
                }
                json_string(b, s);
            }
            b.push(b']');
        };
        for (i, e) in edges.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            b.extend_from_slice(b"{\"collection\":");
            json_string(b, e.collection);
            b.extend_from_slice(b",\"from\":");
            list(b, e.from);
            b.extend_from_slice(b",\"to\":");
            list(b, e.to);
            b.push(b'}');
        }
        b.push(b']');
        if !orphans.is_empty() {
            b.extend_from_slice(b",\"orphanCollections\":");
            list(b, orphans);
        }
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_api/gharial");
        self.call(true).await.map(drop)
    }

    pub(crate) async fn drop_graph(&mut self, name: &str, drop_collections: bool) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let t = self.begin("DELETE");
        t.extend_from_slice(b"/_api/gharial/");
        seg(t, name);
        if drop_collections {
            t.extend_from_slice(b"?dropCollections=true");
        }
        self.call(false).await.map(drop)
    }

    // ---- the client -------------------------------------------------------------

    // ---- many documents at once ------------------------------------------------

    /// Creates, replaces, updates or removes many documents in one request:
    /// `docs` is a JSON array of documents (or, to remove, of keys or of
    /// objects with `_key`).
    pub(crate) async fn documents(
        &mut self,
        method: &'static str,
        collection: &str,
        docs: &str,
        opts: &WriteOptions<'_>,
    ) -> Result<Batched<'_>> {
        if !docs.trim_start().starts_with('[') {
            return Err(Error::Usage("documents are a JSON array"));
        }
        if !opts.if_match.is_empty() {
            return Err(Error::Usage("a revision goes in each document's _rev, not in if_match"));
        }
        self.ready().await?;
        self.begin_document(method, collection, None)?;
        self.write_options(opts)?;
        self.body.clear();
        reserve(&mut self.body, docs.len());
        self.body.extend_from_slice(docs.as_bytes());
        Batched::parse(self.call(true).await?)
    }

    /// Imports JSON lines, one document a line, into a collection with
    /// `/_api/import`.
    pub(crate) async fn import(&mut self, collection: &str, lines: &str, opts: &ImportOptions) -> Result<ImportStats> {
        check_name(collection)?;
        self.ready().await?;
        let t = self.begin("POST");
        t.extend_from_slice(b"/_api/import?type=documents&details=false&collection=");
        seg(t, collection);
        t.extend_from_slice(match opts.on_duplicate {
            OnDuplicate::Error => b"",
            OnDuplicate::Replace => b"&onDuplicate=replace" as &[u8],
            OnDuplicate::Update => b"&onDuplicate=update",
            OnDuplicate::Ignore => b"&onDuplicate=ignore",
        });
        if opts.overwrite {
            t.extend_from_slice(b"&overwrite=true");
        }
        if opts.complete {
            t.extend_from_slice(b"&complete=true");
        }
        if opts.wait_for_sync {
            t.extend_from_slice(b"&waitForSync=true");
        }
        self.body.clear();
        reserve(&mut self.body, lines.len());
        self.body.extend_from_slice(lines.as_bytes());
        ImportStats::parse(self.call(true).await?)
    }

    // ---- transactions -----------------------------------------------------------

    /// Writes `"collections":{...}` of a transaction's options.
    fn write_collections(b: &mut Vec<u8>, opts: &TransactionOptions<'_>) -> Result<()> {
        b.extend_from_slice(b"\"collections\":{");
        let mut first = true;
        for (name, list) in [("read", opts.read), ("write", opts.write), ("exclusive", opts.exclusive)] {
            if list.is_empty() {
                continue;
            }
            if !first {
                b.push(b',');
            }
            first = false;
            json_string(b, name);
            b.extend_from_slice(b":[");
            for (i, c) in list.iter().enumerate() {
                check_name(c)?;
                if i > 0 {
                    b.push(b',');
                }
                json_string(b, c);
            }
            b.push(b']');
        }
        b.push(b'}');
        if opts.wait_for_sync {
            b.extend_from_slice(b",\"waitForSync\":true");
        }
        if opts.allow_implicit {
            b.extend_from_slice(b",\"allowImplicit\":true");
        }
        if let Some(d) = opts.lock_timeout {
            b.extend_from_slice(b",\"lockTimeout\":");
            put_secs(b, d);
        }
        if opts.max_size > 0 {
            b.extend_from_slice(b",\"maxTransactionSize\":");
            put_usize(b, usize::try_from(opts.max_size).unwrap_or(usize::MAX));
        }
        Ok(())
    }

    /// Begins a stream transaction: every request after runs in it until
    /// [`Core::commit`] or [`Core::abort`].
    pub(crate) async fn begin_transaction(&mut self, opts: &TransactionOptions<'_>) -> Result<&str> {
        if !self.trx.is_empty() {
            return Err(Error::Usage("a transaction is already open"));
        }
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        b.push(b'{');
        Self::write_collections(b, opts)?;
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_api/transaction/begin");
        self.call(true).await?;
        let Core { io, page, trx, vjson, page_json, .. } = self;
        let b = page_of(io, *page, vjson, *page_json);
        let found = transaction_id(b, trx);
        if found.is_err() || trx.is_empty() || !header_safe(trx) {
            trx.clear();
            return Err(found.err().unwrap_or(Error::Protocol("a transaction without an id")));
        }
        Ok(&self.trx)
    }

    /// Ends the stream transaction, committing it or aborting it. The
    /// client leaves it whatever the server says.
    pub(crate) async fn end_transaction(&mut self, commit: bool) -> Result<()> {
        if self.trx.is_empty() {
            return Err(Error::Usage("no transaction is open"));
        }
        self.ready().await?;
        let id = std::mem::take(&mut self.trx);
        let t = self.begin(if commit { "PUT" } else { "DELETE" });
        t.extend_from_slice(b"/_api/transaction/");
        seg(t, &id);
        let r = self.call(false).await.map(drop);
        // The id's room is kept for the next.
        self.trx = id;
        self.trx.clear();
        r
    }

    pub(crate) fn transaction_id(&self) -> &str {
        &self.trx
    }

    /// Runs a JavaScript transaction on the server: `action` is its
    /// function's source, `params` JSON passed to it (empty for none).
    /// Returns its result as JSON.
    pub(crate) async fn js_transaction(
        &mut self,
        action: &str,
        params: &str,
        opts: &TransactionOptions<'_>,
    ) -> Result<&str> {
        if !self.trx.is_empty() {
            return Err(Error::Usage("a stream transaction is open"));
        }
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        reserve(b, action.len() + params.len() + 128);
        b.push(b'{');
        Self::write_collections(b, opts)?;
        b.extend_from_slice(b",\"action\":");
        json_string(b, action);
        if !params.trim().is_empty() {
            b.extend_from_slice(b",\"params\":");
            b.extend_from_slice(params.as_bytes());
        }
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_api/transaction");
        let r = self.call(true).await?;
        let mut at = None;
        json::object(r, crate::result::start(r)?, |k, s, e| {
            if k == b"result" {
                at = Some((s, e));
            }
            Ok(())
        })?;
        let (s, e) = at.unwrap_or((0, 0));
        let text = r.get(s..e).unwrap_or(b"null");
        std::str::from_utf8(text).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    // ---- views ------------------------------------------------------------------

    /// Creates a view of `kind` (`arangosearch` or `search-alias`) with
    /// `properties`, a JSON object such as `{"links":{...}}` (empty for
    /// none).
    pub(crate) async fn create_view(&mut self, name: &str, kind: &str, properties: &str) -> Result<()> {
        check_name(name)?;
        let props = properties.trim();
        let inner = match props {
            "" | "{}" => "",
            p if p.starts_with('{') && p.ends_with('}') => p.get(1..p.len() - 1).unwrap_or_default().trim(),
            _ => return Err(Error::Usage("view properties are a JSON object")),
        };
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        b.extend_from_slice(b"{\"name\":");
        json_string(b, name);
        b.extend_from_slice(b",\"type\":");
        json_string(b, kind);
        if !inner.is_empty() {
            b.push(b',');
            b.extend_from_slice(inner.as_bytes());
        }
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_api/view");
        self.call(true).await.map(drop)
    }

    pub(crate) async fn drop_view(&mut self, name: &str) -> Result<()> {
        check_name(name)?;
        self.ready().await?;
        let t = self.begin("DELETE");
        t.extend_from_slice(b"/_api/view/");
        seg(t, name);
        self.call(false).await.map(drop)
    }

    pub(crate) async fn views(&mut self) -> Result<Vec<ViewInfo>> {
        self.ready().await?;
        self.begin("GET").extend_from_slice(b"/_api/view");
        ViewInfo::parse_list(self.call(false).await?)
    }

    /// A view's properties, as JSON.
    pub(crate) async fn view_properties(&mut self, name: &str) -> Result<&str> {
        check_name(name)?;
        self.ready().await?;
        let t = self.begin("GET");
        t.extend_from_slice(b"/_api/view/");
        seg(t, name);
        t.extend_from_slice(b"/properties");
        let r = self.call(false).await?;
        std::str::from_utf8(r).map(str::trim).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    /// Changes some of a view's properties (`PATCH`), or all of them.
    pub(crate) async fn update_view(&mut self, name: &str, properties: &str, replace: bool) -> Result<()> {
        check_name(name)?;
        if !properties.trim_start().starts_with('{') {
            return Err(Error::Usage("view properties are a JSON object"));
        }
        self.ready().await?;
        self.body.clear();
        self.body.extend_from_slice(properties.as_bytes());
        let t = self.begin(if replace { "PUT" } else { "PATCH" });
        t.extend_from_slice(b"/_api/view/");
        seg(t, name);
        t.extend_from_slice(b"/properties");
        self.call(true).await.map(drop)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    /// Whether a cursor is left open.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn owes(&self) -> bool {
        self.owes
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        let dead = self.io.as_mut().is_some_and(|io| io.interrupted || !io.stream.idle_ok());
        if dead {
            self.drop_io();
        }
        !self.closed
    }

    pub(crate) fn close_now(&mut self) {
        self.closed = true;
        self.drop_io();
    }

    pub(crate) async fn close(&mut self) {
        self.settle().await;
        self.close_now();
    }

    /// Closes at once. A cursor left open expires on the server.
    pub(crate) fn drop_close(&mut self) {
        self.close_now();
    }
}

/// Appends a duration in seconds, as ArangoDB takes them.
/// The `result.id` of a transaction's begin.
fn transaction_id(b: &[u8], out: &mut String) -> Result<()> {
    out.clear();
    json::object(b, crate::result::start(b)?, |k, s, _| {
        if k == b"result" && b.get(s) == Some(&b'{') {
            json::object(b, s, |k, s, e| {
                if k == b"id" && b.get(s) == Some(&b'"') {
                    json::set_str(b, s, e, out)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    })
    .map(drop)
}

fn put_secs(b: &mut Vec<u8>, d: Duration) {
    put_usize(b, d.as_secs() as usize);
    let ms = d.subsec_millis();
    if ms > 0 {
        b.push(b'.');
        let digits = [b'0' + (ms / 100) as u8, b'0' + (ms / 10 % 10) as u8, b'0' + (ms % 10) as u8];
        b.extend_from_slice(&digits);
    }
}

/// A query's results, read a batch at a time.
pub(crate) struct RawCursor<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    pub(crate) n: u64,
}

impl<S: Connect> RawCursor<'_, S> {
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        let r = self.core.row().await?;
        if r.is_some() {
            self.n += 1;
        }
        Ok(r)
    }

    pub(crate) fn count(&self) -> Option<u64> {
        self.core.batch.count
    }

    pub(crate) fn has_more(&self) -> bool {
        self.core.next_row < self.core.rows.len() || self.core.batch.more
    }

    pub(crate) fn stats(&self) -> &str {
        if self.core.rows_vpack {
            let (at, set) = self.core.batch.extra;
            return if set == 0 { "" } else { self.core.extra.text(self.core.body(), at as usize) };
        }
        raw(self.core.body(), self.core.batch.extra)
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.n)
    }

    pub(crate) async fn close(&mut self) {
        self.core.rows.clear();
        self.core.batch.more = false;
        self.core.settle().await;
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, host: &str, sock: S) -> Result<S> {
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
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("HTTPS needs this crate's tls feature"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors() {
        let e = refused(404, br#"{"code":404,"error":true,"errorMessage":"document not found","errorNum":1202}"#);
        let d = e.as_db().unwrap();
        assert_eq!((d.status, d.num, d.message.as_str()), (404, 1202, "document not found"));
        assert!(e.is_not_found());
        assert_eq!(e.to_string(), "arangodb: HTTP 404: document not found (error 1202)");
        assert_eq!(refused(502, b"Bad Gateway").to_string(), "arangodb: HTTP 502: Bad Gateway");
        assert!(check_name("a/b").is_err() && check_name("").is_err() && check_name("ok").is_ok());
        let mut b = Vec::new();
        put_secs(&mut b, Duration::from_millis(2050));
        assert_eq!(b, b"2.050");
    }
}
