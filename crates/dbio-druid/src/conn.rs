//! The client core: Druid's SQL and HTTP APIs, written once over any
//! transport.
//!
//! A query is posted to `/druid/v2/sql` with `resultFormat` `arrayLines`
//! and its headers asked for: the response is three lines naming the
//! columns, their Druid types and their SQL types, then a JSON array per
//! row, then an empty line that says the results are complete. The rows
//! are read a line at a time as they arrive. A query whose rows are dropped
//! before their end leaves its connection part-read: it is closed, and the
//! query cancelled with a DELETE, before the next request.

use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result, server_text};
use crate::http::{Head, Io, path_escape, put_usize};
use crate::json;
use crate::row::{Binder, Cell, Column, FromRow, Params, Row, split_row};
use crate::value::json_string;
use dbio_core::connect::Connect;
use std::fmt::Write as _;
use std::future::Future;
use std::time::{Duration, Instant};

/// How long a cancel or a close may wait for the server.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The first and the longest pause between looks at a running task.
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(2);
/// The longest error body read.
const MAX_ERROR: usize = 64 << 10;
/// How much of the rest of a query's rows dropped before their end is read
/// past, and how long that may wait, before its connection is closed and
/// the query cancelled instead.
const SKIP_LIMIT: usize = 256 << 10;
const SKIP_TIMEOUT: Duration = Duration::from_millis(500);

/// Waiting without the socket: between looks at a running task.
pub(crate) trait Pause {
    /// Waits `d`.
    fn pause(d: Duration) -> impl Future<Output = ()>;
}

/// An ingestion task's status.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Task {
    /// The task's id.
    pub id: String,
    /// `RUNNING`, `SUCCESS` or `FAILED`, or `WAITING` or `PENDING` before
    /// it runs.
    pub status: String,
    /// Why it failed.
    pub error: String,
    /// How long it ran, in milliseconds, once it ended.
    pub duration_ms: u64,
}

/// A client: its connection, and the query it is reading.
pub(crate) struct Core<S> {
    config: Config,
    io: Option<Io<S>>,
    /// The read buffer of a connection let go, for the next.
    spare: Vec<u8>,
    /// The connection is to be closed before the next request: the server
    /// said so.
    reopen: bool,
    closed: bool,
    /// The `Authorization` header's value, if any.
    auth: String,
    /// The `Host` header's value.
    host: String,
    /// The request being written, and its JSON body.
    req: Vec<u8>,
    body: Vec<u8>,
    /// What query ids are made of: a random number for the client and a
    /// count.
    seed: u64,
    count: u64,
    query_id: String,
    /// The query's rows are being read, or were dropped unread: it is to
    /// be cancelled before the next request.
    owes: bool,
    cols: Vec<Column>,
    ncols: usize,
    cells: Vec<Cell>,
    scratch: Vec<u8>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn").field("host", &self.host).field("closed", &self.closed).finish_non_exhaustive()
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

/// What a response's status says: success, or the error its body holds.
fn refused(status: u16, b: &[u8]) -> Error {
    if status == 401 {
        return Error::Auth;
    }
    let mut e = DbError { status, ..DbError::default() };
    let start = json::ws(b, 0);
    let parsed = b.get(start) == Some(&b'{')
        && json::object(b, start, |k, s, end| {
            if b.get(s) != Some(&b'"') {
                return Ok(());
            }
            match k {
                b"errorCode" => json::set_str(b, s, end, &mut e.code)?,
                b"error" if e.code.is_empty() => json::set_str(b, s, end, &mut e.code)?,
                b"category" => json::set_str(b, s, end, &mut e.category)?,
                b"errorClass" => json::set_str(b, s, end, &mut e.class)?,
                b"errorMessage" => json::set_str(b, s, end, &mut e.message)?,
                _ => {}
            }
            Ok(())
        })
        .is_ok();
    if parsed && !e.message.is_empty() {
        // The newer form's "error" is the generic "druidException".
        if e.code == "druidException" {
            e.code.clear();
        }
        e.message = server_text::<1000>(e.message.as_bytes());
    } else {
        // Jetty's own error pages name the error in their title.
        let text = b
            .windows(7)
            .position(|w| w == b"<title>")
            .and_then(|p| {
                let rest = b.get(p + 7..)?;
                rest.windows(8).position(|w| w == b"</title>").and_then(|q| rest.get(..q))
            })
            .unwrap_or(b);
        e.message = server_text::<1000>(text);
    }
    Error::Db(Box::new(e))
}

impl<S: Connect + Pause> Core<S> {
    /// A client for `config`: connects and asks the server whether it is
    /// up.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.open().await?;
        c.ping().await?;
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        if !header_safe(&config.host) || !header_safe(&config.user) || !header_safe(&config.password) {
            return Err(Error::Config("a line break in a setting"));
        }
        if config.context.iter().any(|(k, _)| k == "sqlQueryId") {
            return Err(Error::Config("the client sets each query's sqlQueryId"));
        }
        let mut auth = String::new();
        if !config.user.is_empty() {
            auth.push_str("Basic ");
            dbio_core::base64::encode(format!("{}:{}", config.user, config.password).as_bytes(), &mut auth);
        }
        let host = if config.host.contains(':') {
            format!("[{}]:{}", config.host, config.port)
        } else {
            format!("{}:{}", config.host, config.port)
        };
        let seed = {
            use std::hash::{BuildHasher, Hasher};
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_u128(
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos(),
            );
            h.finish()
        };
        Ok(Core {
            config: config.clone(),
            io: None,
            spare: Vec::new(),
            reopen: false,
            closed: false,
            auth,
            host,
            req: Vec::with_capacity(1024),
            body: Vec::with_capacity(1024),
            seed,
            count: 0,
            query_id: String::new(),
            owes: false,
            cols: Vec::new(),
            ncols: 0,
            cells: Vec::new(),
            scratch: Vec::new(),
        })
    }

    /// Opens the connection.
    async fn open(&mut self) -> Result<()> {
        let c = &self.config;
        let mut stream = S::connect_tcp(&c.host, c.port, c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, &c.host, stream).await?;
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

    /// Writes a request: the method, the path (`path`, then `segment`
    /// escaped, then `tail`), the host and the credentials, and the body
    /// in `self.body` if `with_body`.
    fn write_request(&mut self, method: &str, path: &str, segment: &str, tail: &str, with_body: bool) {
        let r = &mut self.req;
        r.clear();
        reserve(r, self.body.len() + self.auth.len() + path.len() + segment.len() * 3 + 256);
        r.extend_from_slice(method.as_bytes());
        r.push(b' ');
        r.extend_from_slice(path.as_bytes());
        path_escape(r, segment.as_bytes());
        r.extend_from_slice(tail.as_bytes());
        r.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        r.extend_from_slice(self.host.as_bytes());
        r.extend_from_slice(b"\r\nAccept: application/json\r\n");
        if !self.auth.is_empty() {
            r.extend_from_slice(b"Authorization: ");
            r.extend_from_slice(self.auth.as_bytes());
            r.extend_from_slice(b"\r\n");
        }
        if with_body {
            r.extend_from_slice(b"Content-Type: application/json\r\nContent-Length: ");
            put_usize(r, self.body.len());
            r.extend_from_slice(b"\r\n\r\n");
            r.extend_from_slice(&self.body);
        } else {
            r.extend_from_slice(b"\r\n");
        }
    }

    /// Sends the request written and reads its response's head, leaving
    /// its body to be read. A kept-alive connection the server closed while
    /// idle is opened again and the request sent once more.
    async fn round(&mut self) -> Result<Head> {
        let mut stale_retry = true;
        loop {
            self.check()?;
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, req, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            io.reset();
            let served = io.served;
            let r = async {
                io.flush(req).await?;
                io.read_head(|_, _| {}).await
            }
            .await;
            match r {
                Ok(h) => {
                    self.reopen = h.close;
                    return Ok(h);
                }
                Err(e) => {
                    let stale = !fresh && served > 0 && io.got == 0 && matches!(e, Error::Io(_));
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

    /// Reads the rest of the body; any error closes the connection.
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

    fn slice(&self, r: (usize, usize)) -> &[u8] {
        self.io.as_ref().map(|io| io.slice(r)).unwrap_or_default()
    }

    /// Sends the request written and reads its whole response, which must
    /// be a success; returns its body's range.
    async fn call(&mut self) -> Result<(usize, usize)> {
        let head = self.round().await?;
        if (200..300).contains(&head.status) {
            let max = self.config.max_response;
            return self.rest(max).await;
        }
        let r = self.rest(MAX_ERROR).await?;
        Err(refused(head.status, self.slice(r)))
    }

    /// Ends a query whose rows were dropped before their end: the rest of
    /// a short result is read past, keeping the connection; a long one's
    /// connection is closed and the query cancelled on a new one.
    pub(crate) async fn settle(&mut self) {
        if !self.owes || self.closed {
            return;
        }
        self.owes = false;
        let read_timeout = self.config.read_timeout;
        if let Some(io) = self.io.as_mut().filter(|io| io.in_body()) {
            let ended = io.stream.set_timeout(Some(SKIP_TIMEOUT.min(read_timeout))).is_ok()
                && matches!(io.skip(SKIP_LIMIT).await, Ok(true))
                && io.stream.set_timeout(Some(read_timeout)).is_ok();
            if ended {
                // The query ended: nothing to cancel.
                return;
            }
        }
        self.drop_io();
        let id = std::mem::take(&mut self.query_id);
        self.write_request("DELETE", "/druid/v2/sql/", &id, "", false);
        self.query_id = id;
        self.config.read_timeout = read_timeout.min(CLOSE_TIMEOUT);
        let r = self.call().await;
        self.config.read_timeout = read_timeout;
        // The connection keeps the short timeout: it is opened again.
        self.drop_io();
        let _ = r;
    }

    // ---- queries ----------------------------------------------------------------

    /// Writes the JSON a query's context and parameters are sent as.
    fn write_query_body<P: Params + ?Sized>(&mut self, sql: &str, params: &P, rows: bool) -> Result<()> {
        let b = &mut self.body;
        b.clear();
        let context: usize = self.config.context.iter().map(|(k, v)| k.len() + v.len() + 8).sum();
        reserve(b, sql.len() + sql.len() / 8 + context + 256);
        b.extend_from_slice(b"{\"query\":");
        json_string(b, sql);
        b.extend_from_slice(b",\"context\":{");
        let mut first = true;
        if rows {
            self.count = self.count.wrapping_add(1);
            self.query_id.clear();
            let _ = write!(self.query_id, "dbio-{:016x}-{}", self.seed, self.count);
            b.extend_from_slice(b"\"sqlQueryId\":\"");
            b.extend_from_slice(self.query_id.as_bytes());
            // Arrays as arrays, not as their JSON in a string.
            b.extend_from_slice(b"\",\"sqlStringifyArrays\":false");
            first = false;
        }
        for (k, v) in &self.config.context {
            if !first {
                b.push(b',');
            }
            first = false;
            json_string(b, k);
            b.push(b':');
            b.extend_from_slice(v.as_bytes());
        }
        b.push(b'}');
        if params.count() > 0 {
            b.extend_from_slice(b",\"parameters\":[");
            let mut binder = Binder { out: b, n: 0 };
            params.encode(&mut binder)?;
            b.push(b']');
        }
        if rows {
            b.extend_from_slice(
                b",\"resultFormat\":\"arrayLines\",\"header\":true,\"typesHeader\":true,\"sqlTypesHeader\":true",
            );
        }
        b.push(b'}');
        Ok(())
    }

    /// Posts a query and reads its header lines.
    async fn start<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.settle().await;
        self.check()?;
        self.ncols = 0;
        self.write_query_body(sql, params, true)?;
        self.write_request("POST", "/druid/v2/sql", "", "", true);
        let head = self.round().await?;
        if head.status != 200 {
            let r = self.rest(MAX_ERROR).await?;
            return Err(refused(head.status, self.slice(r)));
        }
        self.owes = true;
        if let Err(e) = self.header().await {
            self.drop_io();
            return Err(e);
        }
        Ok(())
    }

    /// Reads the three header lines: names, Druid types and SQL types.
    async fn header(&mut self) -> Result<()> {
        let max = self.config.max_row;
        for i in 0..3 {
            let Core { io, cols, ncols, .. } = self;
            let io = io.as_mut().ok_or(Error::Closed)?;
            let Some(r) = io.line(max).await? else { return Err(Error::Truncated) };
            let b = io.buf().get(..r.1).unwrap_or_default();
            let mut n = 0;
            let end = json::array(b, json::ws(b, r.0), |s, e| {
                if i == 0 {
                    if cols.len() == n {
                        cols.push(Column::default());
                    }
                } else if n >= *ncols {
                    return Err(Error::Protocol("header lines of different lengths"));
                }
                let col = cols.get_mut(n).ok_or(Error::Protocol("a column"))?;
                let out = match i {
                    0 => &mut col.name,
                    1 => &mut col.type_name,
                    _ => &mut col.sql_type,
                };
                json::set_str(b, s, e, out)?;
                if i == 2 {
                    col.set_kind();
                }
                n += 1;
                Ok(())
            })?;
            if json::ws(b, end) != r.1 {
                return Err(Error::Protocol("a malformed header line"));
            }
            if i == 0 {
                *ncols = n;
            } else if n != *ncols {
                return Err(Error::Protocol("header lines of different lengths"));
            }
        }
        Ok(())
    }

    /// Reads the next row, or the end.
    async fn row(&mut self) -> Result<Option<Row<'_>>> {
        if !self.owes {
            return Ok(None);
        }
        let max = self.config.max_row;
        let io = self.io.as_mut().ok_or(Error::Closed)?;
        let r = match io.line(max).await {
            Ok(Some(r)) => r,
            // The body ended before the empty line that says the results
            // are complete: the query failed after sending rows.
            Ok(None) => return Err(self.fail(Error::Truncated)),
            Err(e) => return Err(self.fail(e)),
        };
        let line = io.buf().get(..r.1).unwrap_or_default();
        let start = json::ws(line, r.0);
        if start == r.1 {
            // The end: the body must end there too.
            return match io.rest(0).await {
                Ok(_) => {
                    self.owes = false;
                    Ok(None)
                }
                Err(e) => Err(self.fail(e)),
            };
        }
        let split = {
            let Core { io, ncols, cells, scratch, .. } = &mut *self;
            let page = io.as_ref().map(|io| io.buf().get(..r.1).unwrap_or_default()).unwrap_or_default();
            match split_row(page, start, *ncols, cells, scratch) {
                Ok(end) if json::ws(page, end) == r.1 => Ok(()),
                Ok(_) => Err(Error::Protocol("a malformed row")),
                Err(e) => Err(e),
            }
        };
        if let Err(e) = split {
            return Err(self.fail(e));
        }
        let Core { io, cols, ncols, cells, scratch, .. } = self;
        let page = io.as_ref().map(|io| io.buf().get(..r.1).unwrap_or_default()).unwrap_or_default();
        let cols = cols.get(..*ncols).unwrap_or_default();
        Ok(Some(Row { page, scratch, cells, cols }))
    }

    /// Ends the query on an error: its connection is closed and the query
    /// cancelled before the next request.
    fn fail(&mut self, e: Error) -> Error {
        self.drop_io();
        e
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        self.start(sql, params).await?;
        Ok(RawRows { core: self, count: 0 })
    }

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
        self.query(sql, params).await?.finish().await
    }

    #[inline]
    pub(crate) fn columns(&self) -> &[Column] {
        self.cols.get(..self.ncols).unwrap_or_default()
    }

    pub(crate) async fn query_opt<R: FromRow, P: Params + ?Sized>(
        &mut self,
        sql: &str,
        params: &P,
    ) -> Result<Option<R>> {
        let mut rows = self.query(sql, params).await?;
        let first = match rows.next().await? {
            Some(r) => R::from_row(&r)?,
            None => return Ok(None),
        };
        if rows.next().await?.is_some() {
            return Err(Error::TooManyRows);
        }
        Ok(Some(first))
    }

    pub(crate) async fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<R>> {
        let mut rows = self.query(sql, params).await?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().await? {
            out.push(R::from_row(&r)?);
        }
        Ok(out)
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(sql, params).await?;
        while let Some(r) = rows.next().await? {
            f(&r)?;
        }
        Ok(rows.count)
    }

    // ---- the rest of the API ----------------------------------------------------

    /// A request with no body, its response read whole.
    async fn get(&mut self, method: &str, path: &str, segment: &str, tail: &str) -> Result<&[u8]> {
        self.settle().await;
        self.check()?;
        self.write_request(method, path, segment, tail, false);
        let r = self.call().await?;
        Ok(self.slice(r))
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        let b = self.get("GET", "/status/health", "", "").await?;
        if b.trim_ascii() != b"true" {
            return Err(Error::Db(Box::new(DbError {
                status: 200,
                message: "the server says it is not healthy".into(),
                ..DbError::default()
            })));
        }
        Ok(())
    }

    pub(crate) async fn server_version(&mut self) -> Result<String> {
        let b = self.get("GET", "/status", "", "").await?;
        let mut version = String::new();
        json::object(b, json::ws(b, 0), |k, s, e| {
            if k == b"version" && b.get(s) == Some(&b'"') {
                json::set_str(b, s, e, &mut version)?;
            }
            Ok(())
        })?;
        Ok(version)
    }

    pub(crate) async fn native(&mut self, query: &str) -> Result<&str> {
        self.settle().await;
        self.check()?;
        self.body.clear();
        reserve(&mut self.body, query.len());
        self.body.extend_from_slice(query.as_bytes());
        self.write_request("POST", "/druid/v2", "", "", true);
        let r = self.call().await?;
        std::str::from_utf8(self.slice(r)).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    pub(crate) async fn cancel(&mut self, query_id: &str) -> Result<()> {
        self.get("DELETE", "/druid/v2/sql/", query_id, "").await.map(drop)
    }

    pub(crate) async fn datasources(&mut self) -> Result<Vec<String>> {
        let b = self.get("GET", "/druid/coordinator/v1/datasources", "", "").await?;
        let mut out = Vec::new();
        json::array(b, json::ws(b, 0), |s, e| {
            let mut name = String::new();
            json::set_str(b, s, e, &mut name)?;
            out.push(name);
            Ok(())
        })?;
        Ok(out)
    }

    pub(crate) async fn drop_datasource(&mut self, name: &str) -> Result<()> {
        self.get("DELETE", "/druid/coordinator/v1/datasources/", name, "").await.map(drop)
    }

    pub(crate) async fn submit_sql_task<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<String> {
        self.settle().await;
        self.check()?;
        self.write_query_body(sql, params, false)?;
        self.write_request("POST", "/druid/v2/sql/task", "", "", true);
        let r = self.call().await?;
        let b = self.slice(r);
        let mut id = String::new();
        json::object(b, json::ws(b, 0), |k, s, e| {
            if k == b"taskId" && b.get(s) == Some(&b'"') {
                json::set_str(b, s, e, &mut id)?;
            }
            Ok(())
        })?;
        if id.is_empty() {
            return Err(Error::Protocol("no taskId"));
        }
        Ok(id)
    }

    pub(crate) async fn task_status(&mut self, id: &str) -> Result<Task> {
        let b = self.get("GET", "/druid/indexer/v1/task/", id, "/status").await?;
        let mut t = Task { id: id.to_owned(), ..Task::default() };
        let mut code = String::new();
        json::object(b, json::ws(b, 0), |k, s, _| {
            if k == b"status" && b.get(s) == Some(&b'{') {
                json::object(b, s, |k, s, e| {
                    let text = b.get(s) == Some(&b'"');
                    match k {
                        b"status" if text => json::set_str(b, s, e, &mut t.status)?,
                        b"statusCode" if text => json::set_str(b, s, e, &mut code)?,
                        b"errorMsg" if text => json::set_str(b, s, e, &mut t.error)?,
                        b"duration" => {
                            t.duration_ms =
                                b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok()).unwrap_or(0);
                        }
                        _ => {}
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
        if t.status.is_empty() {
            t.status = code;
        }
        Ok(t)
    }

    pub(crate) async fn wait_task(&mut self, id: &str, timeout: Duration) -> Result<Task> {
        let deadline = Instant::now() + timeout;
        let mut pause = FIRST_PAUSE;
        loop {
            let t = self.task_status(id).await?;
            match t.status.as_str() {
                "SUCCESS" => return Ok(t),
                "FAILED" => {
                    return Err(Error::Db(Box::new(DbError {
                        status: 0,
                        code: "TaskFailed".into(),
                        message: server_text::<1000>(t.error.as_bytes()),
                        ..DbError::default()
                    })));
                }
                _ => {}
            }
            if Instant::now() + pause > deadline {
                return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
            }
            S::pause(pause).await;
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    pub(crate) fn query_id(&self) -> &str {
        &self.query_id
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    /// Whether a query is still being read, or was dropped unread.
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

    /// Cancels a query dropped unread, waiting a few seconds at most, and
    /// closes the connection.
    pub(crate) async fn close(&mut self) {
        self.settle().await;
        self.close_now();
    }

    /// Closes at once. A query left unread loses its connection, which
    /// Druid sees when it next writes to it.
    pub(crate) fn drop_close(&mut self) {
        self.close_now();
    }
}

/// A query's rows, read as they arrive.
pub(crate) struct RawRows<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    pub(crate) count: u64,
}

impl<S: Connect + Pause> RawRows<'_, S> {
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        let r = self.core.row().await?;
        if r.is_some() {
            self.count += 1;
        }
        Ok(r)
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.core.columns()
    }

    pub(crate) fn query_id(&self) -> &str {
        &self.core.query_id
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.count)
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
        let e = refused(400, br#"{"error":"druidException","errorCode":"invalidInput","persona":"USER","category":"INVALID_INPUT","errorMessage":"bad \"x\""}"#);
        let d = e.as_db().unwrap();
        assert_eq!(
            (d.status, d.code.as_str(), d.category.as_str(), d.message.as_str()),
            (400, "invalidInput", "INVALID_INPUT", "bad \"x\"")
        );
        let e = refused(
            500,
            br#"{"error":"Unknown exception","errorMessage":"boom","errorClass":"java.lang.RuntimeException"}"#,
        );
        let d = e.as_db().unwrap();
        assert_eq!(
            (d.code.as_str(), d.class.as_str(), d.message.as_str()),
            ("Unknown exception", "java.lang.RuntimeException", "boom")
        );
        let e = refused(404, b"<html><head><title>Error 404 Not Found</title></head></html>");
        assert_eq!(e.as_db().unwrap().message, "Error 404 Not Found");
        assert!(matches!(refused(401, b""), Error::Auth));
        assert_eq!(refused(502, b"x").to_string(), "druid: HTTP 502: x");
    }
}
