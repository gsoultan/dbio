//! The client core: Trino's HTTP client protocol, written once over any
//! transport.
//!
//! A query is posted to `/v1/statement`; each page of its results names the
//! next, which is fetched with a GET until there is none. What a query
//! changes in the session (`USE`, `SET SESSION`, `PREPARE`, `START
//! TRANSACTION` and the rest) comes back in headers, kept here and sent
//! with every later query. A query whose rows are dropped before their end
//! is cancelled with a DELETE before the next request.

use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result, server_text};
use crate::http::{Io, put_usize, query_escape};
use crate::json;
use crate::row::{Binder, Cell, Column, FromRow, Params, Row, split_row};
use dbio_core::connect::Connect;
use dbio_core::url::percent_decode;
use std::future::Future;
use std::time::{Duration, Instant};

/// How long a cancel or a close may wait for the coordinator.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The name a query with parameters is prepared under, in its request's
/// headers only.
const PREPARED: &str = "dbio_q";
/// The first and the longest pause before a busy coordinator is asked
/// again.
const FIRST_PAUSE: Duration = Duration::from_millis(50);
const LONGEST_PAUSE: Duration = Duration::from_secs(2);

/// Waiting without the socket: between retries of a busy coordinator.
pub(crate) trait Pause {
    /// Waits `d`.
    fn pause(d: Duration) -> impl Future<Output = ()>;
}

/// A query's state, as its last page gave it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum QueryState {
    /// Waiting for resources.
    Queued,
    /// Being planned.
    Planning,
    /// Its tasks starting.
    Starting,
    /// Running.
    Running,
    /// Its output being written.
    Finishing,
    /// Done.
    Finished,
    /// Failed.
    Failed,
    /// No page read yet, or a state this client does not know.
    #[default]
    Unknown,
}

/// A query's progress, from the stats of the last page read: what Trino's
/// own CLI shows as it runs.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct QueryStats {
    /// The state.
    pub state: QueryState,
    /// Whether it waits in a resource group's queue.
    pub queued: bool,
    /// Whether its tasks are scheduled.
    pub scheduled: bool,
    /// How far along it is, from 0 to 1, once the coordinator can tell.
    pub progress: Option<f64>,
    /// The nodes it runs on.
    pub nodes: u64,
    /// Its splits, all of them.
    pub total_splits: u64,
    /// Its splits queued.
    pub queued_splits: u64,
    /// Its splits running.
    pub running_splits: u64,
    /// Its splits done.
    pub completed_splits: u64,
    /// The CPU time it took, in milliseconds.
    pub cpu_time_ms: u64,
    /// The wall time its tasks took, in milliseconds.
    pub wall_time_ms: u64,
    /// The time it waited in the queue, in milliseconds.
    pub queued_time_ms: u64,
    /// The time since it was submitted, in milliseconds.
    pub elapsed_time_ms: u64,
    /// The rows it has read.
    pub processed_rows: u64,
    /// The bytes it has read.
    pub processed_bytes: u64,
    /// The bytes it read from storage.
    pub physical_input_bytes: u64,
    /// The most memory it held, in bytes.
    pub peak_memory_bytes: u64,
    /// The bytes it spilled to disk.
    pub spilled_bytes: u64,
}

/// Reads a page's `stats` object, at `s`.
fn read_stats(b: &[u8], s: usize, st: &mut QueryStats) -> Result<()> {
    json::object(b, s, |k, s, e| {
        let v = b.get(s..e).unwrap_or_default();
        let n = || json::int(v).and_then(|n| u64::try_from(n).ok()).unwrap_or(0);
        match k {
            b"state" => {
                st.state = match v {
                    b"\"QUEUED\"" | b"\"WAITING_FOR_RESOURCES\"" | b"\"DISPATCHING\"" => QueryState::Queued,
                    b"\"PLANNING\"" => QueryState::Planning,
                    b"\"STARTING\"" => QueryState::Starting,
                    b"\"RUNNING\"" => QueryState::Running,
                    b"\"FINISHING\"" => QueryState::Finishing,
                    b"\"FINISHED\"" => QueryState::Finished,
                    b"\"FAILED\"" => QueryState::Failed,
                    _ => QueryState::Unknown,
                }
            }
            b"queued" => st.queued = v == b"true",
            b"scheduled" => st.scheduled = v == b"true",
            b"progressPercentage" => {
                st.progress = json::float(v).filter(|p| p.is_finite()).map(|p| (p / 100.0).clamp(0.0, 1.0));
            }
            b"nodes" => st.nodes = n(),
            b"totalSplits" => st.total_splits = n(),
            b"queuedSplits" => st.queued_splits = n(),
            b"runningSplits" => st.running_splits = n(),
            b"completedSplits" => st.completed_splits = n(),
            b"cpuTimeMillis" => st.cpu_time_ms = n(),
            b"wallTimeMillis" => st.wall_time_ms = n(),
            b"queuedTimeMillis" => st.queued_time_ms = n(),
            b"elapsedTimeMillis" => st.elapsed_time_ms = n(),
            b"processedRows" => st.processed_rows = n(),
            b"processedBytes" => st.processed_bytes = n(),
            b"physicalInputBytes" => st.physical_input_bytes = n(),
            b"peakMemoryBytes" => st.peak_memory_bytes = n(),
            b"spilledBytes" => st.spilled_bytes = n(),
            _ => {}
        }
        Ok(())
    })
    .map(drop)
}

/// What the session is: set by the configuration, changed by what queries
/// send back.
#[derive(Debug, Default)]
struct Session {
    catalog: String,
    schema: String,
    properties: Vec<(String, String)>,
    roles: Vec<(String, String)>,
    prepared: Vec<(String, String)>,
    transaction: String,
}

/// Names and values.
type Pairs = [(String, String)];

/// Text escaped as a URL query component, decoded; borrowed when it has no
/// escapes.
fn decode(b: &[u8]) -> std::borrow::Cow<'_, str> {
    match std::str::from_utf8(b) {
        Ok(s) => percent_decode(s, true).unwrap_or(std::borrow::Cow::Borrowed(s)),
        Err(_) => String::from_utf8_lossy(b),
    }
}

/// Sets the entry `name=value` (both escaped) in `list`, reusing the
/// entry's string when the name is there already.
fn set(list: &mut Vec<(String, String)>, pair: &[u8]) {
    let Some(eq) = pair.iter().position(|&c| c == b'=') else { return };
    let (name, value) = (decode(pair.get(..eq).unwrap_or_default()), decode(pair.get(eq + 1..).unwrap_or_default()));
    match list.iter_mut().find(|(n, _)| *n == name) {
        Some(entry) => {
            entry.1.clear();
            entry.1.push_str(&value);
        }
        None => list.push((name.into_owned(), value.into_owned())),
    }
}

/// Sets `s` to `b`, reusing its room.
fn set_text(s: &mut String, b: &[u8]) {
    s.clear();
    s.push_str(&String::from_utf8_lossy(b));
}

impl Session {
    /// Applies a header of a response that succeeded.
    fn absorb(&mut self, prefix: &str, name: &[u8], value: &[u8]) {
        let Some(suffix) = name
            .get(..prefix.len())
            .filter(|p| p.eq_ignore_ascii_case(prefix.as_bytes()))
            .and_then(|_| name.get(prefix.len()..))
        else {
            return;
        };
        let is = |s: &str| suffix.eq_ignore_ascii_case(s.as_bytes());
        if is("Set-Catalog") {
            set_text(&mut self.catalog, value);
        } else if is("Set-Schema") {
            set_text(&mut self.schema, value);
        } else if is("Set-Session") {
            set(&mut self.properties, value);
        } else if is("Clear-Session") {
            let n = decode(value);
            self.properties.retain(|(k, _)| *k != n);
        } else if is("Set-Role") {
            set(&mut self.roles, value);
        } else if is("Added-Prepare") {
            set(&mut self.prepared, value);
        } else if is("Deallocated-Prepare") {
            let n = decode(value);
            self.prepared.retain(|(k, _)| *k != n);
        } else if is("Started-Transaction-Id") {
            set_text(&mut self.transaction, value);
        } else if is("Clear-Transaction-Id") {
            self.transaction.clear();
        }
    }
}

/// A client: its session, its connection, and the query it is reading.
pub(crate) struct Core<S> {
    config: Config,
    io: Option<Io<S>>,
    /// The connection is to be closed before the next request: the
    /// coordinator said so.
    reopen: bool,
    closed: bool,
    prefix: &'static str,
    /// The `Authorization` header's value, if any.
    auth: String,
    /// The `Host` header's value.
    host: String,
    session: Session,
    /// The request being written.
    req: Vec<u8>,
    /// The body of a query with parameters.
    body: Vec<u8>,
    /// The path of the query's next page; empty when it has no more.
    next: String,
    query_id: String,
    cols: Vec<Column>,
    ncols: usize,
    has_cols: bool,
    /// The rows of the page in hand not yet read: `pos` is where the next
    /// starts, `pos == end` when there are none.
    pos: usize,
    end: usize,
    cells: Vec<Cell>,
    scratch: Vec<u8>,
    update_type: String,
    update_count: Option<u64>,
    stats: QueryStats,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("host", &self.host)
            .field("catalog", &self.session.catalog)
            .field("schema", &self.session.schema)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

/// Whether a value can go in a header as it is.
fn header_safe(s: &str) -> bool {
    !s.bytes().any(|c| c == b'\r' || c == b'\n' || c == 0)
}

impl<S: Connect + Pause> Core<S> {
    /// A client for `config`: connects and asks the coordinator whether
    /// it is up.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.open().await?;
        c.ping().await?;
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        if config.user.is_empty() {
            return Err(Error::Config("Trino needs a user"));
        }
        let texts = [&config.user, &config.source, &config.catalog, &config.schema, &config.time_zone, &config.host];
        if !texts.iter().all(|s| header_safe(s))
            || !config.client_tags.iter().all(|t| header_safe(t))
            || !header_safe(&config.access_token)
        {
            return Err(Error::Config("a line break in a setting"));
        }
        let mut auth = String::new();
        if !config.access_token.is_empty() {
            auth.push_str("Bearer ");
            auth.push_str(&config.access_token);
        } else if !config.password.is_empty() {
            if config.tls == Tls::Off {
                return Err(Error::Config("a password needs HTTPS, which Trino requires for it"));
            }
            auth.push_str("Basic ");
            dbio_core::base64::encode(format!("{}:{}", config.user, config.password).as_bytes(), &mut auth);
        }
        let host = if config.host.contains(':') {
            format!("[{}]:{}", config.host, config.port)
        } else {
            format!("{}:{}", config.host, config.port)
        };
        let session = Session {
            catalog: config.catalog.clone(),
            schema: config.schema.clone(),
            properties: config.session.clone(),
            ..Session::default()
        };
        Ok(Core {
            config: config.clone(),
            io: None,
            reopen: false,
            closed: false,
            prefix: if config.presto { "X-Presto-" } else { "X-Trino-" },
            auth,
            host,
            session,
            req: Vec::with_capacity(1024),
            body: Vec::new(),
            next: String::new(),
            query_id: String::new(),
            cols: Vec::new(),
            ncols: 0,
            has_cols: false,
            pos: 0,
            end: 0,
            cells: Vec::new(),
            scratch: Vec::new(),
            update_type: String::new(),
            update_count: None,
            stats: QueryStats::default(),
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
        stream.set_timeout(Some(c.poll_timeout))?;
        self.io = Some(Io::new(stream, c.max_response));
        self.reopen = false;
        Ok(())
    }

    /// Closes the connection; the next request opens another.
    fn drop_io(&mut self) {
        if let Some(mut io) = self.io.take() {
            io.shutdown();
        }
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.reopen || self.io.as_ref().is_some_and(|io| io.interrupted) {
            // The coordinator asked for it, or a future was dropped while
            // it waited on the socket.
            self.drop_io();
        }
        Ok(())
    }

    // ---- requests ---------------------------------------------------------------

    fn line(&mut self, name: &str, value: &[u8]) {
        self.req.extend_from_slice(name.as_bytes());
        self.req.extend_from_slice(b": ");
        self.req.extend_from_slice(value);
        self.req.extend_from_slice(b"\r\n");
    }

    fn pline(&mut self, name: &str, value: &[u8]) {
        self.req.extend_from_slice(self.prefix.as_bytes());
        self.line(name, value);
    }

    /// Writes a request's first lines: the method, the path, the host, the
    /// user and the credentials.
    fn start_request(&mut self, method: &str, path: &str) {
        self.req.clear();
        self.req.extend_from_slice(method.as_bytes());
        self.req.push(b' ');
        self.req.extend_from_slice(path.as_bytes());
        self.req.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        let (req, host) = (&mut self.req, &self.host);
        req.extend_from_slice(host.as_bytes());
        req.extend_from_slice(b"\r\n");
        let user = std::mem::take(&mut self.config.user);
        self.pline("User", user.as_bytes());
        self.config.user = user;
        if !self.auth.is_empty() {
            let auth = std::mem::take(&mut self.auth);
            self.line("Authorization", auth.as_bytes());
            self.auth = auth;
        }
    }

    /// Writes a GET or a DELETE of a path.
    fn bare_request(&mut self, method: &str, path_from_next: bool, path: &str) {
        if path_from_next {
            let next = std::mem::take(&mut self.next);
            self.start_request(method, &next);
            self.next = next;
        } else {
            self.start_request(method, path);
        }
        self.req.extend_from_slice(b"\r\n");
    }

    /// Writes the POST of a statement, with the session's headers.
    fn write_statement<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        let with_params = params.count() > 0;
        if with_params {
            self.body.clear();
            self.body.extend_from_slice(b"EXECUTE ");
            self.body.extend_from_slice(PREPARED.as_bytes());
            self.body.extend_from_slice(b" USING ");
            let mut b = Binder { out: &mut self.body, n: 0 };
            params.encode(&mut b)?;
        }
        self.start_request("POST", "/v1/statement");
        let p = self.prefix.as_bytes();
        let c = &self.config;
        let s = &self.session;
        let r = &mut self.req;
        let mut put = |name: &str, value: &[&[u8]]| {
            r.extend_from_slice(p);
            r.extend_from_slice(name.as_bytes());
            r.extend_from_slice(b": ");
            for v in value {
                r.extend_from_slice(v);
            }
            r.extend_from_slice(b"\r\n");
        };
        put("Source", &[c.source.as_bytes()]);
        // Without this, Trino rounds times and timestamps to milliseconds
        // and leaves their precision out of their types.
        put("Client-Capabilities", &[b"PARAMETRIC_DATETIME"]);
        if !c.time_zone.is_empty() {
            put("Time-Zone", &[c.time_zone.as_bytes()]);
        }
        if !s.catalog.is_empty() {
            put("Catalog", &[s.catalog.as_bytes()]);
        }
        if !s.schema.is_empty() {
            put("Schema", &[s.schema.as_bytes()]);
        }
        put("Transaction-Id", &[if s.transaction.is_empty() { b"NONE" } else { s.transaction.as_bytes() }]);
        if !c.client_tags.is_empty() {
            r.extend_from_slice(p);
            r.extend_from_slice(b"Client-Tags: ");
            for (i, t) in c.client_tags.iter().enumerate() {
                if i > 0 {
                    r.push(b',');
                }
                r.extend_from_slice(t.as_bytes());
            }
            r.extend_from_slice(b"\r\n");
        }
        let lists: [(&str, &Pairs, bool); 3] = [
            ("Session: ", &s.properties, false),
            ("Role: ", &s.roles, false),
            ("Prepared-Statement: ", &s.prepared, true),
        ];
        for (name, list, escape_name) in lists {
            for (k, v) in list {
                r.extend_from_slice(p);
                r.extend_from_slice(name.as_bytes());
                if escape_name {
                    query_escape(r, k.as_bytes());
                } else if header_safe(k) {
                    r.extend_from_slice(k.as_bytes());
                }
                r.push(b'=');
                query_escape(r, v.as_bytes());
                r.extend_from_slice(b"\r\n");
            }
        }
        if with_params {
            r.extend_from_slice(p);
            r.extend_from_slice(b"Prepared-Statement: ");
            r.extend_from_slice(PREPARED.as_bytes());
            r.push(b'=');
            query_escape(r, sql.as_bytes());
            r.extend_from_slice(b"\r\n");
        }
        let body = if with_params { self.body.as_slice() } else { sql.as_bytes() };
        r.extend_from_slice(b"Content-Type: text/plain; charset=utf-8\r\nContent-Length: ");
        put_usize(r, body.len());
        r.extend_from_slice(b"\r\n\r\n");
        r.extend_from_slice(body);
        Ok(())
    }

    /// Sends the request written and reads its response, which must be a
    /// success. A kept-alive connection the coordinator closed while idle
    /// is opened again and the request sent once more; a busy coordinator's
    /// 502, 503 and 504 are retried, with pauses, until `deadline`.
    async fn round(&mut self, deadline: Instant) -> Result<()> {
        let mut pause = FIRST_PAUSE;
        let mut stale_retry = true;
        loop {
            self.check()?;
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, session, req, prefix, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            io.reset();
            let served = io.served;
            let r = async {
                io.flush(req).await?;
                io.read(|status, name, value| {
                    if (200..300).contains(&status) {
                        session.absorb(prefix, name, value);
                    }
                })
                .await
            }
            .await;
            let head = match r {
                Ok(h) => h,
                Err(e) => {
                    let stale = !fresh && served > 0 && io.got == 0 && matches!(e, Error::Io(_));
                    self.drop_io();
                    if stale && stale_retry {
                        stale_retry = false;
                        continue;
                    }
                    return Err(e);
                }
            };
            self.reopen = head.close;
            match head.status {
                200..=299 => return Ok(()),
                502..=504 => {
                    if Instant::now() + pause > deadline {
                        return Err(Error::Http(head.status, "the coordinator stayed busy".into()));
                    }
                    S::pause(pause).await;
                    pause = (pause * 2).min(LONGEST_PAUSE);
                }
                401 => return Err(Error::Auth),
                status => {
                    let body = self.io.as_ref().map(|io| io.body()).unwrap_or_default();
                    return Err(Error::Http(status, server_text::<500>(body).into()));
                }
            }
        }
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.config.poll_timeout
    }

    /// Cancels a query whose rows were dropped before their end.
    pub(crate) async fn settle(&mut self) {
        if self.next.is_empty() || self.closed {
            return;
        }
        self.bare_request("DELETE", true, "");
        self.next.clear();
        self.pos = self.end;
        let deadline = Instant::now() + CLOSE_TIMEOUT;
        if self.round(deadline).await.is_err() {
            self.drop_io();
        }
    }

    // ---- queries ----------------------------------------------------------------

    /// Posts a statement and reads pages until its columns, or its end.
    async fn start<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.submit(sql, params).await?;
        while !self.has_cols && !self.next.is_empty() && self.pos == self.end {
            self.fetch().await?;
        }
        Ok(())
    }

    /// Sends a statement and reads its first page only.
    async fn submit<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.check()?;
        self.settle().await;
        self.next.clear();
        self.query_id.clear();
        self.ncols = 0;
        self.has_cols = false;
        self.pos = 0;
        self.end = 0;
        self.update_type.clear();
        self.update_count = None;
        self.stats = QueryStats::default();
        self.write_statement(sql, params)?;
        let deadline = self.deadline();
        self.round(deadline).await?;
        self.page()
    }

    /// Fetches the next page.
    async fn fetch(&mut self) -> Result<()> {
        self.bare_request("GET", true, "");
        let deadline = self.deadline();
        self.round(deadline).await?;
        self.page()
    }

    /// Reads a page of results: where its rows are, its columns the first
    /// time, the next page's path, and its error.
    fn page(&mut self) -> Result<()> {
        let Core { io, next, query_id, cols, ncols, has_cols, pos, end, update_type, update_count, stats, .. } = self;
        let b = io.as_ref().map(|io| io.body()).unwrap_or_default();
        let (mut data, mut columns, mut error, mut next_at) = (None, None, None, None);
        let start = json::ws(b, 0);
        let r = json::object(b, start, |k, s, e| {
            match k {
                b"id" => json::set_str(b, s, e, query_id)?,
                b"nextUri" => next_at = Some((s, e)),
                b"columns" if b.get(s) == Some(&b'[') => columns = Some(s),
                b"data" => data = Some((s, e)),
                b"error" if b.get(s) == Some(&b'{') => error = Some(s),
                b"updateType" if b.get(s) == Some(&b'"') => json::set_str(b, s, e, update_type)?,
                b"updateCount" => *update_count = b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok()),
                b"stats" if b.get(s) == Some(&b'{') => read_stats(b, s, stats)?,
                _ => {}
            }
            Ok(())
        });
        next.clear();
        *pos = 0;
        *end = 0;
        r?;
        if let Some(s) = error {
            return Err(Error::Db(Box::new(db_error(b, s, query_id)?)));
        }
        if let Some((s, e)) = next_at.filter(|&(s, _)| b.get(s) == Some(&b'"')) {
            json::set_str(b, s, e, next)?;
            // The path of an absolute URI, sent to this coordinator.
            if let Some(rest) = next.strip_prefix("http://").or_else(|| next.strip_prefix("https://")) {
                let cut = next.len() - rest.len() + rest.find('/').unwrap_or(rest.len());
                next.drain(..cut);
            }
            if !next.starts_with('/') || !header_safe(next) || next.contains(' ') {
                next.clear();
                return Err(Error::Protocol("a malformed nextUri"));
            }
        }
        if let (Some(s), false) = (columns, *has_cols) {
            *ncols = 0;
            json::array(b, s, |cs, _| {
                if cols.len() == *ncols {
                    cols.push(Column::default());
                }
                let col = cols.get_mut(*ncols).ok_or(Error::Protocol("a column"))?;
                col.name.clear();
                col.type_name.clear();
                json::object(b, cs, |k, s, e| {
                    match k {
                        b"name" => json::set_str(b, s, e, &mut col.name)?,
                        b"type" => json::set_str(b, s, e, &mut col.type_name)?,
                        _ => {}
                    }
                    Ok(())
                })?;
                col.set_kind();
                *ncols += 1;
                Ok(())
            })?;
            *has_cols = true;
        }
        if let Some((s, e)) = data {
            if b.get(s) == Some(&b'[') {
                let first = json::ws(b, s + 1);
                if b.get(first) != Some(&b']') {
                    if !*has_cols {
                        return Err(Error::Protocol("rows without columns"));
                    }
                    *pos = first;
                    *end = e;
                }
            } else if b.get(s) != Some(&b'n') {
                return Err(Error::Protocol("malformed data"));
            }
        }
        Ok(())
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        self.start(sql, params).await?;
        Ok(RawRows { core: self, count: 0 })
    }

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<u64>> {
        self.execute_with(sql, params, |_| {}).await
    }

    /// Runs a statement to its end, calling `progress` with the stats of
    /// each page.
    pub(crate) async fn execute_with<P: Params + ?Sized, F: FnMut(&QueryStats)>(
        &mut self,
        sql: &str,
        params: &P,
        mut progress: F,
    ) -> Result<Option<u64>> {
        self.submit(sql, params).await?;
        progress(&self.stats);
        while !self.next.is_empty() {
            self.fetch().await?;
            progress(&self.stats);
        }
        self.pos = self.end;
        Ok(self.update_count)
    }

    pub(crate) fn stats(&self) -> &QueryStats {
        &self.stats
    }

    #[inline]
    pub(crate) fn columns(&self) -> &[Column] {
        self.cols.get(..self.ncols).unwrap_or_default()
    }

    /// Reads the row at `pos`, and moves past it.
    fn row(&mut self) -> Result<Row<'_>> {
        let Core { io, cols, ncols, cells, scratch, pos, end, .. } = self;
        let page = io.as_ref().map(|io| io.body()).unwrap_or_default();
        let cols = cols.get(..*ncols).unwrap_or_default();
        let re = match split_row(page, *pos, cols, cells, scratch) {
            Ok(re) => re,
            Err(e) => {
                *pos = *end;
                return Err(e);
            }
        };
        let j = json::ws(page, re);
        match page.get(j) {
            Some(b',') => *pos = json::ws(page, j + 1),
            Some(b']') => *pos = *end,
            _ => {
                *pos = *end;
                return Err(Error::Protocol("malformed data"));
            }
        }
        Ok(Row { page, scratch, cells, cols })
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

    // ---- the coordinator --------------------------------------------------------

    /// GET /v1/info, its body left in the buffer.
    async fn info(&mut self) -> Result<&[u8]> {
        self.check()?;
        self.settle().await;
        self.bare_request("GET", false, "/v1/info");
        let deadline = self.deadline();
        self.round(deadline).await?;
        Ok(self.io.as_ref().map(|io| io.body()).unwrap_or_default())
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        let b = self.info().await?;
        let mut starting = false;
        json::object(b, json::ws(b, 0), |k, s, _| {
            if k == b"starting" {
                starting = b.get(s) == Some(&b't');
            }
            Ok(())
        })?;
        if starting {
            return Err(Error::Http(503, "the coordinator is still starting".into()));
        }
        Ok(())
    }

    pub(crate) async fn server_version(&mut self) -> Result<String> {
        let b = self.info().await?;
        let mut version = String::new();
        json::object(b, json::ws(b, 0), |k, s, _| {
            if k == b"nodeVersion" {
                json::object(b, s, |k, s, e| {
                    if k == b"version" && b.get(s) == Some(&b'"') {
                        json::set_str(b, s, e, &mut version)?;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
        Ok(version)
    }

    pub(crate) fn catalog(&self) -> &str {
        &self.session.catalog
    }

    pub(crate) fn schema(&self) -> &str {
        &self.session.schema
    }

    pub(crate) fn session_property(&self, name: &str) -> Option<&str> {
        self.session.properties.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    pub(crate) fn query_id(&self) -> &str {
        &self.query_id
    }

    pub(crate) fn update_type(&self) -> &str {
        &self.update_type
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    /// Whether a query is still being read, or was dropped unread.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn owes(&self) -> bool {
        !self.next.is_empty()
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
        if !self.closed && !self.next.is_empty() {
            if let Some(io) = self.io.as_mut() {
                let _ = io.stream.set_timeout(Some(CLOSE_TIMEOUT));
            }
            self.settle().await;
        }
        self.close_now();
    }

    /// Cancels a query left unread if the socket takes the request at once,
    /// so a dropped client does not leave it running, and closes.
    pub(crate) fn drop_close(&mut self) {
        if !self.closed && !self.next.is_empty() && self.io.as_ref().is_some_and(|io| !io.interrupted && !self.reopen) {
            self.bare_request("DELETE", true, "");
            if let Some(io) = self.io.as_mut() {
                let _ = dbio_core::transport::poll_once(io.flush(&self.req));
            }
        }
        self.close_now();
    }
}

/// The query's error, from the object at `s`.
fn db_error(b: &[u8], s: usize, query_id: &str) -> Result<DbError> {
    let mut e = DbError { query_id: query_id.to_owned(), ..DbError::default() };
    let mut message = String::new();
    json::object(b, s, |k, s, end| {
        let int = || b.get(s..end).and_then(json::int).and_then(|n| i32::try_from(n).ok()).unwrap_or(0);
        let text = b.get(s) == Some(&b'"');
        match k {
            b"message" if text => json::set_str(b, s, end, &mut message)?,
            b"errorCode" => e.code = int(),
            b"errorName" if text => json::set_str(b, s, end, &mut e.name)?,
            b"errorType" if text => json::set_str(b, s, end, &mut e.error_type)?,
            b"errorLocation" if b.get(s) == Some(&b'{') => {
                json::object(b, s, |k, s, end| {
                    let n = b.get(s..end).and_then(json::int).and_then(|n| i32::try_from(n).ok()).unwrap_or(0);
                    match k {
                        b"lineNumber" => e.line = n,
                        b"columnNumber" => e.column = n,
                        _ => {}
                    }
                    Ok(())
                })?;
            }
            _ => {}
        }
        Ok(())
    })?;
    e.message = server_text::<4000>(message.as_bytes());
    Ok(e)
}

/// A query's rows, read page by page.
pub(crate) struct RawRows<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    pub(crate) count: u64,
}

impl<S: Connect + Pause> RawRows<'_, S> {
    /// Whether a row of the page in hand is left.
    #[inline]
    pub(crate) fn ready(&self) -> bool {
        self.core.pos < self.core.end
    }

    /// The next row of the page in hand, which [`RawRows::ready`] said
    /// there is.
    #[inline]
    pub(crate) fn take(&mut self) -> Result<Row<'_>> {
        self.count += 1;
        self.core.row()
    }

    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        while !self.ready() {
            if self.core.next.is_empty() {
                return Ok(None);
            }
            self.core.fetch().await?;
        }
        self.take().map(Some)
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.core.columns()
    }

    pub(crate) fn update_count(&self) -> Option<u64> {
        self.core.update_count
    }

    pub(crate) fn query_id(&self) -> &str {
        &self.core.query_id
    }

    pub(crate) fn stats(&self) -> &QueryStats {
        &self.core.stats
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
