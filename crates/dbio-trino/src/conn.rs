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
use dbio_core::kept::hung_up;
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
/// The pause between polls of OAuth 2's token server.
const TOKEN_POLL: Duration = Duration::from_millis(500);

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
    /// The coordinator's Kerberos principal, when each request carries a
    /// fresh SPNEGO token.
    #[cfg(feature = "gssapi")]
    krb_target: Option<String>,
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
    /// A 401's `WWW-Authenticate` asking for OAuth 2's external login.
    challenge: String,
    /// The spooling protocol: where in the page the next segment starts
    /// (0 when none is left), and whether the rows in hand are a
    /// segment's, in `seg_buf`, rather than the page's.
    seg_at: usize,
    in_seg: bool,
    seg_buf: Vec<u8>,
    /// A compressed segment, before it is decompressed into `seg_buf`.
    seg_raw: Vec<u8>,
    /// The page's segment encoding: `json`, `json+zstd` or `json+lz4`.
    seg_codec: Codec,
    zstd: dbio_core::zstd::Decoder,
    seg_uri: String,
    seg_ack: String,
    /// The headers a spooled segment's GETs carry, as request lines.
    seg_headers: Vec<u8>,
    /// A redirect's `Location`.
    location: String,
    /// The connection spooled segments are read over, the
    /// `scheme://authority` it goes to, and its request.
    spool: Option<Io<S>>,
    spool_to: String,
    spool_req: Vec<u8>,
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

/// The most a segment buffer keeps between segments.
const SEG_KEEP: usize = 16 << 20;

/// How the spooling protocol's segments are encoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    Json,
    Zstd,
    Lz4,
}

impl Codec {
    fn of(name: &[u8]) -> Option<Codec> {
        match name {
            b"json" => Some(Codec::Json),
            b"json+zstd" => Some(Codec::Zstd),
            b"json+lz4" => Some(Codec::Lz4),
            _ => None,
        }
    }
}

/// The host and port of `host:port`, `[v6]:port` or a bare host.
fn split_authority(a: &str, default: u16) -> Option<(&str, u16)> {
    let (host, port) = match a.strip_prefix('[') {
        Some(v6) => {
            let (h, rest) = v6.split_once(']')?;
            (h, rest.strip_prefix(':'))
        }
        None => match a.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (a, None),
        },
    };
    let port = match port {
        Some(p) => p.parse().ok().filter(|&p| p != 0)?,
        None => default,
    };
    (!host.is_empty()).then_some((host, port))
}

/// Whether `needle` is in `hay`.
fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// Where a header line starts in a request's head, not its body.
fn find_line(req: &[u8], name: &[u8]) -> Option<usize> {
    let head = req.windows(4).position(|w| w == b"\r\n\r\n").map_or(req.len(), |e| e + 2);
    let mut at = 0;
    while at < head {
        let line = req.get(at..head)?;
        if line.len() >= name.len() && line.get(..name.len()).is_some_and(|l| l.eq_ignore_ascii_case(name)) {
            return Some(at);
        }
        at += line.windows(2).position(|w| w == b"\r\n")? + 2;
    }
    None
}

/// The login page and the token server of a `WWW-Authenticate: Bearer
/// x_redirect_server="...", x_token_server="..."`.
fn challenge_uris(h: &str) -> Option<(Option<&str>, &str)> {
    let param = |name: &str| {
        let i = h.find(name)?;
        let rest = h.get(i + name.len()..)?.trim_start().strip_prefix('=')?.trim_start();
        match rest.strip_prefix('"') {
            Some(q) => q.split_once('"').map(|(v, _)| v),
            None => Some(rest.split([',', ' ']).next().unwrap_or_default()),
        }
    };
    let token = param("x_token_server").filter(|t| !t.is_empty())?;
    Some((param("x_redirect_server").filter(|r| !r.is_empty()), token))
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
        let shared = config
            .external_auth
            .as_ref()
            .and_then(|x| x.token.lock().ok().filter(|t| !t.is_empty()).map(|t| t.clone()));
        if let Some(token) = shared {
            auth.push_str("Bearer ");
            auth.push_str(&token);
        } else if !config.access_token.is_empty() {
            auth.push_str("Bearer ");
            auth.push_str(&config.access_token);
        } else if !config.password.is_empty() {
            if config.tls == Tls::Off {
                return Err(Error::Config("a password needs HTTPS, which Trino requires for it"));
            }
            auth.push_str("Basic ");
            dbio_core::base64::encode(format!("{}:{}", config.user, config.password).as_bytes(), &mut auth);
        }
        #[cfg(not(feature = "gssapi"))]
        if !config.kerberos_service.is_empty() {
            return Err(Error::Config("Kerberos needs the gssapi feature"));
        }
        if !header_safe(&config.kerberos_service) || !header_safe(&config.kerberos_principal) {
            return Err(Error::Config("a line break in a setting"));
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
            #[cfg(feature = "gssapi")]
            krb_target: config.kerberos_target(),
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
            challenge: String::new(),
            seg_at: 0,
            in_seg: false,
            seg_buf: Vec::new(),
            seg_raw: Vec::new(),
            seg_codec: Codec::Json,
            zstd: dbio_core::zstd::Decoder::new(),
            seg_uri: String::new(),
            seg_ack: String::new(),
            seg_headers: Vec::new(),
            location: String::new(),
            spool: None,
            spool_to: String::new(),
            spool_req: Vec::new(),
        })
    }

    /// Opens the connection.
    async fn open(&mut self) -> Result<()> {
        let c = &self.config;
        let mut stream = S::connect_tcp(&c.host, c.port, c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, &c.host, stream, true).await?;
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
        if c.spooling {
            put("Query-Data-Encoding", &[c.spool_encodings.as_bytes()]);
        }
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
    /// 502, 503 and 504 are retried, with pauses, until `deadline`. A 401
    /// that asks for OAuth 2's external login, with it set up, logs in and
    /// sends the request again.
    async fn round(&mut self, deadline: Instant) -> Result<()> {
        let mut pause = FIRST_PAUSE;
        let mut logged_in = false;
        loop {
            match self.exchange(true).await? {
                200..=299 => return Ok(()),
                busy @ 502..=504 => {
                    if Instant::now() + pause > deadline {
                        return Err(Error::Http(busy, "the coordinator stayed busy".into()));
                    }
                    S::pause(pause).await;
                    pause = (pause * 2).min(LONGEST_PAUSE);
                }
                401 if !logged_in && !self.challenge.is_empty() && self.config.external_auth.is_some() => {
                    logged_in = true;
                    let request = std::mem::take(&mut self.req);
                    let r = self.log_in().await;
                    self.req = request;
                    r?;
                    self.set_auth_line();
                }
                401 => return Err(Error::Auth),
                status => {
                    let body = self.io.as_ref().map(|io| io.body()).unwrap_or_default();
                    return Err(Error::Http(status, server_text::<500>(body).into()));
                }
            }
        }
    }

    /// Sends the request written and reads its response, whatever its
    /// status. On a kept-alive connection the coordinator closed while idle,
    /// a request that changes nothing is sent once more: see
    /// [`dbio_core::kept`]. `session` takes
    /// what a success changes in the session.
    async fn exchange(&mut self, session_headers: bool) -> Result<u16> {
        // A page may be asked for twice (the coordinator keeps the last);
        // a statement posted twice runs twice.
        let safe = self.req.starts_with(b"GET ");
        let mut stale_retry = true;
        loop {
            self.check()?;
            #[cfg(feature = "gssapi")]
            self.negotiate()?;
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, session, req, prefix, challenge, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            if !safe && !fresh && io.rest.is_long() && !io.stream.idle_ok() {
                self.drop_io();
                continue;
            }
            io.reset();
            let served = io.served;
            challenge.clear();
            let r = async {
                io.flush(req).await?;
                io.read(|status, name, value| {
                    if (200..300).contains(&status) {
                        if session_headers {
                            session.absorb(prefix, name, value);
                        }
                    } else if status == 401
                        && name.eq_ignore_ascii_case(b"www-authenticate")
                        && contains(value, b"x_token_server")
                    {
                        challenge.clear();
                        challenge.push_str(&String::from_utf8_lossy(value));
                    }
                })
                .await
            }
            .await;
            match r {
                Ok(head) => {
                    self.reopen = head.close;
                    return Ok(head.status);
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

    /// OAuth 2's external login: takes a token another client of the same
    /// `Config` got since, or sends the person to the login page and
    /// polls the coordinator's token server until it has one.
    async fn log_in(&mut self) -> Result<()> {
        let Some(ext) = self.config.external_auth.clone() else { return Err(Error::Auth) };
        let current = self.auth.strip_prefix("Bearer ").unwrap_or_default();
        if let Ok(t) = ext.token.lock() {
            if !t.is_empty() && *t != current {
                self.auth = format!("Bearer {t}");
                return Ok(());
            }
        }
        let (redirect, token_server) = challenge_uris(&self.challenge).ok_or(Error::Auth)?;
        let mut next = self.local_path(token_server)?;
        if let Some(r) = redirect {
            (ext.open)(r);
        }
        let give_up = Instant::now() + ext.timeout;
        // The token server answers each poll within a few seconds, with
        // the token, an error, or where to ask next.
        loop {
            if Instant::now() > give_up {
                return Err(Error::Http(401, "no login within the external login's timeout".into()));
            }
            self.start_request("GET", &next);
            self.req.extend_from_slice(b"\r\n");
            let status = self.exchange(false).await?;
            let body = self.io.as_ref().map(|io| io.body()).unwrap_or_default();
            if !(200..300).contains(&status) {
                return Err(Error::Http(status, server_text::<500>(body).into()));
            }
            let (mut token, mut uri, mut error) = (String::new(), String::new(), String::new());
            json::object(body, json::ws(body, 0), |k, s, e| match k {
                b"token" => json::set_str(body, s, e, &mut token),
                b"nextUri" => json::set_str(body, s, e, &mut uri),
                b"error" => json::set_str(body, s, e, &mut error),
                _ => Ok(()),
            })?;
            if !error.is_empty() {
                return Err(Error::Http(401, error.into()));
            }
            if !token.is_empty() {
                let t = token;
                if !header_safe(&t) {
                    return Err(Error::Protocol("a token that cannot go in a header"));
                }
                if let Ok(mut shared) = ext.token.lock() {
                    shared.clear();
                    shared.push_str(&t);
                }
                self.auth = format!("Bearer {t}");
                return Ok(());
            }
            if uri.is_empty() {
                return Err(Error::Protocol("a token server reply without a token or nextUri"));
            }
            next = self.local_path(&uri)?;
            S::pause(TOKEN_POLL).await;
        }
    }

    /// The path of a URI on the coordinator, which must be the one this
    /// client talks to: a token server elsewhere is refused.
    fn local_path(&self, uri: &str) -> Result<String> {
        let rest = uri.split_once("://").map_or(uri, |(_, r)| r);
        let (authority, path) = match rest.find('/') {
            Some(i) if uri.contains("://") => (rest.get(..i).unwrap_or_default(), rest.get(i..).unwrap_or("/")),
            _ if uri.starts_with('/') => ("", uri),
            _ => return Err(Error::Protocol("a token server URI without a path")),
        };
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        let name = match host.strip_prefix('[') {
            Some(v6) => v6.split_once(']').map_or(v6, |(h, _)| h),
            None => host.split_once(':').map_or(host, |(h, _)| h),
        };
        if !authority.is_empty() && !name.eq_ignore_ascii_case(&self.config.host) {
            return Err(Error::Protocol("a token server on another host"));
        }
        if !header_safe(path) || path.contains(' ') {
            return Err(Error::Protocol("a token server path that cannot go in a request"));
        }
        Ok(path.to_owned())
    }

    /// With Kerberos, puts a fresh SPNEGO token in the request written:
    /// a coordinator refuses one it has seen.
    #[cfg(feature = "gssapi")]
    fn negotiate(&mut self) -> Result<()> {
        let Some(target) = &self.krb_target else { return Ok(()) };
        let user = (!self.config.kerberos_principal.is_empty()).then_some(self.config.kerberos_principal.as_str());
        dbio_core::gss::negotiate(target, user, &mut self.auth).map_err(|e| Error::Kerberos(e.0.into()))?;
        self.set_auth_line();
        Ok(())
    }

    /// Puts the client's credentials in the request written.
    fn set_auth_line(&mut self) {
        let req = &mut self.req;
        // Take out the old Authorization line, if any.
        if let Some(at) = find_line(req, b"Authorization: ") {
            let end =
                req.get(at..).and_then(|r| r.windows(2).position(|w| w == b"\r\n")).map_or(req.len(), |e| at + e + 2);
            req.drain(at..end);
        }
        // And put the new one after the request line.
        let after = req.windows(2).position(|w| w == b"\r\n").map_or(req.len(), |e| e + 2);
        let mut line = Vec::with_capacity(self.auth.len() + 17);
        line.extend_from_slice(b"Authorization: ");
        line.extend_from_slice(self.auth.as_bytes());
        line.extend_from_slice(b"\r\n");
        req.splice(after..after, line);
    }

    // ---- the spooling protocol ---------------------------------------------------

    /// Reads the page's next segment into `seg_buf` and points the rows at
    /// it: decoded from the page if inline, fetched and acknowledged if
    /// spooled. False when the page has no segment left.
    async fn next_segment(&mut self) -> Result<bool> {
        if self.seg_at == 0 {
            return Ok(false);
        }
        let r = self.segment().await;
        if r.is_err() {
            // What is left of the query is not to be trusted.
            self.seg_at = 0;
            self.pos = self.end;
        }
        r.map(|()| true)
    }

    async fn segment(&mut self) -> Result<()> {
        const BAD: Error = Error::Protocol("a malformed segment");
        let Core { io, seg_at, seg_buf, seg_raw, seg_uri, seg_ack, seg_headers, scratch, in_seg, pos, end, .. } = self;
        let b = io.as_ref().map(|io| io.body()).unwrap_or_default();
        let at = std::mem::take(seg_at);
        *in_seg = true;
        *pos = 0;
        *end = 0;
        // A buffer a large segment grew is let go of, as the page's is.
        for buf in [&mut *seg_buf, &mut *seg_raw] {
            buf.clear();
            if buf.capacity() > SEG_KEEP {
                buf.shrink_to(SEG_KEEP);
            }
        }
        seg_uri.clear();
        seg_ack.clear();
        seg_headers.clear();
        let (mut kind, mut data, mut size) = (0u8, None, None);
        let e = json::object(b, at, |k, s, e| {
            match k {
                b"type" => {
                    kind = match b.get(s..e) {
                        Some(b"\"inline\"") => 1,
                        Some(b"\"spooled\"") => 2,
                        _ => 3,
                    }
                }
                b"data" if b.get(s) == Some(&b'"') => data = Some((s, e)),
                b"uri" => json::set_str(b, s, e, seg_uri)?,
                // Present when the segment is compressed.
                b"metadata" if b.get(s) == Some(&b'{') => json::object(b, s, |k, vs, ve| {
                    if k == b"uncompressedSize" {
                        let n = b.get(vs..ve).and_then(json::int).and_then(|n| usize::try_from(n).ok());
                        size = Some(n.ok_or(BAD)?);
                    }
                    Ok(())
                })
                .map(drop)?,
                b"ackUri" => json::set_str(b, s, e, seg_ack)?,
                b"headers" if b.get(s) == Some(&b'{') => {
                    json::object(b, s, |name, vs, _| {
                        let ok = !name.is_empty()
                            && name.iter().all(|&c| c.is_ascii_graphic() && c != b':' && c != b'"' && c != b'\\');
                        if !ok || b.get(vs) != Some(&b'[') {
                            return Err(BAD);
                        }
                        json::array(b, vs, |s, e| {
                            seg_headers.extend_from_slice(name);
                            seg_headers.extend_from_slice(b": ");
                            let v = b.get(s + 1..e.saturating_sub(1)).filter(|_| b.get(s) == Some(&b'"')).ok_or(BAD)?;
                            let from = seg_headers.len();
                            json::unescape(v, seg_headers)?;
                            if seg_headers
                                .get(from..)
                                .is_some_and(|v| v.iter().any(|&c| c == b'\r' || c == b'\n' || c == 0))
                            {
                                return Err(BAD);
                            }
                            seg_headers.extend_from_slice(b"\r\n");
                            Ok(())
                        })
                        .map(drop)
                    })?;
                }
                _ => {}
            }
            Ok(())
        })?;
        let j = json::ws(b, e);
        match b.get(j) {
            Some(b',') => *seg_at = json::ws(b, j + 1),
            Some(b']') => {}
            _ => return Err(BAD),
        }
        match kind {
            1 => {
                let (s, e) = data.ok_or(BAD)?;
                let mut raw = b.get(s + 1..e.saturating_sub(1)).ok_or(BAD)?;
                // Base64 holds no escape but a solidus written `\/`.
                if raw.contains(&b'\\') {
                    scratch.clear();
                    scratch.extend(raw.iter().filter(|&&c| c != b'\\'));
                    raw = scratch.as_slice();
                }
                if !crate::row::base64(raw, seg_buf) {
                    return Err(BAD);
                }
            }
            2 if !seg_uri.is_empty() => self.download().await?,
            _ => return Err(Error::Protocol("a segment of a type not known")),
        }
        if let Some(n) = size {
            self.decompress(n)?;
        }
        let Core { seg_buf, pos, end, .. } = self;
        let s = json::ws(seg_buf, 0);
        if seg_buf.get(s) != Some(&b'[') {
            return Err(BAD);
        }
        let e = json::value_end(seg_buf, s)?;
        let first = json::ws(seg_buf, s + 1);
        if seg_buf.get(first) != Some(&b']') {
            *pos = first;
            *end = e;
        }
        Ok(())
    }

    /// Decompresses the segment in `seg_buf`, `n` bytes once decompressed,
    /// in the page's encoding.
    fn decompress(&mut self, n: usize) -> Result<()> {
        const BAD: Error = Error::Protocol("a corrupt compressed segment");
        let Core { seg_buf, seg_raw, seg_codec, zstd, .. } = self;
        // The size is the server's word: held to what the compressed bytes
        // can hold, and to the response limit.
        let most = match seg_codec {
            Codec::Json => return Err(Error::Protocol("a compressed segment in the json encoding")),
            Codec::Lz4 => seg_buf.len().saturating_mul(255),
            Codec::Zstd => usize::MAX,
        };
        if n > most || n > self.config.max_response {
            return Err(BAD);
        }
        std::mem::swap(seg_buf, seg_raw);
        seg_buf.clear();
        match seg_codec {
            Codec::Lz4 => {
                seg_buf.resize(n, 0);
                dbio_core::lz4::decode(seg_buf, seg_raw).map_err(|_| BAD)
            }
            _ => zstd.decompress(seg_raw, n, seg_buf).map_err(|_| BAD),
        }
    }

    /// Fetches a spooled segment into `seg_buf`, following redirects to
    /// storage, then acknowledges it so it is deleted at once.
    async fn download(&mut self) -> Result<()> {
        let mut uri = std::mem::take(&mut self.seg_uri);
        let mut r = Err(Error::Protocol("a segment redirected too many times"));
        for _ in 0..5 {
            match self.spool_get(&uri, true).await {
                Ok(200..=299) => {
                    r = Ok(());
                    break;
                }
                Ok(301..=303 | 307 | 308) if !self.location.is_empty() => {
                    uri.clear();
                    // A path alone is on the same host.
                    if self.location.starts_with('/') {
                        uri.push_str(&self.spool_to);
                    }
                    uri.push_str(&self.location);
                }
                Ok(status) => {
                    let body = self.spool.as_ref().map(|io| io.body()).unwrap_or_default();
                    r = Err(Error::Http(status, server_text::<500>(body).into()));
                    break;
                }
                Err(e) => {
                    r = Err(e);
                    break;
                }
            }
        }
        self.seg_uri = uri;
        r?;
        if !self.seg_ack.is_empty() {
            let ack = std::mem::take(&mut self.seg_ack);
            // A segment not acknowledged is deleted when it expires.
            let _ = self.spool_get(&ack, false).await;
            self.seg_ack = ack;
        }
        Ok(())
    }

    /// A GET of an absolute URI over the spooling connection, opened to
    /// its host if not already; with `keep`, a success's body is put in
    /// `seg_buf`. Returns the status.
    async fn spool_get(&mut self, uri: &str, keep: bool) -> Result<u16> {
        const BAD: Error = Error::Protocol("a malformed segment URI");
        let (tls, rest) = if let Some(r) = uri.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = uri.strip_prefix("http://") {
            (false, r)
        } else {
            return Err(BAD);
        };
        let (authority, path) =
            rest.find('/').map_or((rest, "/"), |i| (rest.get(..i).unwrap_or_default(), rest.get(i..).unwrap_or("/")));
        if authority.is_empty() || authority.contains('@') || !header_safe(uri) || uri.contains(' ') {
            return Err(BAD);
        }
        let (host, port) = split_authority(authority, if tls { 443 } else { 80 }).ok_or(BAD)?;
        let to = uri.get(..uri.len() - path.len()).unwrap_or_default();
        if self.spool_to != to || self.spool.as_ref().is_none_or(|io| io.interrupted) {
            if let Some(mut io) = self.spool.take() {
                io.shutdown();
            }
            self.spool_to.clear();
            let c = &self.config;
            let mut stream = S::connect_tcp(host, port, c.connect_timeout).await?;
            stream.set_timeout(c.connect_timeout)?;
            if tls {
                stream = start_tls(c, host, stream, host.eq_ignore_ascii_case(&c.host)).await?;
            }
            stream.set_timeout(Some(c.poll_timeout))?;
            self.spool = Some(Io::new(stream, c.max_response));
            self.spool_to.push_str(to);
        }
        let Core { spool, spool_req: req, seg_headers, seg_buf, location, .. } = self;
        req.clear();
        req.extend_from_slice(b"GET ");
        req.extend_from_slice(path.as_bytes());
        req.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        req.extend_from_slice(authority.as_bytes());
        req.extend_from_slice(b"\r\n");
        req.extend_from_slice(seg_headers);
        req.extend_from_slice(b"\r\n");
        let Some(io) = spool.as_mut() else { return Err(Error::Closed) };
        io.reset();
        location.clear();
        let r = async {
            io.flush(req).await?;
            io.read(|status, name, value| {
                if (300..400).contains(&status) && name.eq_ignore_ascii_case(b"location") {
                    location.clear();
                    location.push_str(std::str::from_utf8(value).unwrap_or_default());
                }
            })
            .await
        }
        .await;
        match r {
            Ok(head) => {
                if keep && (200..300).contains(&head.status) {
                    seg_buf.extend_from_slice(io.body());
                }
                if head.close {
                    if let Some(mut io) = spool.take() {
                        io.shutdown();
                    }
                }
                Ok(head.status)
            }
            Err(e) => {
                if let Some(mut io) = spool.take() {
                    io.shutdown();
                }
                Err(e)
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
        self.seg_at = 0;
        let deadline = Instant::now() + CLOSE_TIMEOUT;
        if self.round(deadline).await.is_err() {
            self.drop_io();
        }
    }

    // ---- queries ----------------------------------------------------------------

    /// Posts a statement and reads pages until its columns, or its end.
    async fn start<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.submit(sql, params).await?;
        while !self.has_cols && !self.next.is_empty() && self.pos == self.end && self.seg_at == 0 {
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
        let Core {
            io,
            next,
            query_id,
            cols,
            ncols,
            has_cols,
            pos,
            end,
            update_type,
            update_count,
            stats,
            seg_at,
            in_seg,
            seg_codec,
            config,
            ..
        } = self;
        *seg_at = 0;
        *in_seg = false;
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
            } else if b.get(s) == Some(&b'{') {
                // The spooling protocol: {"encoding":"json","segments":[...]}.
                let mut segments = None;
                let mut codec = None;
                json::object(b, s, |k, vs, ve| {
                    match k {
                        b"encoding" => {
                            // One the request asked for.
                            let name = b.get(vs + 1..ve.saturating_sub(1)).unwrap_or_default();
                            let asked = config.spool_encodings.as_bytes().split(|&c| c == b',').any(|a| a == name);
                            codec = Codec::of(name).filter(|_| asked && b.get(vs) == Some(&b'"'));
                        }
                        b"segments" if b.get(vs) == Some(&b'[') => segments = Some(vs),
                        b"segments" => return Err(Error::Protocol("malformed segments")),
                        _ => {}
                    }
                    Ok(())
                })?;
                *seg_codec = codec.ok_or(Error::Protocol("segments in an encoding not asked for"))?;
                if let Some(vs) = segments {
                    let first = json::ws(b, vs + 1);
                    if b.get(first) != Some(&b']') {
                        if !*has_cols {
                            return Err(Error::Protocol("rows without columns"));
                        }
                        *seg_at = first;
                    }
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

    /// Whether a row of the query is left, reading on to the next segment
    /// or page if the one in hand is read.
    pub(crate) async fn more(&mut self) -> Result<bool> {
        while self.pos >= self.end {
            if self.next_segment().await? {
                continue;
            }
            if self.next.is_empty() {
                return Ok(false);
            }
            self.fetch().await?;
        }
        Ok(true)
    }

    /// Reads the row at `pos`, and moves past it.
    pub(crate) fn row(&mut self) -> Result<Row<'_>> {
        let Core { io, cols, ncols, cells, scratch, pos, end, in_seg, seg_buf, .. } = self;
        let page = if *in_seg { seg_buf.as_slice() } else { io.as_ref().map(|io| io.body()).unwrap_or_default() };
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
        if let Some(mut io) = self.spool.take() {
            io.shutdown();
        }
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
        if !self.core.more().await? {
            return Ok(None);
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
async fn start_tls<S: Connect>(config: &Config, host: &str, sock: S, coordinator: bool) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    // Elsewhere, such as object storage holding spooled segments, the
    // certificate is checked against the public roots unless checks are
    // off altogether.
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        Tls::Off if !coordinator => TlsMode::VerifyFull,
        _ => TlsMode::Unverified,
    };
    let root_cert = if coordinator { config.tls_ca.clone() } else { None };
    let options = TlsOptions { mode, root_cert, client_cert: None, client_key: None };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S, _: bool) -> Result<S> {
    Err(Error::Config("HTTPS needs this crate's tls feature"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn challenges() {
        let h = r#"Bearer x_redirect_server="https://t:8443/oauth2/token/initiate/ab", x_token_server="https://t:8443/oauth2/token/ab""#;
        assert_eq!(
            challenge_uris(h),
            Some((Some("https://t:8443/oauth2/token/initiate/ab"), "https://t:8443/oauth2/token/ab"))
        );
        assert_eq!(challenge_uris("Bearer x_token_server=/t/1"), Some((None, "/t/1")));
        assert_eq!(challenge_uris("Bearer x_token_server = \"/t/1\" , x_redirect_server=\"\""), Some((None, "/t/1")));
        assert_eq!(challenge_uris("Bearer realm=\"x\""), None);
        assert_eq!(challenge_uris("Bearer x_token_server=\"/unterminated"), None);
        assert_eq!(challenge_uris("Bearer x_token_server"), None);
        assert_eq!(challenge_uris("x_token_server="), None);
    }

    #[test]
    fn header_lines() {
        let r = b"POST / HTTP/1.1\r\nHost: h\r\nauthorization: Bearer x\r\n\r\nAuthorization: body";
        assert_eq!(find_line(r, b"Authorization: "), Some(26));
        assert_eq!(find_line(b"GET / HTTP/1.1\r\nHost: h\r\n\r\nAuthorization: x", b"Authorization: "), None);
        assert_eq!(find_line(b"", b"Authorization: "), None);
        assert_eq!(find_line(b"no line end", b"Authorization: "), None);
    }
}
