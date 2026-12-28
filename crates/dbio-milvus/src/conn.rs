//! The client core: Milvus's gRPC API, written once over any transport.
//!
//! A client keeps one HTTP/2 connection and makes one call at a time on
//! it, or several at once, each on a stream of its own. Each request is
//! encoded into a buffer the client keeps; each response message is read
//! whole into a buffer the connection keeps and parsed where it lies, what
//! the client returns borrowing it until the next call.

use crate::admin::{Grant, Grants, Members};
use crate::config::{Config, Tls};
use crate::data::{Column, Hits, Mutation, Results, SparseVector, write_sparse};
use crate::error::{DbError, Error, Result};
use crate::h2::{Bufs, H2, Same};
use crate::hpack;
use crate::import::{Import, ImportJob, ImportJobs, ImportStatus};
use crate::iter::{HybridSearch, QueryIterator, Ranker, SearchIterator};
use crate::json;
use crate::proto::{self, Fields, decimal};
use crate::rg::{ResourceGroup, ResourceGroupConfig};
use crate::schema::{
    CollectionInfo, CollectionOptions, ConsistencyLevel, DataType, Index, Indexes, LoadState, Names, Schema,
};
use dbio_core::connect::Connect;
use dbio_core::kept::{grpc_reads, hung_up};
use std::fmt::Write;
use std::future::Future;
use std::time::{Duration, Instant};

/// Waiting between looks, as the transport's runtime does it.
pub(crate) trait Nap {
    /// Waits `d`.
    fn nap(d: Duration) -> impl Future<Output = ()>;
}

macro_rules! method {
    ($m:literal) => {
        concat!("/milvus.proto.milvus.MilvusService/", $m).as_bytes()
    };
}

/// A scalar query.
#[derive(Clone, Copy, Debug, Default)]
pub struct Query<'a> {
    /// A boolean expression, such as `age > 20 and tag == "x"`. Without
    /// one, `limit` is required.
    pub filter: &'a str,
    /// The fields to return; `*` is all of them.
    pub output_fields: &'a [&'a str],
    /// The partitions to read; empty is all.
    pub partitions: &'a [&'a str],
    /// The most rows to return; 0 is no limit.
    pub limit: u64,
    /// Rows to skip.
    pub offset: u64,
    /// Overrides the collection's consistency level.
    pub consistency: Option<ConsistencyLevel>,
}

/// A vector search.
#[derive(Clone, Copy, Debug, Default)]
pub struct Search<'a> {
    /// The vector field to search; empty is the collection's only one.
    pub field: &'a str,
    /// The dense query vectors.
    pub vectors: &'a [&'a [f32]],
    /// The sparse query vectors, in place of dense ones.
    pub sparse: &'a [SparseVector<'a>],
    /// Query vectors as bytes, in place of the others, for a field of type
    /// `byte_type`: `BinaryVector`, `Float16Vector`, `BFloat16Vector` or
    /// `Int8Vector`. Each is one row's bytes.
    pub bytes: &'a [&'a [u8]],
    /// The type of the vectors in `bytes`.
    pub byte_type: DataType,
    /// The hits a query vector gets.
    pub limit: u64,
    /// Hits to skip.
    pub offset: u64,
    /// The metric, which must match the index's; empty is the index's.
    pub metric: &'a str,
    /// The index type's search parameters as a JSON object, such as
    /// `{"ef": 64}`; empty is `{}`.
    pub params: &'a str,
    /// A boolean expression the hits must match.
    pub filter: &'a str,
    /// The fields to return with each hit.
    pub output_fields: &'a [&'a str],
    /// The partitions to search; empty is all.
    pub partitions: &'a [&'a str],
    /// Returns the best hit for each value of this field.
    pub group_by: &'a str,
    /// Overrides the collection's consistency level.
    pub consistency: Option<ConsistencyLevel>,
}

/// A client: its connection, and the response it lends.
pub(crate) struct Core<S> {
    config: Config,
    io: Option<H2<S>>,
    /// The buffers of a connection let go, for the next.
    spare: Bufs,
    closed: bool,
    /// The header fields every call sends after `:path`, encoded once.
    fixed: Vec<u8>,
    /// The request message being written.
    req: Vec<u8>,
    /// Where a sparse vector is put in order.
    scratch: Vec<(u32, f32)>,
    /// Text built for a request: a ranker's parameters, a password.
    text: String,
    /// The response message of the last call.
    page: (usize, usize),
    /// The ranges in `req` of the requests of several calls sent at once.
    spans: Vec<(usize, usize)>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("host", &self.config.host)
            .field("port", &self.config.port)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

/// Whether a value can go in an HTTP/2 header.
fn header_safe(s: &str) -> bool {
    !s.bytes().any(|c| c == b'\r' || c == b'\n' || c == 0)
}

/// Whether `path` is a gRPC method path: `/package.Service/Method`.
fn method_ok(path: &str) -> bool {
    path.len() > 3
        && path.starts_with('/')
        && path.bytes().filter(|&c| c == b'/').count() == 2
        && path.bytes().all(|c| c.is_ascii_alphanumeric() || b"/._".contains(&c))
}

/// A `common.Status`: `Ok` if it holds no error.
fn status(b: &[u8]) -> Result<()> {
    let mut e = DbError::default();
    let mut f = Fields::new(b);
    while let Some((n, v)) = f.next()? {
        match n {
            1 => e.error_code = v.i64()? as i32,
            2 => {
                e.reason.clear();
                e.reason.push_str(v.str()?);
            }
            3 => e.code = v.i64()? as i32,
            4 => e.retriable = v.boolean()?,
            _ => {}
        }
    }
    if e.code == 0 && e.error_code == 0 {
        return Ok(());
    }
    if e.reason.is_empty() {
        e.reason.push_str("unknown error");
    }
    Err(Error::Db(Box::new(e)))
}

/// The status at field 1 of a response.
fn status_in(b: &[u8]) -> Result<()> {
    match Fields::new(b).find(1)? {
        Some(v) => status(v.bytes()?),
        None => Ok(()),
    }
}

/// `common.ConsistencyLevel.Customized`: read at the guarantee timestamp
/// sent.
const CUSTOMIZED: i64 = 4;

/// Checks a search before anything is written.
fn check_search(s: &Search<'_>) -> Result<()> {
    if s.limit == 0 {
        return Err(Error::Usage("a search needs a limit"));
    }
    let kinds = [s.vectors.is_empty(), s.sparse.is_empty(), s.bytes.is_empty()].iter().filter(|e| !**e).count();
    if kinds != 1 {
        return Err(Error::Usage("a search needs dense, sparse or byte query vectors, one kind"));
    }
    if !s.bytes.is_empty()
        && !matches!(
            s.byte_type,
            DataType::BINARY_VECTOR | DataType::FLOAT16_VECTOR | DataType::BFLOAT16_VECTOR | DataType::INT8_VECTOR
        )
    {
        return Err(Error::Usage("byte query vectors need byte_type, a byte vector type"));
    }
    object(s.params)?;
    Ok(())
}

/// A `SearchRequest`'s fields from `dsl` on, for a search `check_search`
/// passed: the expression, the query
/// vectors, the output fields and the search parameters with `topk`;
/// `extra` adds parameters.
fn search_body(
    r: &mut Vec<u8>,
    scratch: &mut Vec<(u32, f32)>,
    s: &Search<'_>,
    topk: u64,
    extra: impl FnOnce(&mut Vec<u8>) -> Result<()>,
) -> Result<()> {
    // Validated by `check_search`.
    let params: &[u8] = if s.params.is_empty() { b"{}" } else { s.params.as_bytes() };
    proto::bytes(r, 5, s.filter.as_bytes());
    proto::message(r, 6, |b| {
        proto::message(b, 1, |b| {
            proto::bytes(b, 1, b"$0");
            if !s.bytes.is_empty() {
                // The placeholder types are the data types' numbers.
                proto::uint(b, 2, s.byte_type.0 as u64);
                for v in s.bytes {
                    proto::bytes(b, 3, v);
                }
            } else if s.sparse.is_empty() {
                proto::uint(b, 2, 101);
                for v in s.vectors {
                    proto::floats(b, 3, v);
                }
            } else {
                proto::uint(b, 2, 104);
                for v in s.sparse {
                    write_sparse(b, 3, v, scratch)?;
                }
            }
            Ok(())
        })
    })?;
    proto::uint(r, 7, 1); // BoolExprV1
    for f in s.output_fields {
        proto::bytes(r, 8, f.as_bytes());
    }
    if !s.field.is_empty() {
        proto::kv(r, 9, "anns_field", s.field.as_bytes())?;
    }
    kv_num(r, "topk", topk)?;
    if !s.metric.is_empty() {
        proto::kv(r, 9, "metric_type", s.metric.as_bytes())?;
    }
    proto::kv(r, 9, "params", params)?;
    proto::kv(r, 9, "round_decimal", b"-1")?;
    extra(r)?;
    proto::int(r, 12, (s.vectors.len() + s.sparse.len() + s.bytes.len()) as i64);
    Ok(())
}

/// The hits of a `SearchResults`.
fn hits(b: &[u8]) -> Result<Hits<'_>> {
    match Fields::new(b).find(2)? {
        Some(v) => Hits::read(v.bytes()?),
        None => Ok(Hits::empty()),
    }
}

/// A finite float in the shortest text that reads back the same.
fn float_text(d: &mut [u8; 32], x: f32) -> &[u8] {
    use std::io::Write;
    let mut c = std::io::Cursor::new(&mut d[..]);
    let _ = write!(c, "{x:?}");
    let n = c.position() as usize;
    d.get(..n).unwrap_or_default()
}

/// `text` as base64, into `out`.
fn b64(out: &mut String, text: &str) {
    out.clear();
    dbio_core::base64::encode(text.as_bytes(), out);
}

/// A `RoleEntity`, `UserEntity` and the like: a message with a name.
fn entity(b: &mut Vec<u8>, field: u32, name: &str) -> Result<()> {
    proto::message(b, field, |b| {
        proto::bytes(b, 1, name.as_bytes());
        Ok(())
    })
}

fn non_empty(s: &str) -> Result<()> {
    if s.is_empty() {
        return Err(Error::Usage("a collection name is needed"));
    }
    Ok(())
}

/// A JSON object's text, `{}` for none.
fn object(s: &str) -> Result<&[u8]> {
    if s.is_empty() {
        return Ok(b"{}");
    }
    if !json::valid(s.as_bytes()) || !s.trim_start().starts_with('{') {
        return Err(Error::Usage("parameters are a JSON object"));
    }
    Ok(s.as_bytes())
}

fn kv_num(b: &mut Vec<u8>, key: &str, n: u64) -> Result<()> {
    let mut d = [0; 20];
    proto::kv(b, 9, key, decimal(&mut d, n))
}

fn consistency(b: &mut Vec<u8>, level: Option<ConsistencyLevel>, field: u32, use_default: u32) {
    match level {
        Some(l) => proto::int(b, field, i64::from(l.0)),
        None => proto::boolean(b, use_default, true),
    }
}

impl<S: Connect + Nap> Core<S> {
    /// A client for `config`: connects and lists the collections, which
    /// checks the login.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.collections().await?;
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        let c = config;
        for s in [&c.host, &c.database, &c.user, &c.password, &c.token] {
            if !header_safe(s) {
                return Err(Error::Config("a line break in a setting"));
            }
        }
        let mut fixed = Vec::with_capacity(128);
        let authority =
            if c.host.contains(':') { format!("[{}]:{}", c.host, c.port) } else { format!("{}:{}", c.host, c.port) };
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_AUTHORITY, authority.as_bytes());
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_CONTENT_TYPE, b"application/grpc");
        hpack::literal(&mut fixed, b"te", b"trailers", false);
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_USER_AGENT, b"dbio-milvus");
        if c.compress {
            hpack::literal(&mut fixed, b"grpc-encoding", b"gzip", false);
            hpack::literal(&mut fixed, b"grpc-accept-encoding", b"gzip", false);
        }
        let login = if !c.token.is_empty() {
            c.token.clone()
        } else if !c.user.is_empty() {
            format!("{}:{}", c.user, c.password)
        } else {
            String::new()
        };
        if !login.is_empty() {
            let mut auth = String::new();
            dbio_core::base64::encode(login.as_bytes(), &mut auth);
            hpack::literal(&mut fixed, b"authorization", auth.as_bytes(), true);
        }
        if !c.database.is_empty() {
            hpack::literal(&mut fixed, b"dbname", c.database.as_bytes(), false);
        }
        Ok(Core {
            config: config.clone(),
            io: None,
            spare: Bufs::default(),
            closed: false,
            fixed,
            req: Vec::with_capacity(1024),
            scratch: Vec::new(),
            text: String::new(),
            page: (0, 0),
            spans: Vec::new(),
        })
    }

    // ---- the connection ---------------------------------------------------------

    async fn open(&mut self) -> Result<()> {
        let c = &self.config;
        let mut stream = S::connect_tcp(&c.host, c.port, c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, &c.host, stream).await?;
        }
        stream.set_timeout(Some(c.read_timeout))?;
        let mut io = H2::new(stream, std::mem::take(&mut self.spare), &self.fixed, c.tls != Tls::Off, c.compress);
        if let Err(e) = io.handshake().await {
            self.spare = io.close();
            return Err(e);
        }
        self.io = Some(io);
        Ok(())
    }

    /// Closes the connection; the next call opens another.
    fn drop_io(&mut self) {
        if let Some(io) = self.io.take() {
            self.spare = io.close();
        }
    }

    fn ready(&mut self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.io.as_ref().is_some_and(|io| !io.usable()) {
            // A future was dropped mid-call, or the server is going away.
            self.drop_io();
        }
        self.req.clear();
        Ok(())
    }

    /// The request's `db_name`, at field 2 in most requests.
    fn db(&mut self) {
        if !self.config.database.is_empty() {
            proto::bytes(&mut self.req, 2, self.config.database.as_bytes());
        }
    }

    /// Calls `path` with the request in `req`; returns the response
    /// message. A call the server did not process, or one that only reads on a
    /// kept-alive connection the server closed while idle, is sent once
    /// more on another connection: see [`dbio_core::kept`].
    async fn call(&mut self, path: &[u8]) -> Result<&[u8]> {
        let safe = grpc_reads(path);
        let mut retry = true;
        loop {
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, req, config, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            if !safe && !fresh && !io.open_still() {
                self.drop_io();
                continue;
            }
            let served = io.served;
            match io.call(path, req, config.max_response).await {
                Ok(page) => {
                    self.page = page;
                    break;
                }
                Err(e @ Error::Db(_)) => {
                    if !io.usable() {
                        self.drop_io();
                    }
                    return Err(e);
                }
                Err(e) => {
                    let again = io.refused
                        || (safe && !fresh && served > 0 && io.got == 0 && matches!(&e, Error::Io(e) if hung_up(e)));
                    self.drop_io();
                    if again && retry {
                        retry = false;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Ok(self.io.as_ref().map(|io| io.slice(self.page)).unwrap_or_default())
    }

    /// Makes several calls with all of them in flight at once: those of
    /// `calls`, or with `path`, those whose requests lie in `req` at
    /// `spans`. `each` is given every call's index and response message,
    /// in order. Sent again on another connection only when they all
    /// only read and the server closed a kept-alive connection before it
    /// answered any of them.
    async fn call_many(
        &mut self,
        path: Option<&[u8]>,
        calls: &[(&str, &[u8])],
        each: &mut dyn FnMut(usize, Result<&[u8]>),
    ) -> Result<()> {
        let safe = match path {
            Some(p) => grpc_reads(p),
            None => calls.iter().all(|(p, _)| grpc_reads(p.as_bytes())),
        };
        let mut retry = true;
        loop {
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, req, spans, config, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            if !safe && !fresh && !io.open_still() {
                self.drop_io();
                continue;
            }
            let served = io.served;
            let r = match path {
                Some(path) => io.calls(&Same { path, req, spans }, config.max_response, each).await,
                None => io.calls(calls, config.max_response, each).await,
            };
            match r {
                Ok(()) => {
                    if !io.usable() {
                        self.drop_io();
                    }
                    return Ok(());
                }
                Err(e) => {
                    let again = safe
                        && !fresh
                        && served > 0
                        && io.served == served
                        && io.got == 0
                        && matches!(&e, Error::Io(e) if hung_up(e));
                    self.drop_io();
                    if again && retry {
                        retry = false;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// A call whose response holds a status at field 1.
    /// The response of the last call.
    pub(crate) fn page(&self) -> &[u8] {
        self.io.as_ref().map(|io| io.slice(self.page)).unwrap_or_default()
    }

    async fn checked(&mut self, path: &[u8]) -> Result<&[u8]> {
        let b = self.call(path).await?;
        status_in(b)?;
        Ok(b)
    }

    /// A call whose response is a status.
    async fn done(&mut self, path: &[u8]) -> Result<()> {
        status(self.call(path).await?)
    }

    // ---- calls ------------------------------------------------------------------

    pub(crate) async fn version(&mut self) -> Result<&str> {
        self.ready()?;
        let b = self.checked(method!("GetVersion")).await?;
        match Fields::new(b).find(2)? {
            Some(v) => v.str(),
            None => Ok(""),
        }
    }

    /// Any call: `method` such as `/milvus.proto.milvus.MilvusService/GetMetrics`,
    /// `request` the encoded request message; returns the encoded response
    /// message.
    pub(crate) async fn invoke(&mut self, method: &str, request: &[u8]) -> Result<&[u8]> {
        if !method_ok(method) {
            return Err(Error::Usage("a method is /package.Service/Method"));
        }
        self.ready()?;
        self.req.extend_from_slice(request);
        self.call(method.as_bytes()).await
    }

    /// Several calls of any methods in flight at once.
    pub(crate) async fn invoke_many(
        &mut self,
        calls: &[(&str, &[u8])],
        each: &mut dyn FnMut(usize, Result<&[u8]>),
    ) -> Result<()> {
        if !calls.iter().all(|(m, _)| method_ok(m)) {
            return Err(Error::Usage("a method is /package.Service/Method"));
        }
        self.ready()?;
        self.call_many(None, calls, each).await
    }

    fn collection_req(&mut self, name: &str) {
        self.db();
        proto::bytes(&mut self.req, 3, name.as_bytes());
    }

    pub(crate) async fn create_collection(&mut self, schema: &Schema<'_>, opts: &CollectionOptions<'_>) -> Result<()> {
        self.ready()?;
        self.collection_req(schema.name);
        let r = &mut self.req;
        proto::message(r, 4, |b| schema.write(b))?;
        if opts.shards > 0 {
            proto::uint(r, 5, u64::from(opts.shards));
        }
        proto::int(r, 6, i64::from(opts.consistency.0));
        for (k, v) in opts.properties {
            proto::kv(r, 7, k, v.as_bytes())?;
        }
        self.done(method!("CreateCollection")).await
    }

    pub(crate) async fn drop_collection(&mut self, name: &str) -> Result<()> {
        self.ready()?;
        self.collection_req(name);
        self.done(method!("DropCollection")).await
    }

    async fn boolean(&mut self, path: &[u8]) -> Result<bool> {
        let b = self.checked(path).await?;
        match Fields::new(b).find(2)? {
            Some(v) => v.boolean(),
            None => Ok(false),
        }
    }

    pub(crate) async fn has_collection(&mut self, name: &str) -> Result<bool> {
        self.ready()?;
        self.collection_req(name);
        self.boolean(method!("HasCollection")).await
    }

    pub(crate) async fn collections(&mut self) -> Result<Names<'_>> {
        self.ready()?;
        self.db();
        let b = self.checked(method!("ShowCollections")).await?;
        Ok(Names { fields: Fields::new(b), field: 2 })
    }

    pub(crate) async fn describe_collection<'a>(&'a mut self, name: &'a str) -> Result<CollectionInfo<'a>> {
        self.ready()?;
        self.collection_req(name);
        let b = self.checked(method!("DescribeCollection")).await?;
        CollectionInfo::read(b, name)
    }

    pub(crate) async fn create_index(&mut self, collection: &str, field: &str, index: &Index<'_>) -> Result<()> {
        let params = object(index.params)?;
        self.ready()?;
        self.collection_req(collection);
        let r = &mut self.req;
        proto::bytes(r, 4, field.as_bytes());
        if !index.index_type.is_empty() {
            proto::kv(r, 5, "index_type", index.index_type.as_bytes())?;
        }
        if !index.metric.is_empty() {
            proto::kv(r, 5, "metric_type", index.metric.as_bytes())?;
        }
        proto::kv(r, 5, "params", params)?;
        if !index.name.is_empty() {
            proto::bytes(r, 6, index.name.as_bytes());
        }
        self.done(method!("CreateIndex")).await
    }

    pub(crate) async fn describe_indexes(&mut self, collection: &str, field: &str) -> Result<Indexes<'_>> {
        self.ready()?;
        self.collection_req(collection);
        if !field.is_empty() {
            proto::bytes(&mut self.req, 4, field.as_bytes());
        }
        let b = self.checked(method!("DescribeIndex")).await?;
        Ok(Indexes { fields: Fields::new(b) })
    }

    pub(crate) async fn drop_index(&mut self, collection: &str, field: &str, name: &str) -> Result<()> {
        self.ready()?;
        self.collection_req(collection);
        proto::bytes(&mut self.req, 4, field.as_bytes());
        if !name.is_empty() {
            proto::bytes(&mut self.req, 5, name.as_bytes());
        }
        self.done(method!("DropIndex")).await
    }

    pub(crate) async fn load_state(&mut self, collection: &str) -> Result<LoadState> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, collection.as_bytes());
        if !self.config.database.is_empty() {
            proto::bytes(&mut self.req, 4, self.config.database.as_bytes());
        }
        let b = self.checked(method!("GetLoadState")).await?;
        LoadState::from_i64(Fields::new(b).find(2)?.map_or(Ok(0), |v| v.i64())?)
    }

    pub(crate) async fn load_collection(&mut self, collection: &str, replicas: u32, groups: &[&str]) -> Result<()> {
        self.ready()?;
        self.collection_req(collection);
        if replicas > 0 {
            proto::uint(&mut self.req, 4, u64::from(replicas));
        }
        for g in groups {
            proto::bytes(&mut self.req, 5, g.as_bytes());
        }
        self.done(method!("LoadCollection")).await?;
        let deadline = Instant::now() + self.config.load_timeout;
        let mut delay = Duration::from_millis(20);
        loop {
            match self.load_state(collection).await? {
                LoadState::Loaded => return Ok(()),
                LoadState::NotExist => {
                    return Err(Error::Db(Box::new(DbError {
                        code: 100,
                        reason: "the collection does not exist".into(),
                        ..Default::default()
                    })));
                }
                LoadState::Loading | LoadState::NotLoaded => {}
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "the collection did not load within the load timeout",
                )));
            }
            S::nap(delay.min(deadline - now)).await;
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    // ---- resource groups --------------------------------------------------------

    pub(crate) async fn create_resource_group(&mut self, name: &str, c: &ResourceGroupConfig<'_>) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, name.as_bytes());
        c.write(&mut self.req, 3)?;
        self.done(method!("CreateResourceGroup")).await
    }

    pub(crate) async fn update_resource_group(&mut self, name: &str, c: &ResourceGroupConfig<'_>) -> Result<()> {
        self.ready()?;
        proto::message(&mut self.req, 2, |b| {
            proto::bytes(b, 1, name.as_bytes());
            c.write(b, 2)
        })?;
        self.done(method!("UpdateResourceGroups")).await
    }

    pub(crate) async fn drop_resource_group(&mut self, name: &str) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, name.as_bytes());
        self.done(method!("DropResourceGroup")).await
    }

    pub(crate) async fn resource_groups(&mut self) -> Result<Names<'_>> {
        self.ready()?;
        let b = self.checked(method!("ListResourceGroups")).await?;
        Ok(Names { fields: Fields::new(b), field: 2 })
    }

    pub(crate) async fn resource_group(&mut self, name: &str) -> Result<ResourceGroup<'_>> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, name.as_bytes());
        ResourceGroup::read(self.checked(method!("DescribeResourceGroup")).await?)
    }

    pub(crate) async fn transfer_node(&mut self, from: &str, to: &str, nodes: u32) -> Result<()> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 2, from.as_bytes());
        proto::bytes(r, 3, to.as_bytes());
        proto::uint(r, 4, u64::from(nodes));
        self.done(method!("TransferNode")).await
    }

    pub(crate) async fn transfer_replica(&mut self, from: &str, to: &str, collection: &str, n: u32) -> Result<()> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 2, from.as_bytes());
        proto::bytes(r, 3, to.as_bytes());
        proto::bytes(r, 4, collection.as_bytes());
        proto::uint(r, 5, u64::from(n));
        if !self.config.database.is_empty() {
            proto::bytes(&mut self.req, 6, self.config.database.as_bytes());
        }
        self.done(method!("TransferReplica")).await
    }

    pub(crate) async fn release_collection(&mut self, collection: &str) -> Result<()> {
        self.ready()?;
        self.collection_req(collection);
        self.done(method!("ReleaseCollection")).await
    }

    pub(crate) async fn flush(&mut self, collections: &[&str]) -> Result<()> {
        self.ready()?;
        self.db();
        for c in collections {
            proto::bytes(&mut self.req, 3, c.as_bytes());
        }
        self.checked(method!("Flush")).await?;
        Ok(())
    }

    pub(crate) async fn import(&mut self, i: &Import<'_>) -> Result<i64> {
        self.ready()?;
        i.write(&mut self.req, &self.config.database)?;
        let b = self.checked(method!("Import")).await?;
        crate::import::job_id(b)
    }

    pub(crate) async fn import_job(&mut self, job: i64) -> Result<ImportJob<'_>> {
        self.ready()?;
        proto::int(&mut self.req, 1, job);
        let mut j = ImportJob::read(self.checked(method!("GetImportState")).await?)?;
        // Milvus 2.4 and newer leave the id out.
        if j.id == 0 {
            j.id = job;
        }
        Ok(j)
    }

    pub(crate) async fn import_jobs(&mut self, collection: &str, limit: u32) -> Result<ImportJobs<'_>> {
        self.ready()?;
        if !collection.is_empty() {
            proto::bytes(&mut self.req, 1, collection.as_bytes());
        }
        if limit > 0 {
            proto::uint(&mut self.req, 2, u64::from(limit));
        }
        if !self.config.database.is_empty() {
            proto::bytes(&mut self.req, 3, self.config.database.as_bytes());
        }
        let b = self.checked(method!("ListImportTasks")).await?;
        Ok(ImportJobs { fields: Fields::new(b) })
    }

    /// Waits for import `job` to finish, looking at it with a growing
    /// pause, for at most `timeout`: its rows once it completes.
    pub(crate) async fn wait_import(&mut self, job: i64, timeout: Duration) -> Result<i64> {
        let deadline = Instant::now() + timeout;
        let mut delay = Duration::from_millis(50);
        loop {
            let j = self.import_job(job).await?;
            if j.status.is_failed() {
                let reason = j.reason()?.unwrap_or("the import failed");
                return Err(Error::Db(Box::new(DbError { code: 2100, reason: reason.into(), ..Default::default() })));
            }
            if j.status == ImportStatus::Completed {
                return Ok(j.rows);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "the import did not finish within its timeout",
                )));
            }
            S::nap(delay.min(deadline - now)).await;
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    fn partition_req(&mut self, collection: &str, partition: &str) {
        self.collection_req(collection);
        proto::bytes(&mut self.req, 4, partition.as_bytes());
    }

    pub(crate) async fn create_partition(&mut self, collection: &str, partition: &str) -> Result<()> {
        self.ready()?;
        self.partition_req(collection, partition);
        self.done(method!("CreatePartition")).await
    }

    pub(crate) async fn drop_partition(&mut self, collection: &str, partition: &str) -> Result<()> {
        self.ready()?;
        self.partition_req(collection, partition);
        self.done(method!("DropPartition")).await
    }

    pub(crate) async fn has_partition(&mut self, collection: &str, partition: &str) -> Result<bool> {
        self.ready()?;
        self.partition_req(collection, partition);
        self.boolean(method!("HasPartition")).await
    }

    pub(crate) async fn create_database(&mut self, name: &str) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, name.as_bytes());
        self.done(method!("CreateDatabase")).await
    }

    pub(crate) async fn drop_database(&mut self, name: &str) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, name.as_bytes());
        self.done(method!("DropDatabase")).await
    }

    pub(crate) async fn databases(&mut self) -> Result<Names<'_>> {
        self.ready()?;
        let b = self.checked(method!("ListDatabases")).await?;
        Ok(Names { fields: Fields::new(b), field: 2 })
    }

    /// Appends a write's request to `req`.
    fn write_mutation(&mut self, collection: &str, partition: &str, columns: &[Column<'_>]) -> Result<()> {
        if columns.is_empty() {
            return Err(Error::Usage("a write needs columns"));
        }
        let mut rows = None;
        for c in columns.iter().filter(|c| !c.dynamic) {
            let n = c.rows()?;
            if rows.is_some_and(|r| r != n) {
                return Err(Error::Usage("the columns differ in number of rows"));
            }
            rows = Some(n);
        }
        let rows = match rows {
            Some(r) => r,
            None => columns.first().map_or(Ok(0), Column::rows)?,
        };
        self.collection_req(collection);
        let Core { req, scratch, .. } = self;
        if !partition.is_empty() {
            proto::bytes(req, 4, partition.as_bytes());
        }
        for c in columns {
            c.write(req, 5, scratch)?;
        }
        proto::uint(req, 7, rows as u64);
        Ok(())
    }

    async fn mutate(
        &mut self,
        path: &[u8],
        collection: &str,
        partition: &str,
        columns: &[Column<'_>],
    ) -> Result<Mutation<'_>> {
        self.ready()?;
        self.write_mutation(collection, partition, columns)?;
        Mutation::read(self.checked(path).await?)
    }

    /// Writes each of `batches` in a call of its own, all in flight at
    /// once.
    pub(crate) async fn mutate_many(
        &mut self,
        upsert: bool,
        collection: &str,
        partition: &str,
        batches: &[&[Column<'_>]],
        each: &mut dyn FnMut(usize, Result<Mutation<'_>>),
    ) -> Result<()> {
        self.ready()?;
        self.spans.clear();
        for columns in batches {
            let s = self.req.len();
            self.write_mutation(collection, partition, columns)?;
            self.spans.push((s, self.req.len()));
        }
        let path = if upsert { method!("Upsert") } else { method!("Insert") };
        self.call_many(Some(path), &[], &mut |i, r| {
            each(i, r.and_then(|b| status_in(b).and_then(|()| Mutation::read(b))))
        })
        .await
    }

    pub(crate) async fn insert(
        &mut self,
        collection: &str,
        partition: &str,
        columns: &[Column<'_>],
    ) -> Result<Mutation<'_>> {
        self.mutate(method!("Insert"), collection, partition, columns).await
    }

    pub(crate) async fn upsert(
        &mut self,
        collection: &str,
        partition: &str,
        columns: &[Column<'_>],
    ) -> Result<Mutation<'_>> {
        self.mutate(method!("Upsert"), collection, partition, columns).await
    }

    pub(crate) async fn delete(&mut self, collection: &str, partition: &str, expr: &str) -> Result<i64> {
        if expr.is_empty() {
            return Err(Error::Usage("a delete needs an expression"));
        }
        self.ready()?;
        self.partition_req_opt(collection, partition);
        proto::bytes(&mut self.req, 5, expr.as_bytes());
        let b = self.checked(method!("Delete")).await?;
        Fields::new(b).find(7)?.map_or(Ok(0), |v| v.i64())
    }

    fn partition_req_opt(&mut self, collection: &str, partition: &str) {
        self.collection_req(collection);
        if !partition.is_empty() {
            proto::bytes(&mut self.req, 4, partition.as_bytes());
        }
    }

    pub(crate) async fn query(&mut self, collection: &str, q: &Query<'_>) -> Result<Results<'_>> {
        self.ready()?;
        self.collection_req(collection);
        let r = &mut self.req;
        proto::bytes(r, 4, q.filter.as_bytes());
        for f in q.output_fields {
            proto::bytes(r, 5, f.as_bytes());
        }
        for p in q.partitions {
            proto::bytes(r, 6, p.as_bytes());
        }
        if q.limit > 0 {
            kv_num(r, "limit", q.limit)?;
        }
        if q.offset > 0 {
            kv_num(r, "offset", q.offset)?;
        }
        consistency(r, q.consistency, 11, 12);
        let b = self.checked(method!("Query")).await?;
        Results::read(b, 2)
    }

    pub(crate) async fn search(&mut self, collection: &str, s: &Search<'_>) -> Result<Hits<'_>> {
        check_search(s)?;
        self.ready()?;
        self.collection_req(collection);
        let Core { req: r, scratch, .. } = self;
        for p in s.partitions {
            proto::bytes(r, 4, p.as_bytes());
        }
        search_body(r, scratch, s, s.limit, |_| Ok(()))?;
        if s.offset > 0 {
            kv_num(r, "offset", s.offset)?;
        }
        if !s.group_by.is_empty() {
            proto::kv(r, 9, "group_by_field", s.group_by.as_bytes())?;
        }
        consistency(r, s.consistency, 14, 15);
        let b = self.checked(method!("Search")).await?;
        hits(b)
    }

    /// One page of a search iterator.
    pub(crate) async fn search_next(
        &mut self,
        collection: &str,
        s: &Search<'_>,
        it: &mut SearchIterator,
    ) -> Result<Option<Hits<'_>>> {
        if it.done {
            return Ok(None);
        }
        if s.vectors.len() + s.sparse.len() + s.bytes.len() != 1 {
            return Err(Error::Usage("a search iterator takes one query vector"));
        }
        if s.offset > 0 || !s.group_by.is_empty() {
            return Err(Error::Usage("a search iterator takes no offset and no grouping"));
        }
        let page = it.page();
        let mut probe = *s;
        probe.limit = page;
        check_search(&probe)?;
        self.ready()?;
        self.collection_req(collection);
        let Core { req: r, scratch, .. } = self;
        for p in s.partitions {
            proto::bytes(r, 4, p.as_bytes());
        }
        search_body(r, scratch, s, page, |r| {
            proto::kv(r, 9, "iterator", b"True")?;
            proto::kv(r, 9, "search_iter_v2", b"True")?;
            kv_num(r, "search_iter_batch_size", page)?;
            if !it.token.is_empty() {
                proto::kv(r, 9, "search_iter_id", it.token.as_bytes())?;
            }
            if let Some(bound) = it.bound {
                let mut d = [0; 32];
                proto::kv(r, 9, "search_iter_last_bound", float_text(&mut d, bound))?;
            }
            Ok(())
        })?;
        // Later pages read the snapshot the first one did, with no wait.
        if it.ts > 0 {
            proto::uint(r, 11, it.ts);
            proto::int(r, 14, CUSTOMIZED);
        } else {
            consistency(r, s.consistency, 14, 15);
        }
        let b = self.checked(method!("Search")).await?;
        let ts = match Fields::new(b).find(4)? {
            Some(v) => v.u64()?,
            None => 0,
        };
        let h = hits(b)?;
        let Some((token, bound)) = h.iterator() else {
            return Err(Error::Protocol("a server without search iterators (Milvus 2.5.8 or later)"));
        };
        it.advance(h.len() as u64, token, bound, ts);
        if h.is_empty() {
            return Ok(None);
        }
        Ok(Some(h))
    }

    /// One page of a query iterator.
    pub(crate) async fn query_next(
        &mut self,
        collection: &str,
        q: &Query<'_>,
        it: &mut QueryIterator,
    ) -> Result<Option<Results<'_>>> {
        if it.done {
            return Ok(None);
        }
        if q.offset > 0 {
            return Err(Error::Usage("a query iterator takes no offset"));
        }
        let page = it.page();
        it.write_expr(q.filter);
        self.ready()?;
        self.collection_req(collection);
        let r = &mut self.req;
        proto::bytes(r, 4, it.expr.as_bytes());
        for f in q.output_fields {
            proto::bytes(r, 5, f.as_bytes());
        }
        if !q.output_fields.is_empty() && !q.output_fields.contains(&it.pk.as_str()) && !q.output_fields.contains(&"*")
        {
            proto::bytes(r, 5, it.pk.as_bytes());
        }
        for p in q.partitions {
            proto::bytes(r, 6, p.as_bytes());
        }
        kv_num(r, "limit", page)?;
        proto::kv(r, 9, "iterator", b"True")?;
        proto::kv(r, 9, "reduce_stop_for_best", b"False")?;
        if it.ts > 0 {
            proto::uint(r, 8, it.ts);
            proto::int(r, 11, CUSTOMIZED);
        } else {
            consistency(r, q.consistency, 11, 12);
        }
        let b = self.checked(method!("Query")).await?;
        if it.ts == 0 {
            if let Some(v) = Fields::new(b).find(5)? {
                it.ts = v.u64()?;
            }
        }
        let res = Results::read(b, 2)?;
        let n = res.len();
        if n > 0 {
            let last = res.row(n - 1).value(&it.pk)?;
            it.set_last(last)?;
        }
        it.advance(n as u64, page);
        if n == 0 {
            return Ok(None);
        }
        Ok(Some(res))
    }

    /// A search over several vector fields at once, its hits reranked.
    pub(crate) async fn hybrid_search(&mut self, collection: &str, h: &HybridSearch<'_>) -> Result<Hits<'_>> {
        if h.limit == 0 {
            return Err(Error::Usage("a search needs a limit"));
        }
        if h.requests.is_empty() {
            return Err(Error::Usage("a hybrid search needs searches"));
        }
        if let Ranker::Weighted(w) = h.ranker {
            if w.len() != h.requests.len() {
                return Err(Error::Usage("a weight for each search"));
            }
            if w.iter().any(|x| !x.is_finite()) {
                return Err(Error::Usage("weights are finite numbers"));
            }
        }
        for s in h.requests {
            check_search(s)?;
            if s.vectors.len() + s.sparse.len() + s.bytes.len() != 1 {
                return Err(Error::Usage("each search of a hybrid search takes one query vector"));
            }
        }
        self.ready()?;
        self.collection_req(collection);
        let Core { req: r, scratch, config, text, .. } = self;
        for p in h.partitions {
            proto::bytes(r, 4, p.as_bytes());
        }
        for s in h.requests {
            proto::message(r, 5, |b| {
                if !config.database.is_empty() {
                    proto::bytes(b, 2, config.database.as_bytes());
                }
                proto::bytes(b, 3, collection.as_bytes());
                for p in s.partitions {
                    proto::bytes(b, 4, p.as_bytes());
                }
                search_body(b, scratch, s, s.limit, |_| Ok(()))
            })?;
        }
        text.clear();
        match h.ranker {
            Ranker::Rrf(k) => {
                proto::kv(r, 6, "strategy", b"rrf")?;
                let _ = write!(text, "{{\"k\":{k}}}");
            }
            Ranker::Weighted(w) => {
                proto::kv(r, 6, "strategy", b"weighted")?;
                text.push_str("{\"weights\":[");
                for (i, x) in w.iter().enumerate() {
                    if i > 0 {
                        text.push(',');
                    }
                    let _ = write!(text, "{x:?}");
                }
                text.push_str("]}");
            }
        }
        proto::kv(r, 6, "params", text.as_bytes())?;
        let mut d = [0; 20];
        proto::kv(r, 6, "limit", decimal(&mut d, h.limit))?;
        proto::kv(r, 6, "round_decimal", b"-1")?;
        if h.offset > 0 {
            proto::kv(r, 6, "offset", decimal(&mut d, h.offset))?;
        }
        for f in h.output_fields {
            proto::bytes(r, 10, f.as_bytes());
        }
        consistency(r, h.consistency, 11, 12);
        let b = self.checked(method!("HybridSearch")).await?;
        hits(b)
    }

    // ---- aliases ----------------------------------------------------------------

    pub(crate) async fn alias(&mut self, method: &[u8], collection: &str, alias: &str) -> Result<()> {
        self.ready()?;
        self.db();
        let r = &mut self.req;
        if collection.is_empty() {
            proto::bytes(r, 3, alias.as_bytes());
        } else {
            proto::bytes(r, 3, collection.as_bytes());
            proto::bytes(r, 4, alias.as_bytes());
        }
        self.done(method).await
    }

    pub(crate) async fn create_alias(&mut self, collection: &str, alias: &str) -> Result<()> {
        non_empty(collection)?;
        self.alias(method!("CreateAlias"), collection, alias).await
    }

    pub(crate) async fn alter_alias(&mut self, collection: &str, alias: &str) -> Result<()> {
        non_empty(collection)?;
        self.alias(method!("AlterAlias"), collection, alias).await
    }

    pub(crate) async fn drop_alias(&mut self, alias: &str) -> Result<()> {
        self.alias(method!("DropAlias"), "", alias).await
    }

    pub(crate) async fn describe_alias(&mut self, alias: &str) -> Result<&str> {
        self.ready()?;
        self.db();
        proto::bytes(&mut self.req, 3, alias.as_bytes());
        let b = self.checked(method!("DescribeAlias")).await?;
        match Fields::new(b).find(4)? {
            Some(v) => v.str(),
            None => Ok(""),
        }
    }

    pub(crate) async fn aliases(&mut self, collection: &str) -> Result<Names<'_>> {
        self.ready()?;
        self.db();
        if !collection.is_empty() {
            proto::bytes(&mut self.req, 3, collection.as_bytes());
        }
        let b = self.checked(method!("ListAliases")).await?;
        Ok(Names { fields: Fields::new(b), field: 4 })
    }

    // ---- users, roles and privileges ----------------------------------------------

    pub(crate) async fn create_user(&mut self, user: &str, password: &str) -> Result<()> {
        self.ready()?;
        let Core { req: r, text, .. } = self;
        proto::bytes(r, 2, user.as_bytes());
        b64(text, password);
        proto::bytes(r, 3, text.as_bytes());
        self.done(method!("CreateCredential")).await
    }

    pub(crate) async fn update_password(&mut self, user: &str, old: &str, new: &str) -> Result<()> {
        self.ready()?;
        let Core { req: r, text, .. } = self;
        proto::bytes(r, 2, user.as_bytes());
        b64(text, old);
        proto::bytes(r, 3, text.as_bytes());
        b64(text, new);
        proto::bytes(r, 4, text.as_bytes());
        self.done(method!("UpdateCredential")).await
    }

    pub(crate) async fn drop_user(&mut self, user: &str) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, user.as_bytes());
        self.done(method!("DeleteCredential")).await
    }

    pub(crate) async fn users(&mut self) -> Result<Names<'_>> {
        self.ready()?;
        let b = self.checked(method!("ListCredUsers")).await?;
        Ok(Names { fields: Fields::new(b), field: 2 })
    }

    pub(crate) async fn create_role(&mut self, role: &str) -> Result<()> {
        self.ready()?;
        entity(&mut self.req, 2, role)?;
        self.done(method!("CreateRole")).await
    }

    pub(crate) async fn drop_role(&mut self, role: &str, force: bool) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 2, role.as_bytes());
        if force {
            proto::boolean(&mut self.req, 3, true);
        }
        self.done(method!("DropRole")).await
    }

    pub(crate) async fn user_role(&mut self, user: &str, role: &str, remove: bool) -> Result<()> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 2, user.as_bytes());
        proto::bytes(r, 3, role.as_bytes());
        if remove {
            proto::uint(r, 4, 1);
        }
        self.done(method!("OperateUserRole")).await
    }

    /// `SelectRole` (users of roles) or `SelectUser` (roles of users).
    pub(crate) async fn members(&mut self, of_user: bool, name: &str) -> Result<Members<'_>> {
        self.ready()?;
        let r = &mut self.req;
        if !name.is_empty() {
            entity(r, 2, name)?;
        }
        proto::boolean(r, 3, true);
        let b = if of_user {
            self.checked(method!("SelectUser")).await?
        } else {
            self.checked(method!("SelectRole")).await?
        };
        Ok(Members::new(b))
    }

    pub(crate) async fn privilege(&mut self, g: &Grant<'_>, revoke: bool) -> Result<()> {
        if g.role.is_empty() || g.object.is_empty() || g.privilege.is_empty() {
            return Err(Error::Usage("a grant names a role, an object type and a privilege"));
        }
        self.ready()?;
        let r = &mut self.req;
        proto::message(r, 2, |b| g.write(b))?;
        if revoke {
            proto::uint(r, 3, 1);
        }
        self.done(method!("OperatePrivilege")).await
    }

    pub(crate) async fn grants(&mut self, role: &str, object: &str, object_name: &str) -> Result<Grants<'_>> {
        self.ready()?;
        let g = Grant { role, object, object_name, ..Default::default() };
        proto::message(&mut self.req, 2, |b| g.write(b))?;
        let b = self.checked(method!("SelectGrant")).await?;
        Ok(Grants::new(b))
    }

    // ---- the client -------------------------------------------------------------

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        let dead = self.io.as_mut().is_some_and(|io| !io.idle_ok());
        if dead {
            self.drop_io();
        }
        !self.closed
    }

    pub(crate) fn close_now(&mut self) {
        self.closed = true;
        self.drop_io();
    }

    pub(crate) fn drop_close(&mut self) {
        self.close_now();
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
    sock.start_tls_alpn(&options, host, &[b"h2"]).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn methods() {
        assert!(method_ok("/milvus.proto.milvus.MilvusService/GetMetrics"));
        for bad in ["", "/a", "milvus.X/Y", "/a/b/c", "/a b/c", "/a/b\r\n"] {
            assert!(!method_ok(bad), "{bad}");
        }
    }

    #[test]
    fn statuses() {
        assert!(status(&[]).is_ok());
        let mut b = Vec::new();
        proto::uint(&mut b, 1, 4);
        proto::bytes(&mut b, 2, b"collection not found[collection=x]");
        proto::uint(&mut b, 3, 100);
        let e = status(&b).unwrap_err();
        assert!(e.is_not_found());
        assert_eq!(e.code(), Some(100));
        assert_eq!(e.to_string(), "milvus: collection not found[collection=x] (code 100)");
        let mut r = Vec::new();
        proto::bytes(&mut r, 1, &b);
        assert!(status_in(&r).is_err());
        assert!(object("[1]").is_err());
        assert_eq!(object("").unwrap(), b"{}");
    }
}
