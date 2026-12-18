//! The client core: Milvus's gRPC API, written once over any transport.
//!
//! A client keeps one HTTP/2 connection and makes one call at a time on
//! it. Each request is encoded into a buffer the client keeps; each
//! response message is read whole into the connection's buffer and parsed
//! where it lies, what the client returns borrowing it until the next call.

use crate::config::{Config, Tls};
use crate::data::{Column, Hits, Mutation, Results, SparseVector, write_sparse};
use crate::error::{DbError, Error, Result};
use crate::h2::{Bufs, H2};
use crate::hpack;
use crate::json;
use crate::proto::{self, Fields, decimal};
use crate::schema::{CollectionInfo, CollectionOptions, ConsistencyLevel, Index, Indexes, LoadState, Names, Schema};
use dbio_core::connect::Connect;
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
    /// The response message of the last call.
    page: (usize, usize),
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
            page: (0, 0),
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
        let mut io = H2::new(stream, std::mem::take(&mut self.spare), &self.fixed, c.tls != Tls::Off);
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
    /// message. A call the server did not process, or one on a kept-alive
    /// connection the server closed while idle, is sent once more on
    /// another connection.
    async fn call(&mut self, path: &[u8]) -> Result<&[u8]> {
        let mut retry = true;
        loop {
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, req, config, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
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
                    let again = io.refused || (!fresh && served > 0 && io.got == 0 && matches!(e, Error::Io(_)));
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

    /// A call whose response holds a status at field 1.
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
        Ok(Names { fields: Fields::new(b) })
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

    pub(crate) async fn load_collection(&mut self, collection: &str) -> Result<()> {
        self.ready()?;
        self.collection_req(collection);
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
        Ok(Names { fields: Fields::new(b) })
    }

    async fn mutate(
        &mut self,
        path: &[u8],
        collection: &str,
        partition: &str,
        columns: &[Column<'_>],
    ) -> Result<Mutation<'_>> {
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
        self.ready()?;
        self.collection_req(collection);
        let Core { req, scratch, .. } = self;
        if !partition.is_empty() {
            proto::bytes(req, 4, partition.as_bytes());
        }
        for c in columns {
            c.write(req, 5, scratch)?;
        }
        proto::uint(req, 7, rows as u64);
        Mutation::read(self.checked(path).await?)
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
        if s.limit == 0 {
            return Err(Error::Usage("a search needs a limit"));
        }
        let nq = s.vectors.len() + s.sparse.len();
        if nq == 0 || (!s.vectors.is_empty() && !s.sparse.is_empty()) {
            return Err(Error::Usage("a search needs dense or sparse query vectors"));
        }
        let params = object(s.params)?;
        self.ready()?;
        self.collection_req(collection);
        let Core { req: r, scratch, .. } = self;
        for p in s.partitions {
            proto::bytes(r, 4, p.as_bytes());
        }
        proto::bytes(r, 5, s.filter.as_bytes());
        proto::message(r, 6, |b| {
            proto::message(b, 1, |b| {
                proto::bytes(b, 1, b"$0");
                if s.sparse.is_empty() {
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
        kv_num(r, "topk", s.limit)?;
        if !s.metric.is_empty() {
            proto::kv(r, 9, "metric_type", s.metric.as_bytes())?;
        }
        proto::kv(r, 9, "params", params)?;
        proto::kv(r, 9, "round_decimal", b"-1")?;
        if s.offset > 0 {
            kv_num(r, "offset", s.offset)?;
        }
        if !s.group_by.is_empty() {
            proto::kv(r, 9, "group_by_field", s.group_by.as_bytes())?;
        }
        proto::int(r, 12, nq as i64);
        consistency(r, s.consistency, 14, 15);
        let b = self.checked(method!("Search")).await?;
        match Fields::new(b).find(2)? {
            Some(v) => Hits::read(v.bytes()?),
            None => Ok(Hits::empty()),
        }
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
