//! The client core: Qdrant's gRPC API, written once over any transport.
//!
//! A client keeps one HTTP/2 connection and makes one call at a time on
//! it, or several at once, each on a stream of its own. Each request is
//! encoded into a buffer the client keeps; each response message is read
//! whole into a buffer the connection keeps and parsed where it lies, what
//! the client returns borrowing it until the next call.

use crate::collection::{CollectionConfig, CollectionInfo, FieldType, Update};
use crate::config::{Config, Tls};
use crate::error::{Error, Result};
use crate::filter::{Filter, write_opt};
use crate::h2::{Bufs, H2, Same};
use crate::hpack;
use crate::point::{Batch, Point, PointId, Points, Search};
use crate::proto::{self, Fields};
use crate::query::{AliasChange, Aliases, Batches, Groups, Query, write_alias_changes};
use crate::shard::{self, ShardKey, ShardKeyOptions, ShardKeys, Snapshot, Snapshots};
use crate::value::{Value, sub, write_map};
use dbio_core::connect::Connect;
use dbio_core::kept::{grpc_reads, hung_up};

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
    /// The response message of the last call.
    page: (usize, usize),
    /// The ranges in `req` of the requests of several calls sent at once.
    spans: Vec<(usize, usize)>,
    /// The `ShardKeySelector` the point calls carry, encoded; empty for
    /// none.
    shards: Vec<u8>,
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

impl<S: Connect> Core<S> {
    /// A client for `config`: connects and asks the server for its
    /// version, which checks the API key.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.health().await?;
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        let c = config;
        if !header_safe(&c.api_key) || !header_safe(&c.host) {
            return Err(Error::Config("a line break in a setting"));
        }
        let mut fixed = Vec::with_capacity(128);
        let authority =
            if c.host.contains(':') { format!("[{}]:{}", c.host, c.port) } else { format!("{}:{}", c.host, c.port) };
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_AUTHORITY, authority.as_bytes());
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_CONTENT_TYPE, b"application/grpc");
        hpack::literal(&mut fixed, b"te", b"trailers", false);
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_USER_AGENT, b"dbio-qdrant");
        if c.compress {
            hpack::literal(&mut fixed, b"grpc-encoding", b"gzip", false);
            hpack::literal(&mut fixed, b"grpc-accept-encoding", b"gzip", false);
        }
        if !c.api_key.is_empty() {
            hpack::literal(&mut fixed, b"api-key", c.api_key.as_bytes(), true);
        }
        Ok(Core {
            config: config.clone(),
            io: None,
            spare: Bufs::default(),
            closed: false,
            fixed,
            req: Vec::with_capacity(1024),
            page: (0, 0),
            spans: Vec::new(),
            shards: Vec::new(),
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

    // ---- calls ------------------------------------------------------------------

    pub(crate) async fn health(&mut self) -> Result<&str> {
        self.ready()?;
        let b = self.call(b"/qdrant.Qdrant/HealthCheck").await?;
        match Fields::new(b).find(2)? {
            Some(v) => v.str(),
            None => Ok(""),
        }
    }

    /// Any call: `method` such as `/qdrant.Points/Recommend`, `request` the
    /// encoded request message; returns the encoded response message.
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

    pub(crate) async fn create_collection(&mut self, c: &CollectionConfig<'_>) -> Result<()> {
        self.ready()?;
        c.write(&mut self.req)?;
        self.call(b"/qdrant.Collections/Create").await?;
        Ok(())
    }

    pub(crate) async fn delete_collection(&mut self, name: &str) -> Result<()> {
        self.ready()?;
        proto::bytes(&mut self.req, 1, name.as_bytes());
        self.call(b"/qdrant.Collections/Delete").await?;
        Ok(())
    }

    pub(crate) async fn collection_exists(&mut self, name: &str) -> Result<bool> {
        self.ready()?;
        proto::bytes(&mut self.req, 1, name.as_bytes());
        let b = self.call(b"/qdrant.Collections/CollectionExists").await?;
        match Fields::new(sub(b, 1)?).find(1)? {
            Some(v) => v.boolean(),
            None => Ok(false),
        }
    }

    pub(crate) async fn collections(&mut self) -> Result<Names<'_>> {
        self.ready()?;
        let b = self.call(b"/qdrant.Collections/List").await?;
        Ok(Names { fields: Fields::new(b) })
    }

    pub(crate) async fn collection(&mut self, name: &str) -> Result<CollectionInfo> {
        self.ready()?;
        proto::bytes(&mut self.req, 1, name.as_bytes());
        let b = self.call(b"/qdrant.Collections/Get").await?;
        CollectionInfo::read(b)
    }

    pub(crate) async fn create_field_index(&mut self, collection: &str, field: &str, kind: FieldType) -> Result<()> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        proto::boolean(r, 2, true);
        proto::bytes(r, 3, field.as_bytes());
        proto::uint(r, 4, kind as u64);
        self.call(b"/qdrant.Points/CreateFieldIndex").await?;
        Ok(())
    }

    fn head(&mut self, collection: &str, wait: bool) {
        proto::bytes(&mut self.req, 1, collection.as_bytes());
        proto::boolean(&mut self.req, 2, wait);
    }

    pub(crate) async fn upsert(&mut self, collection: &str, points: &[Point<'_>], wait: bool) -> Result<Update> {
        self.ready()?;
        self.head(collection, wait);
        for p in points {
            proto::message(&mut self.req, 3, |b| p.write(b))?;
        }
        put_shards(&mut self.req, 5, &self.shards);
        Update::read(self.call(b"/qdrant.Points/Upsert").await?)
    }

    /// Upserts each of `batches` in a call of its own, all in flight at
    /// once.
    pub(crate) async fn upsert_many(
        &mut self,
        collection: &str,
        batches: &[&[Point<'_>]],
        wait: bool,
        each: &mut dyn FnMut(usize, Result<Update>),
    ) -> Result<()> {
        self.ready()?;
        self.spans.clear();
        for points in batches {
            let s = self.req.len();
            self.head(collection, wait);
            for p in *points {
                proto::message(&mut self.req, 3, |b| p.write(b))?;
            }
            put_shards(&mut self.req, 5, &self.shards);
            self.spans.push((s, self.req.len()));
        }
        self.call_many(Some(b"/qdrant.Points/Upsert"), &[], &mut |i, r| each(i, r.and_then(Update::read))).await
    }

    pub(crate) async fn upsert_batch(&mut self, collection: &str, batch: &mut Batch, wait: bool) -> Result<Update> {
        self.ready()?;
        self.head(collection, wait);
        self.req.extend_from_slice(&batch.body);
        put_shards(&mut self.req, 5, &self.shards);
        let u = Update::read(self.call(b"/qdrant.Points/Upsert").await?)?;
        batch.clear();
        Ok(u)
    }

    pub(crate) async fn get(
        &mut self,
        collection: &str,
        ids: &[PointId<'_>],
        with_vectors: bool,
    ) -> Result<Points<'_>> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        for id in ids {
            id.write(r, 2)?;
        }
        selector(r, 4, true)?;
        selector(r, 5, with_vectors)?;
        put_shards(r, 7, &self.shards);
        let b = self.call(b"/qdrant.Points/Get").await?;
        Ok(Points::new(b, 1, 4, 0))
    }

    pub(crate) async fn delete(&mut self, collection: &str, ids: &[PointId<'_>], wait: bool) -> Result<Update> {
        self.ready()?;
        self.head(collection, wait);
        proto::message(&mut self.req, 3, |b| ids_list(b, 1, ids))?;
        put_shards(&mut self.req, 5, &self.shards);
        Update::read(self.call(b"/qdrant.Points/Delete").await?)
    }

    pub(crate) async fn delete_where(&mut self, collection: &str, filter: &Filter<'_>, wait: bool) -> Result<Update> {
        self.ready()?;
        self.head(collection, wait);
        proto::message(&mut self.req, 3, |b| filter.write(b, 2))?;
        put_shards(&mut self.req, 5, &self.shards);
        Update::read(self.call(b"/qdrant.Points/Delete").await?)
    }

    pub(crate) async fn set_payload(
        &mut self,
        collection: &str,
        ids: &[PointId<'_>],
        payload: &[(&str, Value<'_>)],
        wait: bool,
    ) -> Result<Update> {
        self.ready()?;
        self.head(collection, wait);
        write_map(&mut self.req, 3, payload, 0)?;
        proto::message(&mut self.req, 5, |b| ids_list(b, 1, ids))?;
        put_shards(&mut self.req, 7, &self.shards);
        Update::read(self.call(b"/qdrant.Points/SetPayload").await?)
    }

    pub(crate) async fn set_payload_json(
        &mut self,
        collection: &str,
        ids: &[PointId<'_>],
        json: &str,
        wait: bool,
    ) -> Result<Update> {
        self.ready()?;
        self.head(collection, wait);
        crate::json::write_fields(&mut self.req, 3, json)?;
        proto::message(&mut self.req, 5, |b| ids_list(b, 1, ids))?;
        put_shards(&mut self.req, 7, &self.shards);
        Update::read(self.call(b"/qdrant.Points/SetPayload").await?)
    }

    pub(crate) async fn query(&mut self, collection: &str, q: &Query<'_>) -> Result<Points<'_>> {
        self.ready()?;
        q.write(&mut self.req, collection, None)?;
        put_shards(&mut self.req, 13, &self.shards);
        let b = self.call(b"/qdrant.Points/Query").await?;
        Ok(Points::new(b, 1, 6, 3))
    }

    /// A query whose filter is `given`, a filter's fields as written,
    /// and `ours`: two writings of a message merge, their conditions
    /// joined.
    pub(crate) async fn query_merged(
        &mut self,
        collection: &str,
        q: &Query<'_>,
        given: &[u8],
        ours: &Filter<'_>,
    ) -> Result<Points<'_>> {
        self.ready()?;
        q.write(&mut self.req, collection, None)?;
        proto::message(&mut self.req, 5, |b| {
            b.extend_from_slice(given);
            ours.write_fields(b, 0)
        })?;
        put_shards(&mut self.req, 13, &self.shards);
        let b = self.call(b"/qdrant.Points/Query").await?;
        Ok(Points::new(b, 1, 6, 3))
    }

    /// The response of the last call.
    pub(crate) fn page(&self) -> &[u8] {
        self.io.as_ref().map(|io| io.slice(self.page)).unwrap_or_default()
    }

    pub(crate) async fn query_batch(&mut self, collection: &str, qs: &[Query<'_>]) -> Result<Batches<'_>> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        let shards = &self.shards;
        for q in qs {
            proto::message(r, 2, |b| {
                q.write(b, collection, None)?;
                put_shards(b, 13, shards);
                Ok(())
            })?;
        }
        let b = self.call(b"/qdrant.Points/QueryBatch").await?;
        Ok(Batches::new(b))
    }

    pub(crate) async fn query_groups(
        &mut self,
        collection: &str,
        q: &Query<'_>,
        group_by: &str,
        group_size: u64,
    ) -> Result<Groups<'_>> {
        self.ready()?;
        q.write(&mut self.req, collection, Some((group_by, group_size)))?;
        put_shards(&mut self.req, 17, &self.shards);
        let b = self.call(b"/qdrant.Points/QueryGroups").await?;
        Groups::new(b)
    }

    pub(crate) async fn update_aliases(&mut self, changes: &[AliasChange<'_>]) -> Result<()> {
        self.ready()?;
        write_alias_changes(&mut self.req, changes)?;
        self.call(b"/qdrant.Collections/UpdateAliases").await?;
        Ok(())
    }

    pub(crate) async fn aliases(&mut self, collection: Option<&str>) -> Result<Aliases<'_>> {
        self.ready()?;
        let path: &[u8] = match collection {
            Some(c) => {
                proto::bytes(&mut self.req, 1, c.as_bytes());
                b"/qdrant.Collections/ListCollectionAliases"
            }
            None => b"/qdrant.Collections/ListAliases",
        };
        let b = self.call(path).await?;
        Ok(Aliases::new(b))
    }

    pub(crate) async fn search(&mut self, collection: &str, s: &Search<'_>) -> Result<Points<'_>> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        proto::floats(r, 2, s.vector);
        write_opt(r, 3, s.filter)?;
        proto::uint(r, 4, if s.limit == 0 { 10 } else { s.limit });
        selector(r, 6, s.with_payload)?;
        if s.hnsw_ef > 0 || s.exact {
            proto::message(r, 7, |b| {
                if s.hnsw_ef > 0 {
                    proto::uint(b, 1, s.hnsw_ef);
                }
                if s.exact {
                    proto::boolean(b, 2, true);
                }
                Ok(())
            })?;
        }
        if let Some(t) = s.score_threshold {
            proto::float(r, 8, t);
        }
        if s.offset > 0 {
            proto::uint(r, 9, s.offset);
        }
        if !s.vector_name.is_empty() {
            proto::bytes(r, 10, s.vector_name.as_bytes());
        }
        selector(r, 11, s.with_vectors)?;
        put_shards(r, 14, &self.shards);
        let b = self.call(b"/qdrant.Points/Search").await?;
        Ok(Points::new(b, 1, 6, 3))
    }

    pub(crate) async fn scroll(
        &mut self,
        collection: &str,
        filter: Option<&Filter<'_>>,
        offset: Option<PointId<'_>>,
        limit: u32,
        with_vectors: bool,
    ) -> Result<Points<'_>> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        write_opt(r, 2, filter)?;
        if let Some(id) = offset {
            id.write(r, 3)?;
        }
        if limit > 0 {
            proto::uint(r, 4, u64::from(limit));
        }
        selector(r, 6, true)?;
        selector(r, 7, with_vectors)?;
        put_shards(r, 9, &self.shards);
        let b = self.call(b"/qdrant.Points/Scroll").await?;
        let next = match Fields::new(b).find(1)? {
            Some(v) => Some(PointId::read(v.bytes()?)?),
            None => None,
        };
        Ok(Points::new(b, 2, 4, 0).with_next(next))
    }

    pub(crate) async fn count(&mut self, collection: &str, filter: Option<&Filter<'_>>, exact: bool) -> Result<u64> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        write_opt(r, 2, filter)?;
        proto::boolean(r, 3, exact);
        put_shards(r, 5, &self.shards);
        let b = self.call(b"/qdrant.Points/Count").await?;
        match Fields::new(sub(b, 1)?).find(1)? {
            Some(v) => v.u64(),
            None => Ok(0),
        }
    }

    // ---- shard keys and snapshots -----------------------------------------------

    pub(crate) fn set_shard_keys(&mut self, keys: &[ShardKey<'_>], fallback: Option<ShardKey<'_>>) -> Result<()> {
        let r = shard::selector(&mut self.shards, keys, fallback);
        if r.is_err() {
            self.shards.clear();
        }
        r
    }

    pub(crate) fn clear_shards(&mut self) {
        self.shards.clear();
    }

    pub(crate) async fn create_shard_key(
        &mut self,
        collection: &str,
        key: ShardKey<'_>,
        o: &ShardKeyOptions<'_>,
    ) -> Result<bool> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        proto::message(r, 2, |b| {
            key.write(b, 1)?;
            if o.shards > 0 {
                proto::uint(b, 2, u64::from(o.shards));
            }
            if o.replication_factor > 0 {
                proto::uint(b, 3, u64::from(o.replication_factor));
            }
            for &p in o.placement {
                proto::uint(b, 4, p);
            }
            Ok(())
        })?;
        let b = self.call(b"/qdrant.Collections/CreateShardKey").await?;
        Fields::new(b).find(1)?.map_or(Ok(false), |v| v.boolean())
    }

    pub(crate) async fn delete_shard_key(&mut self, collection: &str, key: ShardKey<'_>) -> Result<bool> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, collection.as_bytes());
        proto::message(r, 2, |b| key.write(b, 1))?;
        let b = self.call(b"/qdrant.Collections/DeleteShardKey").await?;
        Fields::new(b).find(1)?.map_or(Ok(false), |v| v.boolean())
    }

    pub(crate) async fn shard_keys(&mut self, collection: &str) -> Result<ShardKeys<'_>> {
        self.ready()?;
        proto::bytes(&mut self.req, 1, collection.as_bytes());
        let b = self.call(b"/qdrant.Collections/ListShardKeys").await?;
        Ok(ShardKeys::new(b))
    }

    /// Makes a snapshot of `collection`, or of the whole storage for
    /// `None`.
    pub(crate) async fn create_snapshot(&mut self, collection: Option<&str>) -> Result<Snapshot<'_>> {
        self.ready()?;
        let path: &[u8] = match collection {
            Some(c) => {
                proto::bytes(&mut self.req, 1, c.as_bytes());
                b"/qdrant.Snapshots/Create"
            }
            None => b"/qdrant.Snapshots/CreateFull",
        };
        Snapshot::created_in(self.call(path).await?)
    }

    pub(crate) async fn snapshots(&mut self, collection: Option<&str>) -> Result<Snapshots<'_>> {
        self.ready()?;
        let path: &[u8] = match collection {
            Some(c) => {
                proto::bytes(&mut self.req, 1, c.as_bytes());
                b"/qdrant.Snapshots/List"
            }
            None => b"/qdrant.Snapshots/ListFull",
        };
        Ok(Snapshots::new(self.call(path).await?))
    }

    pub(crate) async fn delete_snapshot(&mut self, collection: Option<&str>, name: &str) -> Result<()> {
        self.ready()?;
        let path: &[u8] = match collection {
            Some(c) => {
                proto::bytes(&mut self.req, 1, c.as_bytes());
                proto::bytes(&mut self.req, 2, name.as_bytes());
                b"/qdrant.Snapshots/Delete"
            }
            None => {
                proto::bytes(&mut self.req, 1, name.as_bytes());
                b"/qdrant.Snapshots/DeleteFull"
            }
        };
        self.call(path).await?;
        Ok(())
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

/// A `WithPayloadSelector` or `WithVectorsSelector`: on or off.
fn selector(b: &mut Vec<u8>, field: u32, on: bool) -> Result<()> {
    proto::message(b, field, |b| {
        proto::boolean(b, 1, on);
        Ok(())
    })
}

/// The shard key selector, if one is set, as field `field`.
fn put_shards(b: &mut Vec<u8>, field: u32, shards: &[u8]) {
    if !shards.is_empty() {
        proto::bytes(b, field, shards);
    }
}

/// A `PointsIdsList` as field `field`.
fn ids_list(b: &mut Vec<u8>, field: u32, ids: &[PointId<'_>]) -> Result<()> {
    proto::message(b, field, |b| {
        for id in ids {
            id.write(b, 1)?;
        }
        Ok(())
    })
}

/// The names of the collections, read where they lie.
#[derive(Debug)]
pub struct Names<'a> {
    fields: Fields<'a>,
}

impl<'a> Names<'a> {
    /// The next name.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&'a str>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 1 {
                return match Fields::new(v.bytes()?).find(1)? {
                    Some(name) => name.str().map(Some),
                    None => Ok(Some("")),
                };
            }
        }
        Ok(None)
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
        assert!(method_ok("/qdrant.Points/Recommend"));
        for bad in ["", "/a", "qdrant.Points/Search", "/a/b/c", "/a b/c", "/a/b\r\n"] {
            assert!(!method_ok(bad), "{bad}");
        }
    }
}
