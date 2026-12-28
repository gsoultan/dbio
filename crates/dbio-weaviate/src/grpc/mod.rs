//! Weaviate's gRPC API, `weaviate.v1.Weaviate`: searches, batches of
//! objects and deletes by filter, over one HTTP/2 connection to the gRPC
//! port, written once over any transport.
//!
//! The requests are protobuf, written into a buffer the client keeps;
//! each response is read whole into the connection's buffer and parsed
//! where it lies, what the client returns borrowing it until the next
//! call. Searches take the same [`NearVector`], [`NearObject`], [`Bm25`],
//! [`Hybrid`] and [`Where`] as the GraphQL API.

pub(crate) mod aggregate;
pub(crate) mod h2;
pub(crate) mod hpack;
pub(crate) mod proto;

use crate::config::{Config, Tls};
use crate::error::{Error, Result};
use crate::filter::{FilterValue, Op, Where};
use crate::search::{Bm25, Hybrid, NearObject, NearVector};
use dbio_core::connect::Connect;
use dbio_core::kept::{grpc_reads, hung_up};
use h2::{Bufs, H2};
use proto::Fields;
pub use proto::Floats;

/// How deeply filters, and objects in a hit, may nest.
const MAX_DEPTH: u32 = 32;

macro_rules! method {
    ($m:literal) => {
        concat!("/weaviate.v1.Weaviate/", $m).as_bytes()
    };
}

/// A client of the gRPC API: its connection, and the response it lends.
pub(crate) struct GrpcCore<S> {
    config: Config,
    io: Option<H2<S>>,
    spare: Bufs,
    closed: bool,
    /// The header fields every call sends after `:path`, encoded once.
    fixed: Vec<u8>,
    req: Vec<u8>,
    page: (usize, usize),
}

impl<S> std::fmt::Debug for GrpcCore<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcConn")
            .field("host", &self.config.host)
            .field("port", &self.config.grpc_port)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

fn header_safe(s: &str) -> bool {
    !s.bytes().any(|c| c == b'\r' || c == b'\n' || c == 0)
}

impl<S: Connect> GrpcCore<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let c = config;
        if !header_safe(&c.api_key)
            || !header_safe(&c.host)
            || c.headers.iter().any(|(n, v)| !header_safe(n) || !header_safe(v))
        {
            return Err(Error::Config("a line break in a setting"));
        }
        let mut fixed = Vec::with_capacity(256);
        let authority = if c.host.contains(':') {
            format!("[{}]:{}", c.host, c.grpc_port)
        } else {
            format!("{}:{}", c.host, c.grpc_port)
        };
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_AUTHORITY, authority.as_bytes());
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_CONTENT_TYPE, b"application/grpc");
        hpack::literal(&mut fixed, b"te", b"trailers", false);
        hpack::literal_indexed_name(&mut fixed, hpack::NAME_USER_AGENT, b"dbio-weaviate");
        if c.grpc_compress {
            hpack::literal(&mut fixed, b"grpc-encoding", b"gzip", false);
            hpack::literal(&mut fixed, b"grpc-accept-encoding", b"gzip", false);
        }
        if !c.api_key.is_empty() {
            let mut auth = String::with_capacity(7 + c.api_key.len());
            auth.push_str("Bearer ");
            auth.push_str(&c.api_key);
            hpack::literal(&mut fixed, b"authorization", auth.as_bytes(), true);
        }
        for (name, value) in &c.headers {
            // HTTP/2 header names are lower case.
            hpack::literal(&mut fixed, name.to_ascii_lowercase().as_bytes(), value.as_bytes(), true);
        }
        let mut core = GrpcCore {
            config: config.clone(),
            io: None,
            spare: Bufs::default(),
            closed: false,
            fixed,
            req: Vec::with_capacity(1024),
            page: (0, 0),
        };
        core.open().await?;
        Ok(core)
    }

    async fn open(&mut self) -> Result<()> {
        let c = &self.config;
        let mut stream = S::connect_tcp(&c.host, c.grpc_port, c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, &c.host, stream).await?;
        }
        stream.set_timeout(Some(c.read_timeout))?;
        let mut io = H2::new(stream, std::mem::take(&mut self.spare), &self.fixed, c.tls != Tls::Off, c.grpc_compress);
        if let Err(e) = io.handshake().await {
            self.spare = io.close();
            return Err(e);
        }
        self.io = Some(io);
        Ok(())
    }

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
            let GrpcCore { io, req, config, .. } = self;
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

    pub(crate) async fn search(&mut self, s: &GrpcSearch<'_>) -> Result<GrpcHits<'_>> {
        self.ready()?;
        s.write(&mut self.req)?;
        GrpcHits::new(self.call(method!("Search")).await?)
    }

    pub(crate) async fn batch(&mut self, batch: &mut GrpcBatch) -> Result<GrpcBatchReply<'_>> {
        self.ready()?;
        if batch.n == 0 {
            return Err(Error::Usage("an empty batch"));
        }
        self.req.extend_from_slice(&batch.body);
        let b = self.call(method!("BatchObjects")).await?;
        batch.clear();
        GrpcBatchReply::new(b)
    }

    pub(crate) async fn delete_many(&mut self, d: &DeleteMany<'_>) -> Result<Deleted> {
        self.ready()?;
        let r = &mut self.req;
        proto::bytes(r, 1, d.collection.as_bytes());
        write_filter(r, 2, d.filter, 0)?;
        if d.dry_run {
            proto::boolean(r, 4, true);
        }
        if !d.tenant.is_empty() {
            proto::bytes(r, 6, d.tenant.as_bytes());
        }
        let b = self.call(method!("BatchDelete")).await?;
        let mut out = Deleted::default();
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                2 => out.failed = v.i64()?,
                3 => out.matches = v.i64()?,
                4 => out.successful = v.i64()?,
                _ => {}
            }
        }
        Ok(out)
    }

    pub(crate) async fn aggregate(&mut self, a: &aggregate::GrpcAggregate<'_>) -> Result<aggregate::GrpcGroups<'_>> {
        self.ready()?;
        a.write(&mut self.req)?;
        aggregate::GrpcGroups::new(self.call(method!("Aggregate")).await?)
    }

    pub(crate) async fn batch_references(
        &mut self,
        refs: &[aggregate::GrpcReference<'_>],
    ) -> Result<GrpcBatchReply<'_>> {
        self.ready()?;
        aggregate::write_references(&mut self.req, refs)?;
        GrpcBatchReply::new(self.call(method!("BatchReferences")).await?)
    }

    pub(crate) async fn tenants(&mut self, collection: &str) -> Result<GrpcTenants<'_>> {
        self.ready()?;
        proto::bytes(&mut self.req, 1, collection.as_bytes());
        let b = self.call(method!("TenantsGet")).await?;
        Ok(GrpcTenants { fields: Fields::new(b) })
    }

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

// ---- searches ---------------------------------------------------------------------

/// A search over gRPC: what to find, and what of each hit to return.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcSearch<'a> {
    /// The collection (class).
    pub collection: &'a str,
    /// The tenant; empty for none.
    pub tenant: &'a str,
    /// At most one of these four.
    pub near_vector: Option<NearVector<'a>>,
    /// A search near an object.
    pub near_object: Option<NearObject<'a>>,
    /// A keyword search.
    pub bm25: Option<Bm25<'a>>,
    /// A hybrid search.
    pub hybrid: Option<Hybrid<'a>>,
    /// A filter.
    pub filter: Option<&'a Where<'a>>,
    /// The properties to return; empty for every one that is not a
    /// reference.
    pub properties: &'a [&'a str],
    /// Returns each hit's vector: [`GrpcHit::vector`].
    pub with_vector: bool,
    /// How many hits at most; 0 for Weaviate's limit.
    pub limit: u32,
    /// How many to skip.
    pub offset: u32,
    /// Cuts the hits at the `autocut`th jump in score; 0 for none.
    pub autocut: u32,
    /// The id to page after, with no search.
    pub after: &'a str,
    /// Sorts by these properties, each ascending or not, with no search.
    pub sort: &'a [(&'a str, bool)],
}

/// Writes `v` as a `Vectors` message: one fp32 vector, little-endian.
fn write_vector(b: &mut Vec<u8>, field: u32, name: &str, v: &[f32]) -> Result<()> {
    proto::message(b, field, |b| {
        if !name.is_empty() {
            proto::bytes(b, 1, name.as_bytes());
        }
        proto::floats(b, 3, v);
        proto::uint(b, 4, 1); // VECTOR_TYPE_SINGLE_FP32
        Ok(())
    })
}

fn write_targets(b: &mut Vec<u8>, field: u32, targets: &[&str]) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    proto::message(b, field, |b| {
        for t in targets {
            proto::bytes(b, 1, t.as_bytes());
        }
        Ok(())
    })
}

/// The name the query vector goes under: the one target, if one.
fn vector_name<'a>(targets: &[&'a str]) -> &'a str {
    match targets {
        [one] => one,
        _ => "",
    }
}

impl GrpcSearch<'_> {
    fn write(&self, r: &mut Vec<u8>) -> Result<()> {
        let kinds =
            [self.near_vector.is_some(), self.near_object.is_some(), self.bm25.is_some(), self.hybrid.is_some()];
        if kinds.iter().filter(|k| **k).count() > 1 {
            return Err(Error::Usage("a search takes one of near_vector, near_object, bm25 and hybrid"));
        }
        if self.collection.is_empty() {
            return Err(Error::Usage("a search needs its collection"));
        }
        proto::bytes(r, 1, self.collection.as_bytes());
        if !self.tenant.is_empty() {
            proto::bytes(r, 10, self.tenant.as_bytes());
        }
        proto::message(r, 20, |b| {
            if self.properties.is_empty() {
                proto::boolean(b, 11, true);
            }
            for p in self.properties {
                proto::bytes(b, 1, p.as_bytes());
            }
            Ok(())
        })?;
        let near = self.near_vector.is_some() || self.near_object.is_some();
        let scored = self.bm25.is_some() || self.hybrid.is_some();
        proto::message(r, 21, |b| {
            proto::boolean(b, 1, true);
            if self.with_vector {
                proto::boolean(b, 2, true);
            }
            if near {
                proto::boolean(b, 5, true);
            }
            if scored {
                proto::boolean(b, 7, true);
            }
            Ok(())
        })?;
        if self.limit > 0 {
            proto::uint(r, 30, u64::from(self.limit));
        }
        if self.offset > 0 {
            proto::uint(r, 31, u64::from(self.offset));
        }
        if self.autocut > 0 {
            proto::uint(r, 32, u64::from(self.autocut));
        }
        if !self.after.is_empty() {
            proto::bytes(r, 33, self.after.as_bytes());
        }
        for (prop, asc) in self.sort {
            proto::message(r, 34, |b| {
                proto::boolean(b, 1, *asc);
                proto::bytes(b, 2, prop.as_bytes());
                Ok(())
            })?;
        }
        if let Some(f) = self.filter {
            write_filter(r, 40, f, 0)?;
        }
        if let Some(h) = self.hybrid {
            write_hybrid(r, 41, &h)?;
        }
        if let Some(k) = self.bm25 {
            proto::message(r, 42, |b| {
                proto::bytes(b, 1, k.query.as_bytes());
                for p in k.properties {
                    proto::bytes(b, 2, p.as_bytes());
                }
                Ok(())
            })?;
        }
        if let Some(n) = self.near_vector {
            write_near_vector(r, 43, &n)?;
        }
        if let Some(n) = self.near_object {
            write_near_object(r, 44, &n)?;
        }
        // The reply as Weaviate 1.27 and newer write it.
        proto::boolean(r, 102, true);
        Ok(())
    }
}

/// Writes a `Hybrid` search as field `field`.
fn write_hybrid(r: &mut Vec<u8>, field: u32, h: &Hybrid<'_>) -> Result<()> {
    proto::message(r, field, |b| {
        proto::bytes(b, 1, h.query.as_bytes());
        for p in h.properties {
            proto::bytes(b, 2, p.as_bytes());
        }
        let alpha = h.alpha.unwrap_or(0.75) as f32;
        // `alpha` before Weaviate 1.36, `alpha_param` from it.
        proto::float(b, 4, alpha);
        proto::float(b, 12, alpha);
        proto::boolean(b, 13, true);
        match h.fusion_type {
            "" => {}
            "rankedFusion" => proto::uint(b, 5, 1),
            "relativeScoreFusion" => proto::uint(b, 5, 2),
            _ => return Err(Error::Usage("fusion_type is rankedFusion or relativeScoreFusion")),
        }
        write_targets(b, 10, h.target_vectors)?;
        if !h.vector.is_empty() {
            write_vector(b, 21, vector_name(h.target_vectors), h.vector)?;
        }
        Ok(())
    })
}

/// Writes a `NearVector` search as field `field`.
fn write_near_vector(r: &mut Vec<u8>, field: u32, n: &NearVector<'_>) -> Result<()> {
    if n.vector.is_empty() {
        return Err(Error::Usage("near_vector needs a vector"));
    }
    proto::message(r, field, |b| {
        if let Some(c) = n.certainty {
            proto::double(b, 2, c);
        }
        if let Some(d) = n.distance {
            proto::double(b, 3, d);
        }
        write_targets(b, 6, n.target_vectors)?;
        write_vector(b, 9, vector_name(n.target_vectors), n.vector)
    })
}

/// Writes a `NearObject` search as field `field`.
fn write_near_object(r: &mut Vec<u8>, field: u32, n: &NearObject<'_>) -> Result<()> {
    proto::message(r, field, |b| {
        proto::bytes(b, 1, n.id.as_bytes());
        if let Some(d) = n.distance {
            proto::double(b, 3, d);
        }
        write_targets(b, 5, n.target_vectors)
    })
}

/// Writes `w` as a `Filters` message.
fn write_filter(b: &mut Vec<u8>, field: u32, w: &Where<'_>, depth: u32) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(Error::Usage("filters nested too deeply"));
    }
    proto::message(b, field, |b| match *w {
        Where::And(ws) | Where::Or(ws) => {
            proto::uint(b, 1, if matches!(w, Where::And(_)) { 7 } else { 8 });
            for w in ws {
                write_filter(b, 3, w, depth + 1)?;
            }
            Ok(())
        }
        Where::Compare { op, path, value } => {
            let code = match op {
                Op::Equal => 1,
                Op::NotEqual => 2,
                Op::GreaterThan => 3,
                Op::GreaterThanEqual => 4,
                Op::LessThan => 5,
                Op::LessThanEqual => 6,
                Op::Like => 10,
                Op::IsNull => 11,
                Op::ContainsAny => 12,
                Op::ContainsAll => 13,
            };
            proto::uint(b, 1, code);
            match value {
                FilterValue::Text(s) | FilterValue::Date(s) => proto::bytes(b, 4, s.as_bytes()),
                FilterValue::Int(n) => proto::int(b, 5, n),
                FilterValue::Bool(v) => proto::boolean(b, 6, v),
                FilterValue::Number(x) => proto::double(b, 7, x),
                FilterValue::TextArray(v) => proto::message(b, 9, |b| {
                    for s in v {
                        proto::bytes(b, 1, s.as_bytes());
                    }
                    Ok(())
                })?,
                FilterValue::IntArray(v) => proto::message(b, 10, |b| {
                    proto::varints(b, 1, v.iter().map(|&n| n as u64));
                    Ok(())
                })?,
                FilterValue::BoolArray(v) => proto::message(b, 11, |b| {
                    proto::varints(b, 1, v.iter().map(|&x| u64::from(x)));
                    Ok(())
                })?,
                FilterValue::NumberArray(v) => proto::message(b, 12, |b| {
                    proto::doubles(b, 1, v);
                    Ok(())
                })?,
            }
            write_target(b, 20, path)
        }
    })
}

/// A filter's `FilterTarget`: a property, or `[reference, Class, ...]`
/// through references.
fn write_target(b: &mut Vec<u8>, field: u32, path: &[&str]) -> Result<()> {
    proto::message(b, field, |b| match path {
        [prop] => {
            proto::bytes(b, 1, prop.as_bytes());
            Ok(())
        }
        [on, _class, rest @ ..] if !rest.is_empty() => proto::message(b, 2, |b| {
            proto::bytes(b, 1, on.as_bytes());
            write_target(b, 2, rest)
        }),
        _ => Err(Error::Usage("a filter path is a property, or reference, Class, property")),
    })
}

/// The hits of a search, read where they lie.
#[derive(Debug)]
pub struct GrpcHits<'a> {
    fields: Fields<'a>,
    count: usize,
}

impl<'a> GrpcHits<'a> {
    fn new(b: &'a [u8]) -> Result<Self> {
        let mut count = 0;
        let mut f = Fields::new(b);
        while let Some((n, _)) = f.next()? {
            if n == 2 {
                count += 1;
            }
        }
        Ok(GrpcHits { fields: Fields::new(b), count })
    }

    /// How many hits there are.
    pub fn len(&self) -> usize {
        self.count
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// The next hit.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<GrpcHit<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 2 {
                return GrpcHit::read(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }
}

/// A hit: its id, scores, vector and properties.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcHit<'a> {
    /// The object's id.
    pub id: &'a str,
    /// Its distance from the query vector, for a vector search.
    pub distance: Option<f32>,
    /// Its score, for a keyword or hybrid search.
    pub score: Option<f32>,
    vector: &'a [u8],
    props: &'a [u8],
}

impl<'a> GrpcHit<'a> {
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut h = GrpcHit::default();
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => {
                    if let Some(p) = Fields::new(v.bytes()?).find(11)? {
                        h.props = p.bytes()?;
                    }
                }
                2 => h.metadata(v.bytes()?)?,
                _ => {}
            }
        }
        Ok(h)
    }

    fn metadata(&mut self, b: &'a [u8]) -> Result<()> {
        let (mut distance, mut score) = (None, None);
        let (mut has_distance, mut has_score) = (false, false);
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => self.id = v.str()?,
                7 => distance = Some(v.f32()?),
                8 => has_distance = v.boolean()?,
                11 => score = Some(v.f32()?),
                12 => has_score = v.boolean()?,
                19 => self.vector = v.bytes()?,
                23 if self.vector.is_empty() => {
                    if let Some(x) = Fields::new(v.bytes()?).find(3)? {
                        self.vector = x.bytes()?;
                    }
                }
                _ => {}
            }
        }
        self.distance = if has_distance { Some(distance.unwrap_or(0.0)) } else { None };
        self.score = if has_score { Some(score.unwrap_or(0.0)) } else { None };
        Floats::new(self.vector)?;
        Ok(())
    }

    /// The hit's vector, if asked for and there is one.
    pub fn vector(&self) -> Option<Floats<'a>> {
        if self.vector.is_empty() { None } else { Floats::new(self.vector).ok() }
    }

    /// The hit's properties.
    pub fn properties(&self) -> GrpcProps<'a> {
        GrpcProps { b: self.props }
    }

    /// The property `name` converted to `T`: `i64`, `f64`, `bool`, `&str`,
    /// [`GrpcValue`] or an `Option` of one. A property the hit does not
    /// have is [`Error::ColumnNotFound`].
    pub fn get<T: FromGrpc<'a>>(&self, name: &str) -> Result<T> {
        match self.properties().get(name)? {
            Some(v) => T::from_grpc(v),
            None => Err(Error::ColumnNotFound),
        }
    }
}

/// Properties, `weaviate.v1.Properties`, read where they lie.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct GrpcProps<'a> {
    b: &'a [u8],
}

impl<'a> GrpcProps<'a> {
    /// The value of the property `name`, if it is there.
    pub fn get(&self, name: &str) -> Result<Option<GrpcValue<'a>>> {
        let mut it = self.iter();
        while let Some((k, v)) = it.next()? {
            if k == name {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }

    /// The properties, in the order they came.
    pub fn iter(&self) -> GrpcPropsIter<'a> {
        GrpcPropsIter { fields: Fields::new(self.b) }
    }
}

/// The `(name, value)` pairs of [`GrpcProps`].
#[derive(Debug)]
pub struct GrpcPropsIter<'a> {
    fields: Fields<'a>,
}

impl<'a> GrpcPropsIter<'a> {
    /// The next pair.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&'a str, GrpcValue<'a>)>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 1 {
                continue;
            }
            let (mut key, mut value) = ("", GrpcValue::Null);
            let mut e = Fields::new(v.bytes()?);
            while let Some((k, v)) = e.next()? {
                match k {
                    1 => key = v.str()?,
                    2 => value = GrpcValue::read(v.bytes()?)?,
                    _ => {}
                }
            }
            return Ok(Some((key, value)));
        }
        Ok(None)
    }
}

/// A property's value, `weaviate.v1.Value`, read where it lies.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum GrpcValue<'a> {
    /// No value.
    Null,
    /// `boolean`.
    Bool(bool),
    /// `int`.
    Int(i64),
    /// `number`.
    Number(f64),
    /// `text`.
    Text(&'a str),
    /// `date`, as RFC 3339.
    Date(&'a str),
    /// `uuid`.
    Uuid(&'a str),
    /// `blob`, base64.
    Blob(&'a str),
    /// `geoCoordinates`.
    Geo {
        /// Its longitude.
        longitude: f32,
        /// Its latitude.
        latitude: f32,
    },
    /// `object`: its properties.
    Object(GrpcProps<'a>),
    /// An array.
    List(GrpcList<'a>),
    /// `phoneNumber` and any kind this client does not know: the encoded
    /// message.
    Other(&'a [u8]),
}

impl<'a> GrpcValue<'a> {
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut out = GrpcValue::Null;
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            out = match n {
                1 => GrpcValue::Number(v.f64()?),
                3 => GrpcValue::Bool(v.boolean()?),
                4 => GrpcValue::Object(GrpcProps { b: v.bytes()? }),
                5 => GrpcValue::List(GrpcList::read(v.bytes()?)?),
                6 => GrpcValue::Date(v.str()?),
                7 => GrpcValue::Uuid(v.str()?),
                8 => GrpcValue::Int(v.i64()?),
                9 => {
                    let (mut longitude, mut latitude) = (0.0, 0.0);
                    let mut g = Fields::new(v.bytes()?);
                    while let Some((k, x)) = g.next()? {
                        match k {
                            1 => longitude = x.f32()?,
                            2 => latitude = x.f32()?,
                            _ => {}
                        }
                    }
                    GrpcValue::Geo { longitude, latitude }
                }
                10 => GrpcValue::Blob(v.str()?),
                11 => GrpcValue::Other(v.bytes()?),
                12 => GrpcValue::Null,
                13 => GrpcValue::Text(v.str()?),
                _ => out,
            };
        }
        Ok(out)
    }

    /// The value's kind, for errors.
    pub fn kind(&self) -> &'static str {
        match self {
            GrpcValue::Null => "null",
            GrpcValue::Bool(_) => "boolean",
            GrpcValue::Int(_) => "int",
            GrpcValue::Number(_) => "number",
            GrpcValue::Text(_) => "text",
            GrpcValue::Date(_) => "date",
            GrpcValue::Uuid(_) => "uuid",
            GrpcValue::Blob(_) => "blob",
            GrpcValue::Geo { .. } => "geoCoordinates",
            GrpcValue::Object(_) => "object",
            GrpcValue::List(_) => "array",
            GrpcValue::Other(_) => "other",
        }
    }
}

/// An array property, read where it lies: ask for it as the kind it is.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GrpcList<'a> {
    kind: u32,
    b: &'a [u8],
}

impl<'a> GrpcList<'a> {
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut out = GrpcList { kind: 0, b: &[] };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            if (2..=8).contains(&n) {
                out = GrpcList { kind: n, b: v.bytes()? };
            }
        }
        // The packed kinds are whole numbers of 8-byte values.
        if matches!(out.kind, 2 | 7) {
            match Fields::new(out.b).find(1)? {
                Some(x) if x.bytes()?.len() % 8 != 0 => return Err(Error::Protocol("a packed array cut short")),
                _ => {}
            }
        }
        Ok(out)
    }

    fn packed(&self, kind: u32) -> Option<&'a [u8]> {
        if self.kind != kind {
            return None;
        }
        Fields::new(self.b).find(1).ok().flatten().and_then(|v| v.bytes().ok()).or(Some(&[]))
    }

    /// A `number[]`'s values.
    pub fn numbers(&self) -> Option<impl ExactSizeIterator<Item = f64> + 'a> {
        let b = self.packed(2)?;
        Some(b.chunks_exact(8).map(|c| c.first_chunk::<8>().map_or(0.0, |x| f64::from_le_bytes(*x))))
    }

    /// An `int[]`'s values.
    pub fn ints(&self) -> Option<impl ExactSizeIterator<Item = i64> + 'a> {
        let b = self.packed(7)?;
        Some(b.chunks_exact(8).map(|c| c.first_chunk::<8>().map_or(0, |x| i64::from_le_bytes(*x))))
    }

    /// A `text[]`'s values (`date[]` and `uuid[]` too).
    pub fn texts(&self) -> Option<GrpcStrs<'a>> {
        matches!(self.kind, 5 | 6 | 8).then(|| GrpcStrs { fields: Fields::new(self.b) })
    }

    /// A `boolean[]`'s values.
    pub fn bools(&self) -> Option<impl Iterator<Item = bool> + 'a> {
        let b = self.packed(3)?;
        Some(b.iter().map(|&x| x != 0))
    }

    /// An `object[]`'s objects.
    pub fn objects(&self) -> Option<GrpcObjects<'a>> {
        (self.kind == 4).then(|| GrpcObjects { fields: Fields::new(self.b) })
    }
}

/// The strings of a text array.
#[derive(Debug)]
pub struct GrpcStrs<'a> {
    fields: Fields<'a>,
}

impl<'a> GrpcStrs<'a> {
    /// The next string.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&'a str>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 1 {
                return v.str().map(Some);
            }
        }
        Ok(None)
    }
}

/// The objects of an object array.
#[derive(Debug)]
pub struct GrpcObjects<'a> {
    fields: Fields<'a>,
}

impl<'a> GrpcObjects<'a> {
    /// The next object's properties.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<GrpcProps<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 1 {
                return Ok(Some(GrpcProps { b: v.bytes()? }));
            }
        }
        Ok(None)
    }
}

/// A type a gRPC property converts to.
pub trait FromGrpc<'a>: Sized {
    /// Converts the value.
    fn from_grpc(v: GrpcValue<'a>) -> Result<Self>;
}

fn mismatch<T>(v: &GrpcValue<'_>, rust: &'static str) -> Result<T> {
    if *v == GrpcValue::Null {
        return Err(Error::conversion("null", rust, "the value is null; take an Option"));
    }
    Err(Error::conversion(v.kind(), rust, "the types do not match"))
}

impl<'a> FromGrpc<'a> for GrpcValue<'a> {
    fn from_grpc(v: GrpcValue<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromGrpc<'a>> FromGrpc<'a> for Option<T> {
    fn from_grpc(v: GrpcValue<'a>) -> Result<Self> {
        match v {
            GrpcValue::Null => Ok(None),
            v => T::from_grpc(v).map(Some),
        }
    }
}

impl FromGrpc<'_> for bool {
    fn from_grpc(v: GrpcValue<'_>) -> Result<Self> {
        match v {
            GrpcValue::Bool(b) => Ok(b),
            v => mismatch(&v, "bool"),
        }
    }
}

impl FromGrpc<'_> for i64 {
    fn from_grpc(v: GrpcValue<'_>) -> Result<Self> {
        match v {
            GrpcValue::Int(n) => Ok(n),
            GrpcValue::Number(x) if x.fract() == 0.0 && x.abs() < 9.0e15 => Ok(x as i64),
            v => mismatch(&v, "i64"),
        }
    }
}

impl FromGrpc<'_> for f64 {
    fn from_grpc(v: GrpcValue<'_>) -> Result<Self> {
        match v {
            GrpcValue::Number(x) => Ok(x),
            GrpcValue::Int(n) => Ok(n as f64),
            v => mismatch(&v, "f64"),
        }
    }
}

impl<'a> FromGrpc<'a> for &'a str {
    fn from_grpc(v: GrpcValue<'a>) -> Result<Self> {
        match v {
            GrpcValue::Text(s) | GrpcValue::Date(s) | GrpcValue::Uuid(s) | GrpcValue::Blob(s) => Ok(s),
            v => mismatch(&v, "&str"),
        }
    }
}

// ---- batches ----------------------------------------------------------------------

/// A property's value in a [`GrpcBatch`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Prop<'a> {
    /// No value.
    Null,
    /// `boolean`.
    Bool(bool),
    /// `int`.
    Int(i64),
    /// `number`.
    Number(f64),
    /// `text`, or a `date` (RFC 3339) or `uuid` as text.
    Text(&'a str),
    /// `text[]`.
    Texts(&'a [&'a str]),
    /// `int[]`.
    Ints(&'a [i64]),
    /// `number[]`.
    Numbers(&'a [f64]),
    /// `boolean[]`.
    Bools(&'a [bool]),
}

impl<'a> From<&'a str> for Prop<'a> {
    fn from(s: &'a str) -> Self {
        Prop::Text(s)
    }
}

impl From<i64> for Prop<'_> {
    fn from(n: i64) -> Self {
        Prop::Int(n)
    }
}

impl From<f64> for Prop<'_> {
    fn from(x: f64) -> Self {
        Prop::Number(x)
    }
}

impl From<bool> for Prop<'_> {
    fn from(b: bool) -> Self {
        Prop::Bool(b)
    }
}

/// An object to add to a [`GrpcBatch`].
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcObject<'a> {
    /// The collection (class).
    pub collection: &'a str,
    /// The object's id, a UUID: an existing id is replaced.
    pub id: &'a str,
    /// The tenant; empty for none.
    pub tenant: &'a str,
    /// The properties.
    pub properties: &'a [(&'a str, Prop<'a>)],
    /// The vector; empty for none, or for the vectorizer's.
    pub vector: &'a [f32],
    /// Named vectors.
    pub vectors: &'a [(&'a str, &'a [f32])],
}

/// Objects encoded for one `BatchObjects` call; reusable, and once warm
/// it allocates nothing.
#[derive(Debug, Default)]
pub struct GrpcBatch {
    body: Vec<u8>,
    n: usize,
}

impl GrpcBatch {
    /// An empty batch.
    pub fn new() -> Self {
        GrpcBatch::default()
    }

    /// How many objects it holds.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Empties the batch, keeping its buffer.
    pub fn clear(&mut self) {
        self.body.clear();
        self.n = 0;
        if self.body.capacity() > 1 << 20 {
            self.body.shrink_to(64 << 10);
        }
    }

    /// Adds an object.
    pub fn add(&mut self, o: &GrpcObject<'_>) -> Result<()> {
        if o.collection.is_empty() || o.id.is_empty() {
            return Err(Error::Usage("a batched object needs its collection and id"));
        }
        let start = self.body.len();
        let r = proto::message(&mut self.body, 1, |b| {
            proto::bytes(b, 1, o.id.as_bytes());
            proto::message(b, 3, |b| write_props(b, o.properties))?;
            proto::bytes(b, 4, o.collection.as_bytes());
            if !o.tenant.is_empty() {
                proto::bytes(b, 5, o.tenant.as_bytes());
            }
            if !o.vector.is_empty() {
                // `vector_bytes`: little-endian floats, as packed floats are.
                proto::floats(b, 6, o.vector);
            }
            for (name, v) in o.vectors {
                write_vector(b, 23, name, v)?;
            }
            Ok(())
        });
        if r.is_err() {
            self.body.truncate(start);
            return r;
        }
        self.n += 1;
        Ok(())
    }
}

/// `BatchObject.Properties`: scalars in a `google.protobuf.Struct`, arrays
/// in their typed fields.
fn write_props(b: &mut Vec<u8>, props: &[(&str, Prop<'_>)]) -> Result<()> {
    proto::message(b, 1, |b| {
        for (name, v) in props {
            let field = match v {
                Prop::Null => 1,
                Prop::Int(_) | Prop::Number(_) => 2,
                Prop::Text(_) => 3,
                Prop::Bool(_) => 4,
                _ => continue,
            };
            proto::message(b, 1, |b| {
                proto::bytes(b, 1, name.as_bytes());
                proto::message(b, 2, |b| {
                    match *v {
                        Prop::Null => proto::uint(b, field, 0),
                        Prop::Int(n) => proto::double(b, field, n as f64),
                        Prop::Number(x) => proto::double(b, field, x),
                        Prop::Text(s) => proto::bytes(b, field, s.as_bytes()),
                        Prop::Bool(x) => proto::boolean(b, field, x),
                        _ => {}
                    }
                    Ok(())
                })
            })?;
        }
        Ok(())
    })?;
    for (name, v) in props {
        let empty = match v {
            Prop::Texts(s) => s.is_empty(),
            Prop::Ints(s) => s.is_empty(),
            Prop::Numbers(s) => s.is_empty(),
            Prop::Bools(s) => s.is_empty(),
            _ => continue,
        };
        if empty {
            proto::bytes(b, 10, name.as_bytes());
            continue;
        }
        let field = match v {
            Prop::Numbers(_) => 4,
            Prop::Ints(_) => 5,
            Prop::Texts(_) => 6,
            Prop::Bools(_) => 7,
            _ => continue,
        };
        proto::message(b, field, |b| {
            match *v {
                Prop::Numbers(x) => proto::doubles(b, 3, x),
                Prop::Ints(x) => proto::varints(b, 1, x.iter().map(|&n| n as u64)),
                Prop::Texts(x) => {
                    for s in x {
                        proto::bytes(b, 1, s.as_bytes());
                    }
                }
                Prop::Bools(x) => proto::varints(b, 1, x.iter().map(|&t| u64::from(t))),
                _ => {}
            }
            proto::bytes(b, 2, name.as_bytes());
            Ok(())
        })?;
    }
    Ok(())
}

/// What a batch call answers: the objects that failed, by their place in
/// the batch.
#[derive(Debug)]
pub struct GrpcBatchReply<'a> {
    fields: Fields<'a>,
    failed: usize,
}

impl<'a> GrpcBatchReply<'a> {
    fn new(b: &'a [u8]) -> Result<Self> {
        let mut failed = 0;
        let mut f = Fields::new(b);
        while let Some((n, _)) = f.next()? {
            if n == 2 {
                failed += 1;
            }
        }
        Ok(GrpcBatchReply { fields: Fields::new(b), failed })
    }

    /// How many objects failed.
    pub fn failed(&self) -> usize {
        self.failed
    }

    /// The next failure: the object's place in the batch, and why.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(usize, &'a str)>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 2 {
                continue;
            }
            let (mut index, mut error) = (0usize, "");
            let mut e = Fields::new(v.bytes()?);
            while let Some((k, x)) = e.next()? {
                match k {
                    1 => index = usize::try_from(x.i64()?).map_err(|_| Error::Protocol("a negative batch index"))?,
                    2 => error = x.str()?,
                    _ => {}
                }
            }
            return Ok(Some((index, error)));
        }
        Ok(None)
    }
}

// ---- deletes and tenants ----------------------------------------------------------

/// A delete of every object a filter matches.
#[derive(Clone, Copy, Debug)]
pub struct DeleteMany<'a> {
    /// The collection (class).
    pub collection: &'a str,
    /// What to delete.
    pub filter: &'a Where<'a>,
    /// Counts what would be deleted, and deletes nothing.
    pub dry_run: bool,
    /// The tenant; empty for none.
    pub tenant: &'a str,
}

/// What a delete did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Deleted {
    /// The objects the filter matched.
    pub matches: i64,
    /// Those deleted.
    pub successful: i64,
    /// Those that could not be.
    pub failed: i64,
}

/// A collection's tenants: names and activity status.
#[derive(Debug)]
pub struct GrpcTenants<'a> {
    fields: Fields<'a>,
}

impl<'a> GrpcTenants<'a> {
    /// The next tenant: its name and status (`HOT`, `COLD`, `FROZEN`, ...).
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&'a str, &'static str)>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 2 {
                continue;
            }
            let (mut name, mut status) = ("", "");
            let mut t = Fields::new(v.bytes()?);
            while let Some((k, x)) = t.next()? {
                match k {
                    1 => name = x.str()?,
                    2 => {
                        status = match x.u64()? {
                            1 | 4 => "HOT",
                            2 | 5 => "COLD",
                            6 => "FROZEN",
                            7 => "UNFREEZING",
                            8 => "FREEZING",
                            9 => "ACTIVE",
                            10 => "INACTIVE",
                            11 => "OFFLOADED",
                            12 => "OFFLOADING",
                            13 => "ONLOADING",
                            _ => "",
                        }
                    }
                    _ => {}
                }
            }
            return Ok(Some((name, status)));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn searches_encode_and_hits_read() {
        let w = [Where::eq(&["n"], 3i64), Where::contains_any(&["tags"], &["a", "b"][..])];
        let and = Where::And(&w);
        let s = GrpcSearch {
            collection: "Book",
            near_vector: Some(NearVector { vector: &[1.0, 2.0], distance: Some(0.5), ..Default::default() }),
            filter: Some(&and),
            limit: 3,
            ..Default::default()
        };
        let mut r = Vec::new();
        s.write(&mut r).unwrap();
        assert!(Fields::new(&r).find(43).unwrap().is_some());
        let two = GrpcSearch { bm25: Some(Bm25 { query: "x", ..Default::default() }), ..s };
        assert!(two.write(&mut Vec::new()).is_err());
        let deep: Where<'_> = Where::eq(&["a", "B"], "x");
        assert!(write_filter(&mut Vec::new(), 1, &deep, 0).is_err());
        let through: Where<'_> = Where::eq(&["author", "Author", "name"], "x");
        assert!(write_filter(&mut Vec::new(), 1, &through, 0).is_ok());

        // A reply of one hit: id, distance, a vector and properties.
        let mut props = Vec::new();
        for (k, v) in [
            ("title", {
                let mut v = Vec::new();
                proto::bytes(&mut v, 13, b"Dune");
                v
            }),
            ("n", {
                let mut v = Vec::new();
                proto::int(&mut v, 8, 7);
                v
            }),
            ("tags", {
                let mut l = Vec::new();
                proto::message(&mut l, 8, |b| {
                    proto::bytes(b, 1, b"a");
                    proto::bytes(b, 1, b"b");
                    Ok(())
                })
                .unwrap();
                let mut v = Vec::new();
                proto::bytes(&mut v, 5, &l);
                v
            }),
        ] {
            proto::message(&mut props, 1, |b| {
                proto::bytes(b, 1, k.as_bytes());
                proto::bytes(b, 2, &v);
                Ok(())
            })
            .unwrap();
        }
        let mut result = Vec::new();
        proto::message(&mut result, 1, |b| {
            proto::bytes(b, 11, &props);
            Ok(())
        })
        .unwrap();
        proto::message(&mut result, 2, |b| {
            proto::bytes(b, 1, b"00000000-0000-0000-0000-000000000001");
            proto::float(b, 7, 0.25);
            proto::boolean(b, 8, true);
            proto::floats(b, 19, &[0.5, 1.5]);
            Ok(())
        })
        .unwrap();
        let mut reply = Vec::new();
        proto::float(&mut reply, 1, 0.1);
        proto::bytes(&mut reply, 2, &result);
        let mut hits = GrpcHits::new(&reply).unwrap();
        assert_eq!(hits.len(), 1);
        let h = hits.next().unwrap().unwrap();
        assert_eq!((h.id, h.distance, h.score), ("00000000-0000-0000-0000-000000000001", Some(0.25), None));
        assert_eq!(h.vector().unwrap().iter().collect::<Vec<_>>(), [0.5, 1.5]);
        assert_eq!(h.get::<&str>("title").unwrap(), "Dune");
        assert_eq!(h.get::<i64>("n").unwrap(), 7);
        assert!(matches!(h.get::<&str>("missing"), Err(Error::ColumnNotFound)));
        let GrpcValue::List(l) = h.get::<GrpcValue<'_>>("tags").unwrap() else { panic!("a list") };
        let mut t = l.texts().unwrap();
        assert_eq!((t.next().unwrap(), t.next().unwrap(), t.next().unwrap()), (Some("a"), Some("b"), None));
        assert!(l.ints().is_none());
        assert!(hits.next().unwrap().is_none());
        // Cut at every byte: an error or a result, never a panic.
        for cut in 0..reply.len() {
            if let Ok(mut hits) = GrpcHits::new(&reply[..cut]) {
                while let Ok(Some(h)) = hits.next() {
                    let mut p = h.properties().iter();
                    while let Ok(Some(_)) = p.next() {}
                }
            }
        }
    }

    #[test]
    fn batches_encode() {
        let mut batch = GrpcBatch::new();
        let props = [
            ("title", Prop::Text("Dune")),
            ("n", Prop::Int(3)),
            ("tags", Prop::Texts(&["a"])),
            ("none", Prop::Ints(&[])),
        ];
        batch
            .add(&GrpcObject {
                collection: "Book",
                id: "00000000-0000-0000-0000-000000000001",
                properties: &props,
                vector: &[1.0],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert!(batch.add(&GrpcObject { collection: "Book", ..Default::default() }).is_err());
        assert_eq!(batch.len(), 1);
        let mut reply = Vec::new();
        proto::message(&mut reply, 2, |b| {
            proto::uint(b, 1, 4);
            proto::bytes(b, 2, b"bad");
            Ok(())
        })
        .unwrap();
        let mut r = GrpcBatchReply::new(&reply).unwrap();
        assert_eq!(r.failed(), 1);
        assert_eq!(r.next().unwrap(), Some((4, "bad")));
        assert_eq!(r.next().unwrap(), None);
    }
}
