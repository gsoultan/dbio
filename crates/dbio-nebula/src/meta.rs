//! The meta service's own API: the spaces, schemas, hosts and partitions
//! the cluster knows, read without a graph session. A call that reaches a
//! meta server that is not the leader is sent again to the leader it names.

use crate::config::{Config, Tls};
use crate::conn::{db_error, reply, start_tls};
use crate::error::{Error, Result};
use crate::io::Io;
use crate::thrift::{BOOL, CALL, I16, I32, I64, LIST, MAP, Reader, STRING, STRUCT, Writer};
use dbio_core::connect::Connect;
use std::sync::atomic::Ordering;

/// The meta service's port.
pub const META_PORT: u16 = 9559;
/// The error code of a call that reached a server that is not the leader.
pub(crate) const LEADER_CHANGED: i32 = -4;
/// How many times a call follows the leader.
const LEADER_TRIES: usize = 3;

/// The type of a property, a schema column or a space's vertex ids.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct PropType(pub i32);

impl PropType {
    /// Its name in nGQL, such as `int64` or `fixed_string`; `unknown` for
    /// a type this client does not know.
    pub fn name(self) -> &'static str {
        match self.0 {
            1 => "bool",
            2 => "int64",
            3 => "vid",
            4 => "float",
            5 => "double",
            6 => "string",
            7 => "fixed_string",
            8 => "int8",
            9 => "int16",
            10 => "int32",
            21 => "timestamp",
            23 => "duration",
            24 => "date",
            25 => "datetime",
            26 => "time",
            31 => "geography",
            _ => "unknown",
        }
    }
}

/// A graph space, as the meta service describes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpaceInfo {
    /// Its id.
    pub id: i32,
    /// Its name.
    pub name: String,
    /// How many partitions it has.
    pub partition_num: i32,
    /// How many copies of each partition.
    pub replica_factor: i32,
    /// Its charset, such as `utf8`.
    pub charset: String,
    /// Its collation, such as `utf8_bin`.
    pub collate: String,
    /// The type of its vertex ids: `int64` or `fixed_string`.
    pub vid_type: PropType,
    /// A `fixed_string` vertex id's length.
    pub vid_length: i16,
    /// Its comment.
    pub comment: String,
}

/// A tag's or an edge type's schema.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemaInfo {
    /// The tag's id or the edge type.
    pub id: i32,
    /// Its name.
    pub name: String,
    /// The schema's version: each `ALTER` adds one.
    pub version: i64,
    /// Its properties.
    pub columns: Vec<ColumnInfo>,
    /// The TTL, in seconds, if it has one.
    pub ttl_duration: i64,
    /// The property the TTL counts from.
    pub ttl_col: String,
    /// Its comment.
    pub comment: String,
}

/// A property of a schema.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnInfo {
    /// Its name.
    pub name: String,
    /// Its type.
    pub kind: PropType,
    /// A `fixed_string`'s length.
    pub length: i16,
    /// Whether it may be null.
    pub nullable: bool,
    /// Its comment.
    pub comment: String,
}

/// A host of the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostInfo {
    /// Its address.
    pub host: String,
    /// Its port.
    pub port: i32,
    /// Whether it is online.
    pub online: bool,
    /// `graph`, `meta`, `storage`, `storage_listener`, `agent` or `unknown`.
    pub role: &'static str,
    /// Its build's commit.
    pub git_sha: String,
    /// Its version.
    pub version: String,
    /// Its zone.
    pub zone: String,
    /// How many partitions it leads, over all spaces.
    pub leader_parts: usize,
}

/// Which hosts to list.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HostKind {
    /// The storage hosts partitions are allocated to.
    #[default]
    Storage,
    /// The graph services.
    Graph,
    /// The meta servers.
    Meta,
}

/// A partition of a space and the hosts holding it, leader likely first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartInfo {
    /// The partition's id.
    pub id: i32,
    /// The hosts that hold a copy.
    pub hosts: Vec<(String, u16)>,
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Reads a HostAddr{1: string host, 2: i32 port}.
pub(crate) fn host_addr(r: &mut Reader<'_>) -> Result<(String, u16)> {
    let (mut host, mut port) = (String::new(), 0);
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRING) => host = text(r.bytes()?),
            (2, I32) => port = u16::try_from(r.i32()?).unwrap_or(0),
            _ => r.skip(kind, 2)?,
        }
    }
    Ok((host, port))
}

/// Opens a framed Thrift connection to a meta or storage server.
pub(crate) async fn open<S: Connect>(config: &Config, host: &str, port: u16) -> Result<Io<S>> {
    let mut stream = S::connect_tcp(host, port, config.connect_timeout).await?;
    stream.set_timeout(config.connect_timeout)?;
    if config.tls != Tls::Off {
        stream = start_tls(config, host, stream).await?;
    }
    stream.set_timeout(config.io_timeout.or(config.connect_timeout))?;
    Ok(Io::new(stream, config.max_message))
}

/// A connection to the meta service.
pub(crate) struct MetaCore<S> {
    io: Io<S>,
    seq: i32,
    config: Config,
    broken: bool,
}

impl<S> std::fmt::Debug for MetaCore<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Meta").field("closed", &self.broken).finish_non_exhaustive()
    }
}

impl<S: Connect> MetaCore<S> {
    /// Connects to the first meta server of `config`'s hosts that answers.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let n = config.hosts.len();
        let start = config.next.fetch_add(1, Ordering::Relaxed) % n.max(1);
        let mut last = Error::Config("no host");
        for i in 0..n {
            let Some((host, port)) = config.hosts.get((start + i) % n) else { continue };
            match open(config, host, *port).await {
                Ok(io) => return Ok(MetaCore { io, seq: 0, config: config.clone(), broken: false }),
                Err(e @ (Error::Config(_) | Error::Tls(_))) => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    pub(crate) fn close(&mut self) {
        self.broken = true;
        self.io.shutdown();
    }

    /// Calls `method` with the request `req` writes, following the leader,
    /// and reads the result's field 3 with `read`.
    async fn call<T: Default>(
        &mut self,
        method: &str,
        req: impl Fn(&mut Writer<'_>) -> Result<()>,
        mut read: impl FnMut(&mut Reader<'_>, u8) -> Result<T>,
    ) -> Result<T> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        for _ in 0..LEADER_TRIES {
            self.seq = self.seq.wrapping_add(1);
            self.io.begin();
            let mut w = Writer { buf: &mut self.io.wbuf };
            w.message(method, CALL, self.seq);
            w.field(STRUCT, 1);
            req(&mut w)?;
            w.stop();
            w.stop();
            if let Err(e) = self.io.round_trip().await {
                if e.is_fatal() {
                    self.close();
                }
                return Err(e);
            }
            let mut r = reply(self.io.payload(), method, self.seq)?;
            let (mut code, mut leader, mut out) = (0, None, T::default());
            while let Some((kind, id)) = r.field()? {
                match (id, kind) {
                    (1, I32) => code = r.i32()?,
                    (2, STRUCT) => leader = Some(host_addr(&mut r)?),
                    (3, _) => out = read(&mut r, kind)?,
                    _ => r.skip(kind, 1)?,
                }
            }
            match code {
                0 => return Ok(out),
                LEADER_CHANGED => {
                    let Some((host, port)) = leader.filter(|(h, p)| !h.is_empty() && *p != 0) else {
                        return Err(db_error(code, b"the meta leader changed"));
                    };
                    let io = open(&self.config, &host, port).await?;
                    self.io.shutdown();
                    self.io = io;
                }
                _ => return Err(db_error(code, b"")),
            }
        }
        Err(db_error(LEADER_CHANGED, b"the meta leader kept changing"))
    }

    pub(crate) async fn spaces(&mut self) -> Result<Vec<(i32, String)>> {
        self.call(
            "listSpaces",
            |_| Ok(()),
            |r, kind| {
                let mut out = Vec::new();
                if kind != LIST {
                    r.skip(kind, 1)?;
                    return Ok(out);
                }
                let (e, n) = r.list()?;
                for _ in 0..n {
                    if e != STRUCT {
                        r.skip(e, 2)?;
                        continue;
                    }
                    let (mut id, mut name) = (0, String::new());
                    while let Some((kind, f)) = r.field()? {
                        match (f, kind) {
                            (1, STRUCT) => id = id_union(r)?,
                            (2, STRING) => name = text(r.bytes()?),
                            _ => r.skip(kind, 2)?,
                        }
                    }
                    out.push((id, name));
                }
                Ok(out)
            },
        )
        .await
    }

    pub(crate) async fn space(&mut self, name: &str) -> Result<SpaceInfo> {
        self.call(
            "getSpace",
            |w| {
                w.field(STRING, 1);
                w.bytes(name.as_bytes())
            },
            |r, kind| {
                let mut s = SpaceInfo::default();
                if kind != STRUCT {
                    r.skip(kind, 1)?;
                    return Ok(s);
                }
                while let Some((kind, f)) = r.field()? {
                    match (f, kind) {
                        (1, I32) => s.id = r.i32()?,
                        (2, STRUCT) => space_desc(r, &mut s)?,
                        _ => r.skip(kind, 2)?,
                    }
                }
                Ok(s)
            },
        )
        .await
    }

    pub(crate) async fn schemas(&mut self, space_id: i32, edges: bool) -> Result<Vec<SchemaInfo>> {
        let method = if edges { "listEdges" } else { "listTags" };
        self.call(
            method,
            |w| {
                w.field(I32, 1);
                w.i32(space_id);
                Ok(())
            },
            |r, kind| {
                let mut out = Vec::new();
                if kind != LIST {
                    r.skip(kind, 1)?;
                    return Ok(out);
                }
                let (e, n) = r.list()?;
                for _ in 0..n {
                    if e != STRUCT {
                        r.skip(e, 2)?;
                        continue;
                    }
                    out.push(schema_item(r)?);
                }
                Ok(out)
            },
        )
        .await
    }

    pub(crate) async fn hosts(&mut self, which: HostKind) -> Result<Vec<HostInfo>> {
        let t = match which {
            HostKind::Storage => 3,
            HostKind::Graph => 1,
            HostKind::Meta => 2,
        };
        self.call(
            "listHosts",
            |w| {
                w.field(I32, 1);
                w.i32(t);
                Ok(())
            },
            |r, kind| {
                let mut out = Vec::new();
                if kind != LIST {
                    r.skip(kind, 1)?;
                    return Ok(out);
                }
                let (e, n) = r.list()?;
                for _ in 0..n {
                    if e != STRUCT {
                        r.skip(e, 2)?;
                        continue;
                    }
                    out.push(host_item(r)?);
                }
                Ok(out)
            },
        )
        .await
    }

    pub(crate) async fn parts(&mut self, space_id: i32) -> Result<Vec<PartInfo>> {
        let mut parts = self
            .call(
                "getPartsAlloc",
                |w| {
                    w.field(I32, 1);
                    w.i32(space_id);
                    Ok(())
                },
                |r, kind| {
                    let mut out = Vec::new();
                    if kind != MAP {
                        r.skip(kind, 1)?;
                        return Ok(out);
                    }
                    let (k, v, n) = r.map()?;
                    for _ in 0..n {
                        if k != I32 || v != LIST {
                            r.skip(k, 2)?;
                            r.skip(v, 2)?;
                            continue;
                        }
                        let id = r.i32()?;
                        let (e, m) = r.list()?;
                        let mut hosts = Vec::with_capacity(m);
                        for _ in 0..m {
                            if e == STRUCT {
                                hosts.push(host_addr(r)?);
                            } else {
                                r.skip(e, 3)?;
                            }
                        }
                        out.push(PartInfo { id, hosts });
                    }
                    Ok(out)
                },
            )
            .await?;
        parts.sort_by_key(|p| p.id);
        Ok(parts)
    }
}

/// Reads the union ID: whichever member is set.
fn id_union(r: &mut Reader<'_>) -> Result<i32> {
    let mut id = 0;
    while let Some((kind, _)) = r.field()? {
        match kind {
            I32 => id = r.i32()?,
            I64 => id = r.i64()? as i32,
            _ => r.skip(kind, 3)?,
        }
    }
    Ok(id)
}

fn space_desc(r: &mut Reader<'_>, s: &mut SpaceInfo) -> Result<()> {
    while let Some((kind, f)) = r.field()? {
        match (f, kind) {
            (1, STRING) => s.name = text(r.bytes()?),
            (2, I32) => s.partition_num = r.i32()?,
            (3, I32) => s.replica_factor = r.i32()?,
            (4, STRING) => s.charset = text(r.bytes()?),
            (5, STRING) => s.collate = text(r.bytes()?),
            (6, STRUCT) => {
                let (t, len) = type_def(r)?;
                s.vid_type = t;
                s.vid_length = len;
            }
            (9, STRING) => s.comment = text(r.bytes()?),
            _ => r.skip(kind, 3)?,
        }
    }
    Ok(())
}

/// Reads a ColumnTypeDef: the type and a fixed string's length.
fn type_def(r: &mut Reader<'_>) -> Result<(PropType, i16)> {
    let (mut t, mut len) = (PropType(0), 0);
    while let Some((kind, f)) = r.field()? {
        match (f, kind) {
            (1, I32) => t = PropType(r.i32()?),
            (2, I16) => len = r.i16()?,
            _ => r.skip(kind, 4)?,
        }
    }
    Ok((t, len))
}

/// Reads a TagItem or an EdgeItem: id, name, version, schema.
fn schema_item(r: &mut Reader<'_>) -> Result<SchemaInfo> {
    let mut s = SchemaInfo::default();
    while let Some((kind, f)) = r.field()? {
        match (f, kind) {
            (1, I32) => s.id = r.i32()?,
            (2, STRING) => s.name = text(r.bytes()?),
            (3, I64) => s.version = r.i64()?,
            (4, STRUCT) => {
                while let Some((kind, f)) = r.field()? {
                    match (f, kind) {
                        (1, LIST) => {
                            let (e, n) = r.list()?;
                            for _ in 0..n {
                                if e != STRUCT {
                                    r.skip(e, 4)?;
                                    continue;
                                }
                                s.columns.push(column(r)?);
                            }
                        }
                        (2, STRUCT) => {
                            while let Some((kind, f)) = r.field()? {
                                match (f, kind) {
                                    (1, I64) => s.ttl_duration = r.i64()?,
                                    (2, STRING) => s.ttl_col = text(r.bytes()?),
                                    (3, STRING) => s.comment = text(r.bytes()?),
                                    _ => r.skip(kind, 5)?,
                                }
                            }
                        }
                        _ => r.skip(kind, 4)?,
                    }
                }
            }
            _ => r.skip(kind, 3)?,
        }
    }
    Ok(s)
}

fn column(r: &mut Reader<'_>) -> Result<ColumnInfo> {
    let mut c = ColumnInfo::default();
    while let Some((kind, f)) = r.field()? {
        match (f, kind) {
            (1, STRING) => c.name = text(r.bytes()?),
            (2, STRUCT) => (c.kind, c.length) = type_def(r)?,
            (4, BOOL) => c.nullable = r.u8()? != 0,
            (5, STRING) => c.comment = text(r.bytes()?),
            _ => r.skip(kind, 5)?,
        }
    }
    Ok(c)
}

fn host_item(r: &mut Reader<'_>) -> Result<HostInfo> {
    let mut h = HostInfo { role: "unknown", ..HostInfo::default() };
    while let Some((kind, f)) = r.field()? {
        match (f, kind) {
            (1, STRUCT) => {
                let (host, port) = host_addr(r)?;
                h.host = host;
                h.port = i32::from(port);
            }
            (2, I32) => h.online = r.i32()? == 0,
            (3, MAP) => {
                let (k, v, n) = r.map()?;
                for _ in 0..n {
                    r.skip(k, 3)?;
                    if v == LIST {
                        let (e, m) = r.list()?;
                        h.leader_parts += m;
                        for _ in 0..m {
                            r.skip(e, 3)?;
                        }
                    } else {
                        r.skip(v, 3)?;
                    }
                }
            }
            (5, I32) => {
                h.role = match r.i32()? {
                    0 => "graph",
                    1 => "meta",
                    2 => "storage",
                    3 => "storage_listener",
                    4 => "agent",
                    _ => "unknown",
                }
            }
            (6, STRING) => h.git_sha = text(r.bytes()?),
            (7, STRING) => h.zone = text(r.bytes()?),
            (8, STRING) => h.version = text(r.bytes()?),
            _ => r.skip(kind, 3)?,
        }
    }
    Ok(h)
}
