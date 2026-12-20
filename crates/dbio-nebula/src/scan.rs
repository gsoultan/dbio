//! Scans of a space's vertices or edges straight from the storage
//! service, partition by partition, a page at a time: the way to read a
//! whole space out without a graph query. The partitions and their hosts
//! come from the meta service; a partition whose leader moved is asked
//! again of the leader its host names.

use crate::config::Config;
use crate::conn::{at, data_set, db_error, reply};
use crate::error::{Error, Result};
use crate::io::Io;
use crate::meta::{LEADER_CHANGED, MetaCore, open};
use crate::row::{Res, ResultSet};
use crate::thrift::{BOOL, CALL, I32, I64, LIST, MAP, Reader, STRING, STRUCT, Writer};
use dbio_core::connect::Connect;

/// How many times a page follows a moved leader.
const LEADER_TRIES: usize = 3;

/// What a scan reads.
#[derive(Clone, Debug, Default)]
pub struct ScanOptions {
    /// The properties to read; none for all of the tag's or edge type's.
    pub props: Vec<String>,
    /// The most rows a page holds, per partition.
    pub limit: i64,
    /// Only versions written at or after this time, in microseconds since
    /// the epoch.
    pub start_time: Option<i64>,
    /// Only versions written before this time.
    pub end_time: Option<i64>,
    /// Whether a partition's followers may answer, not only its leader.
    pub from_followers: bool,
}

impl ScanOptions {
    /// All properties, 1000 rows a page, from leaders only.
    pub fn new() -> Self {
        ScanOptions { limit: 1000, ..ScanOptions::default() }
    }
}

/// A partition: its id, its hosts, and which of them to ask.
struct Part {
    id: i32,
    hosts: Vec<(String, u16)>,
    at: usize,
}

pub(crate) struct ScanCore<S> {
    config: Config,
    /// Connections to the storage hosts asked so far.
    conns: Vec<((String, u16), Io<S>)>,
    /// The connection the last page is in.
    last: usize,
    space_id: i32,
    edges: bool,
    schema_id: i32,
    props: Vec<String>,
    opts: ScanOptions,
    parts: Vec<Part>,
    part: usize,
    cursor: Vec<u8>,
    has_cursor: bool,
    seq: i32,
    res: Res,
    rows: u64,
}

impl<S> std::fmt::Debug for ScanCore<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scan")
            .field("space_id", &self.space_id)
            .field("part", &self.part)
            .field("parts", &self.parts.len())
            .finish_non_exhaustive()
    }
}

impl<S: Connect> ScanCore<S> {
    /// Readies a scan of `space`'s tag or edge type `name`, asking the
    /// meta service for its schema and partitions.
    pub(crate) async fn new(
        meta: &mut MetaCore<S>,
        config: &Config,
        space: &str,
        name: &str,
        edges: bool,
        opts: ScanOptions,
    ) -> Result<Self> {
        if opts.limit <= 0 {
            return Err(Error::Usage("a scan's limit must be 1 or more"));
        }
        let info = meta.space(space).await?;
        let schemas = meta.schemas(info.id, edges).await?;
        let schema = schemas.iter().find(|s| s.name == name).ok_or(Error::Usage("no such tag or edge type"))?;
        let mut props: Vec<String> =
            if edges { ["_src", "_type", "_rank", "_dst"].map(String::from).to_vec() } else { Vec::new() };
        if opts.props.is_empty() {
            props.extend(schema.columns.iter().map(|c| c.name.clone()));
        } else {
            props.extend(opts.props.iter().cloned());
        }
        let parts = meta.parts(info.id).await?;
        let parts: Vec<Part> = parts
            .into_iter()
            .filter(|p| !p.hosts.is_empty())
            .map(|p| Part { id: p.id, hosts: p.hosts, at: 0 })
            .collect();
        Ok(ScanCore {
            config: config.clone(),
            conns: Vec::new(),
            last: 0,
            space_id: info.id,
            edges,
            schema_id: schema.id,
            props,
            opts,
            parts,
            part: 0,
            cursor: Vec::with_capacity(256),
            has_cursor: false,
            seq: 0,
            res: Res::default(),
            rows: 0,
        })
    }

    /// The rows read so far.
    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    /// A connection to the host the partition in hand is asked of, opened
    /// if there is none.
    async fn conn(&mut self) -> Result<usize> {
        let addr =
            self.parts.get(self.part).and_then(|p| p.hosts.get(p.at).or(p.hosts.first())).ok_or(Error::Closed)?;
        if let Some(i) = self.conns.iter().position(|(a, io)| a == addr && !io.interrupted) {
            return Ok(i);
        }
        let addr = addr.clone();
        self.conns.retain(|(a, _)| *a != addr);
        let io = open(&self.config, &addr.0, addr.1).await?;
        self.conns.push((addr, io));
        Ok(self.conns.len() - 1)
    }

    /// The next page of rows, or `None` after the last partition.
    pub(crate) async fn next(&mut self) -> Result<Option<ResultSet<'_>>> {
        let mut moved = 0;
        loop {
            let Some(part) = self.parts.get(self.part) else {
                self.res.clear();
                return Ok(None);
            };
            let part_id = part.id;
            let i = self.conn().await?;
            self.seq = self.seq.wrapping_add(1);
            let method = if self.edges { "scanEdge" } else { "scanVertex" };
            let ScanCore { conns, props, opts, cursor, has_cursor, space_id, schema_id, seq, .. } = self;
            let Some((_, io)) = conns.get_mut(i) else { return Err(Error::Closed) };
            io.begin();
            let mut w = Writer { buf: &mut io.wbuf };
            w.message(method, CALL, *seq);
            w.field(STRUCT, 1);
            write_request(&mut w, *space_id, part_id, cursor.as_slice(), *has_cursor, *schema_id, props, opts)?;
            w.stop();
            w.stop();
            if let Err(e) = io.round_trip().await {
                io.shutdown();
                self.conns.swap_remove(i);
                return Err(e);
            }
            let payload = io.payload();
            let mut page = Page { leader: None, failed: 0, next: None };
            let r = read_response(payload, method, *seq, &mut self.res, &mut page);
            if let Err(e) = r {
                self.res.clear();
                return Err(e);
            }
            if page.failed != 0 {
                self.res.clear();
                if page.failed == LEADER_CHANGED && moved < LEADER_TRIES {
                    moved += 1;
                    if let Some(p) = self.parts.get_mut(self.part) {
                        p.at = match page.leader.and_then(|l| p.hosts.iter().position(|h| *h == l)) {
                            Some(at) => at,
                            None => (p.at + 1) % p.hosts.len().max(1),
                        };
                    }
                    continue;
                }
                return Err(db_error(page.failed, b"a partition could not be read"));
            }
            self.cursor.clear();
            match page.next {
                Some((s, e)) => {
                    let payload = self.conns.get(i).map(|(_, io)| io.payload()).unwrap_or_default();
                    self.cursor.extend_from_slice(payload.get(s..e).unwrap_or_default());
                    self.has_cursor = true;
                }
                None => {
                    self.has_cursor = false;
                    self.part += 1;
                }
            }
            if self.res.rows == 0 {
                continue;
            }
            self.rows += self.res.rows as u64;
            self.last = i;
            let buf = self.conns.get(self.last).map(|(_, io)| io.payload()).unwrap_or_default();
            return Ok(Some(ResultSet { buf, res: &self.res, space: "" }));
        }
    }

    pub(crate) fn close(&mut self) {
        for (_, io) in &mut self.conns {
            io.shutdown();
        }
        self.conns.clear();
        self.part = self.parts.len();
    }
}

/// What a page's reply says beyond its rows.
struct Page {
    /// The leader a failed partition names.
    leader: Option<(String, u16)>,
    /// The failed partition's code.
    failed: i32,
    /// The cursor's bytes, if the partition has more.
    next: Option<(usize, usize)>,
}

#[allow(clippy::too_many_arguments)]
fn write_request(
    w: &mut Writer<'_>,
    space_id: i32,
    part: i32,
    cursor: &[u8],
    has_cursor: bool,
    schema_id: i32,
    props: &[String],
    opts: &ScanOptions,
) -> Result<()> {
    w.field(I32, 1);
    w.i32(space_id);
    w.field(MAP, 2);
    w.map(I32, STRUCT, 1)?;
    w.i32(part);
    if has_cursor {
        w.field(STRING, 1);
        w.bytes(cursor)?;
    }
    w.stop();
    w.field(LIST, 3);
    w.list(STRUCT, 1)?;
    w.field(I32, 1);
    w.i32(schema_id);
    w.field(LIST, 2);
    w.list(STRING, props.len())?;
    for p in props {
        w.bytes(p.as_bytes())?;
    }
    w.stop();
    w.field(I64, 4);
    w.i64(opts.limit);
    if let Some(t) = opts.start_time {
        w.field(I64, 5);
        w.i64(t);
    }
    if let Some(t) = opts.end_time {
        w.field(I64, 6);
        w.i64(t);
    }
    w.field(BOOL, 8);
    w.bool(false);
    w.field(BOOL, 9);
    w.bool(opts.from_followers);
    Ok(())
}

/// Reads a ScanResponse{1: ResponseCommon result, 2: DataSet props, 3:
/// map<PartitionID, ScanCursor> cursors}.
fn read_response(payload: &[u8], method: &str, seq: i32, res: &mut Res, page: &mut Page) -> Result<()> {
    res.clear();
    let mut r = reply(payload, method, seq)?;
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRUCT) => {
                while let Some((kind, f)) = r.field()? {
                    match (f, kind) {
                        (1, LIST) => {
                            let (e, n) = r.list()?;
                            for _ in 0..n {
                                if e != STRUCT {
                                    r.skip(e, 3)?;
                                    continue;
                                }
                                failed_part(&mut r, page)?;
                            }
                        }
                        (2, I64) => res.latency_us = r.i64()?,
                        _ => r.skip(kind, 2)?,
                    }
                }
            }
            (2, STRUCT) => data_set(payload, &mut r, res)?,
            (3, MAP) => {
                let (k, v, n) = r.map()?;
                for _ in 0..n {
                    r.skip(k, 2)?;
                    if v != STRUCT {
                        r.skip(v, 2)?;
                        continue;
                    }
                    while let Some((kind, f)) = r.field()? {
                        if f == 1 && kind == STRING {
                            let s = at(payload, &r) as usize + 4;
                            let b = r.bytes()?;
                            page.next = Some((s, s + b.len()));
                        } else {
                            r.skip(kind, 3)?;
                        }
                    }
                }
            }
            _ => r.skip(kind, 1)?,
        }
    }
    Ok(())
}

fn failed_part(r: &mut Reader<'_>, page: &mut Page) -> Result<()> {
    while let Some((kind, f)) = r.field()? {
        match (f, kind) {
            (1, I32) => {
                let code = r.i32()?;
                if page.failed == 0 {
                    page.failed = code;
                }
            }
            (3, STRUCT) => {
                let l = crate::meta::host_addr(r)?;
                if !l.0.is_empty() && l.1 != 0 {
                    page.leader = Some(l);
                }
            }
            _ => r.skip(kind, 4)?,
        }
    }
    Ok(())
}
