//! Change data capture: SQL Server's change tables read as a stream of
//! changes, in commit order.
//!
//! SQL Server's capture job copies committed changes from the log into a
//! change table per capture instance; the stream polls them with
//! `cdc.fn_cdc_get_all_changes_<instance>` up to `sys.fn_cdc_get_max_lsn()`,
//! merges every instance in commit order, and waits on the server
//! (`WAITFOR DELAY`) between polls that find nothing. CDC must be on for the
//! database (`sys.sp_cdc_enable_db`) and each table
//! (`sys.sp_cdc_enable_table`), with SQL Server Agent running the capture
//! job; Azure SQL Database runs its own scheduler.
//!
//! A poll's rows are copied once into buffers the stream keeps, and each
//! change's row images are read from there as a query's rows are, with
//! [`Row::get`]: once warm, a poll and its changes allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::row::{Column, Loc, Row, Span};
use dbio_core::cdc::Position;
pub use dbio_core::cdc::{Op, Table};
use dbio_core::connect::Connect;
use std::fmt;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// ---- positions -----------------------------------------------------------------

/// A log sequence number: where a transaction committed. It prints as 20
/// hexadecimal digits and parses back from them (a `0x` before is allowed).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub [u8; 10]);

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for Lsn {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let s = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
        let bad = || Error::Config("an LSN is 20 hexadecimal digits");
        if s.len() != 20 {
            return Err(bad());
        }
        let mut out = [0u8; 10];
        for (i, o) in out.iter_mut().enumerate() {
            let pair = s.get(2 * i..2 * i + 2).ok_or_else(bad)?;
            *o = u8::from_str_radix(pair, 16).map_err(|_| bad())?;
        }
        Ok(Lsn(out))
    }
}

impl Position for Lsn {}

// ---- options -------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Start {
    Now,
    Oldest,
    After(Lsn),
}

/// Which capture instances a [`CdcStream`](crate::CdcStream) reads, and
/// where it starts.
#[derive(Clone, Debug)]
pub struct CdcOptions {
    instances: Vec<String>,
    start: Start,
    poll_interval: Duration,
}

impl Default for CdcOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl CdcOptions {
    /// Every capture instance of the database, those created later
    /// included, from the changes committed after the stream opens.
    pub fn new() -> Self {
        Self { instances: Vec::new(), start: Start::Now, poll_interval: Duration::from_secs(1) }
    }

    /// Only these capture instances (`schema_table` unless named
    /// otherwise when CDC was enabled for the table).
    pub fn capture_instances(&mut self, names: &[&str]) -> &mut Self {
        self.instances = names.iter().map(|s| (*s).to_owned()).collect();
        self
    }

    /// Starts after the transaction that committed at `lsn`, a
    /// [`Commit::position`] saved before. One older than the change
    /// tables still hold starts at the oldest change they hold.
    pub fn after(&mut self, lsn: Lsn) -> &mut Self {
        self.start = Start::After(lsn);
        self
    }

    /// Starts with the oldest change the change tables hold.
    pub fn from_oldest(&mut self) -> &mut Self {
        self.start = Start::Oldest;
        self
    }

    /// How long to wait, on the server, between polls that find nothing:
    /// one second by default.
    pub fn poll_interval(&mut self, d: Duration) -> &mut Self {
        self.poll_interval = d.clamp(Duration::from_millis(10), Duration::from_secs(3600));
        self
    }
}

// ---- events --------------------------------------------------------------------

/// What a [`CdcStream`](crate::CdcStream) reads next.
#[derive(Clone, Copy, Debug)]
pub enum Event<'a> {
    /// A row changed.
    Change(Change<'a>),
    /// A table's schema changed (`cdc.ddl_history`).
    Ddl(Ddl<'a>),
    /// A transaction's changes are all delivered: its position is what to
    /// save.
    Commit(Commit),
}

/// One changed row.
#[derive(Clone, Copy)]
pub struct Change<'a> {
    /// `Insert`, `Update` or `Delete`.
    pub op: Op,
    /// The table.
    pub table: Table<'a>,
    /// The capture instance.
    pub instance: &'a str,
    /// The table's key columns, as CDC knows them.
    pub key: &'a [String],
    /// The transaction's commit LSN.
    pub lsn: Lsn,
    /// The change's order within the transaction (`__$seqval`).
    pub seqval: [u8; 10],
    /// The row before: for an update and a delete.
    pub before: Option<Row<'a>>,
    /// The row after: for an insert and an update.
    pub after: Option<Row<'a>>,
    /// When the transaction committed.
    pub commit_time: SystemTime,
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change").field("op", &self.op).field("table", &self.table).field("lsn", &self.lsn).finish()
    }
}

/// A schema change of a captured table.
#[derive(Clone, Copy, Debug)]
pub struct Ddl<'a> {
    /// The table.
    pub table: Table<'a>,
    /// The capture instance.
    pub instance: &'a str,
    /// The statement.
    pub statement: &'a str,
    /// Where it committed.
    pub lsn: Lsn,
    /// When.
    pub commit_time: SystemTime,
}

/// The end of a transaction's changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Commit {
    /// The transaction's commit LSN.
    pub lsn: Lsn,
    /// When it committed.
    pub commit_time: SystemTime,
}

impl Commit {
    /// Where a new stream resumes after this transaction: give it to
    /// [`CdcOptions::after`].
    pub fn position(&self) -> Lsn {
        self.lsn
    }
}

// ---- the stream's state --------------------------------------------------------

struct Instance {
    name: String,
    object_id: i32,
    schema: String,
    table: String,
    key: Vec<String>,
    /// The captured columns, as the change function returns them.
    columns: Vec<Column>,
    /// The poll's statement for this instance.
    sql: String,
}

/// One buffered row of a poll.
#[derive(Clone, Copy)]
struct Meta {
    inst: u32,
    lsn: [u8; 10],
    seq: [u8; 10],
    /// 0 DDL, 1 delete, 2 insert, 3 before an update, 4 after it.
    op: u8,
    millis: i64,
    /// Its values' spans, from here, or the DDL statement in `data`.
    at: u32,
    len: u32,
}

/// What the stream keeps between polls.
pub(crate) struct CdcState {
    wanted: Vec<String>,
    instances: Vec<Instance>,
    /// `cdc.change_tables` as last seen, to notice instances come and go.
    signature: (i64, i64),
    database: String,
    from: [u8; 10],
    poll: Duration,
    data: Vec<u8>,
    spans: Vec<Span>,
    rows: Vec<Meta>,
    order: Vec<u32>,
    at: usize,
    commit_owed: Option<Commit>,
    /// Polls in a row that lost to the server for a reason that passes.
    busy: u32,
}

/// The poll's leading columns: the commit time, `__$start_lsn`,
/// `__$seqval`, `__$operation`, `__$update_mask`.
const LEAD: usize = 5;

fn time_of(millis: i64) -> SystemTime {
    if millis >= 0 {
        UNIX_EPOCH + Duration::from_millis(millis as u64)
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_millis(millis.unsigned_abs())).unwrap_or(UNIX_EPOCH)
    }
}

fn lsn_of(b: Option<&[u8]>) -> Option<[u8; 10]> {
    b.and_then(|b| b.try_into().ok())
}

/// `[name]`, as QUOTENAME writes it.
fn quoted(out: &mut String, name: &str) {
    out.push('[');
    for c in name.chars() {
        out.push(c);
        if c == ']' {
            out.push(']');
        }
    }
    out.push(']');
}

/// A transaction's commit time in milliseconds since 1970 UTC, from the
/// server's local time at the current offset.
const MILLIS: &str = "DATEDIFF_BIG(MILLISECOND, '19700101', \
                      DATEADD(MINUTE, -DATEPART(TZOFFSET, SYSDATETIMEOFFSET()), sys.fn_cdc_map_lsn_to_time(__$start_lsn)))";

impl CdcState {
    pub(crate) async fn start<S: Connect>(core: &mut Core<S>, opts: &CdcOptions) -> Result<Self> {
        let mut st = CdcState {
            wanted: opts.instances.clone(),
            instances: Vec::new(),
            signature: (-1, -1),
            database: core.database().to_owned(),
            from: [0; 10],
            poll: opts.poll_interval,
            data: Vec::with_capacity(16 * 1024),
            spans: Vec::with_capacity(256),
            rows: Vec::with_capacity(64),
            order: Vec::with_capacity(64),
            at: 0,
            commit_owed: None,
            busy: 0,
        };
        let on: Option<bool> = {
            let mut rows = core.query("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()", &()).await?;
            let v = match rows.next().await? {
                Some(r) => r.get::<Option<bool>, _>(0)?,
                None => None,
            };
            rows.finish().await?;
            v
        };
        if on != Some(true) {
            return Err(Error::Config("CDC is not enabled for the database: run sys.sp_cdc_enable_db"));
        }
        // Reading the capture instances can lose a deadlock to the
        // capture job or to a table's capture being turned on: tried again.
        let mut busy = 0;
        loop {
            match st.discover(core).await {
                Err(e) if e.is_retryable() && busy < MAX_BUSY => {
                    busy += 1;
                    wait_on_server(core, opts.poll_interval).await?;
                }
                r => break r?,
            }
        }
        st.from = match &opts.start {
            Start::Oldest => [0; 10],
            Start::After(lsn) => {
                let lsn = lsn.0;
                lsn_scalar(core, "SELECT sys.fn_cdc_increment_lsn(@p1)", &(&lsn[..],)).await?.unwrap_or([0; 10])
            }
            Start::Now => match lsn_scalar(core, "SELECT sys.fn_cdc_get_max_lsn()", &()).await? {
                Some(max) => {
                    lsn_scalar(core, "SELECT sys.fn_cdc_increment_lsn(@p1)", &(&max[..],)).await?.unwrap_or([0; 10])
                }
                None => [0; 10],
            },
        };
        Ok(st)
    }

    /// Reads the capture instances, their keys and the statements that
    /// poll them.
    async fn discover<S: Connect>(&mut self, core: &mut Core<S>) -> Result<()> {
        let found: Vec<(String, i32, String, String)> = core
            .query_all(
                "SELECT ct.capture_instance, ct.object_id, sc.name, t.name FROM cdc.change_tables ct \
                 JOIN sys.tables t ON t.object_id = ct.source_object_id \
                 JOIN sys.schemas sc ON sc.schema_id = t.schema_id ORDER BY ct.capture_instance",
                &(),
            )
            .await?;
        for w in &self.wanted {
            if !found.iter().any(|f| &f.0 == w) {
                return Err(Error::Config("no CDC capture instance of that name"));
            }
        }
        let mut next = Vec::with_capacity(found.len());
        for (name, object_id, schema, table) in found {
            if !self.wanted.is_empty() && !self.wanted.contains(&name) {
                continue;
            }
            if let Some(i) = self.instances.iter().position(|i| i.name == name && i.object_id == object_id) {
                next.push(self.instances.swap_remove(i));
                continue;
            }
            let key: Vec<(String,)> = core
                .query_all(
                    "SELECT column_name FROM cdc.index_columns WHERE object_id = @p1 ORDER BY index_ordinal",
                    &(object_id,),
                )
                .await?;
            let mut sql = String::with_capacity(512);
            sql.push_str(
                "DECLARE @from binary(10) = @p1, @min binary(10) = sys.fn_cdc_get_min_lsn(@p3); \
                 IF @min = 0x00000000000000000000 THROW 50313, N'the capture instance is not ready', 1; \
                 IF @from < @min SET @from = @min; \
                 IF @from <= @p2 SELECT ",
            );
            sql.push_str(MILLIS);
            sql.push_str(" AS [__$committed], * FROM cdc.");
            let mut f = String::from("fn_cdc_get_all_changes_");
            f.push_str(&name);
            quoted(&mut sql, &f);
            sql.push_str("(@from, @p2, N'all update old')");
            next.push(Instance {
                name,
                object_id,
                schema,
                table,
                key: key.into_iter().map(|k| k.0).collect(),
                columns: Vec::new(),
                sql,
            });
        }
        self.instances = next;
        self.signature = self.read_signature(core).await?;
        Ok(())
    }

    async fn read_signature<S: Connect>(&self, core: &mut Core<S>) -> Result<(i64, i64)> {
        let mut rows = core
            .query(
                "SELECT COUNT_BIG(*), CAST(ISNULL(CHECKSUM_AGG(CHECKSUM(capture_instance, object_id)), 0) AS bigint) \
                 FROM cdc.change_tables",
                &(),
            )
            .await?;
        let v = match rows.next().await? {
            Some(r) => (r.get::<i64, _>(0)?, r.get::<i64, _>(1)?),
            None => (0, 0),
        };
        rows.finish().await?;
        Ok(v)
    }

    pub(crate) fn from(&self) -> Lsn {
        Lsn(self.from)
    }

    /// The next event; `None` once `deadline` passes with nothing new.
    pub(crate) async fn next<'a, S: Connect>(
        &'a mut self,
        core: &'a mut Core<S>,
        deadline: Option<Instant>,
    ) -> Result<Option<Event<'a>>> {
        loop {
            if let Some(c) = self.commit_owed.take() {
                return Ok(Some(Event::Commit(c)));
            }
            if self.at < self.order.len() {
                return Ok(Some(self.emit()?));
            }
            // A poll is chosen as a deadlock victim when it meets the
            // capture job or a schema change; it read nothing for good, so
            // it is run again after the poll interval, a few times.
            let more = match self.poll_once(core).await {
                Err(e) if e.is_retryable() && self.busy < MAX_BUSY => {
                    self.busy += 1;
                    false
                }
                r => {
                    self.busy = 0;
                    r?
                }
            };
            if more {
                continue;
            }
            let mut wait = self.poll;
            if let Some(d) = deadline {
                let left = d.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Ok(None);
                }
                wait = wait.min(left);
            }
            wait_on_server(core, wait).await?;
        }
    }

    /// Turns the next buffered row (or update pair) into an event.
    fn emit(&mut self) -> Result<Event<'_>> {
        let get = |k: usize| self.order.get(k).and_then(|&i| self.rows.get(i as usize)).copied();
        let m = get(self.at).ok_or(Error::Protocol("a CDC row out of place"))?;
        self.at += 1;
        let mut after = None;
        if m.op == 3 {
            // The update's after image follows its before image.
            if let Some(n) = get(self.at) {
                if n.op == 4 && n.inst == m.inst && n.seq == m.seq && n.lsn == m.lsn {
                    after = Some(n);
                    self.at += 1;
                }
            }
        }
        let next_lsn = get(self.at).map(|n| n.lsn);
        let commit_time = time_of(m.millis);
        if next_lsn != Some(m.lsn) {
            self.commit_owed = Some(Commit { lsn: Lsn(m.lsn), commit_time });
        }
        let inst = self.instances.get(m.inst as usize).ok_or(Error::Protocol("a CDC row of no instance"))?;
        let table = Table { database: &self.database, schema: &inst.schema, table: &inst.table };
        let image = |r: Meta| -> Result<Row<'_>> {
            let n = inst.columns.len();
            let s = r.at as usize;
            let spans = self.spans.get(s..s + n).ok_or(Error::Protocol("a CDC row out of place"))?;
            Ok(Row { buf: &self.data, arena: &[], text: &[], spans, columns: &inst.columns })
        };
        Ok(match m.op {
            0 => {
                let s = m.at as usize;
                let b = self.data.get(s..s + m.len as usize).unwrap_or_default();
                Event::Ddl(Ddl {
                    table,
                    instance: &inst.name,
                    statement: std::str::from_utf8(b).unwrap_or(""),
                    lsn: Lsn(m.lsn),
                    commit_time,
                })
            }
            op => {
                let (op, before, after) = match op {
                    1 => (Op::Delete, Some(image(m)?), None),
                    2 => (Op::Insert, None, Some(image(m)?)),
                    3 => (Op::Update, Some(image(m)?), after.map(image).transpose()?),
                    // An after image whose before image another poll had.
                    _ => (Op::Update, None, Some(image(m)?)),
                };
                Event::Change(Change {
                    op,
                    table,
                    instance: &inst.name,
                    key: &inst.key,
                    lsn: Lsn(m.lsn),
                    seqval: m.seq,
                    before,
                    after,
                    commit_time,
                })
            }
        })
    }

    /// Reads every change up to the server's maximum LSN; whether any came.
    async fn poll_once<S: Connect>(&mut self, core: &mut Core<S>) -> Result<bool> {
        if self.wanted.is_empty() && self.read_signature(core).await? != self.signature {
            self.discover(core).await?;
        }
        let Some(to) = lsn_scalar(core, "SELECT sys.fn_cdc_get_max_lsn()", &()).await? else { return Ok(false) };
        if self.from > to {
            return Ok(false);
        }
        self.data.clear();
        self.spans.clear();
        self.rows.clear();
        self.order.clear();
        self.at = 0;
        let from = self.from;
        for (k, inst) in self.instances.iter_mut().enumerate() {
            let k = u32::try_from(k).map_err(|_| Error::Protocol("too many capture instances"))?;
            // An instance just enabled has no valid range until the capture
            // job first runs (its minimum LSN is zero, and asking for changes
            // fails). The poll is tried again later, from where it stood, so
            // the instance's first changes are not stepped over.
            let mut rows = match core.query(&inst.sql, &(&from[..], &to[..], inst.name.as_str())).await {
                Err(e) if not_ready(&e) => return Ok(false),
                r => r?,
            };
            let mut first = true;
            while let Some(r) = match rows.next().await {
                Err(e) if not_ready(&e) => return Ok(false),
                r => r?,
            } {
                if first {
                    first = false;
                    let cols = r.columns().get(LEAD..).unwrap_or_default();
                    let same = cols.len() == inst.columns.len()
                        && cols.iter().zip(&inst.columns).all(|(a, b)| a.name == b.name && a.info == b.info);
                    if !same {
                        inst.columns = cols.to_vec();
                    }
                }
                let lsn = lsn_of(r.raw(1)).ok_or(Error::Protocol("a CDC row without its LSN"))?;
                let seq = lsn_of(r.raw(2)).ok_or(Error::Protocol("a CDC row without its seqval"))?;
                let op = r.get::<i32, _>(3)?;
                let millis = r.get::<Option<i64>, _>(0)?.unwrap_or(0);
                let at = u32::try_from(self.spans.len()).map_err(|_| Error::Protocol("a poll too large"))?;
                for sp in r.spans.iter().skip(LEAD) {
                    let mut out = Span { start: 0, len: 0, loc: Loc::Null, ty: sp.ty };
                    if let Some(v) = r.value(sp) {
                        out.start = u32::try_from(self.data.len()).map_err(|_| Error::Protocol("a poll too large"))?;
                        out.len = u32::try_from(v.len()).map_err(|_| Error::Protocol("a value too large"))?;
                        out.loc = Loc::Buf;
                        self.data.extend_from_slice(v);
                    }
                    self.spans.push(out);
                }
                self.rows.push(Meta { inst: k, lsn, seq, op: u8::try_from(op).unwrap_or(0xff), millis, at, len: 0 });
            }
            rows.finish().await?;
            // Schema changes in the same range.
            let mut ddl = core
                .query(
                    "SELECT ddl_lsn, DATEDIFF_BIG(MILLISECOND, '19700101', \
                     DATEADD(MINUTE, -DATEPART(TZOFFSET, SYSDATETIMEOFFSET()), ddl_time)), ddl_command \
                     FROM cdc.ddl_history WHERE object_id = @p1 AND ddl_lsn >= @p2 AND ddl_lsn <= @p3",
                    &(inst.object_id, &from[..], &to[..]),
                )
                .await?;
            while let Some(r) = ddl.next().await? {
                let lsn = lsn_of(r.raw(0)).ok_or(Error::Protocol("a DDL row without its LSN"))?;
                let millis = r.get::<Option<i64>, _>(1)?.unwrap_or(0);
                let text = r.get::<Option<&str>, _>(2)?.unwrap_or("");
                let at = u32::try_from(self.data.len()).map_err(|_| Error::Protocol("a poll too large"))?;
                self.data.extend_from_slice(text.as_bytes());
                let len = u32::try_from(text.len()).map_err(|_| Error::Protocol("a statement too large"))?;
                self.rows.push(Meta { inst: k, lsn, seq: [0; 10], op: 0, millis, at, len });
            }
            ddl.finish().await?;
        }
        // Rows of an unknown operation are dropped.
        let n = u32::try_from(self.rows.len()).map_err(|_| Error::Protocol("a poll too large"))?;
        self.order.extend((0..n).filter(|&i| self.rows.get(i as usize).is_some_and(|m| m.op <= 4)));
        let rows = &self.rows;
        self.order.sort_unstable_by(|&a, &b| {
            let (x, y) = (rows.get(a as usize), rows.get(b as usize));
            match (x, y) {
                (Some(x), Some(y)) => (x.lsn, x.seq, x.op, x.inst, a).cmp(&(y.lsn, y.seq, y.op, y.inst, b)),
                _ => a.cmp(&b),
            }
        });
        self.from = lsn_scalar(core, "SELECT sys.fn_cdc_increment_lsn(@p1)", &(&to[..],)).await?.unwrap_or(to);
        Ok(!self.order.is_empty())
    }
}

/// Polls in a row that may lose to a deadlock or lock timeout before the
/// error is returned.
const MAX_BUSY: u32 = 5;

/// The LSN a one-value query returns; `None` for NULL or no row.
async fn lsn_scalar<S: Connect, P: crate::row::Params + ?Sized>(
    core: &mut Core<S>,
    sql: &str,
    params: &P,
) -> Result<Option<[u8; 10]>> {
    let mut rows = core.query(sql, params).await?;
    let v = match rows.next().await? {
        Some(r) => lsn_of(r.raw(0)),
        None => None,
    };
    rows.finish().await?;
    Ok(v)
}

/// Waits `d` on the server: no timer on this side, in either front end.
async fn wait_on_server<S: Connect>(core: &mut Core<S>, d: Duration) -> Result<()> {
    let ms = d.as_millis().min(3_600_000) as u64;
    // WAITFOR takes hh:mm:ss.mmm.
    let mut sql = *b"WAITFOR DELAY '00:00:00.000'";
    let (h, m, s, f) = (ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000);
    let digits = [
        (15, h / 10),
        (16, h % 10),
        (18, m / 10),
        (19, m % 10),
        (21, s / 10),
        (22, s % 10),
        (24, f / 100),
        (25, f / 10 % 10),
        (26, f % 10),
    ];
    for (i, v) in digits {
        if let Some(c) = sql.get_mut(i) {
            *c = b'0' + (v % 10) as u8;
        }
    }
    let sql = std::str::from_utf8(&sql).map_err(|_| Error::Protocol("a delay"))?;
    // The reply comes once the wait is over: bound the socket by it.
    let io = core.io_timeout;
    core.io.stream.set_timeout(io.map(|t| t + d)).map_err(Error::Io)?;
    let r = core.simple(sql).await;
    if !core.is_closed() {
        core.io.stream.set_timeout(io).map_err(Error::Io)?;
    }
    r.map(|_| ())
}

/// The error the poll raises for a capture instance with no valid range yet.
fn not_ready(e: &Error) -> bool {
    // SQL Server reports an LSN range the function cannot serve as too few
    // arguments (313); 50313 is the same from inside the function.
    matches!(e, Error::Db(d) if d.number == 313 || d.number == 50313)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsns() {
        let l: Lsn = "0x0000002A000001F00003".parse().unwrap();
        assert_eq!(l.to_string(), "0000002a000001f00003");
        assert_eq!(l.to_string().parse::<Lsn>().unwrap(), l);
        assert!("12".parse::<Lsn>().is_err());
        assert!("zz00002a000001f00003".parse::<Lsn>().is_err());
        assert!(Lsn([0; 10]) < l);
    }

    #[test]
    fn quoting() {
        let mut s = String::new();
        quoted(&mut s, "fn_cdc_get_all_changes_dbo_a]b");
        assert_eq!(s, "[fn_cdc_get_all_changes_dbo_a]]b]");
    }
}
