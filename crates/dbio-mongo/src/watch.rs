//! Change streams: a collection's, a database's or the whole cluster's
//! changes, as a change data capture source.
//!
//! A stream is an `aggregate` whose first stage is `$changeStream`, read
//! with `getMore`s that wait on the server up to the await time. Each event
//! carries its resume token; the stream keeps the latest (the event's, or
//! the batch's `postBatchResumeToken` once the batch is read) so that a
//! stream that fails on a resumable error, or a new one, picks up after the
//! last event delivered. Events are read in place from the reply, and the
//! token is copied into a buffer kept for the next: once warm, a stream
//! allocates nothing.

use crate::bson::{Array, DateTime, Doc, DocBuf, DocIter, Document, IndexKey, Timestamp, ToBson, Writer, iter_at};
use crate::config::Config;
use crate::conn::{Concern, Core};
use crate::error::{Error, Result, code};
use dbio_core::cdc::Position;
pub use dbio_core::cdc::{Op, Table};
use dbio_core::connect::Connect;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

// ---- resume tokens -------------------------------------------------------------

/// Where a change stream stands: the resume token of the last event it
/// delivered, or of the last batch it read. Save it, and start a new
/// stream after it with [`ChangeStreamOptions::resume_after`].
///
/// It prints as its `_data` string, and parses back from one.
#[derive(Clone, Debug, PartialEq)]
pub struct ResumeToken(DocBuf);

impl ResumeToken {
    /// The token as the server sent it.
    pub fn as_doc(&self) -> Doc<'_> {
        self.0.as_doc()
    }

    /// Takes a token as the server sent it, such as an event's `_id`.
    pub fn from_doc(d: Doc<'_>) -> Result<Self> {
        DocBuf::from_doc(&d).map(ResumeToken)
    }

    /// The token's bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl fmt::Display for ResumeToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.as_doc().get::<Option<&str>>("_data") {
            Ok(Some(s)) => f.write_str(s),
            _ => fmt::Display::fmt(&self.0, f),
        }
    }
}

impl std::str::FromStr for ResumeToken {
    type Err = Error;
    /// A token from its `_data` string.
    fn from_str(s: &str) -> Result<Self> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Config("a resume token is a string of hexadecimal digits"));
        }
        DocBuf::from_doc(&crate::doc! { "_data": s }).map(ResumeToken)
    }
}

impl Position for ResumeToken {}

// ---- options -------------------------------------------------------------------

/// What an update event carries of the document after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FullDocument {
    /// The document as it is when the event is read: one more lookup per
    /// update on the server.
    UpdateLookup,
    /// The document as the update left it, where the collection keeps
    /// pre- and post-images (`changeStreamPreAndPostImages`); else none.
    WhenAvailable,
    /// As `WhenAvailable`, but the stream fails if the image is missing.
    Required,
}

impl FullDocument {
    fn as_str(self) -> &'static str {
        match self {
            FullDocument::UpdateLookup => "updateLookup",
            FullDocument::WhenAvailable => "whenAvailable",
            FullDocument::Required => "required",
        }
    }
}

/// What a stream watches.
#[derive(Clone, Debug)]
pub(crate) enum Target {
    Collection(Box<str>, Box<str>),
    Database(Box<str>),
    Cluster,
}

/// Where a [`ChangeStream`](crate::ChangeStream) starts and what its
/// events carry.
#[derive(Clone, Debug)]
pub struct ChangeStreamOptions {
    full_document: Option<FullDocument>,
    before: Option<FullDocument>,
    resume_after: Option<ResumeToken>,
    start_after: Option<ResumeToken>,
    start_at: Option<Timestamp>,
    batch_size: u32,
    max_await: Duration,
    server_timeout: Duration,
    expanded: bool,
    pipeline: Option<DocBuf>,
}

impl Default for ChangeStreamOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl ChangeStreamOptions {
    /// A stream that starts now, with the server's defaults.
    pub fn new() -> Self {
        Self {
            full_document: None,
            before: None,
            resume_after: None,
            start_after: None,
            start_at: None,
            batch_size: 0,
            max_await: Duration::from_secs(1),
            server_timeout: Duration::from_secs(30),
            expanded: false,
            pipeline: None,
        }
    }

    /// What updates carry of the document after them (`fullDocument`).
    /// Inserts and replaces always carry it.
    pub fn full_document(&mut self, f: FullDocument) -> &mut Self {
        self.full_document = Some(f);
        self
    }

    /// Whether events carry the document before the change
    /// (`fullDocumentBeforeChange`), where the collection keeps pre-images.
    /// [`FullDocument::UpdateLookup`] is taken as `WhenAvailable`.
    pub fn full_document_before_change(&mut self, f: FullDocument) -> &mut Self {
        self.before = Some(match f {
            FullDocument::UpdateLookup => FullDocument::WhenAvailable,
            f => f,
        });
        self
    }

    /// Starts after the event with this token.
    pub fn resume_after(&mut self, token: ResumeToken) -> &mut Self {
        self.resume_after = Some(token);
        self.start_after = None;
        self.start_at = None;
        self
    }

    /// Starts after the event with this token, which may be an
    /// `invalidate`: to go on watching a collection dropped and made again.
    pub fn start_after(&mut self, token: ResumeToken) -> &mut Self {
        self.start_after = Some(token);
        self.resume_after = None;
        self.start_at = None;
        self
    }

    /// Starts at a cluster time, such as an earlier event's.
    pub fn start_at_operation_time(&mut self, t: Timestamp) -> &mut Self {
        self.start_at = Some(t);
        self.resume_after = None;
        self.start_after = None;
        self
    }

    /// At most this many events per batch; the server's default if 0.
    pub fn batch_size(&mut self, n: u32) -> &mut Self {
        self.batch_size = n;
        self
    }

    /// How long one `getMore` waits on the server for events: one second
    /// by default. [`next`](crate::ChangeStream::next) asks again until an
    /// event comes.
    pub fn max_await_time(&mut self, d: Duration) -> &mut Self {
        self.max_await = d.max(Duration::from_millis(1));
        self
    }

    /// How long past the await time a reply may take before the server is
    /// taken for gone, and the stream resumed on a new connection: thirty
    /// seconds by default.
    pub fn server_timeout(&mut self, d: Duration) -> &mut Self {
        self.server_timeout = d.max(Duration::from_millis(10));
        self
    }

    /// Whether to show DDL events beyond the basic ones (`create`,
    /// `createIndexes`, `modify`, ...): `showExpandedEvents`, MongoDB 6.0
    /// and newer.
    pub fn show_expanded_events(&mut self, on: bool) -> &mut Self {
        self.expanded = on;
        self
    }

    /// Stages after `$changeStream`, such as
    /// `arr![{ "$match": { "operationType": "insert" } }]`. Stages that
    /// drop or change `_id` make the stream fail: the server needs it to
    /// resume.
    pub fn pipeline<P: ToBson + ?Sized>(&mut self, stages: &P) -> Result<&mut Self> {
        struct Wrap<'a, P: ?Sized>(&'a P);
        impl<P: ToBson + ?Sized> Document for Wrap<'_, P> {
            fn write_fields(&self, w: &mut Writer<'_>) {
                self.0.write_bson("p", w);
            }
        }
        let d = DocBuf::from_doc(&Wrap(stages))?;
        match d.as_doc().value("p")? {
            Some(crate::bson::Bson::Array(_)) => {}
            _ => return Err(Error::Usage("a pipeline is an array of stages")),
        }
        self.pipeline = Some(d);
        Ok(self)
    }
}

// ---- events --------------------------------------------------------------------

/// One change, read in place from the reply.
#[derive(Clone, Copy)]
pub struct ChangeEvent<'a> {
    doc: Doc<'a>,
}

impl fmt::Debug for ChangeEvent<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.doc, f)
    }
}

/// What an update changed.
#[derive(Clone, Copy, Debug)]
pub struct UpdateDescription<'a> {
    /// The fields set, with their new values; dotted paths for nested ones.
    pub updated_fields: Doc<'a>,
    /// The fields removed.
    pub removed_fields: Array<'a>,
    /// The arrays truncated: `{ field, newSize }` each.
    pub truncated_arrays: Option<Array<'a>>,
}

impl<'a> ChangeEvent<'a> {
    /// The event as the server sent it.
    pub fn doc(&self) -> Doc<'a> {
        self.doc
    }

    /// `operationType`: `insert`, `update`, `replace`, `delete`, `drop`,
    /// `rename`, `dropDatabase`, `invalidate`, and with expanded events
    /// `create`, `createIndexes`, `dropIndexes`, `modify`, ...
    pub fn operation_type(&self) -> &'a str {
        self.doc.get::<Option<&str>>("operationType").ok().flatten().unwrap_or("")
    }

    /// The kind of change; `None` for an `invalidate`.
    pub fn op(&self) -> Option<Op> {
        Some(match self.operation_type() {
            "insert" => Op::Insert,
            "update" => Op::Update,
            "replace" => Op::Replace,
            "delete" => Op::Delete,
            "invalidate" => return None,
            _ => Op::Ddl,
        })
    }

    /// Whether this ends the stream: the collection or database watched
    /// was dropped or renamed. A new stream can
    /// [`start_after`](ChangeStreamOptions::start_after) it.
    pub fn is_invalidate(&self) -> bool {
        self.operation_type() == "invalidate"
    }

    /// The resume token: `_id`.
    pub fn resume_token(&self) -> Result<ResumeToken> {
        ResumeToken::from_doc(self.doc.get("_id")?)
    }

    /// The namespace changed: database and collection (the latter empty
    /// for a database's event).
    pub fn table(&self) -> Table<'a> {
        let ns = self.doc.get::<Option<Doc<'a>>>("ns").ok().flatten().unwrap_or_default();
        Table {
            database: ns.get::<Option<&str>>("db").ok().flatten().unwrap_or(""),
            schema: "",
            table: ns.get::<Option<&str>>("coll").ok().flatten().unwrap_or(""),
        }
    }

    /// Where a `rename` moved the collection: `to`.
    pub fn rename_to(&self) -> Option<Table<'a>> {
        let to = self.doc.get::<Option<Doc<'a>>>("to").ok().flatten()?;
        Some(Table {
            database: to.get::<Option<&str>>("db").ok().flatten().unwrap_or(""),
            schema: "",
            table: to.get::<Option<&str>>("coll").ok().flatten().unwrap_or(""),
        })
    }

    /// The changed document's key: `_id`, and the shard key on a sharded
    /// collection.
    pub fn document_key(&self) -> Option<Doc<'a>> {
        self.doc.get::<Option<Doc<'a>>>("documentKey").ok().flatten()
    }

    /// The document after the change: for inserts and replaces, and for
    /// updates as [`ChangeStreamOptions::full_document`] asks.
    pub fn full_document(&self) -> Option<Doc<'a>> {
        self.doc.get::<Option<Doc<'a>>>("fullDocument").ok().flatten()
    }

    /// The document before the change, as
    /// [`ChangeStreamOptions::full_document_before_change`] asks.
    pub fn full_document_before_change(&self) -> Option<Doc<'a>> {
        self.doc.get::<Option<Doc<'a>>>("fullDocumentBeforeChange").ok().flatten()
    }

    /// What an update changed.
    pub fn update_description(&self) -> Option<UpdateDescription<'a>> {
        let u = self.doc.get::<Option<Doc<'a>>>("updateDescription").ok().flatten()?;
        Some(UpdateDescription {
            updated_fields: u.get::<Option<Doc<'a>>>("updatedFields").ok().flatten().unwrap_or_default(),
            removed_fields: u.get::<Option<Array<'a>>>("removedFields").ok().flatten().unwrap_or_default(),
            truncated_arrays: u.get::<Option<Array<'a>>>("truncatedArrays").ok().flatten(),
        })
    }

    /// When the change happened, as the oplog orders it.
    pub fn cluster_time(&self) -> Option<Timestamp> {
        self.doc.get::<Option<Timestamp>>("clusterTime").ok().flatten()
    }

    /// The server's wall clock time of the change (MongoDB 6.0 and newer).
    pub fn wall_time(&self) -> Option<DateTime> {
        self.doc.get::<Option<DateTime>>("wallTime").ok().flatten()
    }

    /// The transaction's number, for a change made in one.
    pub fn txn_number(&self) -> Option<i64> {
        self.doc.get::<Option<i64>>("txnNumber").ok().flatten()
    }

    /// The session of the transaction, for a change made in one.
    pub fn lsid(&self) -> Option<Doc<'a>> {
        self.doc.get::<Option<Doc<'a>>>("lsid").ok().flatten()
    }
}

// ---- the stream's state --------------------------------------------------------

/// Errors after which the stream is resumed rather than given up.
fn resumable(e: &Error) -> bool {
    e.is_retryable()
        || matches!(
            e.code(),
            Some(
                code::CURSOR_NOT_FOUND
                    | 63    // StaleShardVersion
                    | 133   // FailedToSatisfyReadPreference
                    | 150   // StaleEpoch
                    | 234   // RetryChangeStream
                    | 262   // ExceededTimeLimit
                    | 13388 // StaleConfig
            )
        )
}

/// What a stream keeps between events.
pub(crate) struct WatchState {
    target: Target,
    opts: ChangeStreamOptions,
    /// For a new connection, to resume on.
    config: Option<Arc<Config>>,
    id: i64,
    /// Where the batch's array lies in the read buffer, and the next
    /// element.
    batch: (usize, usize),
    pos: usize,
    /// The batch's `postBatchResumeToken`, in the read buffer.
    pbrt: (usize, usize),
    /// The latest token, as BSON bytes; empty for none.
    token: Vec<u8>,
    /// Whether an event has been delivered: until one has, a stream asked
    /// to start after a token resumes with `startAfter`.
    delivered: bool,
    /// The cluster time the stream started at, to resume at with no token.
    op_time: Option<Timestamp>,
    ended: bool,
}

/// Where `inner`, a slice of `outer`, lies in it.
fn offset(outer: &[u8], inner: &[u8]) -> (usize, usize) {
    let s = (inner.as_ptr() as usize).wrapping_sub(outer.as_ptr() as usize);
    (s, s + inner.len())
}

impl WatchState {
    pub(crate) async fn start<S: Connect>(
        core: &mut Core<S>,
        target: Target,
        opts: &ChangeStreamOptions,
    ) -> Result<Self> {
        let mut token = Vec::new();
        if let Some(t) = opts.resume_after.as_ref().or(opts.start_after.as_ref()) {
            token.extend_from_slice(t.as_bytes());
        }
        let mut st = WatchState {
            target,
            opts: opts.clone(),
            config: core.config.clone(),
            id: 0,
            batch: (0, 0),
            pos: 0,
            pbrt: (0, 0),
            token,
            delivered: false,
            op_time: opts.start_at,
            ended: false,
        };
        st.aggregate(core).await?;
        Ok(st)
    }

    /// Opens the server's cursor: the first time, or to resume.
    async fn aggregate<S: Connect>(&mut self, core: &mut Core<S>) -> Result<()> {
        core.check()?;
        let (db, coll): (&str, Option<&str>) = match &self.target {
            Target::Collection(d, c) => (d, Some(c)),
            Target::Database(d) => (d, None),
            Target::Cluster => ("admin", None),
        };
        let o = &self.opts;
        let token = Doc::from_bytes(&self.token).ok().filter(|_| !self.token.is_empty());
        let start_after = o.start_after.is_some() && !self.delivered;
        let op_time = self.op_time;
        let cluster = matches!(self.target, Target::Cluster);
        let start = core.command(db, Concern::None, |w: &mut Writer<'_>| {
            match coll {
                Some(c) => w.string("aggregate", c),
                None => w.int32("aggregate", 1),
            }
            let p = w.open_array("pipeline");
            let s = w.open_document("0");
            let cs = w.open_document("$changeStream");
            if let Some(f) = o.full_document {
                w.string("fullDocument", f.as_str());
            }
            if let Some(f) = o.before {
                w.string("fullDocumentBeforeChange", f.as_str());
            }
            match (token, op_time) {
                (Some(t), _) if start_after => w.document("startAfter", &t),
                (Some(t), _) => w.document("resumeAfter", &t),
                (None, Some(ts)) => ts.write_bson("startAtOperationTime", w),
                (None, None) => {}
            }
            if cluster {
                w.boolean("allChangesForCluster", true);
            }
            if o.expanded {
                w.boolean("showExpandedEvents", true);
            }
            w.close(cs);
            w.close(s);
            if let Some(stages) = &o.pipeline {
                if let Ok(Some(a)) = stages.as_doc().get::<Option<Array<'_>>>("p") {
                    let mut k = IndexKey::new();
                    k.incr();
                    for stage in a.docs() {
                        match stage {
                            Ok(d) => w.document(k.as_str(), &d),
                            Err(_) => w.fail("a pipeline stage that is not a document"),
                        }
                        k.incr();
                    }
                }
            }
            w.close(p);
            let c = w.open_document("cursor");
            if o.batch_size > 0 {
                w.int32("batchSize", o.batch_size.min(i32::MAX as u32) as i32);
            }
            w.close(c);
        })?;
        core.exchange(start).await?;
        if self.op_time.is_none() && self.token.is_empty() {
            self.op_time = core.reply().get::<Option<Timestamp>>("operationTime")?;
        }
        self.read_batch(core, true)
    }

    /// Takes the cursor of the reply in hand.
    fn read_batch<S: Connect>(&mut self, core: &mut Core<S>, first: bool) -> Result<()> {
        let ns = {
            let buf = &core.io.buf;
            let d = core.reply();
            let c: Doc = d.get("cursor")?;
            self.id = c.get("id")?;
            let batch: Array = c.get(if first { "firstBatch" } else { "nextBatch" })?;
            self.batch = offset(buf, batch.as_doc().as_bytes());
            self.pos = self.batch.0 + 4;
            self.pbrt = match c.get::<Option<Doc>>("postBatchResumeToken")? {
                Some(t) => offset(buf, t.as_bytes()),
                None => (0, 0),
            };
            if first && self.id != 0 { Some(offset(buf, c.get::<&str>("ns")?.as_bytes())) } else { None }
        };
        let buf = &core.io.buf;
        if let Some((s, e)) = ns {
            core.cur_ns.clear();
            core.cur_ns.push_str(std::str::from_utf8(buf.get(s..e).unwrap_or_default()).unwrap_or(""));
        }
        if !self.ready() {
            self.take_pbrt(buf);
        }
        Ok(())
    }

    fn take_pbrt(&mut self, buf: &[u8]) {
        if self.pbrt.1 > self.pbrt.0 {
            if let Some(t) = buf.get(self.pbrt.0..self.pbrt.1) {
                self.token.clear();
                self.token.extend_from_slice(t);
            }
        }
    }

    fn ready(&self) -> bool {
        self.pos + 1 < self.batch.1
    }

    pub(crate) fn resume_token(&self) -> Option<ResumeToken> {
        if self.token.is_empty() {
            return None;
        }
        DocBuf::from_bytes(self.token.clone()).ok().map(ResumeToken)
    }

    pub(crate) fn token_doc(&self) -> Option<Doc<'_>> {
        Doc::from_bytes(&self.token).ok().filter(|_| !self.token.is_empty())
    }

    pub(crate) fn is_ended(&self) -> bool {
        self.ended
    }

    /// The next event; `None` once the stream has ended or `deadline`
    /// passes.
    pub(crate) async fn next<'a, S: Connect>(
        &'a mut self,
        core: &'a mut Core<S>,
        deadline: Option<Instant>,
    ) -> Result<Option<ChangeEvent<'a>>> {
        if core.is_closed() {
            return Err(Error::Closed);
        }
        let mut retried = false;
        while !self.ready() {
            if self.id == 0 {
                self.ended = true;
                return Ok(None);
            }
            let mut wait = self.opts.max_await;
            if let Some(d) = deadline {
                let left = d.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Ok(None);
                }
                wait = wait.min(left);
            }
            match self.get_more(core, wait).await {
                Ok(()) => retried = false,
                Err(e) if resumable(&e) && !retried && self.config.is_some() => {
                    retried = true;
                    if let Err(e) = self.resume(core).await {
                        self.ended = true;
                        return Err(e);
                    }
                }
                Err(e) => {
                    self.ended = true;
                    self.id = 0;
                    return Err(e);
                }
            }
        }
        // The next event of the batch.
        let (s, end) = self.batch;
        let buf = &core.io.buf;
        let b = buf.get(s..end).unwrap_or_default();
        let mut it = DocIter::new(iter_at(b, self.pos - s));
        let doc = match it.next() {
            Some(Ok(d)) => d,
            Some(Err(e)) => {
                self.pos = end;
                return Err(e);
            }
            None => {
                self.pos = end;
                return Err(Error::Protocol("a cursor batch that ended early"));
            }
        };
        self.pos = s + it.pos();
        let id: Doc = match doc.get("_id") {
            Ok(id) => id,
            Err(_) => {
                return Err(Error::Usage("a change event without its _id: a pipeline stage removed the resume token"));
            }
        };
        self.token.clear();
        self.token.extend_from_slice(id.as_bytes());
        self.delivered = true;
        if !self.ready() {
            self.take_pbrt(buf);
        }
        let ev = ChangeEvent { doc };
        if ev.is_invalidate() {
            self.ended = true;
        }
        Ok(Some(ev))
    }

    async fn get_more<S: Connect>(&mut self, core: &mut Core<S>, wait: Duration) -> Result<()> {
        core.check()?;
        let ns = std::mem::take(&mut core.cur_ns);
        let (db, coll) = ns.split_once('.').unwrap_or((&ns, ""));
        let ms = i64::try_from(wait.as_millis()).unwrap_or(i64::MAX).max(1);
        let id = self.id;
        let batch_size = self.opts.batch_size;
        let start = core.command(db, Concern::None, |w| {
            w.int64("getMore", id);
            w.string("collection", coll);
            if batch_size > 0 {
                w.int32("batchSize", batch_size.min(i32::MAX as u32) as i32);
            }
            w.int64("maxTimeMS", ms);
        });
        core.cur_ns = ns;
        let start = start?;
        // The reply comes once the wait is over: bound the socket by it.
        let io_timeout = core.config.as_ref().and_then(|c| c.io_timeout);
        core.io.stream.set_timeout(Some(wait + self.opts.server_timeout)).map_err(Error::Io)?;
        let r = core.exchange(start).await;
        if !core.is_closed() {
            core.io.stream.set_timeout(io_timeout).map_err(Error::Io)?;
        }
        r?;
        self.read_batch(core, false)
    }

    /// Opens the stream again after a resumable error, on a new connection
    /// if the old one is gone.
    async fn resume<S: Connect>(&mut self, core: &mut Core<S>) -> Result<()> {
        if self.id != 0 && !core.is_closed() {
            // The server's cursor may still be open: kill it with the next
            // request.
            core.kill_id = self.id;
            core.kill_ns.clear();
            core.kill_ns.push_str(&core.cur_ns);
        }
        self.id = 0;
        self.batch = (0, 0);
        self.pos = 0;
        self.pbrt = (0, 0);
        if core.is_closed() {
            let config = self.config.clone().ok_or(Error::Closed)?;
            *core = Core::connect_config(&config).await?;
        }
        self.aggregate(core).await
    }
}
