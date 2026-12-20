//! Change data capture from Redis: stream entries, and keyspace events.
//!
//! # Streams
//!
//! [`EntryStream`](crate::EntryStream) reads the entries added to streams
//! with `XREAD`, waiting on the server (`BLOCK`) while there are none, or as
//! a consumer of a consumer group with `XREADGROUP`. Every entry is an
//! [`Op::Insert`] into the table named for its stream, its fields read in
//! place. After the entries of each read comes a [`Commit`]: its
//! [`position`](Commit::position), the last entry read of every stream, is
//! what to save; [`EntryOptions::after`] resumes after it. A stream trimmed
//! past a position resumes at its first entry left.
//!
//! In a consumer group the server keeps the group's progress, and each
//! entry goes to one consumer of the group. Entries delivered to this
//! consumer before and never acknowledged come again first;
//! [`ack`](crate::EntryStream::ack) acknowledges every entry handed on so
//! far, with `XACK` sent in the same write as the next read.
//!
//! # Keyspace events
//!
//! [`KeyspaceStream`](crate::KeyspaceStream) follows keyspace
//! notifications: which key changed and how, not to what. The server keeps
//! none, so a stream hears only what happens while it is connected and has
//! no position. An event that removes the key (`del`, `expired`, `evicted`,
//! `rename_from`) is an [`Op::Delete`], `new` and `rename_to` an
//! [`Op::Insert`], any other an [`Op::Update`]. In a cluster each node
//! notifies of its own keys only: follow each node.
//!
//! Once warm, reading an entry or an event allocates nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::resp::{self, Pairs, Reply};
use dbio_core::connect::Connect;
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use dbio_core::cdc::{Op, Table};

// ---- entry ids and positions ------------------------------------------------

/// A stream entry's ID: milliseconds and a sequence number.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryId {
    /// The milliseconds part: when the entry was added, for an ID the
    /// server made.
    pub ms: u64,
    /// The sequence number within the millisecond.
    pub seq: u64,
}

impl EntryId {
    /// Parses `ms-seq`, or `ms` alone.
    pub fn parse(b: &[u8]) -> Option<EntryId> {
        let num = |d: &[u8]| -> Option<u64> {
            if d.is_empty() || d.len() > 20 {
                return None;
            }
            d.iter().try_fold(0u64, |v, &c| {
                if c.is_ascii_digit() { v.checked_mul(10)?.checked_add(u64::from(c - b'0')) } else { None }
            })
        };
        match b.iter().position(|&c| c == b'-') {
            Some(i) => Some(EntryId { ms: num(b.get(..i)?)?, seq: num(b.get(i + 1..)?)? }),
            None => Some(EntryId { ms: num(b)?, seq: 0 }),
        }
    }

    /// When the entry was added, from the milliseconds part.
    pub fn time(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.ms)
    }

    /// Writes `ms-seq` into `out`; returns its length.
    pub(crate) fn text(&self, out: &mut [u8; 48]) -> usize {
        let mut a = [0u8; 32];
        let n = resp::itoa(self.ms, false, &mut a);
        let mut b = [0u8; 32];
        let m = resp::itoa(self.seq, false, &mut b);
        let mut at = 0;
        for &c in a.get(..n).unwrap_or_default().iter().chain(b"-").chain(b.get(..m).unwrap_or_default()) {
            if let Some(slot) = out.get_mut(at) {
                *slot = c;
                at += 1;
            }
        }
        at
    }
}

impl fmt::Display for EntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

impl std::str::FromStr for EntryId {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        EntryId::parse(s.as_bytes()).ok_or(Error::Usage("a stream entry ID is ms-seq"))
    }
}

/// Where an [`EntryStream`](crate::EntryStream) resumes: the last entry read
/// of each stream. Prints as `stream=ms-seq,...`, with `%`, `,` and `=` in
/// a stream's name escaped as `%25`, `%2C` and `%3D`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamPosition {
    ids: Vec<(String, EntryId)>,
}

impl StreamPosition {
    /// The last entry read of `stream`.
    pub fn get(&self, stream: &str) -> Option<EntryId> {
        self.ids.iter().find(|(s, _)| s == stream).map(|(_, id)| *id)
    }

    /// Each stream and its last entry read.
    pub fn iter(&self) -> impl Iterator<Item = (&str, EntryId)> {
        self.ids.iter().map(|(s, id)| (s.as_str(), *id))
    }
}

impl fmt::Display for StreamPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_position(f, self.iter())
    }
}

fn write_position<'a>(f: &mut impl fmt::Write, ids: impl Iterator<Item = (&'a str, EntryId)>) -> fmt::Result {
    for (i, (s, id)) in ids.enumerate() {
        if i > 0 {
            f.write_char(',')?;
        }
        for c in s.chars() {
            match c {
                '%' => f.write_str("%25")?,
                ',' => f.write_str("%2C")?,
                '=' => f.write_str("%3D")?,
                c => f.write_char(c)?,
            }
        }
        write!(f, "={id}")?;
    }
    Ok(())
}

impl std::str::FromStr for StreamPosition {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        const BAD: Error = Error::Usage("a stream position is stream=ms-seq,...");
        let mut ids = Vec::new();
        for part in s.split(',').filter(|p| !p.is_empty()) {
            let (name, id) = part.rsplit_once('=').ok_or(BAD)?;
            let mut out = String::with_capacity(name.len());
            let mut rest = name;
            while let Some(i) = rest.find('%') {
                out.push_str(rest.get(..i).ok_or(BAD)?);
                let code = rest.get(i + 1..i + 3).ok_or(BAD)?;
                out.push(match code {
                    "25" => '%',
                    "2C" | "2c" => ',',
                    "3D" | "3d" => '=',
                    _ => return Err(BAD),
                });
                rest = rest.get(i + 3..).ok_or(BAD)?;
            }
            out.push_str(rest);
            ids.push((out, id.parse()?));
        }
        if ids.is_empty() {
            return Err(BAD);
        }
        Ok(StreamPosition { ids })
    }
}

impl dbio_core::cdc::Position for StreamPosition {}

// ---- options ----------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    Now,
    Beginning,
    After(StreamPosition),
}

/// What an [`EntryStream`](crate::EntryStream) reads.
#[derive(Clone, Debug)]
pub struct EntryOptions {
    pub(crate) streams: Vec<String>,
    pub(crate) group: Option<(String, String)>,
    pub(crate) create_group: bool,
    pub(crate) start: Start,
    pub(crate) count: u32,
    pub(crate) block: Duration,
}

impl EntryOptions {
    /// Reads the entries added to these streams from now on.
    pub fn new(streams: &[&str]) -> Self {
        EntryOptions {
            streams: streams.iter().map(|s| (*s).to_owned()).collect(),
            group: None,
            create_group: false,
            start: Start::Now,
            count: 512,
            block: Duration::from_secs(5),
        }
    }

    /// Reads as `consumer` of the consumer group `group`: the server keeps
    /// the group's progress, and the stream acknowledges with
    /// [`ack`](crate::EntryStream::ack).
    pub fn group(&mut self, group: &str, consumer: &str) -> &mut Self {
        self.group = Some((group.to_owned(), consumer.to_owned()));
        self
    }

    /// Creates the group, and the streams, if they do not exist yet,
    /// starting at the streams' ends, or their starts with
    /// [`from_beginning`](Self::from_beginning).
    pub fn create_group(&mut self) -> &mut Self {
        self.create_group = true;
        self
    }

    /// Reads every entry the streams hold, not only those from now.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// Resumes after a [`Commit::position`]; without a group only, which
    /// keeps its own.
    pub fn after(&mut self, position: StreamPosition) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// The most entries one read takes: 512 by default.
    pub fn count(&mut self, n: u32) -> &mut Self {
        self.count = n.max(1);
        self
    }

    /// How long one read waits on the server for entries: 5 seconds by
    /// default, between 1 ms and a minute.
    pub fn block(&mut self, d: Duration) -> &mut Self {
        self.block = d.clamp(Duration::from_millis(1), Duration::from_secs(60));
        self
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.streams.is_empty() {
            return Err(Error::Usage("an entry stream reads at least one stream"));
        }
        for (i, s) in self.streams.iter().enumerate() {
            if self.streams.iter().skip(i + 1).any(|t| t == s) {
                return Err(Error::Usage("a stream is named twice"));
            }
        }
        if let Start::After(p) = &self.start {
            if self.group.is_some() {
                return Err(Error::Usage("a consumer group keeps its own position"));
            }
            if self.streams.iter().any(|s| p.get(s).is_none()) {
                return Err(Error::Usage("the position has no entry ID for a stream read"));
            }
        }
        Ok(())
    }
}

/// What a [`KeyspaceStream`](crate::KeyspaceStream) follows.
#[derive(Clone, Debug)]
pub struct KeyspaceOptions {
    pub(crate) pattern: String,
    pub(crate) configure: Option<String>,
}

impl Default for KeyspaceOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl KeyspaceOptions {
    /// Every key of the connection's database.
    pub fn new() -> Self {
        KeyspaceOptions { pattern: "*".to_owned(), configure: None }
    }

    /// The keys matching `pattern`, as `KEYS` matches.
    pub fn pattern(&mut self, pattern: &str) -> &mut Self {
        self.pattern = if pattern.is_empty() { "*".to_owned() } else { pattern.to_owned() };
        self
    }

    /// Turns keyspace notifications on with `CONFIG SET
    /// notify-keyspace-events`, to these flags (such as `KA`). Without it
    /// the server must have them on, with `K` and the event classes wanted.
    pub fn configure(&mut self, flags: &str) -> &mut Self {
        self.configure = Some(flags.to_owned());
        self
    }
}

// ---- events -----------------------------------------------------------------

/// An entry read, or the end of a read.
#[derive(Debug)]
pub enum Event<'a> {
    /// An entry added to a stream.
    Change(Entry<'a>),
    /// The entries of a read came before; its position resumes after them.
    Commit(Commit<'a>),
}

/// An entry of a stream, read in place.
#[derive(Clone, Copy, Debug)]
pub struct Entry<'a> {
    stream: &'a str,
    db: &'a str,
    id: EntryId,
    fields: Reply<'a>,
}

impl<'a> Entry<'a> {
    /// What the change did: an entry is always added.
    pub fn op(&self) -> Op {
        Op::Insert
    }

    /// The stream as a table, in the connection's database.
    pub fn table(&self) -> Table<'a> {
        Table { database: self.db, schema: "", table: self.stream }
    }

    /// The stream's key.
    pub fn stream(&self) -> &'a str {
        self.stream
    }

    /// The entry's ID.
    pub fn id(&self) -> EntryId {
        self.id
    }

    /// When it was added: its ID's milliseconds.
    pub fn time(&self) -> SystemTime {
        self.id.time()
    }

    /// Its fields and values, in order.
    pub fn fields(&self) -> Pairs<'a> {
        self.fields.pairs()
    }

    /// The value of a field.
    pub fn field(&self, name: &str) -> Option<Reply<'a>> {
        self.fields.field(name)
    }

    /// How many fields it has.
    pub fn len(&self) -> usize {
        self.fields.len() / if self.fields.marker() == b'%' { 1 } else { 2 }
    }

    /// Whether it has no fields.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// After the entries of a read.
#[derive(Clone, Copy, Debug)]
pub struct Commit<'a> {
    streams: &'a [String],
    last: &'a [EntryId],
}

impl Commit<'_> {
    /// What to save: [`EntryOptions::after`] resumes after the entries read
    /// so far. It copies the stream names; [`ids`](Self::ids) does not.
    pub fn position(&self) -> StreamPosition {
        StreamPosition { ids: self.ids().map(|(s, id)| (s.to_owned(), id)).collect() }
    }

    /// The last entry read of each stream.
    pub fn ids(&self) -> impl Iterator<Item = (&str, EntryId)> {
        self.streams.iter().map(String::as_str).zip(self.last.iter().copied())
    }

    /// Writes the position's text, as [`StreamPosition`] prints it, without
    /// copying the names.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        write_position(out, self.ids())
    }
}

/// A keyspace event: a key changed.
#[derive(Clone, Copy, Debug)]
pub struct KeyChange<'a> {
    key: &'a [u8],
    event: &'a str,
    db: &'a str,
}

impl<'a> KeyChange<'a> {
    pub(crate) fn new(key: &'a [u8], event: &'a str, db: &'a str) -> Self {
        KeyChange { key, event, db }
    }

    /// What the change did, from the event.
    pub fn op(&self) -> Op {
        match self.event {
            "del" | "expired" | "evicted" | "rename_from" | "unlink" => Op::Delete,
            "new" | "rename_to" => Op::Insert,
            _ => Op::Update,
        }
    }

    /// The key's database, as `database`.
    pub fn table(&self) -> Table<'a> {
        Table { database: self.db, schema: "", table: "" }
    }

    /// The key.
    pub fn key(&self) -> &'a [u8] {
        self.key
    }

    /// The key as UTF-8, if it is.
    pub fn key_str(&self) -> Option<&'a str> {
        std::str::from_utf8(self.key).ok()
    }

    /// The event, such as `set`, `hset`, `lpush`, `expire` or `expired`.
    pub fn event(&self) -> &'a str {
        self.event
    }
}

// ---- the entry stream's state -----------------------------------------------

/// What an entry stream holds between reads.
#[derive(Debug)]
pub(crate) struct EntryState {
    pub(crate) streams: Vec<String>,
    /// The last entry handed on from each stream; for a group reading its
    /// history, where that read goes on from.
    pub(crate) last: Vec<EntryId>,
    /// For a group, the streams whose history (entries delivered to this
    /// consumer and not acknowledged) is still to be read.
    pub(crate) history: Vec<bool>,
    pub(crate) group: Option<(String, String)>,
    pub(crate) count: u32,
    pub(crate) db: String,
    /// The last read's reply, in the connection's read buffer, and its
    /// entries: stream, start and end in it.
    pub(crate) reply: (usize, usize),
    entries: Vec<[u32; 3]>,
    pos: usize,
    commit_owed: bool,
    /// Entries handed on and not yet acknowledged, for a group; the first
    /// `acked` of them are to be acknowledged with the next read.
    pending: Vec<(u32, EntryId)>,
    acked: usize,
    /// Which streams the last read had entries of.
    got: Vec<bool>,
}

impl EntryState {
    pub(crate) fn new(opts: &EntryOptions, db: u32) -> Self {
        let n = opts.streams.len();
        let mut last = vec![EntryId::default(); n];
        if let Start::After(p) = &opts.start {
            for (s, l) in opts.streams.iter().zip(last.iter_mut()) {
                *l = p.get(s).unwrap_or_default();
            }
        }
        EntryState {
            streams: opts.streams.clone(),
            last,
            history: vec![opts.group.is_some(); n],
            group: opts.group.clone(),
            count: opts.count,
            db: db.to_string(),
            reply: (0, 0),
            entries: Vec::new(),
            pos: 0,
            commit_owed: false,
            pending: Vec::new(),
            acked: 0,
            got: vec![false; n],
        }
    }

    pub(crate) fn has_ready(&self) -> bool {
        self.pos < self.entries.len() || self.commit_owed
    }

    /// Whether the next read is of a group's history, which does not wait.
    pub(crate) fn in_history(&self) -> bool {
        self.history.iter().any(|&h| h)
    }

    /// Marks every entry handed on so far to be acknowledged.
    pub(crate) fn ack(&mut self) {
        self.acked = self.pending.len();
    }

    pub(crate) fn acks_owed(&self) -> bool {
        self.acked > 0
    }

    /// Writes the `XACK`s owed, one per stream; returns how many.
    fn write_acks(&self, buf: &mut Vec<u8>) -> usize {
        let Some((group, _)) = &self.group else { return 0 };
        let acked = self.pending.get(..self.acked).unwrap_or_default();
        let mut n = 0;
        for (i, stream) in self.streams.iter().enumerate() {
            let k = acked.iter().filter(|(s, _)| *s as usize == i).count();
            if k == 0 {
                continue;
            }
            resp::header(buf, b'*', 3 + k);
            resp::bulk(buf, b"XACK");
            resp::bulk(buf, stream.as_bytes());
            resp::bulk(buf, group.as_bytes());
            for (_, id) in acked.iter().filter(|(s, _)| *s as usize == i) {
                put_id(buf, *id);
            }
            n += 1;
        }
        n
    }

    /// Writes the next read: `XREAD`, or `XREADGROUP` of the history still
    /// to read or of new entries.
    fn write_read(&self, buf: &mut Vec<u8>, block_ms: Option<u64>) {
        let history = self.in_history();
        let block = if history { None } else { block_ms };
        let named = |i: usize| !history || self.history.get(i).copied().unwrap_or(false);
        let m = (0..self.streams.len()).filter(|&i| named(i)).count();
        let lead = match &self.group {
            Some(_) => 4,
            None => 1,
        };
        resp::header(buf, b'*', lead + 2 + if block.is_some() { 2 } else { 0 } + 1 + 2 * m);
        match &self.group {
            Some((g, c)) => {
                resp::bulk(buf, b"XREADGROUP");
                resp::bulk(buf, b"GROUP");
                resp::bulk(buf, g.as_bytes());
                resp::bulk(buf, c.as_bytes());
            }
            None => resp::bulk(buf, b"XREAD"),
        }
        resp::bulk(buf, b"COUNT");
        put_num(buf, u64::from(self.count));
        if let Some(ms) = block {
            resp::bulk(buf, b"BLOCK");
            put_num(buf, ms);
        }
        resp::bulk(buf, b"STREAMS");
        for (i, s) in self.streams.iter().enumerate() {
            if named(i) {
                resp::bulk(buf, s.as_bytes());
            }
        }
        for (i, id) in self.last.iter().enumerate() {
            if !named(i) {
                continue;
            }
            if self.group.is_some() && !history {
                resp::bulk(buf, b">");
            } else {
                put_id(buf, *id);
            }
        }
    }

    /// Takes a read's reply: finds its entries.
    fn take(&mut self, body: &[u8], span: (usize, usize)) -> Result<()> {
        // The acknowledgements went with the read.
        self.pending.drain(..self.acked.min(self.pending.len()));
        self.acked = 0;
        self.reply = span;
        self.entries.clear();
        self.pos = 0;
        let history = self.in_history();
        let mut got = std::mem::take(&mut self.got);
        got.iter_mut().for_each(|g| *g = false);
        let r = Reply::new(body);
        let base = body.as_ptr() as usize;
        let mut add = |this: &mut Self, name: Reply<'_>, entries: Reply<'_>| -> Result<()> {
            let name = name.as_bytes().ok_or(Error::Protocol("a stream reply without the stream's name"))?;
            let Some(i) = this.streams.iter().position(|s| s.as_bytes() == name) else { return Ok(()) };
            if let Some(g) = got.get_mut(i) {
                *g = !entries.is_empty();
            }
            for e in entries.iter() {
                let raw = e.raw();
                let start = (raw.as_ptr() as usize)
                    .checked_sub(base)
                    .filter(|s| s + raw.len() <= body.len() && !raw.is_empty())
                    .ok_or(Error::Protocol("a stream entry outside its reply"))?;
                let end = start + raw.len();
                let id = e.get(0).and_then(|id| id.as_bytes()).and_then(EntryId::parse);
                let id = id.ok_or(Error::Protocol("a stream entry without an ID"))?;
                if history {
                    // The next read of history goes on after it.
                    if let Some(l) = this.last.get_mut(i) {
                        *l = id;
                    }
                }
                this.entries.push([i as u32, start as u32, end as u32]);
            }
            Ok(())
        };
        let res = match r.marker() {
            b'%' => r.pairs().try_for_each(|(name, entries)| add(self, name, entries)),
            b'*' if !r.is_null() => r.iter().try_for_each(|pair| match (pair.get(0), pair.get(1)) {
                (Some(name), Some(entries)) => add(self, name, entries),
                _ => Err(Error::Protocol("a stream reply is not a stream and its entries")),
            }),
            // Nothing came before the wait ran out.
            _ if r.is_null() => Ok(()),
            _ => Err(Error::Protocol("a stream reply of an unexpected type")),
        };
        self.got = got;
        if let Err(e) = res {
            self.entries.clear();
            return Err(e);
        }
        if history {
            for (i, h) in self.history.iter_mut().enumerate() {
                // A stream whose history came empty is read: new entries
                // next.
                if *h && !self.got.get(i).copied().unwrap_or(false) {
                    *h = false;
                }
            }
        }
        self.commit_owed = !self.entries.is_empty();
        Ok(())
    }

    /// The next event of the read taken; `body` is its reply.
    pub(crate) fn pop<'a>(&'a mut self, body: &'a [u8]) -> Option<Event<'a>> {
        loop {
            let Some(&[i, s, e]) = self.entries.get(self.pos) else {
                if self.commit_owed {
                    self.commit_owed = false;
                    return Some(Event::Commit(Commit { streams: &self.streams, last: &self.last }));
                }
                return None;
            };
            self.pos += 1;
            let entry = Reply::new(body.get(s as usize..e as usize)?);
            let id = entry.get(0).and_then(|id| id.as_bytes()).and_then(EntryId::parse)?;
            if self.group.is_some() {
                self.pending.push((i, id));
            } else if let Some(l) = self.last.get_mut(i as usize) {
                *l = id;
            }
            // An entry delivered before and deleted since has no fields.
            let fields = match entry.get(1) {
                Some(f) if !f.is_null() => f,
                _ => continue,
            };
            let stream = self.streams.get(i as usize)?;
            return Some(Event::Change(Entry { stream, db: &self.db, id, fields }));
        }
    }
}

fn put_num(buf: &mut Vec<u8>, v: u64) {
    let mut tmp = [0u8; 32];
    let n = resp::itoa(v, false, &mut tmp);
    resp::bulk(buf, tmp.get(..n).unwrap_or_default());
}

fn put_id(buf: &mut Vec<u8>, id: EntryId) {
    let mut tmp = [0u8; 48];
    let n = id.text(&mut tmp);
    resp::bulk(buf, tmp.get(..n).unwrap_or_default());
}

impl<S: Connect> Core<S> {
    /// One read of an entry stream, with the acknowledgements owed in the
    /// same write: waits on the server up to `block_ms` (none for a
    /// group's history).
    pub(crate) async fn entry_read(&mut self, st: &mut EntryState, block_ms: Option<u64>) -> Result<()> {
        self.check().await?;
        let acks = st.write_acks(&mut self.io.wbuf);
        st.write_read(&mut self.io.wbuf, block_ms);
        // The server answers a blocked read when the wait is over: the
        // socket waits that long and the I/O timeout more.
        let waits = block_ms.filter(|_| !st.in_history()).map(Duration::from_millis);
        let io = self.io_timeout;
        if let (Some(w), Some(t)) = (waits, io) {
            self.set_timeout(Some(w + t))?;
        }
        let r = self.entry_exchange(acks).await;
        if waits.is_some() && io.is_some() {
            self.set_timeout(io)?;
        }
        let span = r?;
        let body = self.io.body(span.0, span.1);
        if let Some(e) = crate::conn::error_of(body) {
            return Err(e);
        }
        st.take(body, span)
    }

    async fn entry_exchange(&mut self, acks: usize) -> Result<(usize, usize)> {
        let w = self.io.flush().await;
        w.map_err(|e| self.fatal(e))?;
        let mut first = Ok(());
        for _ in 0..acks {
            let (s, e) = self.read().await?;
            if let (Some(err), true) = (crate::conn::error_of(self.io.body(s, e)), first.is_ok()) {
                first = Err(err);
            }
        }
        let span = self.read().await?;
        first.map(|_| span)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_and_positions() {
        assert_eq!(EntryId::parse(b"1700000000000-5"), Some(EntryId { ms: 1_700_000_000_000, seq: 5 }));
        assert_eq!(EntryId::parse(b"42"), Some(EntryId { ms: 42, seq: 0 }));
        for bad in [&b""[..], b"-", b"1-", b"a-1", b"1-2-3", b"99999999999999999999999-0"] {
            assert_eq!(EntryId::parse(bad), None, "{bad:?}");
        }
        let id = EntryId { ms: u64::MAX, seq: u64::MAX };
        let mut t = [0u8; 48];
        let n = id.text(&mut t);
        assert_eq!(&t[..n], id.to_string().as_bytes());
        assert_eq!(id.to_string().parse::<EntryId>().unwrap(), id);
        let p = StreamPosition {
            ids: vec![("a".into(), EntryId { ms: 1, seq: 2 }), ("x,y=z%".into(), EntryId { ms: 3, seq: 0 })],
        };
        let text = p.to_string();
        assert_eq!(text, "a=1-2,x%2Cy%3Dz%25=3-0");
        assert_eq!(text.parse::<StreamPosition>().unwrap(), p);
        for bad in ["", "a", "a=x", "a%=1-0", "a%zz=1-0"] {
            assert!(bad.parse::<StreamPosition>().is_err(), "{bad}");
        }
    }

    #[test]
    fn options() {
        assert!(EntryOptions::new(&[]).check().is_err());
        assert!(EntryOptions::new(&["a", "a"]).check().is_err());
        let mut o = EntryOptions::new(&["a", "b"]);
        o.after("a=1-0".parse().unwrap());
        assert!(o.check().is_err(), "b has no ID");
        o.after("a=1-0,b=2-0".parse().unwrap());
        assert!(o.check().is_ok());
        o.group("g", "c");
        assert!(o.check().is_err(), "a group keeps its own position");
    }

    fn commands(buf: &[u8]) -> String {
        String::from_utf8_lossy(buf).replace("\r\n", " ")
    }

    #[test]
    fn reads_and_acks() {
        let o = EntryOptions::new(&["s1", "s2"]);
        let st = EntryState::new(&o, 0);
        let mut buf = Vec::new();
        st.write_read(&mut buf, Some(250));
        assert_eq!(
            commands(&buf),
            "*10 $5 XREAD $5 COUNT $3 512 $5 BLOCK $3 250 $7 STREAMS $2 s1 $2 s2 $3 0-0 $3 0-0 "
        );
        let mut o = EntryOptions::new(&["s1", "s2"]);
        o.group("g", "c").count(10);
        let mut st = EntryState::new(&o, 3);
        // History first, without waiting.
        buf.clear();
        st.write_read(&mut buf, Some(250));
        assert_eq!(
            commands(&buf),
            "*11 $10 XREADGROUP $5 GROUP $1 g $1 c $5 COUNT $2 10 $7 STREAMS $2 s1 $2 s2 $3 0-0 $3 0-0 "
        );
        // An empty history for s1: s2's is read on its own.
        let reply = b"*1\r\n*2\r\n$2\r\ns2\r\n*1\r\n*2\r\n$3\r\n5-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n";
        st.take(reply, (0, reply.len())).unwrap();
        assert_eq!(st.history, [false, true]);
        let Some(Event::Change(e)) = st.pop(reply) else { panic!() };
        assert_eq!((e.stream(), e.id(), e.table().database), ("s2", EntryId { ms: 5, seq: 1 }, "3"));
        assert_eq!(e.field("f").unwrap().as_str(), Some("v"));
        assert_eq!(e.len(), 1);
        assert!(matches!(st.pop(reply), Some(Event::Commit(_))));
        assert!(st.pop(reply).is_none());
        st.ack();
        buf.clear();
        assert_eq!(st.write_acks(&mut buf), 1);
        assert_eq!(commands(&buf), "*4 $4 XACK $2 s2 $1 g $3 5-1 ");
        buf.clear();
        st.write_read(&mut buf, Some(250));
        assert_eq!(commands(&buf), "*9 $10 XREADGROUP $5 GROUP $1 g $1 c $5 COUNT $2 10 $7 STREAMS $2 s2 $3 5-1 ");
        // History over: new entries, waiting on the server.
        st.take(b"_\r\n", (0, 3)).unwrap();
        assert!(st.pending.is_empty());
        assert!(!st.in_history());
        buf.clear();
        st.write_read(&mut buf, Some(250));
        assert_eq!(
            commands(&buf),
            "*13 $10 XREADGROUP $5 GROUP $1 g $1 c $5 COUNT $2 10 $5 BLOCK $3 250 $7 STREAMS $2 s1 $2 s2 $1 > $1 > "
        );
    }

    /// A reply of any shape, broken or not, is refused or read: no panic.
    #[test]
    fn broken_replies_never_panic() {
        let o = EntryOptions::new(&["s"]);
        let mut st = EntryState::new(&o, 0);
        let good = b"%1\r\n$1\r\ns\r\n*2\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n*2\r\n$3\r\n1-2\r\n_\r\n";
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..20_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let mut b = good.to_vec();
            let n = (x % 4) as usize + 1;
            for k in 0..n {
                let at = ((x >> (8 * k)) as usize) % b.len();
                b[at] = (x >> (16 + 8 * k)) as u8;
            }
            b.truncate(((x >> 40) as usize) % (b.len() + 1));
            if st.take(&b, (0, b.len())).is_ok() {
                while st.pop(&b).is_some() {}
            }
        }
        st.take(good, (0, good.len())).unwrap();
        let mut n = 0;
        while let Some(e) = st.pop(good) {
            n += 1;
            if let Event::Commit(c) = e {
                assert_eq!(c.position().to_string(), "s=1-2");
            }
        }
        // The deleted entry (null fields) is skipped.
        assert_eq!(n, 2);
    }
}
