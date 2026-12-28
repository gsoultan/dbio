//! Batches: many statements in one write and one round trip.
//!
//! A batch larger than two windows goes out a window at a time, the next
//! one once the replies to a window's statements have been read. Writing it
//! all before reading could block both sides for ever: the server stops
//! reading once its replies fill the socket, and the client never gets to
//! read them. A window ends at a statement and with a Flush, so that the
//! server sends the replies it holds while it waits for the next one.

use crate::conn::{Core, stale};
use crate::error::{DbError, Error, Result};
use crate::proto;
use crate::row::{FromRow, Params, Row, split_data_row};
use crate::types::FromSql;
use dbio_core::connect::Connect;

/// The bytes of a batch sent at a time. Two windows unread fit in the socket
/// buffers of both sides, so a write never waits on a server that waits on us.
const WINDOW: usize = 32 * 1024;

impl<S: Connect> Core<S> {
    pub(crate) fn batch_start(&mut self, sync_each: bool) {
        self.batch_sync_each = sync_each;
        self.batch_buf.clear();
        self.batch_slots.clear();
        self.batch_ends.clear();
        self.batch_sent = 0;
        // Statements the batch uses must survive the descriptions of the
        // ones after them.
        self.cache.guard = self.cache.clock() + 1;
    }

    /// Queues a statement into the batch buffer, describing it first if new.
    pub(crate) async fn batch_add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        let slot = match self.cache.lookup(sql) {
            Some(s) => s,
            None => self.describe(sql, false).await?,
        };
        let mark = self.batch_buf.len();
        if let Err(e) = Self::write_bind(&mut self.batch_buf, &mut self.formats, self.cache.info(slot)?, params) {
            self.batch_buf.truncate(mark);
            return Err(e);
        }
        self.batch_buf.extend_from_slice(if self.batch_sync_each { proto::EXECUTE_SYNC } else { proto::EXECUTE });
        self.batch_slots.push(slot);
        self.batch_ends.push(self.batch_buf.len());
        Ok(())
    }

    /// Ends a batch that will not be sent.
    pub(crate) fn batch_cancel(&mut self) {
        self.cache.guard = u64::MAX;
        self.batch_buf.clear();
        self.batch_slots.clear();
        self.batch_ends.clear();
    }

    /// Sends the queued batch. The results are then read with [`RawBatch`].
    pub(crate) async fn batch_send(&mut self) -> Result<RawBatch<'_, S>> {
        self.cache.guard = u64::MAX;
        self.check()?;
        let mut begin = self.write_begin();
        if self.batch_sync_each {
            if begin.take().is_some() {
                // Alone and answered first: behind a BEGIN the server refused,
                // statements with their own Sync would run, and commit, on
                // their own.
                self.io.wbuf.extend_from_slice(proto::SYNC);
                self.flush().await?;
                let r = self.read_begin().await;
                if let Err(e) = r {
                    self.batch_cancel();
                    return Err(e);
                }
                let (s, _) = self.expect(b'Z').await?;
                self.status = self.io.byte(s).unwrap_or(b'I');
            }
        } else {
            self.batch_buf.extend_from_slice(proto::SYNC);
        }
        self.batch_sent = 0;
        self.batch_sent_n = 0;
        self.batch_put(2 * WINDOW);
        self.flush().await?;
        if !self.batch_unsent() {
            self.batch_done();
        }
        let mut results = RawBatch { conn: self, next: 0, failed: None, done: false };
        if begin.is_some() {
            if let Err(e) = results.conn.read_begin().await {
                results.done = true;
                if results.conn.batch_unsent() {
                    results.conn.broken = true;
                    results.conn.batch_done();
                }
                return Err(e);
            }
        }
        Ok(results)
    }

    /// Whether a part of the batch is still to be sent.
    fn batch_unsent(&self) -> bool {
        self.batch_sent < self.batch_buf.len()
    }

    /// Puts the next statements of the batch, at least one and no more than
    /// `window` bytes unless one statement is larger, in the write buffer.
    fn batch_put(&mut self, window: usize) {
        let limit = self.batch_sent.saturating_add(window);
        let mut n = self.batch_sent_n;
        let mut end = self.batch_sent;
        while let Some(&e) = self.batch_ends.get(n) {
            if e > limit && n > self.batch_sent_n {
                break;
            }
            end = e;
            n += 1;
        }
        if n == self.batch_ends.len() {
            // The last statements go with the Sync.
            end = self.batch_buf.len();
        }
        self.io.wbuf.extend_from_slice(self.batch_buf.get(self.batch_sent..end).unwrap_or_default());
        if end < self.batch_buf.len() && !self.batch_sync_each {
            self.io.wbuf.extend_from_slice(proto::FLUSH);
        }
        self.batch_sent = end;
        self.batch_sent_n = n;
    }

    /// Sends windows of the batch until the statements after `acked` bytes,
    /// whose replies are all read, are no more than a window ahead and
    /// `need` bytes are out.
    async fn batch_window(&mut self, acked: usize, need: usize) -> Result<()> {
        while self.batch_unsent() && (self.batch_sent - acked.min(self.batch_sent) <= WINDOW || self.batch_sent < need)
        {
            self.batch_put(WINDOW);
            self.flush().await?;
        }
        if !self.batch_unsent() {
            self.batch_done();
        }
        Ok(())
    }

    /// Sends the rest of the batch: the server reads it all once it has
    /// failed, or replies to each statement before it reads too far.
    async fn batch_rest(&mut self) -> Result<()> {
        self.batch_window(usize::MAX, usize::MAX).await
    }

    /// Lets go of a batch's buffer once all of it is sent.
    fn batch_done(&mut self) {
        self.batch_sent = 0;
        self.batch_sent_n = 0;
        self.batch_buf.clear();
        // A batch of thousands of statements must not hold a buffer that size for ever.
        if self.batch_buf.capacity() > 1 << 20 {
            self.batch_buf.shrink_to(64 * 1024);
        }
    }
}

/// The results of a batch over any transport, read in order.
pub(crate) struct RawBatch<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    next: usize,
    /// The error that aborted the batch: later statements did not run.
    failed: Option<Box<DbError>>,
    pub(crate) done: bool,
}

impl<S: Connect> RawBatch<'_, S> {
    pub(crate) fn remaining(&self) -> usize {
        self.conn.batch_slots.len() - self.next
    }

    async fn begin_next(&mut self) -> Result<u32> {
        if self.next >= self.conn.batch_slots.len() {
            return Err(Error::Config("no more results in the batch"));
        }
        let Some(&slot) = self.conn.batch_slots.get(self.next) else {
            return Err(Error::Config("no more results in the batch"));
        };
        if let Some(e) = &self.failed {
            // Only a batch fails as a whole: a pipeline never sets it.
            self.next += 1;
            return Err(Error::Db(e.clone()));
        }
        if self.conn.batch_unsent() {
            let ends = &self.conn.batch_ends;
            let acked = self.next.checked_sub(1).and_then(|i| ends.get(i)).copied().unwrap_or(0);
            let need = ends.get(self.next).copied().unwrap_or(usize::MAX);
            if let Err(e) = self.conn.batch_window(acked, need).await {
                self.done = true;
                return Err(e);
            }
        }
        self.next += 1;
        let named = self.conn.cache.info(slot)?.named();
        for &want in if named { &b"2"[..] } else { &b"12T"[..] } {
            let (tag, s, e) = self.conn.recv().await?;
            match tag {
                b'E' => {
                    let err = self.abort(s, e).await;
                    if let Error::Db(e) = &err {
                        if stale(e) {
                            // It failed here, but need not the next time.
                            self.conn.cache.mark_stale(slot);
                        }
                    }
                    return Err(err);
                }
                b'T' | b'n' if want == b'T' => self.conn.take_portal(slot, tag, s, e)?,
                t if t == want => {}
                _ => return Err(self.conn.unexpected(tag, s, e).await),
            }
        }
        Ok(slot)
    }

    async fn abort(&mut self, s: usize, e: usize) -> Error {
        let err = Box::new(DbError::parse(self.conn.body(s, e)));
        if self.conn.batch_sync_each {
            // The server skips to the statement's own Sync; the rest run.
            if let Err(io) = self.conn.drain().await {
                self.done = true;
                return io;
            }
            return Error::Db(err);
        }
        self.failed = Some(err.clone());
        if let Err(io) = self.conn.batch_rest().await {
            self.done = true;
            return io;
        }
        if let Err(io) = self.conn.drain().await {
            return io;
        }
        self.done = true;
        Error::Db(err)
    }

    pub(crate) async fn for_each(&mut self, mut f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
        let slot = self.begin_next().await?;
        let mut user_err = None;
        loop {
            let (tag, s, e) = self.conn.recv().await?;
            match tag {
                b'D' => {
                    if user_err.is_some() {
                        continue;
                    }
                    let conn = &mut *self.conn;
                    let info = conn.cache.info(slot)?;
                    let body = conn.io.body(s, e);
                    if let Err(err) = split_data_row(body, info.columns.len(), &mut conn.spans) {
                        conn.broken = true;
                        return Err(err);
                    }
                    if let Err(err) = f(&Row { body, spans: &conn.spans, columns: &info.columns }) {
                        user_err = Some(err);
                    }
                }
                b'C' => {
                    let n = proto::rows_affected(self.conn.body(s, e));
                    self.end_statement().await?;
                    return match user_err {
                        Some(err) => Err(err),
                        None => Ok(n),
                    };
                }
                b'I' => {
                    self.end_statement().await?;
                    return user_err.map_or(Ok(0), Err);
                }
                b'E' => return Err(self.abort(s, e).await),
                _ => return Err(self.conn.unexpected(tag, s, e).await),
            }
        }
    }

    /// Reads a pipeline statement's own ReadyForQuery.
    async fn end_statement(&mut self) -> Result<()> {
        if self.conn.batch_sync_each {
            match self.conn.expect(b'Z').await {
                Ok((s, _)) => self.conn.status = self.conn.io.byte(s).unwrap_or(b'I'),
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn query_one<T: FromRow>(&mut self) -> Result<T> {
        let mut out = None;
        let mut count = 0;
        self.for_each(|row| {
            count += 1;
            if count == 1 {
                out = Some(T::from_row(row));
            }
            Ok(())
        })
        .await?;
        match (count, out) {
            (1, Some(v)) => v,
            (0, _) => Err(Error::NoRows),
            _ => Err(Error::TooManyRows),
        }
    }

    pub(crate) async fn query_scalar<T: for<'a> FromSql<'a>>(&mut self) -> Result<T> {
        self.query_one::<(T,)>().await.map(|(v,)| v)
    }

    /// Reads every remaining result, returning the first error.
    pub(crate) async fn finish(&mut self) -> Result<()> {
        let mut first = None;
        while self.next < self.conn.batch_slots.len() {
            if let Err(e) = self.for_each(|_| Ok(())).await {
                if e.is_fatal() {
                    self.done = true;
                    return Err(e);
                }
                first.get_or_insert(e);
            }
        }
        if !self.done {
            self.done = true;
            self.conn.batch_rest().await?;
            if !self.conn.batch_sync_each {
                let (s, _) = self.conn.expect(b'Z').await?;
                self.conn.status = self.conn.io.byte(s).unwrap_or(b'I');
            }
        }
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// What dropping unread results does without waiting: the rest of the
    /// batch's replies are skipped on the way to the next reply.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.done {
            self.done = true;
            if self.conn.batch_unsent() {
                // The rest cannot go out without waiting, and without it the
                // server never ends the batch.
                self.conn.broken = true;
                self.conn.batch_done();
            } else if self.conn.batch_sync_each {
                // A ReadyForQuery for each statement not read.
                let left = self.conn.batch_slots.len().saturating_sub(self.next);
                self.conn.owed += u32::try_from(left).unwrap_or(u32::MAX);
            } else {
                self.conn.owed += 1;
            }
        }
    }
}
