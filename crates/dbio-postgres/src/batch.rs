//! Batches: many statements in one write and one round trip.

use crate::conn::Core;
use crate::error::{DbError, Error, Result};
use crate::proto;
use crate::row::{FromRow, Params, Row, split_data_row};
use crate::types::FromSql;
use dbio_core::connect::Connect;

impl<S: Connect> Core<S> {
    pub(crate) fn batch_start(&mut self) {
        self.batch_buf.clear();
        self.batch_slots.clear();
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
        self.batch_buf.extend_from_slice(proto::EXECUTE);
        self.batch_slots.push(slot);
        Ok(())
    }

    /// Ends a batch that will not be sent.
    pub(crate) fn batch_cancel(&mut self) {
        self.cache.guard = u64::MAX;
        self.batch_buf.clear();
        self.batch_slots.clear();
    }

    /// Sends the queued batch. The results are then read with [`RawBatch`].
    pub(crate) async fn batch_send(&mut self) -> Result<RawBatch<'_, S>> {
        self.cache.guard = u64::MAX;
        self.check()?;
        let begin = self.write_begin();
        self.io.wbuf.extend_from_slice(&self.batch_buf);
        self.io.wbuf.extend_from_slice(proto::SYNC);
        self.batch_buf.clear();
        // A batch of thousands of statements must not hold a buffer that size for ever.
        if self.batch_buf.capacity() > 1 << 20 {
            self.batch_buf.shrink_to(64 * 1024);
        }
        self.flush().await?;
        let mut results = RawBatch { conn: self, next: 0, failed: None, done: false };
        if begin.is_some() {
            if let Err(e) = results.conn.read_begin().await {
                results.done = true;
                return Err(e);
            }
        }
        Ok(results)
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
        self.next += 1;
        if let Some(e) = &self.failed {
            return Err(Error::Db(e.clone()));
        }
        if !self.conn.cache.info(slot)?.named() {
            let (tag, s, e) = self.conn.recv().await?;
            match tag {
                b'1' => {}
                b'E' => return Err(self.abort(s, e).await),
                _ => return Err(self.conn.unexpected(tag, s, e).await),
            }
        }
        let (tag, s, e) = self.conn.recv().await?;
        match tag {
            b'2' => Ok(slot),
            b'E' => Err(self.abort(s, e).await),
            _ => Err(self.conn.unexpected(tag, s, e).await),
        }
    }

    async fn abort(&mut self, s: usize, e: usize) -> Error {
        let err = Box::new(DbError::parse(self.conn.body(s, e)));
        self.failed = Some(err.clone());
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
                    return match user_err {
                        Some(err) => Err(err),
                        None => Ok(n),
                    };
                }
                b'I' => return user_err.map_or(Ok(0), Err),
                b'E' => return Err(self.abort(s, e).await),
                _ => return Err(self.conn.unexpected(tag, s, e).await),
            }
        }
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
            let (s, _) = self.conn.expect(b'Z').await?;
            self.conn.status = self.conn.io.byte(s).unwrap_or(b'I');
        }
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// What dropping unread results does without waiting: the rest of the
    /// batch's replies are skipped on the way to the next reply.
    #[cfg_attr(not(all(feature = "kinetio", target_os = "linux")), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.done {
            self.done = true;
            self.conn.owed += 1;
        }
    }
}
