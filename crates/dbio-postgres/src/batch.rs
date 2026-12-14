//! Batches: many statements in one write and one round trip.

use crate::conn::Conn;
use crate::error::{DbError, Error, Result};
use crate::proto;
use crate::row::{FromRow, Params, Row, split_data_row};
use crate::types::FromSql;

/// Statements queued to be sent together, built by [`Conn::batch`].
///
/// They go out in one write under one Sync, so the server runs them as one
/// implicit transaction: all of them or, at the first error, none. Inside a
/// [`Transaction`](crate::Transaction) they are part of it. Statements the
/// connection has not seen are described first, all of them in one more
/// round trip.
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    err: Option<Error>,
}

impl Conn {
    /// Starts a batch.
    pub fn batch(&mut self) -> Batch<'_> {
        self.batch_buf.clear();
        self.batch_slots.clear();
        // Statements the batch uses must survive the descriptions of the
        // ones after them.
        self.cache.guard = self.cache.clock() + 1;
        Batch { conn: Some(self), err: None }
    }
}

impl<'c> Batch<'c> {
    /// Queues a statement. An error here, such as a parameter that does not
    /// convert, is reported by [`Batch::send`], and nothing is sent.
    pub fn add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> &mut Self {
        if self.err.is_some() {
            return self;
        }
        let r = (|| {
            let conn = self.conn.as_deref_mut().expect("present until sent");
            let slot = match conn.cache.lookup(sql) {
                Some(s) => s,
                None => conn.describe(sql, false)?,
            };
            Conn::write_bind(&mut conn.batch_buf, &mut conn.formats, conn.cache.info(slot), params)?;
            conn.batch_buf.extend_from_slice(proto::EXECUTE);
            conn.batch_slots.push(slot);
            Ok(())
        })();
        if let Err(e) = r {
            self.err = Some(e);
        }
        self
    }

    /// How many statements are queued.
    pub fn len(&self) -> usize {
        self.conn.as_ref().map_or(0, |c| c.batch_slots.len())
    }

    /// Whether nothing is queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Sends the batch and returns its results, to be read in order.
    pub fn send(mut self) -> Result<BatchResults<'c>> {
        let conn = self.conn.take().expect("present until sent");
        conn.cache.guard = u64::MAX;
        if let Some(e) = self.err.take() {
            conn.batch_buf.clear();
            conn.batch_slots.clear();
            return Err(e);
        }
        conn.check()?;
        let begin = conn.write_begin();
        conn.io.wbuf.extend_from_slice(&conn.batch_buf);
        conn.io.wbuf.extend_from_slice(proto::SYNC);
        conn.batch_buf.clear();
        // A batch of thousands of statements must not hold a buffer that size for ever.
        if conn.batch_buf.capacity() > 1 << 20 {
            conn.batch_buf.shrink_to(64 * 1024);
        }
        conn.flush()?;
        let mut results = BatchResults { conn, next: 0, failed: None, done: false };
        if begin.is_some() {
            if let Err(e) = results.conn.read_begin() {
                results.done = true;
                return Err(e);
            }
        }
        Ok(results)
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.as_deref_mut() {
            c.cache.guard = u64::MAX;
        }
    }
}

/// The results of a batch, read one statement at a time in the order they
/// were queued. Dropping it reads the rest.
pub struct BatchResults<'c> {
    conn: &'c mut Conn,
    next: usize,
    /// The error that aborted the batch: later statements did not run.
    failed: Option<Box<DbError>>,
    done: bool,
}

impl BatchResults<'_> {
    /// Statements whose results are still to be read.
    pub fn remaining(&self) -> usize {
        self.conn.batch_slots.len() - self.next
    }

    fn begin_next(&mut self) -> Result<u32> {
        if self.next >= self.conn.batch_slots.len() {
            return Err(Error::Config("no more results in the batch"));
        }
        let slot = self.conn.batch_slots[self.next];
        self.next += 1;
        if let Some(e) = &self.failed {
            return Err(Error::Db(e.clone()));
        }
        if !self.conn.cache.info(slot).named() {
            let (tag, s, e) = self.conn.recv()?;
            match tag {
                b'1' => {}
                b'E' => return Err(self.abort(s, e)),
                _ => return Err(self.conn.unexpected(tag, s, e)),
            }
        }
        let (tag, s, e) = self.conn.recv()?;
        match tag {
            b'2' => Ok(slot),
            b'E' => Err(self.abort(s, e)),
            _ => Err(self.conn.unexpected(tag, s, e)),
        }
    }

    fn abort(&mut self, s: usize, e: usize) -> Error {
        let err = Box::new(DbError::parse(self.conn.body(s, e)));
        self.failed = Some(err.clone());
        if let Err(io) = self.conn.drain() {
            return io;
        }
        self.done = true;
        Error::Db(err)
    }

    /// Reads the next statement's result through `f`, called with each row.
    /// Returns the rows affected.
    pub fn for_each(&mut self, mut f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
        let slot = self.begin_next()?;
        let mut user_err = None;
        loop {
            let (tag, s, e) = self.conn.recv()?;
            match tag {
                b'D' => {
                    if user_err.is_some() {
                        continue;
                    }
                    let conn = &mut *self.conn;
                    let info = conn.cache.info(slot);
                    let body = &conn.io.buf()[s..e];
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
                b'E' => return Err(self.abort(s, e)),
                _ => return Err(self.conn.unexpected(tag, s, e)),
            }
        }
    }

    /// Reads the next statement's result and returns the rows it affected.
    pub fn execute(&mut self) -> Result<u64> {
        self.for_each(|_| Ok(()))
    }

    /// Reads the next statement's result, which must be exactly one row.
    pub fn query_one<T: FromRow>(&mut self) -> Result<T> {
        let mut out = None;
        let mut count = 0;
        self.for_each(|row| {
            count += 1;
            if count == 1 {
                out = Some(T::from_row(row));
            }
            Ok(())
        })?;
        match (count, out) {
            (1, Some(v)) => v,
            (0, _) => Err(Error::NoRows),
            _ => Err(Error::TooManyRows),
        }
    }

    /// Reads the next statement's result, one row of one column.
    pub fn query_scalar<T: for<'a> FromSql<'a>>(&mut self) -> Result<T> {
        self.query_one::<(T,)>().map(|(v,)| v)
    }

    /// Reads every remaining result, returning the first error.
    pub fn finish(mut self) -> Result<()> {
        self.finish_inner()
    }

    fn finish_inner(&mut self) -> Result<()> {
        let mut first = None;
        while self.next < self.conn.batch_slots.len() {
            if let Err(e) = self.execute() {
                if e.is_fatal() {
                    return Err(e);
                }
                first.get_or_insert(e);
            }
        }
        if !self.done {
            self.done = true;
            let (s, _) = self.conn.expect(b'Z')?;
            self.conn.status = self.conn.body(s, s + 1)[0];
        }
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for BatchResults<'_> {
    fn drop(&mut self) {
        if !self.done && !self.conn.broken {
            if let Err(e) = self.finish_inner() {
                if e.is_fatal() {
                    self.conn.broken = true;
                }
            }
        }
    }
}
