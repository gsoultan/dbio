//! Batches: many statements in one write and one round trip.

use crate::conn::{Conn, Head, Rows, Source};
use crate::error::{Error, Result};
use crate::row::{FromRow, Params, Row};
use crate::types::FromSql;

/// Statements queued to go out in one write. MySQL reads commands one after
/// another from the socket, so the server runs them back to back and the
/// whole batch costs one round trip.
///
/// Each statement runs on its own: one that fails does not stop those after
/// it. Run the batch inside a [`Transaction`](crate::Transaction) to commit
/// them together.
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    begins: u8,
    err: Option<Error>,
}

impl Conn {
    /// Starts a batch.
    pub fn batch(&mut self) -> Batch<'_> {
        self.batch_buf.clear();
        self.batch_slots.clear();
        // Statements the batch uses must stay prepared until it is sent.
        self.cache.guard = self.cache.clock() + 1;
        Batch { conn: Some(self), begins: 0, err: None }
    }
}

impl<'c> Batch<'c> {
    /// Queues a statement. A statement not yet cached is prepared now, in a
    /// round trip of its own. An error is kept and returned by `send`.
    pub fn add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> &mut Self {
        if self.err.is_none() {
            if let Err(e) = self.add_inner(sql, params) {
                self.err = Some(e);
            }
        }
        self
    }

    fn add_inner<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        let conn = self.conn.as_deref_mut().ok_or_else(|| Error::Closed)?;
        conn.check()?;
        if params.count() == 0 {
            std::mem::swap(&mut conn.io.wbuf, &mut conn.batch_buf);
            self.begins += conn.write_begin();
            Conn::write_query(&mut conn.io, sql.as_bytes());
            std::mem::swap(&mut conn.io.wbuf, &mut conn.batch_buf);
            conn.batch_slots.push((Source::Text, conn.io.seq));
            return Ok(());
        }
        let slot = conn.slot_for(sql)?;
        std::mem::swap(&mut conn.io.wbuf, &mut conn.batch_buf);
        let r = conn.write_execute(slot, params);
        std::mem::swap(&mut conn.io.wbuf, &mut conn.batch_buf);
        self.begins += r?;
        conn.batch_slots.push((Source::Stmt(slot), conn.io.seq));
        Ok(())
    }

    /// The number of statements queued.
    pub fn len(&self) -> usize {
        self.conn.as_ref().map_or(0, |c| c.batch_slots.len())
    }

    /// Whether nothing is queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Sends the batch. Read each statement's result from what this returns,
    /// in order.
    pub fn send(mut self) -> Result<BatchResults<'c>> {
        let conn = self.conn.take().ok_or_else(|| Error::Closed)?;
        conn.cache.guard = u64::MAX;
        if let Some(e) = self.err.take() {
            conn.batch_slots.clear();
            conn.pending_begin |= self.begins > 0;
            return Err(e);
        }
        conn.io.wbuf.extend_from_slice(&conn.batch_buf);
        conn.batch_buf.clear();
        let n = conn.batch_slots.len();
        conn.send(self.begins)?;
        Ok(BatchResults { conn, next: 0, n })
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            // Never sent: forget it, and keep the BEGIN it took for later.
            conn.cache.guard = u64::MAX;
            conn.batch_buf.clear();
            conn.batch_slots.clear();
            conn.pending_begin |= self.begins > 0;
        }
    }
}

/// The results of a sent [`Batch`], read in the order the statements were
/// added. Dropping it reads and discards whatever is left.
pub struct BatchResults<'c> {
    conn: &'c mut Conn,
    next: usize,
    n: usize,
}

impl BatchResults<'_> {
    /// How many results are left to read.
    pub fn remaining(&self) -> usize {
        self.n - self.next
    }

    fn head(&mut self) -> Result<(Source, Head)> {
        if self.next >= self.n {
            return Err(Error::Protocol("no results left in the batch"));
        }
        let (src, seq) = self.conn.batch_slots[self.next];
        self.next += 1;
        self.conn.check()?;
        self.conn.io.seq = seq;
        self.conn.read_head(src).map(|h| (src, h))
    }

    /// Reads the next result, calling `f` on each row, and returns the
    /// number of rows, or the rows affected for a statement without any.
    pub fn for_each(&mut self, mut f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
        match self.head()? {
            (_, Head::Done) => Ok(self.conn.affected_rows()),
            (src, Head::Rows) => {
                let mut rows = Rows::new(self.conn, src);
                let mut n = 0;
                while let Some(row) = rows.next()? {
                    f(&row)?;
                    n += 1;
                }
                Ok(n)
            }
        }
    }

    /// Reads the next result and returns the rows it affected.
    pub fn execute(&mut self) -> Result<u64> {
        self.for_each(|_| Ok(()))
    }

    /// Reads the next result, which must be exactly one row.
    pub fn query_one<T: FromRow>(&mut self) -> Result<T> {
        let mut out = None;
        let mut extra = false;
        self.for_each(|row| {
            if out.is_none() {
                out = Some(T::from_row(row)?);
            } else {
                extra = true;
            }
            Ok(())
        })?;
        if extra {
            return Err(Error::TooManyRows);
        }
        out.ok_or_else(|| Error::NoRows)
    }

    /// Reads the next result, which must be one row of one column.
    pub fn query_scalar<T: for<'a> FromSql<'a>>(&mut self) -> Result<T> {
        self.query_one::<(T,)>().map(|(v,)| v)
    }

    /// Reads every result left, returning the first error.
    pub fn finish(mut self) -> Result<()> {
        let mut first = None;
        while self.remaining() > 0 {
            if let Err(e) = self.execute() {
                let fatal = e.is_fatal();
                first.get_or_insert(e);
                if fatal {
                    break;
                }
            }
        }
        first.map_or(Ok(()), Err)
    }
}

impl Drop for BatchResults<'_> {
    fn drop(&mut self) {
        while self.remaining() > 0 && !self.conn.broken {
            let _ = self.execute();
        }
    }
}
