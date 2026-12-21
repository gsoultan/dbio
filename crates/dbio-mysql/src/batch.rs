//! Batches: many statements in one write and one round trip.
//!
//! A batch larger than two windows goes out a window at a time, the next
//! one once the replies to a window's statements have been read. Writing it
//! all before reading could block both sides for ever: the server stops
//! reading once its replies fill the socket, and the client never gets to
//! read them.

use crate::conn::{Core, Head, Owed, RawRows, Source};
use crate::error::{Error, Result};
use crate::row::{FromRow, Params, Row};
use crate::types::FromSql;
use dbio_core::connect::Connect;

/// The bytes of a batch sent at a time. Two windows unread fit in the socket
/// buffers of both sides, so a write never waits on a server that waits on us.
const WINDOW: usize = 32 * 1024;

impl<S: Connect> Core<S> {
    pub(crate) fn batch_start(&mut self) {
        self.batch_buf.clear();
        self.batch_slots.clear();
        self.batch_ends.clear();
        self.batch_sent = 0;
        self.batch_meta = None;
        // Statements the batch uses must stay prepared until it is sent.
        self.cache.guard = self.cache.clock() + 1;
    }

    /// Queues a statement into the batch buffer, preparing it first if it
    /// has parameters and is not cached. Returns the BEGINs it wrote.
    pub(crate) async fn batch_add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u8> {
        self.check().await?;
        if params.count() == 0 {
            self.batch_swap();
            self.write_meta(true);
            let begins = self.write_begin();
            Self::write_query(&mut self.io, sql.as_bytes());
            self.batch_swap();
            let sets = std::mem::take(&mut self.meta_sets);
            self.batch_slots.push((Source::Text, self.io.seq, sets));
            self.batch_ends.push(self.batch_buf.len());
            return Ok(begins);
        }
        let slot = self.slot_for(sql).await?;
        self.batch_swap();
        let r = self.write_execute(slot, params);
        self.batch_swap();
        let begins = r?;
        let sets = std::mem::take(&mut self.meta_sets);
        self.batch_slots.push((Source::Stmt(slot), self.io.seq, sets));
        self.batch_ends.push(self.batch_buf.len());
        Ok(begins)
    }

    /// Swaps the batch's buffer and metadata state in for the connection's,
    /// or back: what is written in between is queued into the batch.
    fn batch_swap(&mut self) {
        std::mem::swap(&mut self.io.wbuf, &mut self.batch_buf);
        std::mem::swap(&mut self.meta_full, &mut self.batch_meta);
    }

    /// Forgets a batch never sent, keeping the BEGIN it took for later.
    pub(crate) fn batch_cancel(&mut self, begins: u8) {
        self.cache.guard = u64::MAX;
        self.batch_buf.clear();
        self.batch_slots.clear();
        self.batch_ends.clear();
        self.pending_begin |= begins > 0;
    }

    pub(crate) async fn batch_send(&mut self, begins: u8) -> Result<RawBatch<'_, S>> {
        self.cache.guard = u64::MAX;
        self.check().await?;
        if let Some(m) = self.batch_meta.take() {
            self.meta_full = Some(m);
        }
        let first = self.batch_buf.len().min(2 * WINDOW);
        self.io.wbuf.extend_from_slice(self.batch_buf.get(..first).unwrap_or_default());
        self.batch_sent = first;
        if first == self.batch_buf.len() {
            self.batch_done();
        }
        let n = self.batch_slots.len();
        if let Err(e) = self.send(begins).await {
            if self.batch_unsent() {
                self.broken = true;
                self.io.stream.shutdown();
                self.batch_done();
            }
            return Err(e);
        }
        Ok(RawBatch { conn: self, next: 0, n })
    }

    /// Whether a part of the batch is still to be sent.
    fn batch_unsent(&self) -> bool {
        self.batch_sent < self.batch_buf.len()
    }

    /// Sends windows of the batch until the statements after `acked` bytes,
    /// whose replies are all read, are no more than a window ahead and
    /// `need` bytes are out.
    async fn batch_window(&mut self, acked: usize, need: usize) -> Result<()> {
        while self.batch_unsent() && (self.batch_sent - acked.min(self.batch_sent) <= WINDOW || self.batch_sent < need)
        {
            let end = self.batch_buf.len().min(self.batch_sent + WINDOW);
            self.io.wbuf.extend_from_slice(self.batch_buf.get(self.batch_sent..end).unwrap_or_default());
            self.batch_sent = end;
            if let Err(e) = self.io.flush().await {
                return Err(self.fatal(e));
            }
        }
        if !self.batch_unsent() {
            self.batch_done();
        }
        Ok(())
    }

    /// Lets go of a batch's buffer once all of it is sent.
    fn batch_done(&mut self) {
        self.batch_sent = 0;
        self.batch_buf.clear();
        // A batch of thousands of statements must not hold a buffer that size for ever.
        if self.batch_buf.capacity() > 1 << 20 {
            self.batch_buf.shrink_to(64 * 1024);
        }
    }
}

/// The results of a sent batch over any transport, read in order.
pub(crate) struct RawBatch<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    next: usize,
    n: usize,
}

impl<S: Connect> RawBatch<'_, S> {
    pub(crate) fn remaining(&self) -> usize {
        self.n - self.next
    }

    async fn head(&mut self) -> Result<(Source, Head)> {
        if self.next >= self.n {
            return Err(Error::Protocol("no results left in the batch"));
        }
        let Some(&(src, seq, sets)) = self.conn.batch_slots.get(self.next) else {
            return Err(Error::Protocol("no results left in the batch"));
        };
        if self.conn.batch_unsent() && !self.conn.is_closed() {
            let ends = &self.conn.batch_ends;
            let acked = self.next.checked_sub(1).and_then(|i| ends.get(i)).copied().unwrap_or(0);
            let need = ends.get(self.next).copied().unwrap_or(usize::MAX);
            self.conn.batch_window(acked, need).await?;
        }
        self.next += 1;
        if self.conn.is_closed() {
            return Err(Error::Closed);
        }
        if sets > 0 {
            self.conn.read_begins(sets).await?;
        }
        self.conn.io.seq = seq;
        self.conn.read_head(src).await.map(|h| (src, h))
    }

    pub(crate) async fn for_each(&mut self, mut f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
        match self.head().await? {
            (_, Head::Done) => Ok(self.conn.affected_rows()),
            (src, Head::Rows) => {
                let mut rows = RawRows::new(self.conn, src);
                let mut n = 0;
                let mut user_err = None;
                let r = loop {
                    match rows.next().await {
                        Ok(Some(row)) => {
                            if user_err.is_none() {
                                match f(&row) {
                                    Ok(()) => n += 1,
                                    Err(e) => user_err = Some(e),
                                }
                            }
                        }
                        Ok(None) => break Ok(n),
                        Err(e) => break Err(e),
                    }
                };
                match user_err {
                    Some(e) => Err(e),
                    None => r,
                }
            }
        }
    }

    pub(crate) async fn query_one<T: FromRow>(&mut self) -> Result<T> {
        let mut out = None;
        let mut extra = false;
        self.for_each(|row| {
            if out.is_none() {
                out = Some(T::from_row(row)?);
            } else {
                extra = true;
            }
            Ok(())
        })
        .await?;
        if extra {
            return Err(Error::TooManyRows);
        }
        out.ok_or_else(|| Error::NoRows)
    }

    pub(crate) async fn query_scalar<T: for<'a> FromSql<'a>>(&mut self) -> Result<T> {
        self.query_one::<(T,)>().await.map(|(v,)| v)
    }

    /// Reads every result left, returning the first error.
    pub(crate) async fn finish(&mut self) -> Result<()> {
        let mut first = None;
        while self.remaining() > 0 {
            if let Err(e) = self.for_each(|_| Ok(())).await {
                let fatal = e.is_fatal();
                first.get_or_insert(e);
                if fatal {
                    break;
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// What dropping unread results does without waiting: the replies left
    /// are read before the connection's next command.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if self.conn.batch_unsent() {
            // The rest cannot go out without waiting: the connection closes.
            self.next = self.n;
            self.conn.broken = true;
            self.conn.io.stream.shutdown();
            self.conn.batch_done();
            return;
        }
        while self.next < self.n {
            let Some(&(src, seq, sets)) = self.conn.batch_slots.get(self.next) else { break };
            self.next += 1;
            for _ in 0..sets {
                self.conn.owed.push_back(Owed::Reply { seq: 1, src: Source::Text });
            }
            self.conn.owed.push_back(Owed::Reply { seq, src });
        }
    }
}
