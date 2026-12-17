//! Batches: many statements in one write and one round trip.

use crate::conn::{Core, Head, Owed, RawRows, Source};
use crate::error::{Error, Result};
use crate::row::{FromRow, Params, Row};
use crate::types::FromSql;
use dbio_core::connect::Connect;

impl<S: Connect> Core<S> {
    pub(crate) fn batch_start(&mut self) {
        self.batch_buf.clear();
        self.batch_slots.clear();
        // Statements the batch uses must stay prepared until it is sent.
        self.cache.guard = self.cache.clock() + 1;
    }

    /// Queues a statement into the batch buffer, preparing it first if it
    /// has parameters and is not cached. Returns the BEGINs it wrote.
    pub(crate) async fn batch_add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u8> {
        self.check().await?;
        if params.count() == 0 {
            std::mem::swap(&mut self.io.wbuf, &mut self.batch_buf);
            let begins = self.write_begin();
            Self::write_query(&mut self.io, sql.as_bytes());
            std::mem::swap(&mut self.io.wbuf, &mut self.batch_buf);
            self.batch_slots.push((Source::Text, self.io.seq));
            return Ok(begins);
        }
        let slot = self.slot_for(sql).await?;
        std::mem::swap(&mut self.io.wbuf, &mut self.batch_buf);
        let r = self.write_execute(slot, params);
        std::mem::swap(&mut self.io.wbuf, &mut self.batch_buf);
        let begins = r?;
        self.batch_slots.push((Source::Stmt(slot), self.io.seq));
        Ok(begins)
    }

    /// Forgets a batch never sent, keeping the BEGIN it took for later.
    pub(crate) fn batch_cancel(&mut self, begins: u8) {
        self.cache.guard = u64::MAX;
        self.batch_buf.clear();
        self.batch_slots.clear();
        self.pending_begin |= begins > 0;
    }

    pub(crate) async fn batch_send(&mut self, begins: u8) -> Result<RawBatch<'_, S>> {
        self.cache.guard = u64::MAX;
        self.check().await?;
        self.io.wbuf.extend_from_slice(&self.batch_buf);
        self.batch_buf.clear();
        let n = self.batch_slots.len();
        self.send(begins).await?;
        Ok(RawBatch { conn: self, next: 0, n })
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
        let Some(&(src, seq)) = self.conn.batch_slots.get(self.next) else {
            return Err(Error::Protocol("no results left in the batch"));
        };
        self.next += 1;
        if self.conn.is_closed() {
            return Err(Error::Closed);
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
    #[cfg_attr(not(all(feature = "kinetio", target_os = "linux")), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        while self.next < self.n {
            let Some(&(_, seq)) = self.conn.batch_slots.get(self.next) else { break };
            self.next += 1;
            self.conn.owed.push_back(Owed::Reply { seq });
        }
    }
}
