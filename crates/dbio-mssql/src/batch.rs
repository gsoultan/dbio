//! Batches: many statements in one RPC request and one round trip.
//!
//! Each statement is a call of the request, separated from the next by
//! the batch flag: `sp_execute` for a statement prepared earlier,
//! `sp_prepexec` for one with parameters seen for the first time, and
//! `sp_executesql` for the rest. A batch larger than a window goes out a
//! window at a time, each a request of its own sent once the results of
//! the one before are read: writing it all before reading could block both
//! sides for ever, the server waiting for its replies to be read, and the
//! client for its request to be.

use crate::conn::{Call, Core, Tok};
use crate::error::{Error, Result};
use crate::proto::{BATCH_FLAG, PKT_RPC};
use crate::row::{FromRow, Params, Row};
use crate::types::FromSql;
use dbio_core::connect::Connect;

/// The bytes of calls sent in one request, at least one call.
const WINDOW: usize = 32 * 1024;

/// One queued statement: where its call ends in the buffer, and the cache
/// slot its first result's columns and its handle go to.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CallInfo {
    end: usize,
    meta: Option<u32>,
    pending: Option<u32>,
}

/// A batch being built or read.
#[derive(Debug, Default)]
pub(crate) struct BatchState {
    buf: Vec<u8>,
    pub(crate) calls: Vec<CallInfo>,
    /// The calls sent so far.
    sent: usize,
    /// The `sp_unprepare` calls at the start of the request being read,
    /// whose results come first.
    skip: usize,
}

impl<S: Connect> Core<S> {
    pub(crate) fn batch_start(&mut self) {
        self.batch.buf.clear();
        self.batch.calls.clear();
        self.batch.sent = 0;
        // Statements the batch uses must stay prepared until it is sent.
        self.cache.guard = self.cache.clock() + 1;
    }

    /// Queues a statement.
    pub(crate) async fn batch_add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.ready().await?;
        self.decl.clear();
        self.pbuf.clear();
        let (call, meta, pending) = if params.count() == 0 {
            (Call::ExecuteSql, None, None)
        } else {
            params.encode(&mut self.decl, &mut self.pbuf)?;
            #[cfg(feature = "always-encrypted")]
            self.encrypt_params(sql).await?;
            let call = self.plan(sql, true)?;
            let (meta, pending, _) = call.slots();
            (call, meta, pending)
        };
        Self::write_call(&mut self.batch.buf, &call, sql, &self.decl, &self.pbuf);
        self.batch.calls.push(CallInfo { end: self.batch.buf.len(), meta, pending });
        Ok(())
    }

    /// Forgets a batch never sent.
    pub(crate) fn batch_cancel(&mut self) {
        self.cache.guard = u64::MAX;
        for c in std::mem::take(&mut self.batch.calls) {
            if let Some(slot) = c.pending {
                self.cache.remove(slot);
            }
        }
        self.batch_done();
    }

    pub(crate) async fn batch_send(&mut self) -> Result<RawBatch<'_, S>> {
        self.cache.guard = u64::MAX;
        let n = self.batch.calls.len();
        if let Err(e) = self.check().await {
            self.batch_cancel();
            return Err(e);
        }
        if n > 0 {
            if self.pending_begin {
                if let Err(e) = self.flush_begin().await {
                    self.batch_cancel();
                    return Err(e);
                }
            }
            self.send_window().await?;
        }
        Ok(RawBatch { conn: self, next: 0, n })
    }

    /// Sends the next window of calls as a request of its own.
    async fn send_window(&mut self) -> Result<()> {
        let from = self.batch.sent;
        let start = from.checked_sub(1).and_then(|i| self.batch.calls.get(i)).map_or(0, |c| c.end);
        let mut to = from + 1;
        while let Some(c) = self.batch.calls.get(to) {
            if c.end - start > WINDOW {
                break;
            }
            to += 1;
        }
        let to = to.min(self.batch.calls.len());
        self.batch.skip = self.unprep.len();
        self.rpc_start();
        let mut at = start;
        for i in from..to {
            let end = self.batch.calls.get(i).map_or(at, |c| c.end);
            if i > from {
                self.io.wbuf.push(BATCH_FLAG);
            }
            self.io.wbuf.extend_from_slice(self.batch.buf.get(at..end).unwrap_or_default());
            at = end;
        }
        self.batch.sent = to;
        if let Err(e) = self.send_req(PKT_RPC).await {
            self.batch_done();
            return Err(e);
        }
        self.call_ends = true;
        Ok(())
    }

    /// Lets go of a batch's buffer.
    pub(crate) fn batch_done(&mut self) {
        self.batch.buf.clear();
        self.batch.calls.clear();
        self.batch.sent = 0;
        self.batch.skip = 0;
        // A batch of thousands of statements must not hold a buffer that size for ever.
        if self.batch.buf.capacity() > 1 << 20 {
            self.batch.buf.shrink_to(64 * 1024);
        }
    }

    /// Reads the results of the `sp_unprepare` calls in front of the
    /// request, which say nothing a caller needs.
    async fn skip_unprepares(&mut self) -> Result<()> {
        while self.batch.skip > 0 && !self.ended() {
            self.batch.skip -= 1;
            loop {
                match self.advance().await? {
                    Tok::Meta => self.read_meta().await?,
                    Tok::Row(nbc) => self.read_row(nbc, false).await?,
                    Tok::CallEnd | Tok::End => break,
                }
            }
        }
        self.batch.skip = 0;
        let _ = self.reply_result();
        Ok(())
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

    /// Reads the next statement's result, calling `f` on each row, and
    /// returns the number of rows, or the rows affected for a statement
    /// without any.
    pub(crate) async fn for_each(&mut self, mut f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
        let Some(&info) = self.conn.batch.calls.get(self.next) else {
            return Err(Error::Protocol("no results left in the batch"));
        };
        if self.conn.is_closed() {
            self.next = self.n;
            return Err(Error::Closed);
        }
        let conn = &mut *self.conn;
        if self.next >= conn.batch.sent {
            if !conn.ended() {
                conn.drain().await?;
            }
            conn.send_window().await?;
        }
        self.next += 1;
        if self.next == self.n {
            conn.cache.guard = u64::MAX;
        }
        conn.skip_unprepares().await?;
        if conn.ended() {
            // The reply ended before this statement: the error that ended it
            // stopped the rest of the request.
            if self.next == self.n {
                conn.call_ends = false;
                conn.batch_done();
            }
            return Err(Error::BatchAborted);
        }
        conn.meta_slot = info.meta;
        conn.pending = info.pending;
        conn.src = None;
        conn.reset_call();
        let mut rows = 0;
        let mut user_err = None;
        let r = loop {
            match conn.advance().await {
                Ok(Tok::Meta) => {
                    if let Err(e) = conn.read_meta().await {
                        break Err(e);
                    }
                }
                Ok(Tok::Row(nbc)) => {
                    if let Err(e) = conn.read_row(nbc, true).await {
                        if e.is_fatal() {
                            break Err(conn.fatal(e));
                        }
                        // A value that cannot be decrypted: the row was read
                        // whole, and the rest still is.
                        user_err.get_or_insert(e);
                        continue;
                    }
                    if user_err.is_none() {
                        match f(&conn.row()) {
                            Ok(()) => rows += 1,
                            Err(e) => user_err = Some(e),
                        }
                    }
                }
                Ok(Tok::CallEnd | Tok::End) => break Ok(()),
                Err(e) => break Err(e),
            }
        };
        conn.unpend();
        if self.next == self.n && conn.ended() {
            conn.call_ends = false;
            conn.batch_done();
        }
        r?;
        let had_rows = conn.src.is_some();
        let affected = conn.reply_result()?;
        if let Some(e) = user_err {
            return Err(e);
        }
        Ok(if had_rows { rows } else { affected })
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
                    self.next = self.n;
                    break;
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// What dropping unread results does without waiting: the rest of the
    /// reply is read before the connection's next request.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if self.next >= self.n {
            return;
        }
        self.next = self.n;
        let conn = &mut *self.conn;
        conn.cache.guard = u64::MAX;
        if conn.batch.sent < conn.batch.calls.len() {
            // The rest cannot go out without waiting: the connection closes.
            conn.close_now();
        } else if !conn.ended() {
            conn.owed_rest = true;
        }
        for c in &conn.batch.calls {
            if let Some(slot) = c.pending {
                if conn.cache.info(slot).is_ok_and(|i| i.handle == crate::cache::NO_HANDLE) {
                    conn.cache.remove(slot);
                }
            }
        }
        conn.call_ends = false;
        conn.batch_done();
    }
}
