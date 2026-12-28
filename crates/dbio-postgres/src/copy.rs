//! COPY in and out.

use crate::conn::Core;
use crate::error::{DbError, Error, Result};
use crate::proto;
use crate::row::Params;
use crate::types::{Format, Oid, binary_result};
use dbio_core::buf::BufMut;
use dbio_core::connect::Connect;

/// The size of one CopyData message. Rows are written into the connection's
/// write buffer and sent each time it passes this.
const CHUNK: usize = 64 * 1024;
const BINARY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

/// A `COPY ... FROM STDIN` in progress over any transport.
pub(crate) struct RawCopyIn<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    /// Where the open CopyData message starts in the write buffer.
    msg: usize,
    begin: bool,
    binary_started: bool,
    /// Whether `write_row` takes the column types learnt by `copy_in_rows`
    /// rather than each value's own.
    typed: bool,
    pub(crate) done: bool,
}

impl<S: Connect> Core<S> {
    pub(crate) fn copy_in(&mut self, copy_sql: &str) -> Result<RawCopyIn<'_, S>> {
        self.copy_in_parts(&[copy_sql])
    }

    fn copy_in_parts(&mut self, sql: &[&str]) -> Result<RawCopyIn<'_, S>> {
        self.check()?;
        let begin = match self.pending_begin.take() {
            Some(o) => {
                proto::query_after_begin(&mut self.io.wbuf, &o, sql);
                true
            }
            None => {
                proto::query(&mut self.io.wbuf, sql);
                false
            }
        };
        let msg = open_data(&mut self.io.wbuf);
        Ok(RawCopyIn { conn: self, msg, begin, binary_started: false, typed: false, done: false })
    }

    pub(crate) async fn copy_in_rows<I>(&mut self, table: &[&str], columns: &[&str], rows: I) -> Result<u64>
    where
        I: IntoIterator,
        I::Item: Params,
    {
        // Both statements are built in one reused string: "SELECT <cols> FROM
        // <table> LIMIT 0" describes the columns, and its pieces make the COPY.
        let mut sql = std::mem::take(&mut self.sql_scratch);
        sql.clear();
        sql.push_str("SELECT ");
        for (i, c) in columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            quote_ident(&mut sql, c);
        }
        let cols_end = sql.len();
        sql.push_str(" FROM ");
        let table_start = sql.len();
        quote_qualified(&mut sql, table);
        let table_end = sql.len();
        sql.push_str(" LIMIT 0");
        let r = self.copy_in_rows_with(&sql, cols_end, table_start, table_end, rows).await;
        self.sql_scratch = sql;
        r
    }

    async fn copy_in_rows_with<I>(&mut self, sql: &str, cols_end: usize, ts: usize, te: usize, rows: I) -> Result<u64>
    where
        I: IntoIterator,
        I::Item: Params,
    {
        let slot = self.slot_for(sql).await?;
        let conn = &mut *self;
        conn.copy_types.clear();
        // Types this crate has no binary form for take the value's text, which
        // is the binary form of enums and of text-like extension types.
        conn.copy_types.extend(
            conn.cache
                .info(slot)?
                .columns
                .iter()
                .map(|c| if binary_result(c.type_oid) || text_like_binary(c.type_oid) { c.type_oid } else { 0 }),
        );
        let mut w = self.copy_in_parts(&[
            "COPY ",
            piece(sql, ts, te)?,
            " (",
            piece(sql, 7, cols_end)?,
            ") FROM STDIN (FORMAT binary)",
        ])?;
        w.typed = true;
        // Here rather than with the first row: there may be none.
        w.start_binary();
        for row in rows {
            if let Err(e) = w.write_row(&row).await {
                w.abort().await;
                return Err(e);
            }
        }
        w.finish().await
    }

    pub(crate) async fn copy_out(&mut self, copy_sql: &str, out: &mut impl std::io::Write) -> Result<u64> {
        self.check()?;
        if self.pending_begin.is_some() {
            // The copy runs inside the transaction: send its BEGIN first.
            self.batch_execute("").await?;
        }
        proto::query(&mut self.io.wbuf, &[copy_sql]);
        self.flush().await?;
        let mut n = 0;
        let mut err: Option<Error> = None;
        loop {
            let (tag, s, e) = self.recv().await?;
            match tag {
                b'H' | b'c' => {}
                b'd' => {
                    if err.is_none() {
                        if let Err(e) = out.write_all(self.body(s, e)) {
                            err = Some(Error::Io(e));
                        }
                    }
                }
                b'C' => n = proto::rows_affected(self.body(s, e)),
                b'E' => err = Some(Error::Db(Box::new(DbError::parse(self.body(s, e))))),
                b'Z' => {
                    self.status = self.body(s, e).first().copied().unwrap_or(b'I');
                    return err.map_or(Ok(n), Err);
                }
                _ => return Err(self.unexpected(tag, s, e).await),
            }
        }
    }
}

fn text_like_binary(t: Oid) -> bool {
    use crate::types::oid::*;
    matches!(t, TEXT | VARCHAR | BPCHAR | NAME | JSON | XML | CHAR | JSONB)
}

fn open_data(w: &mut Vec<u8>) -> usize {
    let at = w.len();
    w.put_u8(b'd');
    w.reserve_len();
    at
}

impl<S: Connect> RawCopyIn<'_, S> {
    /// Ends the open CopyData message, sending the buffer if it is full.
    #[inline]
    async fn maybe_send(&mut self) -> Result<()> {
        if self.conn.io.wbuf.len() - self.msg < CHUNK {
            return Ok(());
        }
        let w = &mut self.conn.io.wbuf;
        w.patch_len(self.msg + 1);
        self.conn.flush().await?;
        self.msg = open_data(&mut self.conn.io.wbuf);
        Ok(())
    }

    pub(crate) async fn write_raw(&mut self, data: &[u8]) -> Result<()> {
        for chunk in data.chunks(CHUNK) {
            self.conn.io.wbuf.extend_from_slice(chunk);
            self.maybe_send().await?;
        }
        Ok(())
    }

    fn start_binary(&mut self) {
        if !self.binary_started {
            self.conn.io.wbuf.extend_from_slice(BINARY_HEADER);
            self.binary_started = true;
        }
    }

    pub(crate) async fn write_row<P: Params + ?Sized>(&mut self, row: &P) -> Result<()> {
        self.start_binary();
        let mark = self.conn.io.wbuf.len();
        let n = row.count();
        let conn = &mut *self.conn;
        if self.typed && n != conn.copy_types.len() {
            return Err(Error::ParamCount { expected: conn.copy_types.len(), got: n });
        }
        conn.io.wbuf.put_i16(n as i16);
        let r = if self.typed {
            encode_row(row, &conn.copy_types, &mut conn.io.wbuf, &mut conn.formats)
        } else {
            conn.oids.clear();
            row.type_oids(&mut conn.oids);
            encode_row(row, &conn.oids, &mut conn.io.wbuf, &mut conn.formats)
        };
        if let Err(e) = r {
            self.conn.io.wbuf.truncate(mark);
            return Err(e);
        }
        self.maybe_send().await
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        self.done = true;
        let w = &mut self.conn.io.wbuf;
        if self.binary_started {
            w.put_i16(-1);
        }
        if w.len() - self.msg == 5 {
            w.truncate(self.msg);
        } else {
            w.patch_len(self.msg + 1);
        }
        w.extend_from_slice(proto::COPY_DONE);
        self.conn.flush().await?;
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Result<u64> {
        let conn = &mut *self.conn;
        let mut n = 0;
        let mut err = None;
        let mut seen_begin = !self.begin;
        loop {
            let (tag, s, e) = conn.recv().await?;
            match tag {
                b'G' => seen_begin = true,
                b'C' => {
                    if seen_begin {
                        n = proto::rows_affected(conn.body(s, e));
                    }
                    seen_begin = true;
                }
                b'E' => {
                    if !seen_begin {
                        conn.begin_failed = true;
                    }
                    err = Some(Error::Db(Box::new(DbError::parse(conn.body(s, e)))));
                }
                b'Z' => {
                    conn.status = conn.body(s, e).first().copied().unwrap_or(b'I');
                    return err.map_or(Ok(n), Err);
                }
                _ => return Err(conn.unexpected(tag, s, e).await),
            }
        }
    }

    /// Writes CopyFail in place of what is unsent; returns whether anything
    /// needs saying to the server.
    fn write_fail(&mut self) -> bool {
        if self.done || self.conn.is_closed() {
            return false;
        }
        self.done = true;
        let w = &mut self.conn.io.wbuf;
        w.truncate(self.msg);
        w.put_u8(b'f');
        let at = w.reserve_len();
        w.put_cstr(b"COPY abandoned by the client");
        w.patch_len(at);
        if self.conn.tx_depth == 0 {
            self.conn.begin_failed = false;
        }
        true
    }

    /// Aborts the COPY with CopyFail and reads the server's refusal.
    pub(crate) async fn abort(&mut self) {
        if !self.write_fail() {
            return;
        }
        if self.conn.flush().await.is_err() || self.read_reply().await.is_ok() {
            // A COPY that succeeded although it was abandoned cannot happen;
            // one whose reply did not arrive leaves the session unknown.
            self.conn.broken = true;
        }
        if self.conn.tx_depth == 0 {
            self.conn.begin_failed = false;
        }
    }

    /// What dropping an unfinished COPY does without waiting: CopyFail is
    /// queued to go out ahead of the next statement, and the reply skipped.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if self.write_fail() {
            self.conn.owed += 1;
        }
    }
}

fn encode_row<P: Params + ?Sized>(row: &P, types: &[Oid], w: &mut Vec<u8>, formats: &mut Vec<Format>) -> Result<()> {
    formats.clear();
    row.encode(types, w, formats)?;
    // Binary COPY takes binary only; text is right only where the type's
    // binary form is its text, which the types chosen above ensure.
    for (f, &t) in formats.iter().zip(types) {
        if *f == Format::Text && t != 0 && !text_like_binary(t) {
            return Err(Error::conversion(t, "COPY value", "the value has no binary form for this column"));
        }
    }
    Ok(())
}

/// Appends `s` as a quoted identifier.
pub(crate) fn quote_ident(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        if c == '"' {
            out.push('"');
        }
        if c != '\0' {
            out.push(c);
        }
    }
    out.push('"');
}

fn quote_qualified(out: &mut String, parts: &[&str]) {
    for (i, p) in parts.iter().enumerate() {
        if i > 0 {
            out.push('.');
        }
        quote_ident(out, p);
    }
}

/// Makes a qualified name safe to put in SQL, as `"schema"."table"`.
pub fn quote_identifier(parts: &[&str]) -> String {
    let mut s = String::new();
    quote_qualified(&mut s, parts);
    s
}

/// `sql[s..e]`, the pieces of the statement this module built itself.
fn piece(sql: &str, s: usize, e: usize) -> Result<&str> {
    sql.get(s..e).ok_or(Error::Protocol("COPY statement pieces out of step"))
}
