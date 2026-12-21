//! What a query reports as it runs, and the tables it can be sent with.

use crate::conn::{append_row, put_block};
use crate::error::{Error, Result};
use crate::row::InsertRow;
use crate::types::EncCol;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How far the last query got, as the server's Progress packets added up.
///
/// The server sends them as a query runs; a short query may send none.
/// [`Conn::progress`](crate::Conn::progress) reads them after the query,
/// [`Rows::progress`](crate::Rows::progress) while its rows are read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// Rows read so far.
    pub read_rows: u64,
    /// Bytes read so far, uncompressed.
    pub read_bytes: u64,
    /// The rows the server expects to read in all, as far as it knows.
    pub total_rows_to_read: u64,
    /// The bytes the server expects to read in all, on servers that say.
    pub total_bytes_to_read: u64,
    /// Rows written so far.
    pub written_rows: u64,
    /// Bytes written so far.
    pub written_bytes: u64,
    /// Time the query has run, in nanoseconds, on servers that say.
    pub elapsed_ns: u64,
}

/// A line of the server's log for a query, sent when the connection's
/// `send_logs_level` setting asks for them
/// (`clickhouse://.../db?send_logs_level=debug`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerLog {
    /// When it was written.
    pub time: SystemTime,
    /// The server that wrote it.
    pub host: String,
    /// The query it is about.
    pub query_id: String,
    /// The thread that wrote it.
    pub thread_id: u64,
    /// Its level: 1 fatal, 2 critical, 3 error, 4 warning, 5 notice,
    /// 6 information, 7 debug, 8 trace, 9 test.
    pub priority: i8,
    /// Where in the server it comes from.
    pub source: String,
    /// What it says.
    pub text: String,
}

impl Default for ServerLog {
    fn default() -> Self {
        ServerLog {
            time: UNIX_EPOCH,
            host: String::new(),
            query_id: String::new(),
            thread_id: 0,
            priority: 0,
            source: String::new(),
            text: String::new(),
        }
    }
}

impl ServerLog {
    pub(crate) fn set_time(&mut self, secs: u32, micros: u32) {
        self.time = UNIX_EPOCH + Duration::from_secs(secs as u64) + Duration::from_micros(micros.min(999_999) as u64);
    }
}

/// The most log lines kept of one query; later ones are counted, not kept.
pub(crate) const MAX_LOGS: usize = 10_000;

/// A table sent with a query, which the query reads by its name as if it
/// were a temporary table: a list of ids to look up, say, without a round
/// trip to create and fill a table first.
///
/// ```no_run
/// # use dbio_clickhouse::{Conn, ExternalTable};
/// # let mut conn = Conn::connect("clickhouse://default:@localhost:9000/default")?;
/// let mut ids = ExternalTable::new("ids", &[("id", "UInt64")])?;
/// for id in [3u64, 5, 8] {
///     ids.append(&(id,))?;
/// }
/// conn.external_table(&ids)?;
/// let n: u64 = conn.query_scalar("SELECT count() FROM numbers(10) WHERE number IN ids", &())?;
/// # let _ = n;
/// # Ok::<(), dbio_clickhouse::Error>(())
/// ```
///
/// A table can be sent again, and [`clear`](Self::clear)ed and filled
/// again: its buffers are kept, so a warm one allocates nothing.
pub struct ExternalTable {
    pub(crate) name: String,
    pub(crate) cols: Vec<EncCol>,
    pub(crate) rows: usize,
    snap: Vec<(usize, usize)>,
}

impl std::fmt::Debug for ExternalTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalTable").field("name", &self.name).field("rows", &self.rows).finish_non_exhaustive()
    }
}

impl ExternalTable {
    /// A table named `name` with the columns given as (name, ClickHouse
    /// type), such as `("id", "UInt64")`.
    pub fn new(name: &str, columns: &[(&str, &str)]) -> Result<Self> {
        if name.is_empty() {
            return Err(Error::Usage("an external table needs a name"));
        }
        if columns.is_empty() {
            return Err(Error::Usage("an external table needs a column"));
        }
        let mut cols = Vec::with_capacity(columns.len());
        for (n, ty) in columns {
            let mut c = EncCol::default();
            c.prepare(n, ty)?;
            cols.push(c);
        }
        Ok(ExternalTable { name: name.to_string(), cols, rows: 0, snap: Vec::new() })
    }

    /// Appends a row: a tuple of one value per column, in order. A row that
    /// fails leaves the table as it was.
    pub fn append<R: InsertRow + ?Sized>(&mut self, row: &R) -> Result<()> {
        append_row(&mut self.cols, &mut self.snap, row)?;
        self.rows += 1;
        Ok(())
    }

    /// The rows appended.
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Whether it has no rows.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The table's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Takes every row out, keeping the columns.
    pub fn clear(&mut self) {
        for c in &mut self.cols {
            c.clear();
        }
        self.rows = 0;
    }

    /// Appends the table's block, uncompressed.
    pub(crate) fn encode(&self, out: &mut Vec<u8>, rev: u64) {
        put_block(out, &self.cols, self.rows, rev);
    }
}
