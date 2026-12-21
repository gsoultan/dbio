//! Base backups: `BASE_BACKUP` on a physical replication connection, the
//! command `pg_basebackup` runs.
//!
//! The server sends the backup's start position and its tablespaces, then
//! the archives (a tar file per tablespace, compressed on the server if
//! asked) and the backup manifest, then the end position. Data comes as
//! [`BackupEvent::Data`] slices borrowed from the connection's read buffer:
//! writing a backup to disk costs no allocation per chunk.

use crate::conn::Core;
use crate::error::{DbError, Error, Result};
use crate::proto;
use crate::replication::Lsn;
use crate::types::Oid;
use dbio_core::buf::Reader;
use dbio_core::connect::Connect;
use std::fmt::Write as _;
use std::time::Duration;

/// How a [`Conn::base_backup`](crate::Conn::base_backup) is taken.
#[derive(Clone, Debug)]
pub struct BaseBackupOptions {
    label: String,
    progress: bool,
    fast_checkpoint: bool,
    wal: bool,
    wait: bool,
    manifest: Option<bool>,
    manifest_checksums: Option<String>,
    max_rate: Option<u32>,
    tablespace_map: bool,
    verify_checksums: bool,
    compression: Option<(String, Option<String>)>,
    timeout: Duration,
}

impl Default for BaseBackupOptions {
    fn default() -> Self {
        Self::new("dbio base backup")
    }
}

impl BaseBackupOptions {
    /// A backup labelled `label`, with a spread checkpoint, no WAL, the
    /// server's default manifest, and data uncompressed.
    pub fn new(label: &str) -> Self {
        Self {
            label: label.into(),
            progress: false,
            fast_checkpoint: false,
            wal: false,
            wait: true,
            manifest: None,
            manifest_checksums: None,
            max_rate: None,
            tablespace_map: false,
            verify_checksums: true,
            compression: None,
            timeout: Duration::from_secs(600),
        }
    }

    /// Asks the server for each tablespace's size up front and for
    /// [`BackupEvent::Progress`] reports as the data goes (PostgreSQL 15
    /// on for the reports).
    pub fn progress(&mut self, on: bool) -> &mut Self {
        self.progress = on;
        self
    }

    /// Starts with an immediate checkpoint rather than a spread one.
    pub fn fast_checkpoint(&mut self, on: bool) -> &mut Self {
        self.fast_checkpoint = on;
        self
    }

    /// Puts the WAL the backup needs in the main archive, so that it can be
    /// restored on its own.
    pub fn wal(&mut self, on: bool) -> &mut Self {
        self.wal = on;
        self
    }

    /// Whether the server waits for the WAL to be archived before it ends
    /// the backup. It does by default.
    pub fn wait(&mut self, on: bool) -> &mut Self {
        self.wait = on;
        self
    }

    /// Whether a backup manifest follows the archives (PostgreSQL 13 on).
    /// The server sends one by default from PostgreSQL 13.
    pub fn manifest(&mut self, on: bool) -> &mut Self {
        self.manifest = Some(on);
        self
    }

    /// The checksum the manifest gives each file: `CRC32C` (the server's
    /// default), `SHA224`, `SHA256`, `SHA384`, `SHA512` or `NONE`.
    pub fn manifest_checksums(&mut self, algorithm: &str) -> &mut Self {
        self.manifest_checksums = Some(algorithm.into());
        self
    }

    /// Bounds how fast the server sends, in kilobytes a second (32 to
    /// 1048576).
    pub fn max_rate(&mut self, kb_per_second: u32) -> &mut Self {
        self.max_rate = Some(kb_per_second);
        self
    }

    /// Includes `tablespace_map` in the main archive.
    pub fn tablespace_map(&mut self, on: bool) -> &mut Self {
        self.tablespace_map = on;
        self
    }

    /// Whether the server checks data page checksums as it reads them. It
    /// does by default where the cluster has them.
    pub fn verify_checksums(&mut self, on: bool) -> &mut Self {
        self.verify_checksums = on;
        self
    }

    /// Compresses the archives on the server with `method` (`gzip`, `lz4`
    /// or `zstd`) and, optionally, `detail`, as `level=5` or
    /// `level=3,workers=4` (PostgreSQL 15 on).
    pub fn compression(&mut self, method: &str, detail: Option<&str>) -> &mut Self {
        self.compression = Some((method.into(), detail.map(Into::into)));
        self
    }

    /// How long the server may send nothing before the backup gives up on
    /// it: the checkpoint at the start and the wait for WAL at the end can
    /// take a while. Ten minutes by default.
    pub fn timeout(&mut self, d: Duration) -> &mut Self {
        self.timeout = d.max(Duration::from_millis(10));
        self
    }
}

/// A tablespace in a base backup, as the server lists it before the data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tablespace {
    /// The tablespace's OID; `None` for the main data directory.
    pub oid: Option<Oid>,
    /// Where the tablespace is on the server; `None` for the main data
    /// directory.
    pub location: Option<String>,
    /// Its approximate size in kilobytes, if progress was asked for.
    pub size_kb: Option<u64>,
}

/// One step of a base backup, from [`BaseBackup::next`].
#[derive(Debug, PartialEq, Eq)]
pub enum BackupEvent<'a> {
    /// A new archive starts: the [`Data`](Self::Data) that follows is its
    /// content, as `name` (`base.tar`, `16385.tar`, or with the
    /// compression's suffix) would hold it. `tablespace` is the
    /// tablespace's location on the server, empty for the main data
    /// directory.
    Archive {
        /// The archive's file name.
        name: &'a str,
        /// The tablespace's location on the server; empty for the main one.
        tablespace: &'a str,
    },
    /// The backup manifest starts: the [`Data`](Self::Data) that follows is
    /// its content, as `backup_manifest` would hold it.
    Manifest,
    /// The next piece of the current archive or of the manifest, borrowed
    /// from the read buffer until the next call.
    Data(&'a [u8]),
    /// How many bytes of the archives the server has sent so far
    /// (PostgreSQL 15 on, with [`BaseBackupOptions::progress`]).
    Progress(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// Copying data.
    Copy,
    /// The end position's result set.
    End,
    Done,
}

/// The state of a base backup in progress, apart from its connection.
#[derive(Debug)]
pub(crate) struct BackupState {
    pub(crate) start: Lsn,
    pub(crate) timeline: u32,
    pub(crate) end: Option<(Lsn, u32)>,
    pub(crate) tablespaces: Vec<Tablespace>,
    /// PostgreSQL 15's framing: each CopyData starts with a type byte.
    framed: bool,
    /// The CopyOutResponses seen, for the older framing's archive names.
    copies: usize,
    /// An archive or manifest begun by a CopyOutResponse that `next` has
    /// not reported yet (the older framing).
    pending: bool,
    name: String,
    phase: Phase,
    err: Option<Error>,
    pub(crate) done: bool,
}

fn short() -> Error {
    Error::Protocol("base backup message cut short")
}

/// The columns of a DataRow, as text; `None` for NULL.
fn text_cols<'a>(body: &'a [u8], out: &mut [Option<&'a str>]) -> Result<()> {
    let mut r = Reader::new(body);
    let n = r.i16().ok_or_else(short)?;
    let n = usize::try_from(n).map_err(|_| short())?;
    for i in 0..n {
        let len = r.i32().ok_or_else(short)?;
        let v = match usize::try_from(len) {
            Ok(len) => Some(
                std::str::from_utf8(r.bytes(len).ok_or_else(short)?).map_err(|_| Error::Protocol("invalid UTF-8"))?,
            ),
            Err(_) => None,
        };
        if let Some(slot) = out.get_mut(i) {
            *slot = v;
        }
    }
    Ok(())
}

/// A position row: `recptr text, tli int8`.
fn position(body: &[u8]) -> Result<(Lsn, u32)> {
    let mut c = [None; 2];
    text_cols(body, &mut c)?;
    let [lsn, tli] = c;
    let lsn: Lsn = lsn.ok_or_else(|| Error::Protocol("base backup position missing"))?.parse()?;
    let tli = tli.and_then(|t| t.parse().ok()).unwrap_or(0);
    Ok((lsn, tli))
}

fn tablespace(body: &[u8]) -> Result<Tablespace> {
    let mut c = [None; 3];
    text_cols(body, &mut c)?;
    let [oid, loc, size] = c;
    let bad = || Error::Protocol("base backup tablespace row malformed");
    Ok(Tablespace {
        oid: match oid {
            Some(o) => Some(o.parse().map_err(|_| bad())?),
            None => None,
        },
        location: loc.map(Into::into),
        size_kb: match size {
            Some(s) => Some(s.parse().map_err(|_| bad())?),
            None => None,
        },
    })
}

fn word(s: &str, what: &'static str) -> Result<()> {
    if s.is_empty() || s.len() > 64 || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-=,.".contains(&b)) {
        return Err(Error::Config(what));
    }
    Ok(())
}

fn quote(out: &mut String, s: &str) {
    out.push('\'');
    for c in s.chars() {
        if c == '\'' {
            out.push('\'');
        }
        if c != '\0' {
            out.push(c);
        }
    }
    out.push('\'');
}

/// The `BASE_BACKUP` command for a server of `major` version.
pub(crate) fn command(opts: &BaseBackupOptions, major: u32) -> Result<String> {
    if let Some(c) = &opts.manifest_checksums {
        word(c, "a manifest checksum is a name such as SHA256")?;
    }
    if let Some((m, d)) = &opts.compression {
        word(m, "a compression method is a name such as zstd")?;
        if let Some(d) = d {
            word(d, "a compression detail is as level=5")?;
        }
    }
    if let Some(r) = opts.max_rate {
        if !(32..=1_048_576).contains(&r) {
            return Err(Error::Config("MAX_RATE is 32 to 1048576 kB/s"));
        }
    }
    let mut sql = String::from("BASE_BACKUP");
    if major >= 15 {
        sql.push_str(" (LABEL ");
        quote(&mut sql, &opts.label);
        if opts.progress {
            sql.push_str(", PROGRESS");
        }
        if opts.fast_checkpoint {
            sql.push_str(", CHECKPOINT 'fast'");
        }
        if opts.wal {
            sql.push_str(", WAL");
        }
        if !opts.wait {
            sql.push_str(", WAIT false");
        }
        if let Some(m) = opts.manifest {
            sql.push_str(if m { ", MANIFEST 'yes'" } else { ", MANIFEST 'no'" });
        }
        if let Some(c) = &opts.manifest_checksums {
            let _ = write!(sql, ", MANIFEST_CHECKSUMS '{c}'");
        }
        if let Some(r) = opts.max_rate {
            let _ = write!(sql, ", MAX_RATE {r}");
        }
        if opts.tablespace_map {
            sql.push_str(", TABLESPACE_MAP");
        }
        if !opts.verify_checksums {
            sql.push_str(", VERIFY_CHECKSUMS false");
        }
        if let Some((m, d)) = &opts.compression {
            let _ = write!(sql, ", COMPRESSION '{m}'");
            if let Some(d) = d {
                let _ = write!(sql, ", COMPRESSION_DETAIL '{d}'");
            }
        }
        sql.push(')');
    } else {
        if opts.compression.is_some() {
            return Err(Error::Config("server-side compression needs PostgreSQL 15"));
        }
        sql.push_str(" LABEL ");
        quote(&mut sql, &opts.label);
        if opts.progress {
            sql.push_str(" PROGRESS");
        }
        if opts.fast_checkpoint {
            sql.push_str(" FAST");
        }
        if opts.wal {
            sql.push_str(" WAL");
        }
        if !opts.wait {
            sql.push_str(" NOWAIT");
        }
        if let Some(r) = opts.max_rate {
            let _ = write!(sql, " MAX_RATE {r}");
        }
        if opts.tablespace_map {
            sql.push_str(" TABLESPACE_MAP");
        }
        if !opts.verify_checksums {
            sql.push_str(" NOVERIFY_CHECKSUMS");
        }
        if major >= 13 {
            if let Some(m) = opts.manifest {
                sql.push_str(if m { " MANIFEST 'yes'" } else { " MANIFEST 'no'" });
            }
            if let Some(c) = &opts.manifest_checksums {
                let _ = write!(sql, " MANIFEST_CHECKSUMS '{c}'");
            }
        } else if opts.manifest == Some(true) {
            return Err(Error::Config("a backup manifest needs PostgreSQL 13"));
        }
    }
    Ok(sql)
}

impl BackupState {
    fn new(framed: bool) -> Self {
        Self {
            start: Lsn(0),
            timeline: 0,
            end: None,
            tablespaces: Vec::new(),
            framed,
            copies: 0,
            pending: false,
            name: String::new(),
            phase: Phase::Copy,
            err: None,
            done: false,
        }
    }

    /// Reads the next event. `None` once the backup has ended, after which
    /// its end position is known.
    pub(crate) async fn next<'a, S: Connect>(&'a mut self, core: &'a mut Core<S>) -> Result<Option<BackupEvent<'a>>> {
        if self.done {
            return match self.err.take() {
                Some(e) => Err(e),
                None => Ok(None),
            };
        }
        if self.pending {
            self.pending = false;
            return Ok(Some(self.archive_event()));
        }
        loop {
            let (tag, s, e) = match core.recv().await {
                Ok(m) => m,
                Err(err) => {
                    self.finish(core);
                    return Err(err);
                }
            };
            match tag {
                b'd' if self.phase == Phase::Copy && self.err.is_none() => {
                    if !self.framed {
                        return Ok(Some(BackupEvent::Data(core.body(s, e))));
                    }
                    // Checked first, so that a bad message can close the
                    // connection before the event borrows its buffer.
                    if let Err(err) = decode_framed(core.body(s, e)).map(drop) {
                        core.broken = true;
                        self.finish(core);
                        return Err(err);
                    }
                    return decode_framed(core.body(s, e)).map(Some);
                }
                b'd' | b'c' | b'C' => {}
                b'H' => {
                    if !self.framed && self.err.is_none() {
                        self.copies += 1;
                        return Ok(Some(self.archive_event()));
                    }
                }
                b'T' => self.phase = Phase::End,
                b'D' if self.phase == Phase::End => match position(core.body(s, e)) {
                    Ok(p) => self.end = Some(p),
                    Err(err) => self.err = Some(err),
                },
                b'E' => {
                    let err = DbError::parse(core.body(s, e));
                    self.err.get_or_insert(Error::Db(Box::new(err)));
                }
                b'Z' => {
                    core.status = core.body(s, e).first().copied().unwrap_or(b'I');
                    self.phase = Phase::Done;
                    self.finish(core);
                    return match self.err.take() {
                        Some(e) => Err(e),
                        None => Ok(None),
                    };
                }
                _ => {
                    core.broken = true;
                    self.finish(core);
                    return Err(Error::Protocol("unexpected message in a base backup"));
                }
            }
        }
    }

    /// The event for the CopyOutResponse just counted, in the older framing:
    /// one per tablespace in the order listed, then the manifest.
    fn archive_event(&mut self) -> BackupEvent<'_> {
        let i = self.copies.saturating_sub(1);
        match self.tablespaces.get(i) {
            Some(ts) => {
                self.name.clear();
                match ts.oid {
                    Some(oid) => {
                        let _ = write!(self.name, "{oid}.tar");
                    }
                    None => self.name.push_str("base.tar"),
                }
                BackupEvent::Archive { name: &self.name, tablespace: ts.location.as_deref().unwrap_or("") }
            }
            None => BackupEvent::Manifest,
        }
    }

    fn finish<S: Connect>(&mut self, core: &mut Core<S>) {
        self.done = true;
        let _ = core.io.stream.set_timeout(core.io_timeout);
    }

    /// What dropping an unfinished backup does: the rest of it is not read,
    /// so the connection is closed rather than left mid-stream.
    pub(crate) fn abandon<S: Connect>(&mut self, core: &mut Core<S>) {
        if !self.done {
            self.done = true;
            core.broken = true;
        }
    }
}

/// A CopyData payload in PostgreSQL 15's framing.
fn decode_framed(body: &[u8]) -> Result<BackupEvent<'_>> {
    let (&kind, rest) = body.split_first().ok_or_else(short)?;
    match kind {
        b'd' => Ok(BackupEvent::Data(rest)),
        b'p' => {
            let mut r = Reader::new(rest);
            let n = r.i64().ok_or_else(short)?;
            Ok(BackupEvent::Progress(u64::try_from(n).unwrap_or(0)))
        }
        b'm' => Ok(BackupEvent::Manifest),
        b'n' => {
            let mut r = Reader::new(rest);
            let name = r.cstr().ok_or_else(short)?;
            let ts = r.cstr().ok_or_else(short)?;
            let utf8 = |b| std::str::from_utf8(b).map_err(|_| Error::Protocol("invalid UTF-8 in an archive name"));
            Ok(BackupEvent::Archive { name: utf8(name)?, tablespace: utf8(ts)? })
        }
        _ => Err(Error::Protocol("unknown base backup message")),
    }
}

impl<S: Connect> Core<S> {
    /// Sends `BASE_BACKUP` and reads up to its first archive: the start
    /// position and the tablespaces.
    pub(crate) async fn base_backup(&mut self, opts: &BaseBackupOptions) -> Result<BackupState> {
        self.check()?;
        if self.pending_begin.is_some() || self.tx_depth > 0 {
            return Err(Error::Config("a base backup cannot run inside a transaction"));
        }
        let major = self
            .parameter("server_version")
            .and_then(|v| v.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);
        let sql = command(opts, major)?;
        proto::query(&mut self.io.wbuf, &[&sql]);
        self.flush().await?;
        self.io.stream.set_timeout(Some(opts.timeout))?;
        let mut st = BackupState::new(major >= 15);
        let mut sets = 0u32;
        loop {
            let (tag, s, e) = match self.recv().await {
                Ok(m) => m,
                Err(err) => {
                    st.finish(self);
                    return Err(err);
                }
            };
            match tag {
                b'T' => sets += 1,
                b'D' if sets == 1 => match position(self.body(s, e)) {
                    Ok((lsn, tli)) => (st.start, st.timeline) = (lsn, tli),
                    Err(err) => {
                        self.broken = true;
                        st.finish(self);
                        return Err(err);
                    }
                },
                b'D' if sets == 2 => match tablespace(self.body(s, e)) {
                    Ok(ts) => st.tablespaces.push(ts),
                    Err(err) => {
                        self.broken = true;
                        st.finish(self);
                        return Err(err);
                    }
                },
                b'C' => {}
                b'H' => {
                    if !st.framed {
                        st.copies = 1;
                        st.pending = true;
                    }
                    return Ok(st);
                }
                b'E' => {
                    let err = self.fail(s, e).await;
                    st.finish(self);
                    return Err(err);
                }
                b'Z' => {
                    // Nothing to copy: a server that ended at once.
                    self.status = self.body(s, e).first().copied().unwrap_or(b'I');
                    st.finish(self);
                    return Err(Error::Protocol("the base backup ended before its data"));
                }
                _ => {
                    let err = self.unexpected(tag, s, e).await;
                    st.finish(self);
                    return Err(err);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands() {
        let mut o = BaseBackupOptions::new("it's");
        o.progress(true).fast_checkpoint(true).wal(true).wait(false).manifest(true);
        o.manifest_checksums("SHA256").max_rate(1024).compression("zstd", Some("level=3"));
        assert_eq!(
            command(&o, 16).unwrap(),
            "BASE_BACKUP (LABEL 'it''s', PROGRESS, CHECKPOINT 'fast', WAL, WAIT false, MANIFEST 'yes', \
             MANIFEST_CHECKSUMS 'SHA256', MAX_RATE 1024, COMPRESSION 'zstd', COMPRESSION_DETAIL 'level=3')"
        );
        assert!(command(&o, 14).is_err());
        let mut o = BaseBackupOptions::new("x");
        o.fast_checkpoint(true).wait(false).manifest(true);
        assert_eq!(command(&o, 14).unwrap(), "BASE_BACKUP LABEL 'x' FAST NOWAIT MANIFEST 'yes'");
        assert!(command(&o, 12).is_err());
        assert!(command(BaseBackupOptions::new("x").compression("zstd'; --", None), 16).is_err());
        assert!(command(BaseBackupOptions::new("x").max_rate(1), 16).is_err());
    }

    #[test]
    fn framed_messages() {
        assert_eq!(decode_framed(b"dabc").unwrap(), BackupEvent::Data(b"abc"));
        assert_eq!(decode_framed(b"p\0\0\0\0\0\0\x01\0").unwrap(), BackupEvent::Progress(256));
        assert_eq!(decode_framed(b"m").unwrap(), BackupEvent::Manifest);
        assert_eq!(decode_framed(b"nbase.tar\0\0").unwrap(), BackupEvent::Archive { name: "base.tar", tablespace: "" });
        for bad in [&b""[..], b"p\0", b"nbase.tar", b"x"] {
            assert!(decode_framed(bad).is_err());
        }
    }

    #[test]
    fn rows() {
        let mut row = Vec::new();
        row.extend_from_slice(&2i16.to_be_bytes());
        row.extend_from_slice(&9i32.to_be_bytes());
        row.extend_from_slice(b"0/2000028");
        row.extend_from_slice(&1i32.to_be_bytes());
        row.extend_from_slice(b"1");
        assert_eq!(position(&row).unwrap(), (Lsn(0x200_0028), 1));
        let mut ts = Vec::new();
        ts.extend_from_slice(&3i16.to_be_bytes());
        for _ in 0..2 {
            ts.extend_from_slice(&(-1i32).to_be_bytes());
        }
        ts.extend_from_slice(&2i32.to_be_bytes());
        ts.extend_from_slice(b"42");
        assert_eq!(tablespace(&ts).unwrap(), Tablespace { oid: None, location: None, size_kb: Some(42) });
        assert!(position(&row[..5]).is_err());
    }
}
