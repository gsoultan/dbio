//! Bulk import: files already in Milvus's object storage (JSON rows,
//! Parquet, NumPy) loaded by the server into a collection, as a job the
//! client starts and then watches.

use crate::error::{Error, Result};
use crate::proto::{self, Fields, Kind, Repeated};

/// A bulk import: what to load, and where.
#[derive(Clone, Copy, Debug, Default)]
pub struct Import<'a> {
    /// The collection.
    pub collection: &'a str,
    /// The partition; empty for the default one, or for a collection with
    /// a partition key.
    pub partition: &'a str,
    /// The files, as paths in the object storage Milvus uses (keys in its
    /// bucket); a `.json` file holds rows, a `.parquet` file a table, and
    /// NumPy's `.npy` files one column each.
    pub files: &'a [&'a str],
    /// Options, such as `("timeout", "300s")`, `("backup", "true")` or
    /// `("sep", "|")` for CSV.
    pub options: &'a [(&'a str, &'a str)],
}

impl Import<'_> {
    pub(crate) fn write(&self, r: &mut Vec<u8>, db: &str) -> Result<()> {
        if self.collection.is_empty() {
            return Err(Error::Usage("an import needs its collection"));
        }
        if self.files.is_empty() {
            return Err(Error::Usage("an import needs its files"));
        }
        proto::bytes(r, 1, self.collection.as_bytes());
        if !self.partition.is_empty() {
            proto::bytes(r, 2, self.partition.as_bytes());
        }
        for f in self.files {
            if f.is_empty() {
                return Err(Error::Usage("an import file with no path"));
            }
            proto::bytes(r, 5, f.as_bytes());
        }
        for (k, v) in self.options {
            proto::message(r, 6, |b| {
                proto::bytes(b, 1, k.as_bytes());
                proto::bytes(b, 2, v.as_bytes());
                Ok(())
            })?;
        }
        if !db.is_empty() {
            proto::bytes(r, 7, db.as_bytes());
        }
        Ok(())
    }
}

/// Where an import job is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ImportStatus {
    /// Waiting to start.
    Pending,
    /// Failed; [`ImportJob::reason`] says why.
    Failed,
    /// Reading its files.
    Started,
    /// Read, its data persisted, not yet flushed.
    Persisted,
    /// Flushed.
    Flushed,
    /// Done: the rows are in the collection.
    Completed,
    /// Failed, and what it wrote removed.
    FailedAndCleaned,
    /// A state this client does not know.
    Other(i64),
}

impl ImportStatus {
    fn from_i64(v: i64) -> Self {
        match v {
            0 => ImportStatus::Pending,
            1 => ImportStatus::Failed,
            2 => ImportStatus::Started,
            5 => ImportStatus::Persisted,
            8 => ImportStatus::Flushed,
            6 => ImportStatus::Completed,
            7 => ImportStatus::FailedAndCleaned,
            x => ImportStatus::Other(x),
        }
    }

    /// Whether the job is over, done or failed.
    pub fn is_finished(self) -> bool {
        matches!(self, ImportStatus::Completed | ImportStatus::Failed | ImportStatus::FailedAndCleaned)
    }

    /// Whether the job failed.
    pub fn is_failed(self) -> bool {
        matches!(self, ImportStatus::Failed | ImportStatus::FailedAndCleaned)
    }
}

/// An import job's state, read where the answer lies.
#[derive(Clone, Copy, Debug)]
pub struct ImportJob<'a> {
    /// The job's id.
    pub id: i64,
    /// Where it is.
    pub status: ImportStatus,
    /// Rows imported once it completes; rows read so far before.
    pub rows: i64,
    /// The collection's id.
    pub collection_id: i64,
    /// When it was created, as a Milvus timestamp.
    pub created: i64,
    infos: &'a [u8],
}

impl<'a> ImportJob<'a> {
    /// Reads a `GetImportStateResponse`.
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut j = ImportJob { id: 0, status: ImportStatus::Pending, rows: 0, collection_id: 0, created: 0, infos: b };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                2 => j.status = ImportStatus::from_i64(v.i64()?),
                3 => j.rows = v.i64()?,
                6 => j.id = v.i64()?,
                7 => j.collection_id = v.i64()?,
                9 => j.created = v.i64()?,
                _ => {}
            }
        }
        Ok(j)
    }

    /// One of the details the server gives, by key: `progress_percent`,
    /// `failed_reason`, `collection`, `partition` and so on.
    pub fn info(&self, key: &str) -> Result<Option<&'a str>> {
        let mut f = Fields::new(self.infos);
        while let Some((n, v)) = f.next()? {
            if n != 5 {
                continue;
            }
            let (mut k, mut val) = ("", "");
            let mut kv = Fields::new(v.bytes()?);
            while let Some((m, x)) = kv.next()? {
                match m {
                    1 => k = x.str()?,
                    2 => val = x.str()?,
                    _ => {}
                }
            }
            if k == key {
                return Ok(Some(val));
            }
        }
        Ok(None)
    }

    /// How far along, in percent, if the server says.
    pub fn progress(&self) -> Result<Option<u32>> {
        Ok(self.info("progress_percent")?.and_then(|p| p.trim().parse().ok()))
    }

    /// Why it failed, if it did.
    pub fn reason(&self) -> Result<Option<&'a str>> {
        self.info("failed_reason").map(|r| r.filter(|r| !r.is_empty()))
    }
}

/// Import jobs, as [`import_jobs`](crate::Conn::import_jobs) lists them.
#[derive(Debug)]
pub struct ImportJobs<'a> {
    pub(crate) fields: Fields<'a>,
}

impl<'a> ImportJobs<'a> {
    /// The next job.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<ImportJob<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 2 {
                return ImportJob::read(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }
}

/// The job id an `ImportResponse` names: its first task, packed or not.
pub(crate) fn job_id(b: &[u8]) -> Result<i64> {
    let ids = Repeated::new(b, 2, Kind::Varint)?;
    match ids.get(0) {
        Some(x) => Ok(x as i64),
        None => Err(Error::Protocol("an import answer with no job")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_and_answers() {
        let mut r = Vec::new();
        assert!(Import::default().write(&mut r, "").is_err());
        assert!(Import { collection: "c", ..Default::default() }.write(&mut r, "").is_err());
        assert!(Import { collection: "c", files: &[""], ..Default::default() }.write(&mut r, "").is_err());
        r.clear();
        Import { collection: "c", files: &["a.json"], options: &[("timeout", "10s")], ..Default::default() }
            .write(&mut r, "db")
            .unwrap();
        assert!(!r.is_empty());

        let mut b = Vec::new();
        proto::uint(&mut b, 2, 6);
        proto::uint(&mut b, 3, 42);
        proto::message(&mut b, 5, |b| {
            proto::bytes(b, 1, b"progress_percent");
            proto::bytes(b, 2, b"100");
            Ok(())
        })
        .unwrap();
        proto::uint(&mut b, 6, 7);
        let j = ImportJob::read(&b).unwrap();
        assert_eq!((j.id, j.status, j.rows), (7, ImportStatus::Completed, 42));
        assert!(j.status.is_finished() && !j.status.is_failed());
        assert_eq!(j.progress().unwrap(), Some(100));
        assert_eq!(j.reason().unwrap(), None);
        // The job id, packed or not.
        let mut b = Vec::new();
        proto::message(&mut b, 2, |b| {
            proto::varint(b, 9);
            Ok(())
        })
        .unwrap();
        assert_eq!(job_id(&b).unwrap(), 9);
        let mut b = Vec::new();
        proto::uint(&mut b, 2, 11);
        assert_eq!(job_id(&b).unwrap(), 11);
        assert!(job_id(&[]).is_err());
        // Any byte changed: an error or an answer, never a panic.
        let mut j = Vec::new();
        proto::uint(&mut j, 2, 1);
        proto::message(&mut j, 5, |b| {
            proto::bytes(b, 1, b"failed_reason");
            proto::bytes(b, 2, b"bad row");
            Ok(())
        })
        .unwrap();
        let mut seed = 1u64;
        for _ in 0..20000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut x = j.clone();
            let i = (seed % x.len() as u64) as usize;
            x[i] = (seed >> 32) as u8;
            if let Ok(job) = ImportJob::read(&x) {
                let _ = (job.reason(), job.progress());
            }
            let _ = job_id(&x);
        }
    }
}
