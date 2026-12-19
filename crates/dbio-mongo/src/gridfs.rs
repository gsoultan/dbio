//! GridFS: files larger than a document, stored as chunks in
//! `<bucket>.chunks` and described in `<bucket>.files`, as every MongoDB
//! driver stores them.
//!
//! An upload gathers what is written in a buffer the connection keeps and
//! sends full chunks, many to a message; a download reads chunk after chunk
//! in place from the cursor's batch, each checked against the file's length
//! and chunk size.

use crate::bson::{DateTime, Doc, Document, ObjectId, ToBson, Writer};
use crate::conn::{Core, RawCursor};
use crate::error::{Error, Result};
use crate::options::FindOptions;
use dbio_core::connect::Connect;

/// The chunk size of a new file unless set: 255 KiB, as every driver.
pub const DEFAULT_CHUNK_SIZE: u32 = 255 * 1024;
/// Full chunks sent in one message.
const CHUNKS_PER_WRITE: usize = 16;

/// A chunk document.
struct Chunk<'a> {
    files_id: ObjectId,
    n: i32,
    data: &'a [u8],
}

impl Document for Chunk<'_> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        ObjectId::new().write_bson("_id", w);
        self.files_id.write_bson("files_id", w);
        w.int32("n", self.n);
        w.binary("data", 0, self.data);
    }
}

/// A file's document.
struct FileDoc<'a> {
    id: ObjectId,
    length: u64,
    chunk: u32,
    filename: &'a str,
    metadata: Option<&'a dyn Document>,
}

impl Document for FileDoc<'_> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.id.write_bson("_id", w);
        w.int64("length", i64::try_from(self.length).unwrap_or(i64::MAX));
        w.int32("chunkSize", self.chunk.min(i32::MAX as u32) as i32);
        DateTime::from(std::time::SystemTime::now()).write_bson("uploadDate", w);
        w.string("filename", self.filename);
        if let Some(m) = self.metadata {
            w.document("metadata", m);
        }
    }
}

struct IdFilter(ObjectId, &'static str);

impl Document for IdFilter {
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.0.write_bson(self.1, w);
    }
}

/// The names of a bucket's two collections, built in strings the
/// connection keeps.
fn names<S>(core: &mut Core<S>, bucket: &str) -> (String, String) {
    let mut files = std::mem::take(&mut core.grid_files);
    let mut chunks = std::mem::take(&mut core.grid_chunks);
    files.clear();
    files.push_str(bucket);
    files.push_str(".files");
    chunks.clear();
    chunks.push_str(bucket);
    chunks.push_str(".chunks");
    (files, chunks)
}

fn give_back<S>(core: &mut Core<S>, (files, chunks): (String, String)) {
    core.grid_files = files;
    core.grid_chunks = chunks;
}

impl<S: Connect> Core<S> {
    /// Creates the bucket's indexes before its first file, as the
    /// specification asks: when its files collection is empty.
    async fn grid_indexes(&mut self, db: &str, files: &str, chunks: &str) -> Result<()> {
        let projection = crate::doc! { "_id": 1 };
        let opts = FindOptions { projection: Some(&projection), ..Default::default() };
        if self.find_one(db, files, &crate::doc! {}, &opts).await?.is_some() {
            return Ok(());
        }
        self.create_index(db, files, "filename_1_uploadDate_1", &crate::doc! { "filename": 1, "uploadDate": 1 }, false)
            .await?;
        self.create_index(db, chunks, "files_id_1_n_1", &crate::doc! { "files_id": 1, "n": 1 }, true).await
    }

    /// Sends the full chunks of the upload buffer, and the last one too
    /// with `all`; what is left of a chunk stays.
    async fn grid_flush(&mut self, db: &str, chunks: &str, up: &mut UploadState, all: bool) -> Result<()> {
        let size = up.chunk as usize;
        let buf = std::mem::take(&mut self.grid);
        let full = if all { buf.len() } else { buf.len() - buf.len() % size };
        let r = if full > 0 {
            let first = up.n;
            let docs = buf.get(..full).unwrap_or_default().chunks(size).enumerate().map(|(k, data)| Chunk {
                files_id: up.id,
                n: first.saturating_add(k as i32),
                data,
            });
            let count = full.div_ceil(size);
            self.insert_many(db, chunks, docs, true).await.map(|_| {
                up.n = first.saturating_add(count as i32);
            })
        } else {
            Ok(())
        };
        self.grid = buf;
        self.grid.drain(..full.min(self.grid.len()));
        if self.grid.capacity() > (CHUNKS_PER_WRITE + 1) * size * 2 {
            self.grid.shrink_to((CHUNKS_PER_WRITE + 1) * size);
        }
        r
    }

    pub(crate) async fn grid_open_upload(&mut self, db: &str, bucket: &str, chunk: u32) -> Result<UploadState> {
        self.check()?;
        if chunk == 0 || chunk > 16 * 1024 * 1024 - 1024 {
            return Err(Error::Usage("a GridFS chunk size of 0, or larger than a document can hold"));
        }
        let n = names(self, bucket);
        let r = self.grid_indexes(db, &n.0, &n.1).await;
        give_back(self, n);
        r?;
        self.grid.clear();
        Ok(UploadState { id: ObjectId::new(), n: 0, len: 0, chunk })
    }

    pub(crate) async fn grid_write(&mut self, db: &str, bucket: &str, up: &mut UploadState, data: &[u8]) -> Result<()> {
        self.check()?;
        self.grid.extend_from_slice(data);
        up.len += data.len() as u64;
        if self.grid.len() >= CHUNKS_PER_WRITE * up.chunk as usize {
            let n = names(self, bucket);
            let r = self.grid_flush(db, &n.1, up, false).await;
            give_back(self, n);
            r?;
        }
        Ok(())
    }

    pub(crate) async fn grid_finish(
        &mut self,
        db: &str,
        bucket: &str,
        filename: &str,
        metadata: Option<&dyn Document>,
        up: &mut UploadState,
    ) -> Result<ObjectId> {
        self.check()?;
        let n = names(self, bucket);
        let r = async {
            self.grid_flush(db, &n.1, up, true).await?;
            let doc = FileDoc { id: up.id, length: up.len, chunk: up.chunk, filename, metadata };
            self.insert_one(db, &n.0, &doc).await
        }
        .await;
        give_back(self, n);
        r.map(|()| up.id)
    }

    /// Deletes the chunks of an upload given up.
    pub(crate) async fn grid_abort(&mut self, db: &str, bucket: &str, id: ObjectId) -> Result<()> {
        self.grid.clear();
        let n = names(self, bucket);
        let r = self.delete(db, &n.1, &IdFilter(id, "files_id"), true).await;
        give_back(self, n);
        r.map(drop)
    }

    /// Opens a file for reading: its length and chunk size, and a cursor
    /// over its chunks in order. `None` if there is no such file.
    pub(crate) async fn grid_open_download<'c>(
        &'c mut self,
        db: &str,
        bucket: &str,
        id: ObjectId,
    ) -> Result<Option<RawDownload<'c, S>>> {
        let n = names(self, bucket);
        let r = self.grid_file(db, &n.0, id).await;
        let (length, chunk) = match r {
            Ok(Some(x)) => x,
            Ok(None) => {
                give_back(self, n);
                return Ok(None);
            }
            Err(e) => {
                give_back(self, n);
                return Err(e);
            }
        };
        let sort = crate::doc! { "n": 1 };
        let opts = FindOptions { sort: Some(&sort), ..Default::default() };
        let (files, chunks) = n;
        self.grid_files = files;
        // The chunks' name goes back when the download is dropped: the
        // cursor borrows the connection until then.
        // (On an error the name is let go of: the borrow checker cannot
        // see the cursor's borrow is over.)
        let cur = self.find(db, &chunks, &IdFilter(id, "files_id"), &opts).await?;
        Ok(Some(RawDownload { cur, name: chunks, n: 0, left: length, chunk }))
    }

    /// The length and chunk size of file `id`.
    async fn grid_file(&mut self, db: &str, files: &str, id: ObjectId) -> Result<Option<(u64, u64)>> {
        let Some(d) = self.find_one(db, files, &IdFilter(id, "_id"), &FindOptions::default()).await? else {
            return Ok(None);
        };
        let length: i64 = d.get("length")?;
        let chunk: i64 = d.get("chunkSize")?;
        if length < 0 || chunk <= 0 {
            return Err(Error::Bson("a GridFS file document with a negative length or chunk size"));
        }
        Ok(Some((length as u64, chunk as u64)))
    }

    /// The id of the newest file named `filename`, or of revision
    /// `revision`: 0 the first, -1 the newest, -2 the one before.
    pub(crate) async fn grid_find_name(
        &mut self,
        db: &str,
        bucket: &str,
        filename: &str,
        revision: i32,
    ) -> Result<Option<ObjectId>> {
        let n = names(self, bucket);
        let filter = crate::doc! { "filename": filename };
        let sort = if revision < 0 {
            crate::doc! { "uploadDate": -1 }
        } else {
            crate::doc! { "uploadDate": 1 }
        };
        let skip = if revision < 0 { u64::from((-(revision as i64) - 1) as u32) } else { revision as u64 };
        let projection = crate::doc! { "_id": 1 };
        let opts = FindOptions { sort: Some(&sort), skip, projection: Some(&projection), ..Default::default() };
        let r = match self.find_one(db, &n.0, &filter, &opts).await {
            Ok(Some(d)) => d.get::<ObjectId>("_id").map(Some),
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        };
        give_back(self, n);
        r
    }

    /// Deletes a file and its chunks; `false` if there was no such file.
    pub(crate) async fn grid_delete(&mut self, db: &str, bucket: &str, id: ObjectId) -> Result<bool> {
        let n = names(self, bucket);
        let r = async {
            let found = self.delete(db, &n.0, &IdFilter(id, "_id"), false).await?;
            self.delete(db, &n.1, &IdFilter(id, "files_id"), true).await?;
            Ok(found > 0)
        }
        .await;
        give_back(self, n);
        r
    }

    /// Renames a file; `false` if there was no such file.
    pub(crate) async fn grid_rename(&mut self, db: &str, bucket: &str, id: ObjectId, name: &str) -> Result<bool> {
        let n = names(self, bucket);
        let update = crate::doc! { "$set": { "filename": name } };
        let r = self.update(db, &n.0, &IdFilter(id, "_id"), &update, false, &Default::default()).await;
        give_back(self, n);
        r.map(|u| u.matched > 0)
    }

    /// Drops the bucket's two collections.
    pub(crate) async fn grid_drop(&mut self, db: &str, bucket: &str) -> Result<()> {
        let n = names(self, bucket);
        let r = async {
            self.drop_collection(db, &n.0).await?;
            self.drop_collection(db, &n.1).await
        }
        .await;
        give_back(self, n);
        r
    }

    /// A cursor over the bucket's file documents that `filter` matches.
    pub(crate) async fn grid_find<'c, F: Document + ?Sized>(
        &'c mut self,
        db: &str,
        bucket: &str,
        filter: &F,
    ) -> Result<RawCursor<'c, S>> {
        let n = names(self, bucket);
        let files = n.0.clone();
        give_back(self, n);
        self.find(db, &files, filter, &FindOptions::default()).await
    }
}

/// Where an upload stands.
#[derive(Debug)]
pub(crate) struct UploadState {
    pub(crate) id: ObjectId,
    n: i32,
    len: u64,
    chunk: u32,
}

/// A file being read, chunk by chunk.
pub(crate) struct RawDownload<'c, S> {
    cur: RawCursor<'c, S>,
    name: String,
    /// The next chunk's number.
    n: i32,
    /// Bytes still to come.
    left: u64,
    chunk: u64,
}

impl<S> Drop for RawDownload<'_, S> {
    fn drop(&mut self) {
        self.cur.abandon_any();
        self.cur.core.grid_chunks = std::mem::take(&mut self.name);
    }
}

impl<S: Connect> RawDownload<'_, S> {
    /// The file's length still to read.
    pub(crate) fn remaining(&self) -> u64 {
        self.left
    }

    /// The next chunk's bytes, read in place; `None` after the last.
    pub(crate) async fn next(&mut self) -> Result<Option<&[u8]>> {
        let bad = || Error::Bson("a GridFS file whose chunks are missing, out of order or the wrong size");
        let doc: Option<Doc<'_>> = if self.cur.ready() { Some(self.cur.take()?) } else { self.cur.next().await? };
        let Some(d) = doc else {
            return if self.left == 0 { Ok(None) } else { Err(bad()) };
        };
        let n: i32 = d.get("n")?;
        let data: &[u8] = d.get("data")?;
        let want = self.left.min(self.chunk);
        if n != self.n || data.len() as u64 != want || want == 0 {
            return Err(bad());
        }
        self.n = self.n.saturating_add(1);
        self.left -= want;
        Ok(Some(data))
    }
}
