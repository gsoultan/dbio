//! The public API, written once for both front ends.
//!
//! Each macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. The types the methods name (`Conn`,
//! `Collection`, `Cursor`) are the ones of the module the macro is
//! expanded in.

/// Runs a core future over a blocking socket.
macro_rules! blocking {
    ($e:expr) => {
        dbio_core::transport::block_on($e)
    };
}

/// Awaits a core future.
#[cfg(feature = "kinetio")]
macro_rules! awaiting {
    ($e:expr) => {
        $e.await
    };
}

macro_rules! conn_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects with a URL
        /// (`mongodb://user:pass@host:27017/database`).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// The collection `name` of database `db`, to query and write.
        #[inline]
        pub fn collection<'a>(&'a mut self, db: &'a str, name: &'a str) -> Collection<'a> {
            Collection { conn: self, db, name }
        }

        /// Runs a command, `cmd` with its name first, in database `db`,
        /// and returns the server's reply, read where it lies. A reply whose
        /// `ok` is not 1 is an [`Error::Db`](crate::Error::Db).
        pub $($kw)? fn run_command<D: Document + ?Sized>(&mut self, db: &str, cmd: &D) -> Result<Doc<'_>> {
            $aw!(self.core.run_command(db, cmd))
        }

        /// Runs a command that returns a cursor, such as `aggregate` or
        /// `listCollections`, and returns the cursor.
        pub $($kw)? fn run_cursor<D: Document + ?Sized>(&mut self, db: &str, cmd: &D) -> Result<Cursor<'_>> {
            Ok(Cursor { raw: $aw!(self.core.run_cursor(db, cmd))? })
        }

        /// The URL's database, `test` if it named none.
        pub fn default_db(&self) -> &str {
            &self.core.default_db
        }

        /// What the server said of itself when the connection opened.
        pub fn server_info(&self) -> &ServerInfo {
            &self.core.server
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Checks, without a round trip and without waiting, that the server
        /// has not closed the connection.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Makes a round trip: the `ping` command.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Turns the connection into a change stream over collection `coll`
        /// of database `db`: a change data capture source. Needs a replica
        /// set or a sharded cluster.
        pub $($kw)? fn watch(mut self, db: &str, coll: &str, opts: &ChangeStreamOptions) -> Result<ChangeStream> {
            let target = Target::Collection(db.into(), coll.into());
            let state = $aw!(WatchState::start(&mut self.core, target, opts))?;
            Ok(ChangeStream { conn: self, state })
        }

        /// A change stream over every collection of database `db`.
        pub $($kw)? fn watch_database(mut self, db: &str, opts: &ChangeStreamOptions) -> Result<ChangeStream> {
            let state = $aw!(WatchState::start(&mut self.core, Target::Database(db.into()), opts))?;
            Ok(ChangeStream { conn: self, state })
        }

        /// A change stream over the whole cluster, but for the `admin`,
        /// `local` and `config` databases.
        pub $($kw)? fn watch_cluster(mut self, opts: &ChangeStreamOptions) -> Result<ChangeStream> {
            let state = $aw!(WatchState::start(&mut self.core, Target::Cluster, opts))?;
            Ok(ChangeStream { conn: self, state })
        }

        /// Closes the connection. The server ends its session and cursors
        /// when the socket closes.
        pub fn close(mut self) -> Result<()> {
            self.core.close_now();
            Ok(())
        }
    };
}

macro_rules! collection_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The collection's name.
        pub fn name(&self) -> &str {
            self.name
        }

        /// The database's name.
        pub fn db(&self) -> &str {
            self.db
        }

        /// Finds the documents `filter` matches, read batch by batch as the
        /// cursor is advanced.
        #[inline]
        pub $($kw)? fn find<F: Document + ?Sized>(&mut self, filter: &F) -> Result<Cursor<'_>> {
            let raw = $aw!(self.conn.core.find(self.db, self.name, filter, &FindOptions::default()))?;
            Ok(Cursor { raw })
        }

        /// Finds with options: projection, sort, skip, limit, batch size.
        #[inline]
        pub $($kw)? fn find_with<F: Document + ?Sized>(&mut self, filter: &F, opts: &FindOptions<'_>) -> Result<Cursor<'_>> {
            Ok(Cursor { raw: $aw!(self.conn.core.find(self.db, self.name, filter, opts))? })
        }

        /// The first document `filter` matches, read where it lies.
        #[inline]
        pub $($kw)? fn find_one<F: Document + ?Sized>(&mut self, filter: &F) -> Result<Option<Doc<'_>>> {
            $aw!(self.conn.core.find_one(self.db, self.name, filter, &FindOptions::default()))
        }

        /// The first document `filter` matches with options, such as a
        /// sort or a projection; `limit` and `batch_size` are ignored.
        #[inline]
        pub $($kw)? fn find_one_with<F: Document + ?Sized>(&mut self, filter: &F, opts: &FindOptions<'_>) -> Result<Option<Doc<'_>>> {
            $aw!(self.conn.core.find_one(self.db, self.name, filter, opts))
        }

        /// The first document `filter` matches, converted with [`FromDoc`].
        #[inline]
        pub $($kw)? fn find_one_as<T: FromDoc, F: Document + ?Sized>(&mut self, filter: &F) -> Result<Option<T>> {
            match $aw!(self.conn.core.find_one(self.db, self.name, filter, &FindOptions::default()))? {
                Some(d) => T::from_doc(d).map(Some),
                None => Ok(None),
            }
        }

        /// Inserts a document. One without an `_id` is given one by the
        /// server; set it, with [`ObjectId::new`](crate::bson::ObjectId::new)
        /// for one, to know it.
        #[inline]
        pub $($kw)? fn insert_one<D: Document + ?Sized>(&mut self, doc: &D) -> Result<()> {
            $aw!(self.conn.core.insert_one(self.db, self.name, doc))
        }

        /// Inserts documents in order, as few messages as the server's
        /// limits allow, and returns how many it inserted. The first one
        /// refused ends the insert with an [`Error::Write`](crate::Error::Write); those before it
        /// stay inserted.
        #[inline]
        pub $($kw)? fn insert_many<I>(&mut self, docs: I) -> Result<u64>
        where
            I: IntoIterator,
            I::Item: Document,
        {
            $aw!(self.conn.core.insert_many(self.db, self.name, docs, true))
        }

        /// Inserts documents in no set order, going on past refused ones:
        /// the first refusal is returned once every document has been tried.
        pub $($kw)? fn insert_many_unordered<I>(&mut self, docs: I) -> Result<u64>
        where
            I: IntoIterator,
            I::Item: Document,
        {
            $aw!(self.conn.core.insert_many(self.db, self.name, docs, false))
        }

        /// Updates the first document `filter` matches: `update` is a
        /// document of operators, `{ "$set": { ... } }`, or a pipeline.
        #[inline]
        pub $($kw)? fn update_one<F: Document + ?Sized, U: ToBson + ?Sized>(&mut self, filter: &F, update: &U) -> Result<UpdateResult> {
            $aw!(self.conn.core.update(self.db, self.name, filter, update, false, &UpdateOptions::default()))
        }

        /// Updates every document `filter` matches.
        pub $($kw)? fn update_many<F: Document + ?Sized, U: ToBson + ?Sized>(&mut self, filter: &F, update: &U) -> Result<UpdateResult> {
            $aw!(self.conn.core.update(self.db, self.name, filter, update, true, &UpdateOptions::default()))
        }

        /// Updates the first document `filter` matches, with options such
        /// as an upsert.
        pub $($kw)? fn update_one_with<F: Document + ?Sized, U: ToBson + ?Sized>(&mut self, filter: &F, update: &U, opts: &UpdateOptions<'_>) -> Result<UpdateResult> {
            $aw!(self.conn.core.update(self.db, self.name, filter, update, false, opts))
        }

        /// Updates every document `filter` matches, with options.
        pub $($kw)? fn update_many_with<F: Document + ?Sized, U: ToBson + ?Sized>(&mut self, filter: &F, update: &U, opts: &UpdateOptions<'_>) -> Result<UpdateResult> {
            $aw!(self.conn.core.update(self.db, self.name, filter, update, true, opts))
        }

        /// Replaces the first document `filter` matches with `replacement`.
        pub $($kw)? fn replace_one<F: Document + ?Sized, R: ToBson + ?Sized>(&mut self, filter: &F, replacement: &R) -> Result<UpdateResult> {
            $aw!(self.conn.core.update(self.db, self.name, filter, replacement, false, &UpdateOptions::default()))
        }

        /// Replaces the first document `filter` matches, with options such
        /// as an upsert.
        pub $($kw)? fn replace_one_with<F: Document + ?Sized, R: ToBson + ?Sized>(&mut self, filter: &F, replacement: &R, opts: &UpdateOptions<'_>) -> Result<UpdateResult> {
            $aw!(self.conn.core.update(self.db, self.name, filter, replacement, false, opts))
        }

        /// Deletes the first document `filter` matches; returns 0 or 1.
        pub $($kw)? fn delete_one<F: Document + ?Sized>(&mut self, filter: &F) -> Result<u64> {
            $aw!(self.conn.core.delete(self.db, self.name, filter, false))
        }

        /// Deletes every document `filter` matches; returns how many.
        pub $($kw)? fn delete_many<F: Document + ?Sized>(&mut self, filter: &F) -> Result<u64> {
            $aw!(self.conn.core.delete(self.db, self.name, filter, true))
        }

        /// Updates the first document `filter` matches and returns it, as it
        /// was or, with `return_new`, as it is now.
        pub $($kw)? fn find_one_and_update<F: Document + ?Sized, U: ToBson + ?Sized>(&mut self, filter: &F, update: &U, return_new: bool) -> Result<Option<Doc<'_>>> {
            $aw!(self.conn.core.find_and_modify(self.db, self.name, filter, Some(update), return_new, false))
        }

        /// Replaces the first document `filter` matches and returns it, as it
        /// was or, with `return_new`, the replacement.
        pub $($kw)? fn find_one_and_replace<F: Document + ?Sized, R: ToBson + ?Sized>(&mut self, filter: &F, replacement: &R, return_new: bool) -> Result<Option<Doc<'_>>> {
            $aw!(self.conn.core.find_and_modify(self.db, self.name, filter, Some(replacement), return_new, false))
        }

        /// Deletes the first document `filter` matches and returns it.
        pub $($kw)? fn find_one_and_delete<F: Document + ?Sized>(&mut self, filter: &F) -> Result<Option<Doc<'_>>> {
            $aw!(self.conn.core.find_and_modify::<F, ()>(self.db, self.name, filter, None, false, false))
        }

        /// How many documents `filter` matches.
        pub $($kw)? fn count<F: Document + ?Sized>(&mut self, filter: &F) -> Result<u64> {
            $aw!(self.conn.core.count(self.db, self.name, Some(filter)))
        }

        /// How many documents the collection holds, from its metadata: no
        /// scan, but not exact after an unclean shutdown.
        pub $($kw)? fn estimated_count(&mut self) -> Result<u64> {
            $aw!(self.conn.core.count::<()>(self.db, self.name, None))
        }

        /// The distinct values of `field` among the documents `filter`
        /// matches.
        pub $($kw)? fn distinct<F: Document + ?Sized>(&mut self, field: &str, filter: &F) -> Result<Array<'_>> {
            $aw!(self.conn.core.distinct(self.db, self.name, field, filter))
        }

        /// Runs an aggregation pipeline, an array of stages such as
        /// `arr![{ "$match": { ... } }, { "$group": { ... } }]`.
        pub $($kw)? fn aggregate<P: ToBson + ?Sized>(&mut self, pipeline: &P) -> Result<Cursor<'_>> {
            Ok(Cursor { raw: $aw!(self.conn.core.aggregate(self.db, self.name, pipeline, 0))? })
        }

        /// Runs an aggregation pipeline with batches of `batch_size`
        /// documents.
        pub $($kw)? fn aggregate_with<P: ToBson + ?Sized>(&mut self, pipeline: &P, batch_size: u32) -> Result<Cursor<'_>> {
            Ok(Cursor { raw: $aw!(self.conn.core.aggregate(self.db, self.name, pipeline, batch_size))? })
        }

        /// Creates an index `name` on `keys`, such as `{ "email": 1 }`;
        /// one that exists with the same keys is no error.
        pub $($kw)? fn create_index<K: Document + ?Sized>(&mut self, name: &str, keys: &K, unique: bool) -> Result<()> {
            $aw!(self.conn.core.create_index(self.db, self.name, name, keys, unique))
        }

        /// Drops the collection; one that does not exist is no error.
        pub $($kw)? fn drop(&mut self) -> Result<()> {
            $aw!(self.conn.core.drop_collection(self.db, self.name))
        }
    };
}

macro_rules! cursor_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next document, read where it lies, or `None` after the last.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Doc<'_>>> {
            // A document of the batch in hand needs no future, nor the copy
            // of one that fetches batches.
            if self.raw.ready() {
                return self.raw.take().map(Some);
            }
            $aw!(self.raw.next())
        }

        /// The next document converted with [`FromDoc`].
        #[inline]
        pub $($kw)? fn next_as<T: FromDoc>(&mut self) -> Result<Option<T>> {
            if self.raw.ready() {
                return self.raw.take().and_then(T::from_doc).map(Some);
            }
            match $aw!(self.raw.next())? {
                Some(d) => T::from_doc(d).map(Some),
                None => Ok(None),
            }
        }

        /// Every remaining document, converted with [`FromDoc`].
        pub $($kw)? fn all<T: FromDoc>(mut self) -> Result<Vec<T>> {
            let mut out = Vec::new();
            loop {
                if self.raw.ready() {
                    out.push(T::from_doc(self.raw.take()?)?);
                    continue;
                }
                match $aw!(self.raw.next())? {
                    Some(d) => out.push(T::from_doc(d)?),
                    None => return Ok(out),
                }
            }
        }

        /// The server's id of the cursor; 0 once it has sent its last
        /// batch.
        pub fn id(&self) -> i64 {
            self.raw.id()
        }
    };
}

macro_rules! watch_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Waits for the next change, asking the server again each await
        /// time; `None` once the stream has ended, after an `invalidate`.
        /// A resumable failure (a primary stepping down, a lost connection)
        /// resumes the stream once, on a new connection if need be, after
        /// the last event delivered. The event is read in place: it
        /// borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<ChangeEvent<'_>>> {
            $aw!(self.state.next(&mut self.conn.core, None))
        }

        /// Waits up to `timeout` for the next change; `None` if none came
        /// (or the stream has ended: see [`is_ended`](Self::is_ended)).
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<ChangeEvent<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(self.state.next(&mut self.conn.core, Some(deadline)))
        }

        /// The token to resume after: the last event delivered, or the last
        /// batch read, which may be past it when nothing in it matched.
        pub fn resume_token(&self) -> Option<ResumeToken> {
            self.state.resume_token()
        }

        /// The same token, read in place: no copy.
        pub fn resume_token_doc(&self) -> Option<Doc<'_>> {
            self.state.token_doc()
        }

        /// Whether the stream has ended: invalidated, or failed.
        pub fn is_ended(&self) -> bool {
            self.state.is_ended()
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.conn.core.is_closed()
        }

        /// Ends the stream and its connection.
        pub fn close(self) -> Result<()> {
            self.conn.close()
        }
    };
}
