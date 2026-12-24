//! The public API, written once for both front ends.
//!
//! The macros take the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn` and `Cursor` are the types of the module
//! the macros are expanded in.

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
        /// Connects with a URL, `arangodb://root:secret@localhost:8529/mydb`
        /// (see [`Config`]'s `from_str`), and asks the server its version,
        /// which checks the login.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// The server's version, such as `3.12.4`.
        pub $($kw)? fn version(&mut self) -> Result<String> {
            $aw!(self.core.version())
        }

        /// Follows a collection's new documents by polling; see
        /// [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// A round trip: `GET /_api/version`.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Sends any request under the database, such as
        /// `GET /_api/collection/books/count`, and returns the answer's JSON,
        /// borrowed until the next request. `path` is sent as it is, after
        /// `/_db/{database}`, so it must be escaped; `body` is JSON, or empty
        /// for none. A status other than 2xx is an error.
        pub $($kw)? fn request(&mut self, method: &str, path: &str, body: &str) -> Result<&str> {
            $aw!(self.core.request(method, path, body))
        }

        /// The database the client works in.
        pub fn database(&self) -> &str {
            self.core.database()
        }

        /// Works in another database from the next request on.
        pub $($kw)? fn use_database(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.use_database(name))
        }

        /// Runs an AQL query with bind variables (`&()` for none, or
        /// `&(("name", value),)` for `@name`) and returns its results, read
        /// a batch at a time. Results dropped before their end delete the
        /// query's cursor before the next request.
        #[inline]
        pub $($kw)? fn query<B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<Cursor<'_>> {
            Ok(Cursor { raw: $aw!(self.core.query(aql, bind, &QueryOptions::default()))? })
        }

        /// [`Conn::query`], with options.
        #[inline]
        pub $($kw)? fn query_with<B: BindVars + ?Sized>(
            &mut self,
            aql: &str,
            bind: &B,
            opts: &QueryOptions,
        ) -> Result<Cursor<'_>> {
            Ok(Cursor { raw: $aw!(self.core.query(aql, bind, opts))? })
        }

        /// Runs an AQL query for what it does, such as an `INSERT` with no
        /// `RETURN`; results it returns are dropped.
        #[inline]
        pub $($kw)? fn execute<B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<()> {
            $aw!(self.core.execute(aql, bind))
        }

        /// Runs a query that must return exactly one result.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<R> {
            $aw!(self.core.query_opt(aql, bind))?.ok_or(Error::NoRows)
        }

        /// Runs a query that returns at most one result.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<Option<R>> {
            $aw!(self.core.query_opt(aql, bind))
        }

        /// Runs a query that returns exactly one value, such as
        /// `RETURN LENGTH(books)`.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromValue<'a>, B: BindVars + ?Sized>(
            &mut self,
            aql: &str,
            bind: &B,
        ) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), B>(aql, bind)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each result, returning how many there were; the
        /// first error `f` returns ends the calls and is returned.
        pub $($kw)? fn for_each<B: BindVars + ?Sized, F>(&mut self, aql: &str, bind: &B, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(aql, bind, f))
        }

        /// Collects every result.
        pub $($kw)? fn query_all<R: FromRow, B: BindVars + ?Sized>(&mut self, aql: &str, bind: &B) -> Result<Vec<R>> {
            $aw!(self.core.query_all(aql, bind))
        }

        /// Writes `doc`, a JSON object, into `collection`; without a `_key`
        /// the server makes one up.
        pub $($kw)? fn create_document(
            &mut self,
            collection: &str,
            doc: &str,
            opts: &WriteOptions<'_>,
        ) -> Result<Meta<'_>> {
            $aw!(self.core.create_document(collection, doc, opts))
        }

        /// The document `key` of `collection`, borrowed until the next
        /// request. A missing one is an error ([`Error::is_not_found`]).
        pub $($kw)? fn read_document(&mut self, collection: &str, key: &str) -> Result<Document<'_>> {
            $aw!(self.core.read_document(collection, key))
        }

        /// Replaces the document `key` with `doc`.
        pub $($kw)? fn replace_document(
            &mut self,
            collection: &str,
            key: &str,
            doc: &str,
            opts: &WriteOptions<'_>,
        ) -> Result<Meta<'_>> {
            $aw!(self.core.replace_document(collection, key, doc, opts))
        }

        /// Merges `patch`, a JSON object, into the document `key`.
        pub $($kw)? fn update_document(
            &mut self,
            collection: &str,
            key: &str,
            patch: &str,
            opts: &WriteOptions<'_>,
        ) -> Result<Meta<'_>> {
            $aw!(self.core.update_document(collection, key, patch, opts))
        }

        /// Removes the document `key`.
        pub $($kw)? fn remove_document(
            &mut self,
            collection: &str,
            key: &str,
            opts: &WriteOptions<'_>,
        ) -> Result<Meta<'_>> {
            $aw!(self.core.remove_document(collection, key, opts))
        }

        /// Creates many documents in one request: `docs` is a JSON array of
        /// them. Each succeeds or fails on its own; [`Batched::errors`]
        /// counts the failures.
        pub $($kw)? fn create_documents(&mut self, collection: &str, docs: &str, opts: &WriteOptions<'_>) -> Result<Batched<'_>> {
            $aw!(self.core.documents("POST", collection, docs, opts))
        }

        /// Replaces many documents in one request: each has its `_key`.
        pub $($kw)? fn replace_documents(&mut self, collection: &str, docs: &str, opts: &WriteOptions<'_>) -> Result<Batched<'_>> {
            $aw!(self.core.documents("PUT", collection, docs, opts))
        }

        /// Updates many documents in one request: each patch has its `_key`.
        pub $($kw)? fn update_documents(&mut self, collection: &str, patches: &str, opts: &WriteOptions<'_>) -> Result<Batched<'_>> {
            $aw!(self.core.documents("PATCH", collection, patches, opts))
        }

        /// Removes many documents in one request: `keys` is a JSON array of
        /// keys, or of objects with `_key` (and `_rev`).
        pub $($kw)? fn remove_documents(&mut self, collection: &str, keys: &str, opts: &WriteOptions<'_>) -> Result<Batched<'_>> {
            $aw!(self.core.documents("DELETE", collection, keys, opts))
        }

        /// Imports documents, one JSON object a line, with `/_api/import`:
        /// the fastest way in for many.
        pub $($kw)? fn import(&mut self, collection: &str, lines: &str, opts: &ImportOptions) -> Result<ImportStats> {
            $aw!(self.core.import(collection, lines, opts))
        }

        /// Begins a stream transaction on the collections named: every
        /// request of this client after it, AQL and documents alike, runs
        /// in it until [`Conn::commit`] or [`Conn::abort`]. Returns its id.
        pub $($kw)? fn begin_transaction(&mut self, opts: &TransactionOptions<'_>) -> Result<&str> {
            $aw!(self.core.begin_transaction(opts))
        }

        /// Commits the stream transaction.
        pub $($kw)? fn commit(&mut self) -> Result<()> {
            $aw!(self.core.end_transaction(true))
        }

        /// Aborts the stream transaction.
        pub $($kw)? fn abort(&mut self) -> Result<()> {
            $aw!(self.core.end_transaction(false))
        }

        /// The stream transaction's id; empty when none is open.
        pub fn transaction_id(&self) -> &str {
            self.core.transaction_id()
        }

        /// Runs a JavaScript transaction on the server: `action` is a
        /// function's source, `params` JSON handed to it (empty for none).
        /// Returns what it returns, as JSON.
        pub $($kw)? fn js_transaction(&mut self, action: &str, params: &str, opts: &TransactionOptions<'_>) -> Result<&str> {
            $aw!(self.core.js_transaction(action, params, opts))
        }

        /// Creates a view: `kind` is `arangosearch` or `search-alias`,
        /// `properties` a JSON object of its settings, such as its `links`
        /// or `indexes` (empty for none).
        pub $($kw)? fn create_view(&mut self, name: &str, kind: &str, properties: &str) -> Result<()> {
            $aw!(self.core.create_view(name, kind, properties))
        }

        /// Drops a view.
        pub $($kw)? fn drop_view(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_view(name))
        }

        /// The database's views.
        pub $($kw)? fn views(&mut self) -> Result<Vec<ViewInfo>> {
            $aw!(self.core.views())
        }

        /// A view's properties, as JSON.
        pub $($kw)? fn view_properties(&mut self, name: &str) -> Result<&str> {
            $aw!(self.core.view_properties(name))
        }

        /// Changes the view properties given, leaving the others.
        pub $($kw)? fn update_view(&mut self, name: &str, properties: &str) -> Result<()> {
            $aw!(self.core.update_view(name, properties, false))
        }

        /// Sets a view's properties, all of them.
        pub $($kw)? fn replace_view(&mut self, name: &str, properties: &str) -> Result<()> {
            $aw!(self.core.update_view(name, properties, true))
        }

        /// Creates a collection, of documents or of edges.
        pub $($kw)? fn create_collection(&mut self, name: &str, opts: &CollectionOptions) -> Result<()> {
            $aw!(self.core.create_collection(name, opts))
        }

        /// Drops a collection.
        pub $($kw)? fn drop_collection(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_collection(name))
        }

        /// Removes every document of a collection.
        pub $($kw)? fn truncate_collection(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.truncate_collection(name))
        }

        /// The database's collections, but the system's.
        pub $($kw)? fn collections(&mut self) -> Result<Vec<CollectionInfo>> {
            $aw!(self.core.collections())
        }

        /// Creates a database (the login must be allowed to, in `_system`).
        pub $($kw)? fn create_database(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.create_database(name))
        }

        /// Drops a database.
        pub $($kw)? fn drop_database(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_database(name))
        }

        /// The databases the login can use.
        pub $($kw)? fn databases(&mut self) -> Result<Vec<String>> {
            $aw!(self.core.databases())
        }

        /// Creates a named graph from its edge definitions, and collections
        /// of vertices no edge reaches.
        pub $($kw)? fn create_graph(
            &mut self,
            name: &str,
            edges: &[EdgeDefinition<'_>],
            orphans: &[&str],
        ) -> Result<()> {
            $aw!(self.core.create_graph(name, edges, orphans))
        }

        /// Drops a named graph, and its collections with `drop_collections`.
        pub $($kw)? fn drop_graph(&mut self, name: &str, drop_collections: bool) -> Result<()> {
            $aw!(self.core.drop_graph(name, drop_collections))
        }

        /// Whether the client is closed, by [`Conn::close`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up, and lets the connection go if it did: the next request opens
        /// another. Returns whether the client is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Deletes a cursor left open, waiting five seconds at most, and
        /// closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close());
            Ok(())
        }
    };
}

macro_rules! cursor_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next result, or `None` after the last. It borrows the batch
        /// it came in, and lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// How many results the query has, if it was asked for with
        /// [`QueryOptions::count`].
        pub fn count(&self) -> Option<u64> {
            self.raw.count()
        }

        /// Whether results are left to read.
        pub fn has_more(&self) -> bool {
            self.raw.has_more()
        }

        /// The query's `extra` as JSON, its statistics and warnings, as the
        /// last batch read had it; `""` if it had none.
        pub fn extra(&self) -> &str {
            self.raw.stats()
        }

        /// Reads to the end and returns how many results the query had.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }

        /// Deletes the cursor on the server now, before its end.
        pub $($kw)? fn close(mut self) {
            $aw!(self.raw.close())
        }
    };
}

macro_rules! cursor_debug {
    () => {
        impl std::fmt::Debug for Cursor<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("Cursor").field("count", &self.count()).field("has_more", &self.has_more()).finish()
            }
        }
    };
}

macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next change, polling until one comes.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<crate::poll::Change<'_>> {
            // With no deadline, a poll comes back only with a change.
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, None))?.ok_or(Error::Closed)
        }

        /// Waits up to about `timeout` for the next change; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<crate::poll::Change<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, Some(deadline)))
        }

        /// The client, to query or write between polls.
        pub fn conn(&mut self) -> &mut Conn {
            self.state.let_go();
            &mut self.conn
        }

        /// Gives the client back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}
