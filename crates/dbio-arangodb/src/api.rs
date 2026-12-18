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
