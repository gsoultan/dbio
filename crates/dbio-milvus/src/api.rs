//! The public API, written once for both front ends.
//!
//! The macros take the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn` is the type of the module the macros are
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
        /// Connects with a URL, `milvus://root:Milvus@localhost:19530` (see
        /// [`Config`]'s `from_str`), and lists the collections, which
        /// checks the login.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Follows a collection's rows by polling; see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// The server's version, such as `v2.5.4`.
        pub $($kw)? fn version(&mut self) -> Result<&str> {
            $aw!(self.core.version())
        }

        /// Makes any call: `method` such as
        /// `/milvus.proto.milvus.MilvusService/GetMetrics`, `request` the
        /// encoded request message. Returns the encoded response message,
        /// borrowed until the next call, its status unchecked.
        pub $($kw)? fn invoke(&mut self, method: &str, request: &[u8]) -> Result<&[u8]> {
            $aw!(self.core.invoke(method, request))
        }

        /// Makes several calls at once, each `(method, request)` as for
        /// [`invoke`](Self::invoke), all in flight together on the one
        /// connection, each on an HTTP/2 stream of its own: one write
        /// sends them (in waves of at most 128, and as many as the server
        /// allows), and their answers are read as they come. `each` is
        /// given every call's index and its response message, status
        /// unchecked, or its error, in order. An error returned is the
        /// connection's: the calls not yet given to `each` may or may not
        /// have been made.
        pub $($kw)? fn invoke_many(
            &mut self,
            calls: &[(&str, &[u8])],
            mut each: impl FnMut(usize, Result<&[u8]>),
        ) -> Result<()> {
            $aw!(self.core.invoke_many(calls, &mut each))
        }

        /// Creates a collection.
        pub $($kw)? fn create_collection(&mut self, schema: &Schema<'_>, options: &CollectionOptions<'_>) -> Result<()> {
            $aw!(self.core.create_collection(schema, options))
        }

        /// Drops a collection.
        pub $($kw)? fn drop_collection(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_collection(name))
        }

        /// Whether a collection exists.
        pub $($kw)? fn has_collection(&mut self, name: &str) -> Result<bool> {
            $aw!(self.core.has_collection(name))
        }

        /// The database's collections.
        pub $($kw)? fn collections(&mut self) -> Result<Names<'_>> {
            $aw!(self.core.collections())
        }

        /// What Milvus says of a collection; a missing one is
        /// [`Error::is_not_found`](crate::Error::is_not_found).
        pub $($kw)? fn describe_collection<'a>(&'a mut self, name: &'a str) -> Result<CollectionInfo<'a>> {
            $aw!(self.core.describe_collection(name))
        }

        /// Creates an index on a field. Milvus builds it in the background;
        /// [`load_collection`](Self::load_collection) waits for it.
        pub $($kw)? fn create_index(&mut self, collection: &str, field: &str, index: &Index<'_>) -> Result<()> {
            $aw!(self.core.create_index(collection, field, index))
        }

        /// The collection's indexes, or the one on `field` if it is not
        /// empty.
        pub $($kw)? fn describe_indexes(&mut self, collection: &str, field: &str) -> Result<Indexes<'_>> {
            $aw!(self.core.describe_indexes(collection, field))
        }

        /// Drops the index on `field`, or the one named `name`.
        pub $($kw)? fn drop_index(&mut self, collection: &str, field: &str, name: &str) -> Result<()> {
            $aw!(self.core.drop_index(collection, field, name))
        }

        /// Whether a collection is loaded.
        pub $($kw)? fn load_state(&mut self, collection: &str) -> Result<LoadState> {
            $aw!(self.core.load_state(collection))
        }

        /// Loads a collection into memory, which search and query need,
        /// and waits until it is loaded, as long as the configuration's
        /// `load_timeout`. Every vector field needs an index first.
        pub $($kw)? fn load_collection(&mut self, collection: &str) -> Result<()> {
            $aw!(self.core.load_collection(collection, 0, &[]))
        }

        /// Loads a collection as [`load_collection`](Self::load_collection)
        /// does, as `replicas` copies (0 for the server's default) on the
        /// query nodes of `resource_groups` (empty for the default group).
        pub $($kw)? fn load_collection_in(
            &mut self,
            collection: &str,
            replicas: u32,
            resource_groups: &[&str],
        ) -> Result<()> {
            $aw!(self.core.load_collection(collection, replicas, resource_groups))
        }

        /// Creates a resource group.
        pub $($kw)? fn create_resource_group(&mut self, name: &str, config: &ResourceGroupConfig<'_>) -> Result<()> {
            $aw!(self.core.create_resource_group(name, config))
        }

        /// Changes a resource group's configuration.
        pub $($kw)? fn update_resource_group(&mut self, name: &str, config: &ResourceGroupConfig<'_>) -> Result<()> {
            $aw!(self.core.update_resource_group(name, config))
        }

        /// Drops a resource group, which must hold no nodes or replicas.
        pub $($kw)? fn drop_resource_group(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_resource_group(name))
        }

        /// The resource groups' names.
        pub $($kw)? fn resource_groups(&mut self) -> Result<Names<'_>> {
            $aw!(self.core.resource_groups())
        }

        /// A resource group: its nodes, configuration and loaded replicas.
        pub $($kw)? fn resource_group(&mut self, name: &str) -> Result<ResourceGroup<'_>> {
            $aw!(self.core.resource_group(name))
        }

        /// Moves `nodes` query nodes from one resource group to another.
        pub $($kw)? fn transfer_node(&mut self, from: &str, to: &str, nodes: u32) -> Result<()> {
            $aw!(self.core.transfer_node(from, to, nodes))
        }

        /// Moves `replicas` of a loaded collection's replicas from one
        /// resource group to another.
        pub $($kw)? fn transfer_replica(&mut self, from: &str, to: &str, collection: &str, replicas: u32) -> Result<()> {
            $aw!(self.core.transfer_replica(from, to, collection, replicas))
        }

        /// Releases a loaded collection from memory.
        pub $($kw)? fn release_collection(&mut self, collection: &str) -> Result<()> {
            $aw!(self.core.release_collection(collection))
        }

        /// Seals the collections' growing segments, persisting what was
        /// written to them.
        pub $($kw)? fn flush(&mut self, collections: &[&str]) -> Result<()> {
            $aw!(self.core.flush(collections))
        }

        /// Starts a bulk import of files already in Milvus's object storage
        /// into a collection; returns the job's id, for
        /// [`import_job`](Self::import_job) and
        /// [`wait_import`](Self::wait_import).
        pub $($kw)? fn import(&mut self, import: &Import<'_>) -> Result<i64> {
            $aw!(self.core.import(import))
        }

        /// Where an import job is.
        pub $($kw)? fn import_job(&mut self, job: i64) -> Result<ImportJob<'_>> {
            $aw!(self.core.import_job(job))
        }

        /// The import jobs of a collection, or of every collection if
        /// `collection` is empty; at most `limit`, 0 for all.
        pub $($kw)? fn import_jobs(&mut self, collection: &str, limit: u32) -> Result<ImportJobs<'_>> {
            $aw!(self.core.import_jobs(collection, limit))
        }

        /// Waits for an import job to finish, for at most `timeout`: the
        /// rows it imported. A failed job is [`Error::Db`](crate::Error::Db) with its reason;
        /// one still going at the timeout is a `TimedOut` I/O error, and
        /// goes on in the server.
        pub $($kw)? fn wait_import(&mut self, job: i64, timeout: std::time::Duration) -> Result<i64> {
            $aw!(self.core.wait_import(job, timeout))
        }

        /// Creates a partition of a collection.
        pub $($kw)? fn create_partition(&mut self, collection: &str, partition: &str) -> Result<()> {
            $aw!(self.core.create_partition(collection, partition))
        }

        /// Drops a partition, which must be released first.
        pub $($kw)? fn drop_partition(&mut self, collection: &str, partition: &str) -> Result<()> {
            $aw!(self.core.drop_partition(collection, partition))
        }

        /// Whether a partition exists.
        pub $($kw)? fn has_partition(&mut self, collection: &str, partition: &str) -> Result<bool> {
            $aw!(self.core.has_partition(collection, partition))
        }

        /// Creates a database.
        pub $($kw)? fn create_database(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.create_database(name))
        }

        /// Drops a database, which must have no collections.
        pub $($kw)? fn drop_database(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_database(name))
        }

        /// The databases.
        pub $($kw)? fn databases(&mut self) -> Result<Names<'_>> {
            $aw!(self.core.databases())
        }

        /// Inserts rows, given column by column, into a collection, or into
        /// one of its partitions if `partition` is not empty.
        pub $($kw)? fn insert(&mut self, collection: &str, partition: &str, columns: &[Column<'_>]) -> Result<Mutation<'_>> {
            $aw!(self.core.insert(collection, partition, columns))
        }

        /// [`insert`](Self::insert)s each of `batches`, a batch's columns
        /// as `insert` takes them, in a call of its own, all in flight at
        /// once on the one connection, as
        /// [`invoke_many`](Self::invoke_many) makes them. `each` is given
        /// every batch's index and its outcome, in order.
        pub $($kw)? fn insert_many(
            &mut self,
            collection: &str,
            partition: &str,
            batches: &[&[Column<'_>]],
            mut each: impl FnMut(usize, Result<Mutation<'_>>),
        ) -> Result<()> {
            $aw!(self.core.mutate_many(false, collection, partition, batches, &mut each))
        }

        /// [`upsert`](Self::upsert)s each of `batches` in a call of its
        /// own, all in flight at once, as [`insert_many`](Self::insert_many)
        /// does.
        pub $($kw)? fn upsert_many(
            &mut self,
            collection: &str,
            partition: &str,
            batches: &[&[Column<'_>]],
            mut each: impl FnMut(usize, Result<Mutation<'_>>),
        ) -> Result<()> {
            $aw!(self.core.mutate_many(true, collection, partition, batches, &mut each))
        }

        /// Inserts rows, replacing those with the same primary keys.
        pub $($kw)? fn upsert(&mut self, collection: &str, partition: &str, columns: &[Column<'_>]) -> Result<Mutation<'_>> {
            $aw!(self.core.upsert(collection, partition, columns))
        }

        /// Deletes the rows a boolean expression matches, such as
        /// `id in [1, 2, 3]`, and returns how many.
        pub $($kw)? fn delete(&mut self, collection: &str, partition: &str, expr: &str) -> Result<i64> {
            $aw!(self.core.delete(collection, partition, expr))
        }

        /// The rows a filter matches, column by column.
        pub $($kw)? fn query(&mut self, collection: &str, query: &Query<'_>) -> Result<Results<'_>> {
            $aw!(self.core.query(collection, query))
        }

        /// Finds the rows nearest each query vector: for each, its hits,
        /// best first.
        pub $($kw)? fn search(&mut self, collection: &str, search: &Search<'_>) -> Result<Hits<'_>> {
            $aw!(self.core.search(collection, search))
        }

        /// Searches several vector fields at once (a dense and a sparse
        /// field, say) and merges their hits with `search.ranker`.
        pub $($kw)? fn hybrid_search(&mut self, collection: &str, search: &HybridSearch<'_>) -> Result<Hits<'_>> {
            $aw!(self.core.hybrid_search(collection, search))
        }

        /// The next page of a search iterator: `search` (one query vector)
        /// is run again past the hits `it` has seen. `None` once every hit
        /// has been read. Needs Milvus 2.5.8 or later.
        pub $($kw)? fn search_next(
            &mut self,
            collection: &str,
            search: &Search<'_>,
            it: &mut SearchIterator,
        ) -> Result<Option<Hits<'_>>> {
            $aw!(self.core.search_next(collection, search, it))
        }

        /// The next page of a query iterator: the rows `query` matches past
        /// the last primary key `it` read, in key order. `None` once every
        /// row has been read.
        pub $($kw)? fn query_next(
            &mut self,
            collection: &str,
            query: &Query<'_>,
            it: &mut QueryIterator,
        ) -> Result<Option<Results<'_>>> {
            $aw!(self.core.query_next(collection, query, it))
        }

        /// Makes `alias` another name of `collection`.
        pub $($kw)? fn create_alias(&mut self, collection: &str, alias: &str) -> Result<()> {
            $aw!(self.core.create_alias(collection, alias))
        }

        /// Points `alias` at `collection` instead.
        pub $($kw)? fn alter_alias(&mut self, collection: &str, alias: &str) -> Result<()> {
            $aw!(self.core.alter_alias(collection, alias))
        }

        /// Drops `alias`.
        pub $($kw)? fn drop_alias(&mut self, alias: &str) -> Result<()> {
            $aw!(self.core.drop_alias(alias))
        }

        /// The collection `alias` names.
        pub $($kw)? fn describe_alias(&mut self, alias: &str) -> Result<&str> {
            $aw!(self.core.describe_alias(alias))
        }

        /// The aliases of `collection`, or of the database for `""`.
        pub $($kw)? fn aliases(&mut self, collection: &str) -> Result<Names<'_>> {
            $aw!(self.core.aliases(collection))
        }

        /// Creates a user.
        pub $($kw)? fn create_user(&mut self, user: &str, password: &str) -> Result<()> {
            $aw!(self.core.create_user(user, password))
        }

        /// Changes a user's password.
        pub $($kw)? fn update_password(&mut self, user: &str, old: &str, new: &str) -> Result<()> {
            $aw!(self.core.update_password(user, old, new))
        }

        /// Drops a user.
        pub $($kw)? fn drop_user(&mut self, user: &str) -> Result<()> {
            $aw!(self.core.drop_user(user))
        }

        /// The users' names.
        pub $($kw)? fn users(&mut self) -> Result<Names<'_>> {
            $aw!(self.core.users())
        }

        /// Creates a role.
        pub $($kw)? fn create_role(&mut self, role: &str) -> Result<()> {
            $aw!(self.core.create_role(role))
        }

        /// Drops a role; with `force`, even one that still has privileges.
        pub $($kw)? fn drop_role(&mut self, role: &str, force: bool) -> Result<()> {
            $aw!(self.core.drop_role(role, force))
        }

        /// Gives `user` the role `role`.
        pub $($kw)? fn grant_role(&mut self, user: &str, role: &str) -> Result<()> {
            $aw!(self.core.user_role(user, role, false))
        }

        /// Takes the role `role` from `user`.
        pub $($kw)? fn revoke_role(&mut self, user: &str, role: &str) -> Result<()> {
            $aw!(self.core.user_role(user, role, true))
        }

        /// The roles with their users: `role` alone, or all for `""`.
        pub $($kw)? fn roles(&mut self, role: &str) -> Result<Members<'_>> {
            $aw!(self.core.members(false, role))
        }

        /// The users with their roles: `user` alone, or all for `""`.
        pub $($kw)? fn user_roles(&mut self, user: &str) -> Result<Members<'_>> {
            $aw!(self.core.members(true, user))
        }

        /// Grants a privilege to a role.
        pub $($kw)? fn grant_privilege(&mut self, grant: &Grant<'_>) -> Result<()> {
            $aw!(self.core.privilege(grant, false))
        }

        /// Revokes a privilege from a role.
        pub $($kw)? fn revoke_privilege(&mut self, grant: &Grant<'_>) -> Result<()> {
            $aw!(self.core.privilege(grant, true))
        }

        /// The privileges granted to `role`, on objects of type `object`
        /// named `object_name` (empty for any).
        pub $($kw)? fn grants(&mut self, role: &str, object: &str, object_name: &str) -> Result<Grants<'_>> {
            $aw!(self.core.grants(role, object, object_name))
        }

        /// Whether [`close`](Self::close) was called.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Checks, without a round trip, that the connection is still good,
        /// dropping it if not (the next call opens another); false once
        /// closed.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Closes the client.
        pub fn close(&mut self) {
            self.core.close_now()
        }
    };
}

macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next poll's rows, polling until one finds some.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<crate::poll::Changes<'_>> {
            // With no deadline, a poll comes back only with a change.
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, None))?.ok_or(crate::Error::Closed)
        }

        /// Waits up to about `timeout` for the next poll's rows; `None` if
        /// none came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<crate::poll::Changes<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, Some(deadline)))
        }

        /// The connection, to run statements between polls.
        pub fn conn(&mut self) -> &mut Conn {
            self.state.let_go();
            &mut self.conn
        }

        /// Gives the connection back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}
