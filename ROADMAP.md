# Roadmap

dbio ports caduceus driver by driver, most used first. Each one lands with
live tests, an allocation test, and a benchmark against caduceus and the
leading Rust driver for that database. What a driver supports, and what
is still to come for it, is in its crate's README.

| | driver | status |
| :--- | :--- | :--- |
| 1 | PostgreSQL: core protocol, statement cache, transactions, batch, COPY, LISTEN/NOTIFY, cancel, pool, TLS | done |
| 2 | MySQL and MariaDB: text and binary protocols, caching_sha2 and native auth, statement cache, transactions, batch, pool, TLS | done |
| 3 | PostgreSQL and MySQL: async front ends on kinetio over the same protocol code, per-core pools; no third-party crates but cryptography and TLS | done |
| 4 | PostgreSQL: logical replication (pgoutput) as a CDC source, slots, base backups (`BASE_BACKUP`, both framings, server-side compression, manifests), and the shared CDC shape in `dbio-core` | done |
| 5 | MySQL and MariaDB: the binary log as a CDC source (positions and GTIDs, row images typed in place, checksums, heartbeats) | done |
| 6 | SQL Server (TDS 7.4): SQL login, TLS, statement cache on `sp_prepexec`/`sp_execute`, transactions, batch, multiple results, pool, blocking and kinetio | done |
| 7 | Redis (RESP3, client-side caching) | next |
| 8 | ClickHouse (native protocol) | |
| 9 | MongoDB, Cassandra/ScyllaDB, Oracle | |
| 10 | Trino, Druid, Hive, Elasticsearch, vector databases, graph databases | |
| 11 | MongoDB: change streams as a CDC source (collection, database and cluster; resume tokens, automatic resume, pre- and post-images) | done |
| 12 | SQL Server: change data capture from the CDC tables (every capture instance, merged in commit order; DDL; resume from an LSN) | done |
| 13 | CockroachDB: changefeeds as a CDC source (commit order from resolved timestamps, column families, restarts) | done |
| 14 | Oracle: LogMiner as a CDC source (committed transactions in order, savepoint rollbacks, DDL and TRUNCATE, values read from the redo SQL) | done |
| 15 | ScyllaDB: CDC log tables as a CDC source (generations and streams, windows behind the present, pre- and post-images) | done |
| 16 | Redis: streams (`XREAD`, consumer groups) and keyspace notifications as CDC sources | done |
| 17 | ClickHouse: polling CDC on cursor columns, as caduceus's (`ReplacingMergeTree` replaces and deletes, lag, resume from a position) | done |
| 18 | Apache Cassandra: the commit log in `cdc_raw` as a CDC source (versions 6 to 8, LZ4, Snappy and Deflate, schema read again on new tables, resume and acknowledged-segment removal) | done |
| 19 | Polling CDC for the databases with no change feed, on one shape in `dbio-core` (`cdc::poll`: cursor, position, pacing): Elasticsearch, ArangoDB, Neo4j, NebulaGraph, Gremlin, Hive, Trino, Druid, Qdrant, Milvus and Weaviate | done |
| 20 | ScyllaDB: the shard-aware port (a connection opened from a source port that lands on the wanted shard) | done |
| 21 | MongoDB: the KMIP KMS provider (a secret the server holds, or delegated encryption by the server) | done |

Done for PostgreSQL in this round: every built-in type in binary (network,
time, geometry, ranges, multiranges, arrays of any dimension, numeric),
`target_session_attrs` and `load_balance_hosts` over several hosts,
SASLprep of non-ASCII passwords (in `dbio-core`, shared with MongoDB),
pgvector (`vector`, `halfvec`, `sparsevec`) and `hstore`, and large
objects.

Done since: protocol 3.2 negotiation, channel binding
(SCRAM-SHA-256-PLUS) and Kerberos. Still to come for PostgreSQL
itself: OAuth, an allocation-free
TLS path on rustls's unbuffered API, and a `database/sql`-style generic
interface.

Done for MySQL in this round: `LOAD DATA LOCAL INFILE` from any reader,
MariaDB's `client_ed25519` and `parsec` logins, connection attributes,
`GEOMETRY` and `VECTOR` types, MariaDB's result-metadata cache (a
statement's columns are sent again only when they change), and the
compressed protocol (zlib, inflated in `dbio-core`).

Done since for MySQL: zstd compression (MySQL and MongoDB, read by a zstd
decoder in `dbio-core`), `COM_STMT_SEND_LONG_DATA`, cursors, and MySQL's
optional result metadata (`optional-metadata=true`: an execution whose
columns are known leaves them out).

Done since for the other drivers: Oracle objects as bind parameters,
MongoDB cloud KMS (AWS, Azure, Google Cloud) and automatic encryption with
mongocryptd, Redis auto-pipelining shared across blocking threads,
Cassandra speculative execution on the blocking API, ClickHouse sparse
columns, `AggregateFunction` states and `JSON` read natively as a whole,
Qdrant payloads from JSON text, Milvus bulk import, Weaviate aggregations
and reference batches over gRPC, and several calls in flight on one
connection for Qdrant and Milvus.

Still to come for SQL Server: Entra ID logins by the driver itself (device code, managed identity): a token got elsewhere is taken.

Not planned: Pebble. caduceus's Pebble driver wraps CockroachDB's embedded
Go key-value store in-process; there is no wire protocol to port, and a
Rust port would mean rewriting the storage engine, which is not a driver.
