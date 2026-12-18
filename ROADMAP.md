# Roadmap

dbio ports caduceus driver by driver, most used first. Each one lands with
live tests, an allocation test, and a benchmark against caduceus and the
leading Rust driver for that database.

| | driver | status |
| :--- | :--- | :--- |
| 1 | PostgreSQL: core protocol, statement cache, transactions, batch, COPY, LISTEN/NOTIFY, cancel, pool, TLS | done |
| 2 | MySQL and MariaDB: text and binary protocols, caching_sha2 and native auth, statement cache, transactions, batch, pool, TLS | done |
| 3 | PostgreSQL and MySQL: async front ends on kinetio over the same protocol code, per-core pools; no third-party crates but cryptography and TLS | done |
| 4 | PostgreSQL: logical replication (pgoutput), CDC source, `BASE_BACKUP` | next |
| 5 | MySQL binlog and CDC | |
| 6 | SQL Server (TDS) | |
| 7 | Redis (RESP3, client-side caching) | |
| 8 | ClickHouse (native protocol): LZ4, blocks read in place, every common column type, bound parameters, block inserts, pool, blocking and kinetio | done |
| 9 | MongoDB, Cassandra/ScyllaDB, Oracle | |
| 10 | Trino, Druid, Hive, Elasticsearch, vector databases, graph databases, Pebble | |

Still to come for PostgreSQL itself: protocol 3.2 negotiation, SASLprep of
non-ASCII passwords, channel binding (SCRAM-SHA-256-PLUS), Kerberos and
OAuth, `target_session_attrs`, range, multirange, geometric, network and
pgvector types, multi-dimensional arrays, large objects, an allocation-free
TLS path on rustls's unbuffered API, and a `database/sql`-style generic
interface.

Still to come for MySQL: `LOAD DATA LOCAL INFILE` for bulk loads, MariaDB's
result-metadata cache and MySQL's optional result metadata (both save the
column definitions each execution resends), `ed25519` and other MariaDB
plugins, `COM_STMT_SEND_LONG_DATA`, cursors, connection attributes,
compression, and `GEOMETRY` and `VECTOR` types.

Still to come for ClickHouse: the `Variant`, `Dynamic` and `JSON` object
types read natively (cast them in the query today; `JSON` reads as text),
`AggregateFunction` states, sparse columns (the driver asks the server not
to send them), ZSTD compression, external tables, query cancellation by
`KILL QUERY` from another connection, query IDs and progress callbacks,
server logs (`send_logs_level`), and inserts of `Map`, `Tuple` and `Nested`
built from columns rather than rows.
