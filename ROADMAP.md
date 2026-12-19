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
| 8 | ClickHouse (native protocol) | |
| 9 | MongoDB, Cassandra/ScyllaDB, Oracle | |
| 10 | Milvus: the gRPC API over its own HTTP/2, HPACK and protocol buffers, collections, schemas, partitions, databases, indexes, column-by-column writes of every field type, search (dense and sparse), query, pool, TLS with ALPN | done |
| 10b | Trino, Druid, Hive, Elasticsearch, other vector databases, graph databases | |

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

Not planned: Pebble. caduceus opens Pebble stores through CockroachDB's own
Go library, and Pebble has no wire protocol to speak. Bringing it to dbio
would mean writing an LSM storage engine, not a driver, with no crates to
lean on, so Pebble stays in caduceus.

Still to come for Milvus: hybrid search across vector fields with
rerankers, search and query iterators, aliases, users and roles, resource
groups, bulk import, `int8` vectors, gRPC compression and several calls in
flight on one connection.
