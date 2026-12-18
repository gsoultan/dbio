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
| 10 | Hive (HiveServer2 and the Spark Thrift Server): TCLIService over Thrift's binary protocol, SASL PLAIN or NOSASL, pipelined calls, columnar batches read in place and fetched one ahead, literal parameters, metadata calls, pool, TLS | done |
| 10b | Trino, Druid, Elasticsearch, vector databases, graph databases, Pebble | |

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

Still to come for Hive: the HTTP transport (`transportMode=http`, for
Knox and cloud gateways), Kerberos (SASL GSSAPI), compressed result sets
(`hive.server2.thrift.resultset.serialize.in.tasks`), asynchronous
statements with progress, cancel and a query timeout, and the server's
logs for an operation.
