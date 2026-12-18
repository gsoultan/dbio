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
| 10 | Neo4j and Memgraph: Bolt 4.4 and 5.0–5.4, PackStream read in place, batched records, lazy BEGIN, retried transactions, bookmarks, graph, temporal and spatial types, pool, TLS | done |
| 10b | Trino, Druid, Hive, Elasticsearch, vector databases, other graph databases, Pebble | |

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

Still to come for Neo4j: a cluster driver over the routing table
(`ROUTE`, readers and writers, failover), Bolt 5.5 to 5.8 (telemetry,
notification filters, GQL status objects), notifications in the summary,
re-authentication on a pooled connection, and query plans and profiles.
