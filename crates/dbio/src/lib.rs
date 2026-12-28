//! Fast, allocation-free database drivers, written from the wire protocols up.
//!
//! Each driver is its own crate, re-exported here behind a feature of the
//! same name. Only `postgres` is on by default; a driver that is not enabled
//! is not compiled.
//!
//! ```toml
//! dbio = { version = "0.1", features = ["redis", "clickhouse"] }
//! ```
//!
//! | feature | crate | database |
//! | :--- | :--- | :--- |
//! | `arangodb` | [`dbio-arangodb`](arangodb) | ArangoDB |
//! | `cassandra` | [`dbio-cassandra`](cassandra) | Cassandra and ScyllaDB |
//! | `clickhouse` | [`dbio-clickhouse`](clickhouse) | ClickHouse |
//! | `cockroach` | [`dbio-cockroach`](cockroach) | CockroachDB |
//! | `druid` | [`dbio-druid`](druid) | Apache Druid |
//! | `elastic` | [`dbio-elastic`](elastic) | Elasticsearch and OpenSearch |
//! | `gremlin` | [`dbio-gremlin`](gremlin) | Gremlin servers: TinkerPop, JanusGraph and Neptune |
//! | `hive` | [`dbio-hive`](hive) | Apache Hive and the Spark Thrift Server |
//! | `milvus` | [`dbio-milvus`](milvus) | Milvus |
//! | `mongo` | [`dbio-mongo`](mongo) | MongoDB |
//! | `mssql` | [`dbio-mssql`](mssql) | SQL Server and Azure SQL |
//! | `mysql` | [`dbio-mysql`](mysql) | MySQL and MariaDB |
//! | `nebula` | [`dbio-nebula`](nebula) | NebulaGraph |
//! | `neo4j` | [`dbio-neo4j`](neo4j) | Neo4j and Memgraph |
//! | `oracle` | [`dbio-oracle`](oracle) | Oracle Database |
//! | `postgres` (default) | [`dbio-postgres`](postgres) | PostgreSQL, and servers that speak its protocol |
//! | `qdrant` | [`dbio-qdrant`](qdrant) | Qdrant |
//! | `redis` | [`dbio-redis`](redis) | Redis and Valkey |
//! | `trino` | [`dbio-trino`](trino) | Trino and PrestoDB |
//! | `weaviate` | [`dbio-weaviate`](weaviate) | Weaviate |
//!
//! These apply to every enabled driver that has them, and enable no driver:
//!
//! | feature | what |
//! | :--- | :--- |
//! | `kinetio` (default) | the async API on the kinetio runtime; without it, the blocking API alone |
//! | `tls` | TLS through rustls (`mssql` always has it) |
//! | `gssapi` | Kerberos logins, through the system's Kerberos library |
//! | `always-encrypted` | SQL Server's Always Encrypted |
//! | `csfle`, `csfle-gcp` | MongoDB's client-side field level encryption, and GCP service account keys for it |
//! | `socket2` | ScyllaDB's shard-aware port on the blocking API |
#![forbid(unsafe_code)]

#[cfg(feature = "arangodb")]
pub use dbio_arangodb as arangodb;
#[cfg(feature = "cassandra")]
pub use dbio_cassandra as cassandra;
#[cfg(feature = "clickhouse")]
pub use dbio_clickhouse as clickhouse;
#[cfg(feature = "cockroach")]
pub use dbio_cockroach as cockroach;
pub use dbio_core as core;
#[cfg(feature = "druid")]
pub use dbio_druid as druid;
#[cfg(feature = "elastic")]
pub use dbio_elastic as elastic;
#[cfg(feature = "gremlin")]
pub use dbio_gremlin as gremlin;
#[cfg(feature = "hive")]
pub use dbio_hive as hive;
#[cfg(feature = "milvus")]
pub use dbio_milvus as milvus;
#[cfg(feature = "mongo")]
pub use dbio_mongo as mongo;
#[cfg(feature = "mssql")]
pub use dbio_mssql as mssql;
#[cfg(feature = "mysql")]
pub use dbio_mysql as mysql;
#[cfg(feature = "nebula")]
pub use dbio_nebula as nebula;
#[cfg(feature = "neo4j")]
pub use dbio_neo4j as neo4j;
#[cfg(feature = "oracle")]
pub use dbio_oracle as oracle;
#[cfg(feature = "postgres")]
pub use dbio_postgres as postgres;
#[cfg(feature = "qdrant")]
pub use dbio_qdrant as qdrant;
#[cfg(feature = "redis")]
pub use dbio_redis as redis;
#[cfg(feature = "trino")]
pub use dbio_trino as trino;
#[cfg(feature = "weaviate")]
pub use dbio_weaviate as weaviate;
