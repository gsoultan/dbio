//! Fast, allocation-free database drivers, written from the wire protocols up.
//!
//! Each driver is its own crate, re-exported here behind a feature:
//!
//! | feature | crate | database |
//! | :--- | :--- | :--- |
//! | `postgres` (default) | [`dbio-postgres`](postgres) | PostgreSQL, and servers that speak its protocol |
//! | `mysql` | [`dbio-mysql`](mysql) | MySQL and MariaDB |
//! | `neo4j` | [`dbio-neo4j`](neo4j) | Neo4j and Memgraph |
#![forbid(unsafe_code)]

pub use dbio_core as core;
#[cfg(feature = "mysql")]
pub use dbio_mysql as mysql;
#[cfg(feature = "neo4j")]
pub use dbio_neo4j as neo4j;
#[cfg(feature = "postgres")]
pub use dbio_postgres as postgres;
