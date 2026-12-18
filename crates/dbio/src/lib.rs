//! Fast, allocation-free database drivers, written from the wire protocols up.
//!
//! Each driver is its own crate, re-exported here behind a feature:
//!
//! | feature | crate | database |
//! | :--- | :--- | :--- |
//! | `postgres` (default) | [`dbio-postgres`](postgres) | PostgreSQL, and servers that speak its protocol |
//! | `mysql` | [`dbio-mysql`](mysql) | MySQL and MariaDB |
//! | `elastic` | [`dbio-elastic`](elastic) | Elasticsearch and OpenSearch |
#![forbid(unsafe_code)]

pub use dbio_core as core;
#[cfg(feature = "elastic")]
pub use dbio_elastic as elastic;
#[cfg(feature = "mysql")]
pub use dbio_mysql as mysql;
#[cfg(feature = "postgres")]
pub use dbio_postgres as postgres;
