//! Fast, allocation-free database drivers, written from the wire protocols up.
//!
//! Each driver is its own crate, re-exported here behind a feature:
//!
//! | feature | crate | database |
//! | :--- | :--- | :--- |
//! | `postgres` (default) | [`dbio-postgres`](postgres) | PostgreSQL, and servers that speak its protocol |
//! | `mysql` | [`dbio-mysql`](mysql) | MySQL and MariaDB |
//! | `cockroach` | [`dbio-cockroach`](cockroach) | CockroachDB: retried transactions and reads in the past, on `dbio-postgres` |
#![forbid(unsafe_code)]

#[cfg(feature = "cockroach")]
pub use dbio_cockroach as cockroach;
pub use dbio_core as core;
#[cfg(feature = "mysql")]
pub use dbio_mysql as mysql;
#[cfg(feature = "postgres")]
pub use dbio_postgres as postgres;
