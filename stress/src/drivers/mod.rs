//! One module per driver: how to connect, what to run, what to make of its
//! errors. Each writes its operations once, in a macro that both APIs
//! expand, as the drivers do themselves.

use crate::lab::{self, Options};

/// How many statements a connection caches, for the drivers that let it be
/// set: STRESS_CACHE, or few enough that they are evicted all the time.
fn cache() -> usize {
    std::env::var("STRESS_CACHE").ok().and_then(|v| v.parse().ok()).unwrap_or(32)
}

/// Runs a call of the blocking API.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// Awaits a call of the kinetio API.
macro_rules! later {
    ($e:expr) => {
        $e.await
    };
}

/// A driver's connection-level plumbing, the same for all of them.
macro_rules! plumbing {
    ($krate:ident) => {
        type Error = $krate::Error;
        type Pool = $krate::Manager;
        type Local = $krate::kinetio::Manager;

        fn blocking(port: u16) -> Self::Pool {
            $krate::Manager::new(config(port))
        }
        fn local(port: u16) -> Self::Local {
            $krate::kinetio::Manager::new(config(port))
        }
        fn setup(c: &mut $krate::Conn) -> Result<(), Self::Error> {
            setup(c)
        }
        fn churn(c: &mut $krate::Conn, x: &mut Ctx) -> Result<(), Self::Error> {
            churn(c, x)
        }
        fn op(c: &mut $krate::Conn, x: &mut Ctx) -> Done<Self::Error> {
            b::op(c, x)
        }
        async fn kop(c: &mut $krate::kinetio::Conn, x: &mut Ctx) -> Done<Self::Error> {
            k::op(c, x).await
        }
        fn check(c: &mut $krate::Conn, nonce: i64) -> Done<Self::Error> {
            b::check(c, nonce)
        }
        async fn kcheck(c: &mut $krate::kinetio::Conn, nonce: i64) -> Done<Self::Error> {
            k::check(c, nonce).await
        }
        fn closed(c: &$krate::Conn) -> bool {
            c.is_closed()
        }
        fn kclosed(c: &$krate::kinetio::Conn) -> bool {
            c.is_closed()
        }
        fn verdict(e: &Self::Error) -> Verdict {
            verdict(e)
        }
    };
}

macro_rules! drivers {
    ($($name:literal $m:ident $port:literal),+ $(,)?) => {
        pub const NAMES: &[&str] = &[$($name),+];
        /// Runs the driver of that name; `None` if there is none.
        pub fn run(name: &str, port: Option<u16>, o: Options) -> Option<u64> {
            match name {
                $($name => Some(lab::run::<$m::It>(name, port.unwrap_or($port), o)),)+
                _ => None,
            }
        }
    };
}

#[macro_use]
mod sql;

mod arangodb;
mod cassandra;
mod clickhouse;
mod cockroach;
mod druid;
mod elastic;
mod gremlin;
mod hive;
mod milvus;
mod mongo;
mod mssql;
mod mysql;
mod nebula;
mod neo4j;
mod oracle;
mod postgres;
mod qdrant;
mod redis;
mod trino;
mod weaviate;

drivers! {
    "postgres" postgres 5432,
    "mariadb" mysql 3306,
    "mysql" mysql 3307,
    "mssql" mssql 1433,
    "oracle" oracle 1521,
    "redis" redis 6379,
    "mongo" mongo 27017,
    "cassandra" cassandra 9042,
    "scylla" cassandra 9043,
    "clickhouse" clickhouse 9000,
    "neo4j" neo4j 7687,
    "arangodb" arangodb 8529,
    "cockroach" cockroach 26257,
    "trino" trino 8080,
    "druid" druid 8888,
    "hive" hive 10000,
    "elasticsearch" elastic 9200,
    "opensearch" elastic 9201,
    "qdrant" qdrant 6334,
    "milvus" milvus 19530,
    "weaviate" weaviate 8080,
    "nebula" nebula 9669,
    "gremlin" gremlin 8182,
}
