//! dbio beside the Rust drivers people use today: the same SQL, the same
//! data and the same machine, one process per driver.
//!
//!     dbio-compare <database> <driver> [workload filter]
//!
//! `run.py` runs every driver in turn, for several rounds, and writes the
//! table of medians. The server URLs are in `url`, below; an environment
//! variable of the same name overrides each.
//!
//! Every async driver gets one thread: a current-thread tokio runtime, or
//! one kinetio core. Statements are prepared once and reused wherever a
//! driver can, and TLS is off.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[macro_use]
mod harness;
mod clickhouse;
mod mongo;
mod mssql;
mod mysql;
mod pg;
mod redis;
mod scylla;

pub fn url(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        match name {
            "DATABASE_URL" => "postgres://dbio:dbio@127.0.0.1:5432/dbio_test?sslmode=disable",
            "MYSQL_URL" => "mysql://dbio:dbio@127.0.0.1:3306/dbio_test",
            "REDIS_URL" => "redis://127.0.0.1:6379",
            "MSSQL_URL" => "sqlserver://sa:Dbio_test1!@127.0.0.1:1433?database=master&encrypt=disable",
            "MONGO_URL" => "mongodb://127.0.0.1:27017",
            "SCYLLA_URL" => "cassandra://127.0.0.1:9042/dbio_compare",
            "CLICKHOUSE_URL" => "clickhouse://dbio:dbio@127.0.0.1:9000/dbio_test",
            "CLICKHOUSE_HTTP_URL" => "http://127.0.0.1:8123",
            _ => panic!("no default for {name}"),
        }
        .to_owned()
    })
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (Some(db), Some(driver)) = (args.get(1), args.get(2)) else {
        eprintln!("usage: dbio-compare <postgres|mysql|redis|mssql|mongo|scylla|clickhouse> <driver> [filter]");
        std::process::exit(2);
    };
    match db.as_str() {
        "postgres" => pg::run(driver),
        "mysql" => mysql::run(driver),
        "redis" => redis::run(driver),
        "mssql" => mssql::run(driver),
        "mongo" => mongo::run(driver),
        "scylla" => scylla::run(driver),
        "clickhouse" => clickhouse::run(driver),
        _ => panic!("unknown database {db}"),
    }
}
