//! dbio-clickhouse on the workloads of caduceus/benchmarks/clickhouse_test.go
//! (the same table, SQL and row counts, uncompressed), on the blocking API
//! and on kinetio's.
//!
//!     CLICKHOUSE_URL=... cargo run --release -p dbio-clickhouse --example bench [filter]

use dbio_bench_harness::{bench, bench_async};

use dbio_clickhouse::{Conn, Timestamp};

const COLUMNS: &str = "SELECT id, name, created, amount FROM bench_customers";
const ONE: &str = "SELECT id, name, created, amount FROM bench_customers WHERE id = ?";
const GENERATED: &str = "SELECT toInt64(number) AS id, concat('customer-', toString(number)) AS name, \
     toDateTime64('2026-01-02 03:04:05', 6) + toIntervalMicrosecond(number) AS created, \
     number + 1.5 AS amount FROM numbers(100000)";
const INSERT_ROWS: usize = 10_000;

/// 1000 rows of an id, a name, a time and an amount, in one merged part,
/// and the Null table inserts go to.
fn fixture(c: &mut Conn) {
    for q in [
        "DROP TABLE IF EXISTS bench_customers",
        "CREATE TABLE bench_customers (id Int64, name String, created DateTime64(6), amount Float64) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO bench_customers SELECT number + 1, concat('customer-', toString(number + 1)), \
         toDateTime64('2026-01-02 03:04:05', 6) + toIntervalMicrosecond(number), number + 1.5 FROM numbers(1000)",
        "OPTIMIZE TABLE bench_customers FINAL",
        "DROP TABLE IF EXISTS bench_sink",
        "CREATE TABLE bench_sink (id Int64, name String, created DateTime64(6), amount Float64) ENGINE = Null",
    ] {
        c.execute(q, &()).unwrap();
    }
}

fn names() -> Vec<String> {
    (0..INSERT_ROWS).map(|i| format!("customer-{i}")).collect()
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c);
    if want("ClickHouseQueryRow") {
        bench("ClickHouseQueryRow/dbio", |i| {
            let (id, _, _, _): (i64, String, Timestamp, f64) = c.query_one(ONE, &(i % 1000 + 1,)).unwrap();
            assert_eq!(id, i % 1000 + 1);
        });
    }
    for (name, q, n) in [("ClickHouseRows1000", COLUMNS, 1000), ("ClickHouseRows100000", GENERATED, 100_000)] {
        if !want(name) {
            continue;
        }
        bench(&format!("{name}/dbio"), |_| {
            let mut rows = c.query(q, &()).unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().unwrap() {
                let _id: i64 = r.get(0).unwrap();
                let _name: &str = r.get(1).unwrap();
                let _at: Timestamp = r.get(2).unwrap();
                let _amount: f64 = r.get(3).unwrap();
                k += 1;
            }
            assert_eq!(k, n);
        });
    }
    if want("ClickHouseInsert") {
        let names = names();
        let at = Timestamp::from_utc(2026, 1, 2, 3, 4, 5, 0);
        bench("ClickHouseInsert/dbio", |_| {
            let mut ins = c.insert("INSERT INTO bench_sink").unwrap();
            for (i, name) in names.iter().enumerate() {
                ins.append(&(i as i64, name.as_str(), at, i as f64 + 0.5)).unwrap();
            }
            assert_eq!(ins.end().unwrap(), INSERT_ROWS as u64);
        });
    }
    kinetio(url, want);
    c.execute("DROP TABLE bench_customers", &()).unwrap();
    c.execute("DROP TABLE bench_sink", &()).unwrap();
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    kinetio::block_on(async {
        let mut c = dbio_clickhouse::kinetio::Conn::connect(url).await.unwrap();
        if want("ClickHouseQueryRow") {
            bench_async!("ClickHouseQueryRow/dbio-kinetio", |i| {
                let (id, _, _, _): (i64, String, Timestamp, f64) = c.query_one(ONE, &(i % 1000 + 1,)).await.unwrap();
                assert_eq!(id, i % 1000 + 1);
            });
        }
        for (name, q, n) in [("ClickHouseRows1000", COLUMNS, 1000), ("ClickHouseRows100000", GENERATED, 100_000)] {
            if !want(name) {
                continue;
            }
            bench_async!(&format!("{name}/dbio-kinetio"), |_i| {
                let mut rows = c.query(q, &()).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    let _id: i64 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: Timestamp = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    k += 1;
                }
                assert_eq!(k, n);
            });
        }
        if want("ClickHouseInsert") {
            let names = names();
            let at = Timestamp::from_utc(2026, 1, 2, 3, 4, 5, 0);
            bench_async!("ClickHouseInsert/dbio-kinetio", |_i| {
                let mut ins = c.insert("INSERT INTO bench_sink").await.unwrap();
                for (i, name) in names.iter().enumerate() {
                    ins.append(&(i as i64, name.as_str(), at, i as f64 + 0.5)).await.unwrap();
                }
                assert_eq!(ins.end().await.unwrap(), INSERT_ROWS as u64);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("CLICKHOUSE_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set CLICKHOUSE_URL to the server to measure"),
    }
}
