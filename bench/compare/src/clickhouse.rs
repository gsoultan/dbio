//! ClickHouse: dbio over the native TCP protocol, and the clickhouse crate,
//! which speaks HTTP with RowBinary. Both uncompressed.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;
use dbio_clickhouse::Timestamp;

const ONE: &str = "SELECT id, name, created, amount FROM cmp WHERE id = ?";
const ROWS: &str = "SELECT id, name, created, amount FROM cmp";
const MANY: &str = "SELECT toInt64(number) AS id, concat('customer-', toString(number)) AS name, \
     toDateTime64('2026-01-02 03:04:05', 6) + toIntervalMicrosecond(number) AS created, \
     number + 1.5 AS amount FROM numbers(100000)";
const INSERTED: usize = 10_000;

fn fixture(u: &str) {
    let mut c = dbio_clickhouse::Conn::connect(u).unwrap();
    let cols = "(id Int64, name String, created DateTime64(6), amount Float64)";
    for q in [
        "DROP TABLE IF EXISTS cmp",
        &format!("CREATE TABLE cmp {cols} ENGINE = MergeTree ORDER BY id"),
        "INSERT INTO cmp SELECT number + 1, concat('customer-', toString(number + 1)), \
         toDateTime64('2026-01-02 03:04:05', 6) + toIntervalMicrosecond(number), number + 1.5 FROM numbers(1000)",
        "DROP TABLE IF EXISTS cmp_sink",
        &format!("CREATE TABLE cmp_sink {cols} ENGINE = Null"),
    ] {
        c.execute(q, &()).unwrap();
    }
}

fn names() -> Vec<String> {
    (0..INSERTED).map(|i| format!("customer-{i}")).collect()
}

pub fn run(driver: &str) {
    let u = url("CLICKHOUSE_URL");
    fixture(&u);
    match driver {
        "dbio" => dbio(&u),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u)),
        "clickhouse" => tokio_block_on(clickhouse()),
        _ => panic!("unknown driver {driver}"),
    }
}

macro_rules! dbio_workloads {
    ($c:ident $(, $aw:tt)?) => {
        bench!("QueryRow", |i| {
            let id = i % 1000 + 1;
            let r: (i64, String, Timestamp, f64) = $c.query_one(ONE, &(id,))$(.$aw)?.unwrap();
            assert_eq!(r.0, id);
        });
        macro_rules! rows {
            ($q:expr, $n:expr) => {
                let mut rows = $c.query($q, &())$(.$aw)?.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next()$(.$aw)?.unwrap() {
                    let _id: i64 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: Timestamp = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    n += 1;
                }
                assert_eq!(n, $n);
            };
        }
        bench!("Rows1000", |_i| {
            rows!(ROWS, 1000);
        });
        bench!("Rows100000", |_i| {
            rows!(MANY, 100_000);
        });
        let (names, at) = (names(), Timestamp::from_utc(2026, 1, 2, 3, 4, 5, 0));
        bench!("Insert10000", |_i| {
            let mut ins = $c.insert("INSERT INTO cmp_sink")$(.$aw)?.unwrap();
            for (i, name) in names.iter().enumerate() {
                ins.append(&(i as i64, name.as_str(), at, i as f64 + 0.5))$(.$aw)?.unwrap();
            }
            assert_eq!(ins.end()$(.$aw)?.unwrap(), INSERTED as u64);
        });
    };
}

fn dbio(u: &str) {
    let mut c = dbio_clickhouse::Conn::connect(u).unwrap();
    dbio_workloads!(c);
}

async fn dbio_kinetio(u: &str) {
    let mut c = dbio_clickhouse::kinetio::Conn::connect(u).await.unwrap();
    dbio_workloads!(c, await);
}

#[derive(clickhouse::Row, serde::Serialize, serde::Deserialize)]
struct Item<'a> {
    id: i64,
    name: &'a str,
    /// Microseconds since 1970, as the column holds them.
    created: i64,
    amount: f64,
}

async fn clickhouse() {
    // Names and types are checked by default at a cost of one more request
    // or header; off, the crate's own fastest setting.
    let c = clickhouse::Client::default()
        .with_url(url("CLICKHOUSE_HTTP_URL"))
        .with_user("dbio")
        .with_password("dbio")
        .with_database("dbio_test")
        .with_compression(clickhouse::Compression::None)
        .with_validation(false);
    macro_rules! rows {
        ($q:expr, $n:expr) => {
            let mut cur = $q.fetch::<Item<'_>>().unwrap();
            let mut n = 0;
            while let Some(r) = cur.next().await.unwrap() {
                std::hint::black_box((r.id, r.name.len(), r.created, r.amount));
                n += 1;
            }
            assert_eq!(n, $n);
        };
    }
    bench!("QueryRow", |i| {
        let id = i % 1000 + 1;
        let mut cur = c.query(ONE).bind(id).fetch::<Item<'_>>().unwrap();
        let r = cur.next().await.unwrap().unwrap();
        assert_eq!(r.id, id);
        std::hint::black_box(r.name.to_owned());
        assert!(cur.next().await.unwrap().is_none());
    });
    bench!("Rows1000", |_i| {
        rows!(c.query(ROWS), 1000);
    });
    bench!("Rows100000", |_i| {
        rows!(c.query(MANY), 100_000);
    });
    let (names, created) = (names(), 1_767_323_045_000_000);
    bench!("Insert10000", |_i| {
        let mut ins = c.insert::<Item<'_>>("cmp_sink").await.unwrap();
        for (i, name) in names.iter().enumerate() {
            ins.write(&Item { id: i as i64, name, created, amount: i as f64 + 0.5 }).await.unwrap();
        }
        ins.end().await.unwrap();
    });
}
