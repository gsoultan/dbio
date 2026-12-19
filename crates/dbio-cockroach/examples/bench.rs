//! dbio-cockroach against caduceus's cockroach package: a retried
//! transaction (a read and an update by key) and a read in the past, on the
//! blocking API and on kinetio's.
//!
//!     COCKROACH_URL=... cargo run --release -p dbio-cockroach --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_cockroach::{AsOf, Conn, Error, TxOptions};
use std::time::{Duration, SystemTime};

const READ: &str = "SELECT v FROM dbio_crdb_bench WHERE k = $1";
const WRITE: &str = "UPDATE dbio_crdb_bench SET v = $1 WHERE k = $2";

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    c.batch_execute(
        "DROP TABLE IF EXISTS dbio_crdb_bench; CREATE TABLE dbio_crdb_bench (k INT8 PRIMARY KEY, v INT8); \
         INSERT INTO dbio_crdb_bench SELECT g, 0 FROM generate_series(0, 999) g",
    )
    .unwrap();
    if want("CrdbExecuteTx") {
        bench("CrdbExecuteTx/dbio", |i| {
            let k = i % 1000;
            dbio_cockroach::execute_tx(&mut c, TxOptions::default(), |tx| {
                let v: i64 = tx.query_scalar(READ, &(k,))?;
                tx.execute(WRITE, &(v + 1, k))?;
                Ok::<_, Error>(())
            })
            .unwrap();
        });
    }
    std::thread::sleep(Duration::from_millis(20));
    let then = SystemTime::now();
    if want("CrdbReadAsOf") {
        bench("CrdbReadAsOf/dbio", |i| {
            let _: i64 =
                dbio_cockroach::read_as_of(&mut c, AsOf::At(then), |tx| tx.query_scalar(READ, &(i % 1000,))).unwrap();
        });
    }
    drop(c);
    runtime().block_on(async {
        let mut c = dbio_cockroach::kinetio::Conn::connect(url).await.unwrap();
        if want("CrdbExecuteTx") {
            bench_async!("CrdbExecuteTx/dbio-kinetio", |i| {
                let k = i % 1000;
                dbio_cockroach::kinetio::execute_tx(&mut c, TxOptions::default(), async |tx| {
                    let v: i64 = tx.query_scalar(READ, &(k,)).await?;
                    tx.execute(WRITE, &(v + 1, k)).await?;
                    Ok::<_, Error>(())
                })
                .await
                .unwrap();
            });
        }
        if want("CrdbReadAsOf") {
            bench_async!("CrdbReadAsOf/dbio-kinetio", |i| {
                let _: i64 = dbio_cockroach::kinetio::read_as_of(&mut c, AsOf::At(then), async |tx| {
                    tx.query_scalar(READ, &(i % 1000,)).await
                })
                .await
                .unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("COCKROACH_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set COCKROACH_URL to the server to measure"),
    }
}
