//! ScyllaDB (CQL): dbio, scylla.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;
use dbio_cassandra::{BatchKind, List};

const ONE: &str = "SELECT c, name, amount, tags FROM dbio_compare.cmp WHERE p = ? AND c = ?";
const ALL: &str = "SELECT c, name, amount, tags FROM dbio_compare.cmp WHERE p = ?";
const INSERT: &str = "INSERT INTO dbio_compare.cmp (p, c, name, amount, tags) VALUES (?, ?, ?, ?, ?)";

fn fixture(u: &str) {
    let mut c = dbio_cassandra::Conn::connect(&u.replace("/dbio_compare", "/system")).unwrap();
    c.execute(
        "CREATE KEYSPACE IF NOT EXISTS dbio_compare WITH replication = \
         {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}",
        &(),
    )
    .unwrap();
    c.execute("DROP TABLE IF EXISTS dbio_compare.cmp", &()).unwrap();
    c.execute(
        "CREATE TABLE dbio_compare.cmp (p int, c int, name text, amount double, tags list<text>, PRIMARY KEY (p, c))",
        &(),
    )
    .unwrap();
    for i in 0..1000 {
        c.execute(INSERT, &(1, i, "customer", 1.5, ["a", "b"])).unwrap();
    }
}

pub fn run(driver: &str) {
    let u = url("SCYLLA_URL");
    fixture(&u);
    match driver {
        "dbio" => dbio(&u),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u)),
        "scylla" => tokio_block_on(scylla()),
        _ => panic!("unknown driver {driver}"),
    }
}

macro_rules! dbio_workloads {
    ($c:ident $(, $aw:tt)?) => {
        macro_rules! read {
            ($r:expr) => {{
                let r = $r;
                let tags: List<&str> = r.get(3).unwrap();
                assert_eq!(tags.into_iter().map(|t| t.unwrap().len()).sum::<usize>(), 2);
                let _name: &str = r.get(1).unwrap();
                let _amount: f64 = r.get(2).unwrap();
                r.get::<i32, _>(0).unwrap()
            }};
        }
        bench!("QueryRow", |i| {
            let k = (i % 1000) as i32;
            let mut rows = $c.query(ONE, &(1, k))$(.$aw)?.unwrap();
            assert_eq!(read!(rows.next()$(.$aw)?.unwrap().unwrap()), k);
        });
        bench!("Rows1000", |_i| {
            let mut rows = $c.query(ALL, &(1,))$(.$aw)?.unwrap();
            let mut n = 0;
            while let Some(r) = rows.next()$(.$aw)?.unwrap() {
                read!(r);
                n += 1;
            }
            assert_eq!(n, 1000);
        });
        bench!("Insert", |i| {
            $c.execute(INSERT, &(2, (i % 1000) as i32, "customer", 1.5, ["a", "b"]))$(.$aw)?.unwrap();
        });
        bench!("Batch100", |_i| {
            let mut b = $c.batch(BatchKind::Unlogged);
            for j in 0..100 {
                let _ = b.add(INSERT, &(3, j, "customer", 1.5, ["a", "b"]))$(.$aw)?;
            }
            b.send()$(.$aw)?.unwrap();
        });
    };
}

fn dbio(u: &str) {
    let mut c = dbio_cassandra::Conn::connect(u).unwrap();
    dbio_workloads!(c);
}

async fn dbio_kinetio(u: &str) {
    let mut c = dbio_cassandra::kinetio::Conn::connect(u).await.unwrap();
    dbio_workloads!(c, await);
}

async fn scylla() {
    use scylla::client::PoolSize;
    use scylla::client::session_builder::SessionBuilder;
    use scylla::statement::batch::{Batch, BatchType};
    type Row<'a> = (i32, &'a str, f64, Vec<&'a str>);
    let s = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .pool_size(PoolSize::PerHost(std::num::NonZeroUsize::MIN))
        .build()
        .await
        .unwrap();
    let (one, all, insert) =
        (s.prepare(ONE).await.unwrap(), s.prepare(ALL).await.unwrap(), s.prepare(INSERT).await.unwrap());
    bench!("QueryRow", |i| {
        let k = (i % 1000) as i32;
        let r = s.execute_unpaged(&one, (1, k)).await.unwrap().into_rows_result().unwrap();
        assert_eq!(r.single_row::<Row>().unwrap().0, k);
    });
    bench!("Rows1000", |_i| {
        let r = s.execute_unpaged(&all, (1,)).await.unwrap().into_rows_result().unwrap();
        let mut n = 0;
        for row in r.rows::<Row>().unwrap() {
            assert_eq!(row.unwrap().3.len(), 2);
            n += 1;
        }
        assert_eq!(n, 1000);
    });
    bench!("Insert", |i| {
        s.execute_unpaged(&insert, (2, (i % 1000) as i32, "customer", 1.5, ["a", "b"].as_slice())).await.unwrap();
    });
    let mut batch = Batch::new(BatchType::Unlogged);
    for _ in 0..100 {
        batch.append_statement(insert.clone());
    }
    bench!("Batch100", |_i| {
        let values: Vec<_> = (0..100).map(|j| (3, j, "customer", 1.5, ["a", "b"].as_slice())).collect();
        s.batch(&batch, values).await.unwrap();
    });
}
