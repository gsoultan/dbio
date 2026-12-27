//! SQL Server: dbio, tiberius.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;

const ONE: &str = "SELECT id, name, created, amount FROM cmp WHERE id = @p1";
const BATCH: &str = "SELECT id, name, created, amount FROM cmp";
const RPC: &str = "SELECT id, name, created, amount FROM cmp WHERE id > @p1";
const READ: &str = "SELECT amount FROM cmp WHERE id = @p1";
const WRITE: &str = "UPDATE cmp SET amount = @p1 WHERE id = @p2";

fn fixture(u: &str) {
    let mut c = dbio_mssql::Conn::connect(u).unwrap();
    c.execute("DROP TABLE IF EXISTS cmp", &()).unwrap();
    c.execute(
        "CREATE TABLE cmp (id int PRIMARY KEY, name nvarchar(64) NOT NULL, created datetime2(6) NOT NULL, \
         amount float NOT NULL)",
        &(),
    )
    .unwrap();
    let v: Vec<String> =
        (1..=1000).map(|i| format!("({i},N'customer-{i}','2026-01-02 03:04:05.{i:06}',{i}.5)")).collect();
    c.execute(&format!("INSERT INTO cmp VALUES {}", v.join(",")), &()).unwrap();
}

pub fn run(driver: &str) {
    let u = url("MSSQL_URL");
    fixture(&u);
    match driver {
        "dbio" => dbio(&u),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u)),
        "tiberius" => tokio_block_on(tiberius()),
        _ => panic!("unknown driver {driver}"),
    }
}

macro_rules! dbio_workloads {
    ($c:ident $(, $aw:tt)?) => {
        use dbio_mssql::DateTime;
        bench!("QueryRow", |i| {
            let id = (i % 1000 + 1) as i32;
            let r: (i32, String, DateTime, f64) = $c.query_one(ONE, &(id,))$(.$aw)?.unwrap();
            assert_eq!(r.0, id);
        });
        bench!("Rows1000Batch", |_i| {
            let mut rows = $c.query(BATCH, &())$(.$aw)?.unwrap();
            dbio_workloads!(@rows rows $(, $aw)?);
        });
        bench!("Rows1000RPC", |_i| {
            let mut rows = $c.query(RPC, &(0i32,))$(.$aw)?.unwrap();
            dbio_workloads!(@rows rows $(, $aw)?);
        });
        bench!("Exec", |i| {
            $c.execute(WRITE, &(i as f64, (i % 1000 + 1) as i32))$(.$aw)?.unwrap();
        });
        bench!("Transaction", |i| {
            let id = (i % 1000 + 1) as i32;
            let mut tx = $c.transaction()$(.$aw)?.unwrap();
            let amount: f64 = tx.query_scalar(READ, &(id,))$(.$aw)?.unwrap();
            tx.execute(WRITE, &(amount + 1.0, id))$(.$aw)?.unwrap();
            tx.commit()$(.$aw)?.unwrap();
        });
    };
    (@rows $rows:ident $(, $aw:tt)?) => {
        let mut n = 0;
        while let Some(r) = $rows.next()$(.$aw)?.unwrap() {
            let _id: i32 = r.get(0).unwrap();
            let _name: &str = r.get(1).unwrap();
            let _at: DateTime = r.get(2).unwrap();
            let _amount: f64 = r.get(3).unwrap();
            n += 1;
        }
        assert_eq!(n, 1000);
    };
}

fn dbio(u: &str) {
    let mut c = dbio_mssql::Conn::connect(u).unwrap();
    dbio_workloads!(c);
}

async fn dbio_kinetio(u: &str) {
    let mut c = dbio_mssql::kinetio::Conn::connect(u).await.unwrap();
    dbio_workloads!(c, await);
}

/// tiberius takes no URL; MSSQL_URL has to name the default server.
async fn tiberius() {
    use futures_util::TryStreamExt;
    use tiberius::time::time::PrimitiveDateTime;
    use tiberius::{AuthMethod, Client, Config, EncryptionLevel, QueryItem};
    use tokio_util::compat::TokioAsyncWriteCompatExt;
    let mut cfg = Config::new();
    cfg.host("127.0.0.1");
    cfg.port(1433);
    cfg.authentication(AuthMethod::sql_server("sa", "Dbio_test1!"));
    cfg.encryption(EncryptionLevel::NotSupported);
    let tcp = tokio::net::TcpStream::connect(cfg.get_addr()).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let mut c = Client::connect(cfg, tcp.compat_write()).await.unwrap();
    macro_rules! rows {
        ($q:expr) => {
            let mut s = $q.await.unwrap();
            let mut n = 0;
            while let Some(item) = s.try_next().await.unwrap() {
                if let QueryItem::Row(r) = item {
                    let _id: i32 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: PrimitiveDateTime = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    n += 1;
                }
            }
            assert_eq!(n, 1000);
        };
    }
    bench!("QueryRow", |i| {
        let id = (i % 1000 + 1) as i32;
        let r = c.query(ONE, &[&id]).await.unwrap().into_row().await.unwrap().unwrap();
        let v: (i32, String, PrimitiveDateTime, f64) =
            (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().to_owned(), r.get(2).unwrap(), r.get(3).unwrap());
        assert_eq!(v.0, id);
    });
    bench!("Rows1000Batch", |_i| {
        rows!(c.simple_query(BATCH));
    });
    bench!("Rows1000RPC", |_i| {
        rows!(c.query(RPC, &[&0i32]));
    });
    bench!("Exec", |i| {
        c.execute(WRITE, &[&(i as f64), &((i % 1000 + 1) as i32)]).await.unwrap();
    });
    // tiberius has no transaction API: its documentation sends the SQL.
    bench!("Transaction", |i| {
        let id = (i % 1000 + 1) as i32;
        c.simple_query("BEGIN TRAN").await.unwrap().into_results().await.unwrap();
        let amount: f64 = c.query(READ, &[&id]).await.unwrap().into_row().await.unwrap().unwrap().get(0).unwrap();
        c.execute(WRITE, &[&(amount + 1.0), &id]).await.unwrap();
        c.simple_query("COMMIT").await.unwrap().into_results().await.unwrap();
    });
}
