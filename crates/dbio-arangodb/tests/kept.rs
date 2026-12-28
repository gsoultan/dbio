//! What a request does when the server hangs up: no server needed.

use dbio_arangodb::{Config, Conn, Manager, Pool, PoolConfig, TransactionOptions, WriteOptions};
use std::time::{Duration, Instant};

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

fn open(port: u16) -> Conn {
    let mut c = Config::new();
    c.host("127.0.0.1", port).read_timeout(Duration::from_millis(300));
    Conn::connect_config(&c).unwrap()
}

fn answer(line: &str) -> String {
    match () {
        () if line.contains("/_api/version") => r#"{"server":"arango","version":"3.12.0"}"#,
        () if line.contains("/_api/cursor/77") => r#"{"result":[2],"hasMore":false,"error":false,"code":200}"#,
        () if line.contains("/_api/cursor") => r#"{"result":[1],"hasMore":true,"id":"77","error":false,"code":201}"#,
        () if line.contains("/_api/transaction") => {
            r#"{"result":{"id":"9","status":"running"},"error":false,"code":201}"#
        }
        () => r#"{"_id":"c/1","_key":"1","_rev":"r"}"#,
    }
    .into()
}

#[test]
fn a_write_is_never_sent_twice() {
    kept::never_twice(
        |f| kept::Server::http(f, answer),
        open,
        ("/_api/version", |c: &mut Conn| c.version().map(drop)),
        ("/_api/document", |c| c.create_document("c", "{}", &WriteOptions::default()).map(drop)),
    );
}

/// Asked for twice, the next batch would be the one after: rows lost with
/// nothing to show for it.
#[test]
fn a_lost_batch_is_an_error() {
    let s = kept::Server::http(kept::Fail::Unanswered("/_api/cursor/77"), answer);
    let mut c = open(s.port);
    let mut rows = c.query("FOR i IN 1..2 RETURN i", &()).unwrap();
    assert!(rows.next().unwrap().is_some());
    assert!(rows.next().is_err());
    assert_eq!(s.count("POST /_db/_system/_api/cursor/77"), 1);
}

/// A connection given back with its transaction open has it aborted by the
/// thread that gives it back: a server slow to answer holds up no other.
#[test]
fn an_abandoned_transaction_holds_up_no_one_else() {
    let s = kept::Server::http(kept::Fail::Silent("DELETE"), answer);
    let mut c = Config::new();
    c.host("127.0.0.1", s.port).read_timeout(Duration::from_millis(1500));
    let pool = &Pool::new(Manager::new(c), PoolConfig { max_size: 4, ..Default::default() });
    std::thread::scope(|t| {
        t.spawn(move || {
            pool.get().unwrap().begin_transaction(&TransactionOptions::default()).unwrap();
            // The one given back, or a new one if it was let go.
            drop(pool.get().unwrap());
        });
        while s.count("DELETE") == 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
        let begun = Instant::now();
        pool.get().unwrap().version().unwrap();
        assert!(begun.elapsed() < Duration::from_millis(700), "waited {:?}", begun.elapsed());
    });
}
