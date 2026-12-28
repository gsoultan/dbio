//! What a request does when the server hangs up: no server needed.

use dbio_druid::{Config, Conn};
use std::time::Duration;

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

#[test]
fn a_write_is_never_sent_twice() {
    kept::never_twice(
        |f| {
            kept::Server::http(f, |line| {
                if line.contains("/status/health") {
                    "true".into()
                } else if line.contains("/sql/task") {
                    r#"{"taskId":"t","state":"RUNNING"}"#.into()
                } else {
                    "[\"n\"]\n[\"LONG\"]\n[\"BIGINT\"]\n[1]\n\n".into()
                }
            })
        },
        |port| {
            let mut c = Config::new();
            c.host("127.0.0.1", port).read_timeout(Duration::from_millis(300));
            Conn::connect_config(&c).unwrap()
        },
        ("/druid/v2/sql HTTP", |c: &mut Conn| c.query_scalar::<i64, _>("SELECT 1", &()).map(drop)),
        ("/druid/v2/sql/task", |c| c.submit_sql_task("INSERT INTO t SELECT 1", &()).map(drop)),
    );
}
