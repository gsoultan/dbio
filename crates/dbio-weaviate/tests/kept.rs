//! What a request does when the server hangs up: no server needed.

use dbio_weaviate::{Config, Conn};
use std::time::Duration;

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

#[test]
fn a_write_is_never_sent_twice() {
    kept::never_twice(
        |f| {
            kept::Server::http(f, |line| {
                if line.contains("/v1/meta") { r#"{"version":"1.33.0"}"#.into() } else { "{\"class\":\"C\"}".into() }
            })
        },
        |port| {
            let mut c = Config::new();
            c.host("127.0.0.1", port).read_timeout(Duration::from_millis(300));
            Conn::connect_config(&c).unwrap()
        },
        ("/v1/.well-known/ready", |c: &mut Conn| c.ping()),
        ("POST /v1/schema", |c| c.create_class("{\"class\":\"C\"}")),
    );
}
