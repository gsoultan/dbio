//! SCRAM-SHA-256-PLUS (channel binding to the server's certificate).
//! Needs the `tls` feature and DATABASE_URL to a server with TLS and a
//! SCRAM password login for its user; skipped otherwise.
#![cfg(feature = "tls")]

use dbio_postgres::{ChannelBinding, Config, Conn, Error, SslMode};

fn config() -> Option<Config> {
    let url = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty())?;
    let mut c: Config = url.parse().ok()?;
    c.ssl_mode(SslMode::Require);
    // Only if the server takes TLS (checked without binding, so that a
    // binding gone wrong fails the tests rather than skipping them).
    c.channel_binding(ChannelBinding::Disable);
    Conn::connect_config(&c).ok()?;
    Some(c)
}

#[test]
fn bound_login() {
    let Some(mut c) = config() else { return };
    c.channel_binding(ChannelBinding::Require);
    // The server checks the binding: a wrong certificate hash fails the
    // login with "SCRAM channel binding check failed".
    let mut conn = Conn::connect_config(&c).unwrap();
    let one: i32 = conn.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
}

#[test]
fn require_without_tls_fails() {
    let Some(mut c) = config() else { return };
    c.ssl_mode(SslMode::Disable).channel_binding(ChannelBinding::Require);
    assert!(matches!(Conn::connect_config(&c), Err(Error::Auth(_))));
}

#[test]
fn disable_and_prefer_log_in() {
    let Some(mut c) = config() else { return };
    for cb in [ChannelBinding::Disable, ChannelBinding::Prefer] {
        c.channel_binding(cb);
        Conn::connect_config(&c).unwrap();
    }
}

#[cfg(feature = "kinetio")]
#[test]
fn bound_login_on_kinetio() {
    let Some(mut c) = config() else { return };
    c.channel_binding(ChannelBinding::Require);
    kinetio::block_on(async move {
        let mut conn = dbio_postgres::kinetio::Conn::connect_config(&c).await.unwrap();
        let one: i32 = conn.query_scalar("SELECT 1", &()).await.unwrap();
        assert_eq!(one, 1);
    });
}
