//! Kerberos (SPNEGO) against a cluster with the `druid-kerberos`
//! extension. Needs the `gssapi` feature, a ticket for the client
//! principal (`kinit`) and DRUID_KRB_URL, e.g.
//! `druid://localhost:8888?kerberos_service=HTTP`.
#![cfg(feature = "gssapi")]

use dbio_druid::{Conn, Error};

fn url() -> Option<String> {
    std::env::var("DRUID_KRB_URL").ok().filter(|u| !u.is_empty())
}

#[test]
fn kerberos_queries() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    // Each request carries its own token.
    for i in 0..5i64 {
        let n: i64 = c.query_scalar("SELECT ?", &(i,)).unwrap();
        assert_eq!(n, i);
    }
}

#[test]
fn without_kerberos_the_server_refuses() {
    let Some(url) = url() else { return };
    let base = url.replace("kerberos_service=HTTP", "sqlTimeZone=UTC");
    let r = Conn::connect(&base).and_then(|mut c| c.query_scalar::<i64, _>("SELECT 1", &()));
    assert!(matches!(r, Err(Error::Auth)), "{r:?}");
}

#[test]
fn a_wrong_service_is_a_kerberos_error() {
    let Some(url) = url() else { return };
    let r = Conn::connect(&url.replace("kerberos_service=HTTP", "kerberos_service=nobody"))
        .and_then(|mut c| c.query_scalar::<i64, _>("SELECT 1", &()));
    match r {
        Err(Error::Kerberos(_)) => {}
        r => panic!("expected a Kerberos error, got {r:?}"),
    }
}

#[cfg(feature = "kinetio")]
#[test]
fn kerberos_on_kinetio() {
    let Some(url) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_druid::kinetio::Conn::connect(&url).await.unwrap();
        let n: i64 = c.query_scalar("SELECT 7", &()).await.unwrap();
        assert_eq!(n, 7);
    });
}
