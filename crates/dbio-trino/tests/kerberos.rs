//! Kerberos (SPNEGO) against a coordinator with
//! `http-server.authentication.type=KERBEROS`. Needs the `gssapi` feature,
//! a ticket for the client principal (`kinit`) and TRINO_KRB_URL over
//! HTTPS (Trino authenticates nothing over plain HTTP), with
//! `KerberosRemoteServiceName=HTTP`, e.g.
//! `trino://dbio@localhost:8453/memory/default?tls_ca=ca.crt&KerberosRemoteServiceName=HTTP`.
#![cfg(feature = "gssapi")]

use dbio_trino::{Conn, Error};

fn url() -> Option<String> {
    std::env::var("TRINO_KRB_URL").ok().filter(|u| !u.is_empty())
}

#[test]
fn kerberos_queries() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    // Several requests, each with its own token: a query takes a POST
    // and GETs of its pages.
    for i in 0..5 {
        let n: i32 = c.query_scalar("SELECT ?", &(i,)).unwrap();
        assert_eq!(n, i);
    }
    let user: String = c.query_scalar("SELECT current_user", &()).unwrap();
    assert_eq!(user, "dbio");
}

#[test]
fn without_kerberos_the_coordinator_refuses() {
    let Some(url) = url() else { return };
    let base = url.replace("KerberosRemoteServiceName=HTTP", "source=dbio");
    let mut c = Conn::connect(&base).unwrap();
    let r = c.query_scalar::<i32, _>("SELECT 1", &());
    assert!(matches!(r, Err(Error::Auth)), "{r:?}");
}

#[test]
fn a_wrong_service_is_a_kerberos_error() {
    let Some(url) = url() else { return };
    let r = Conn::connect(&url.replace("KerberosRemoteServiceName=HTTP", "KerberosRemoteServiceName=nobody"))
        .and_then(|mut c| c.query_scalar::<i32, _>("SELECT 1", &()));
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
        let mut c = dbio_trino::kinetio::Conn::connect(&url).await.unwrap();
        let n: i32 = c.query_scalar("SELECT 7", &()).await.unwrap();
        assert_eq!(n, 7);
    });
}
