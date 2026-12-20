//! Kerberos (authMechanism=GSSAPI) against MongoDB Enterprise. Needs the
//! `gssapi` feature, a ticket for the client principal (`kinit`) and
//! MONGO_KRB_URL, e.g.
//! `mongodb://dbio%40DBIO.TEST@localhost:27030/dbio_test?authMechanism=GSSAPI`.
#![cfg(feature = "gssapi")]

use dbio_mongo::{Conn, Error};

fn url() -> Option<String> {
    std::env::var("MONGO_KRB_URL").ok()
}

#[test]
fn gssapi_login() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    c.ping().unwrap();
}

#[test]
fn a_wrong_service_name_is_a_kerberos_error() {
    let Some(url) = url() else { return };
    let url = format!("{url}&authMechanismProperties=SERVICE_NAME:nobody");
    match Conn::connect(&url) {
        Err(Error::Kerberos(_)) => {}
        Err(e) => panic!("expected a Kerberos error, got {e}"),
        Ok(_) => panic!("logged in with the wrong service"),
    }
}

#[cfg(feature = "kinetio")]
#[test]
fn gssapi_login_on_kinetio() {
    let Some(url) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_mongo::kinetio::Conn::connect(&url).await.unwrap();
        c.ping().await.unwrap();
    });
}
