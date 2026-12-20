//! Kerberos (auth=KERBEROS, SASL GSSAPI) against a Kerberized HiveServer2.
//! Needs the `gssapi` feature, a ticket for the client principal (`kinit`)
//! and HIVE_KRB_URL, e.g.
//! `hive://localhost:10010/default?principal=hive/_HOST@DBIO.TEST`.
#![cfg(feature = "gssapi")]

use dbio_hive::{Conn, Error};

fn url() -> Option<String> {
    std::env::var("HIVE_KRB_URL").ok()
}

#[test]
fn kerberos_login() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let one: i32 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
    // The session belongs to the principal's short name.
    let user: String = c.query_scalar("SELECT logged_in_user()", &()).unwrap();
    assert_eq!(user, "dbio");
}

#[test]
fn a_wrong_principal_is_a_kerberos_error() {
    let Some(url) = url() else { return };
    let (base, _) = url.split_once('?').unwrap_or((&url, ""));
    match Conn::connect(&format!("{base}?principal=nobody/_HOST")) {
        Err(Error::Kerberos(_)) => {}
        Err(e) => panic!("expected a Kerberos error, got {e}"),
        Ok(_) => panic!("logged in to the wrong service"),
    }
}

#[cfg(feature = "kinetio")]
#[test]
fn kerberos_login_on_kinetio() {
    let Some(url) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_hive::kinetio::Conn::connect(&url).await.unwrap();
        let one: i32 = c.query_scalar("SELECT 1", &()).await.unwrap();
        assert_eq!(one, 1);
    });
}
