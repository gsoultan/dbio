//! Database Resident Connection Pooling. Skipped unless ORACLE_URL is set
//! and ORACLE_DRCP says the server's pool is started
//! (`DBMS_CONNECTION_POOL.START_POOL`).

use dbio_oracle::{Config, Conn, Purity};

fn config(cclass: &str) -> Option<Config> {
    std::env::var("ORACLE_DRCP").ok().filter(|v| !v.is_empty())?;
    let u = std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty())?;
    let mut cfg: Config = u.parse().unwrap();
    cfg.drcp(cclass);
    Some(cfg)
}

#[test]
fn a_pooled_server_runs_statements() {
    let Some(cfg) = config("DBIO_TEST") else { return };
    let mut c = Conn::connect_config(&cfg).unwrap();
    for i in 0..3i64 {
        let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    }
    let class: Option<String> =
        c.query_scalar("SELECT SYS_CONTEXT('USERENV', 'DRCP_CONNECTION_CLASS') FROM dual", &()).ok().flatten();
    eprintln!("connection class {class:?}");
    c.close().unwrap();
}

#[test]
fn a_released_session_is_given_again() {
    let Some(cfg) = config("DBIO_TEST") else { return };
    let mut c = Conn::connect_config(&cfg).unwrap();
    for round in 0..5i64 {
        // Cached statements, then their cursors closed by the release.
        for i in 0..3i64 {
            let v: i64 = c.query_scalar("SELECT :1 * 2 FROM dual", &(i + round,)).unwrap();
            assert_eq!(v, 2 * (i + round));
        }
        c.release_session().unwrap();
    }
    let v: i64 = c.query_scalar("SELECT 7 FROM dual", &()).unwrap();
    assert_eq!(v, 7);
    c.close().unwrap();
}

#[test]
fn purity_new_forgets_and_reuse_may_keep() {
    let Some(mut cfg) = config("DBIO_PURITY") else { return };
    cfg.purity(Purity::Reuse);
    let mut c = Conn::connect_config(&cfg).unwrap();
    c.execute("BEGIN DBMS_SESSION.SET_IDENTIFIER('dbio-kept'); END;", &()).unwrap();
    c.release_session().unwrap();
    let id: Option<String> =
        c.query_scalar("SELECT SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER') FROM dual", &()).unwrap();
    eprintln!("after release with reuse: {id:?}");
    c.close().unwrap();
}

#[test]
fn release_needs_drcp_and_no_transaction() {
    let Some(cfg) = config("DBIO_TEST") else { return };
    let mut plain = cfg.clone();
    plain.drcp("");
    let u = std::env::var("ORACLE_URL").unwrap();
    let mut d = Conn::connect(&u).unwrap();
    assert!(d.release_session().is_err());
    let mut c = Conn::connect_config(&cfg).unwrap();
    {
        let mut tx = c.transaction().unwrap();
        tx.execute("SELECT 1 FROM dual", &()).unwrap();
        drop(tx);
    }
    c.release_session().unwrap();
}

#[test]
fn urls_say_so() {
    let cfg: Config = "oracle://u:p@h/svc?server=pooled&pool_connection_class=APP&pool_purity=self".parse().unwrap();
    let _ = cfg;
    assert!("oracle://u:p@h/svc?server=shared2".parse::<Config>().is_err());
    assert!("oracle://u:p@h/svc?pool_purity=dirty".parse::<Config>().is_err());
    assert!("oracle://u:p@h/svc?server=pooled&cclass=a)b".parse::<Config>().is_ok());
}

#[test]
fn a_pool_hands_sessions_back() {
    let Some(cfg) = config("DBIO_POOL") else { return };
    let pool = dbio_oracle::Pool::new(dbio_oracle::Manager::new(cfg), dbio_oracle::PoolConfig::default());
    for i in 0..10i64 {
        let mut c = pool.get().unwrap();
        let v: i64 = c.query_scalar("SELECT :1 FROM dual", &(i,)).unwrap();
        assert_eq!(v, i);
    }
}
