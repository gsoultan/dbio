//! Native protocol v5 against a node that speaks it (Cassandra 4 and
//! newer). Skipped unless CASSANDRA_URL is set, and on a node without v5.

use dbio_cassandra::{Config, Conn};

fn config(version: u8, lz4: bool) -> Option<Config> {
    let u = std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty())?;
    let mut cfg: Config = u.parse().unwrap();
    cfg.protocol_version(version).compression(lz4);
    let mut five = cfg.clone();
    five.protocol_version(5);
    match Conn::connect_config(&five) {
        Ok(_) => Some(cfg),
        Err(e) => {
            eprintln!("no protocol v5 here ({e}); skipping");
            None
        }
    }
}

fn table() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("v5_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn speaks_v5_and_auto_picks_it() {
    let Some(cfg) = config(5, false) else { return };
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.protocol_version(), 5);
    // The node's own view of its clients says so too.
    let mut seen = false;
    c.for_each("SELECT driver_name, protocol_version FROM system_views.clients", &(), |r| {
        let name: Option<&str> = r.get(0)?;
        let v: Option<i32> = r.get(1)?;
        seen |= name == Some("dbio") && v == Some(5);
        Ok(())
    })
    .unwrap();
    assert!(seen);
    let mut auto = cfg.clone();
    auto.protocol_version(0);
    assert_eq!(Conn::connect_config(&auto).unwrap().protocol_version(), 5);
    let mut four = cfg.clone();
    four.protocol_version(4);
    assert_eq!(Conn::connect_config(&four).unwrap().protocol_version(), 4);
    let url = std::env::var("CASSANDRA_URL").unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    assert_eq!(Conn::connect(&format!("{url}{sep}protocol_version=5")).unwrap().protocol_version(), 5);
}

/// Frames past a segment's 128 KiB both ways, paging, batches and errors,
/// with segments plain and compressed.
#[test]
fn large_frames_pages_batches_errors() {
    for lz4 in [false, true] {
        let Some(mut cfg) = config(5, lz4) else { return };
        cfg.page_size(7);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let t = table();
        c.execute(&format!("CREATE TABLE {t} (p int, id int, b blob, PRIMARY KEY (p, id))"), &()).unwrap();
        let big: Vec<u8> = (0..1_000_000u32).map(|i| (i * 7 % 251) as u8).collect();
        let ins = format!("INSERT INTO {t} (p, id, b) VALUES (?, ?, ?)");
        c.execute(&ins, &(1, 0, &big[..])).unwrap();
        let back: Vec<u8> = c.query_scalar(&format!("SELECT b FROM {t} WHERE p = 1 AND id = 0"), &()).unwrap();
        assert!(back == big);
        let mut b = c.batch(dbio_cassandra::BatchKind::Unlogged);
        for i in 1..50 {
            let one = [i as u8];
            b.add(&ins, &(1, i, &one[..]));
        }
        b.send().unwrap();
        // Pages of seven rows, 50 rows: the paging state's flag is in the
        // last byte of v5's four-byte flags.
        let mut n = 0;
        c.for_each(&format!("SELECT id FROM {t} WHERE p = ?"), &(1,), |_| {
            n += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 50);
        let n: i64 = c.query_scalar(&format!("SELECT count(*) FROM {t}"), &()).unwrap();
        assert_eq!(n, 50);
        let e = c.execute("SELECT nothing FROM no_such_table", &()).unwrap_err();
        assert!(e.to_string().contains("no_such_table"), "{e}");
        c.ping().unwrap();
        c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    }
}

/// A prepared statement whose table gains a column: v5 sends the new
/// columns and their id in the same reply, and the statement goes on.
#[test]
fn prepared_results_follow_a_changed_table() {
    for version in [5u8, 4] {
        let Some(cfg) = config(version, false) else { return };
        let mut c = Conn::connect_config(&cfg).unwrap();
        let t = table();
        c.execute(&format!("CREATE TABLE {t} (p int PRIMARY KEY, a int)"), &()).unwrap();
        c.execute(&format!("INSERT INTO {t} (p, a) VALUES (1, 10)"), &()).unwrap();
        let q = format!("SELECT * FROM {t} WHERE p = ?");
        let cols = |c: &mut Conn| {
            let mut rows = c.query(&q, &(1,)).unwrap();
            let n = rows.columns().len();
            let r = rows.next().unwrap().unwrap();
            let a: i32 = r.get("a").unwrap();
            assert_eq!(a, 10);
            n
        };
        assert_eq!(cols(&mut c), 2);
        c.execute(&format!("ALTER TABLE {t} ADD z text"), &()).unwrap();
        c.execute(&format!("UPDATE {t} SET z = 'zed' WHERE p = 1"), &()).unwrap();
        assert_eq!(cols(&mut c), 3, "v{version}");
        let z: String = c.query_scalar(&format!("SELECT z FROM {t} WHERE p = ?"), &(1,)).unwrap();
        assert_eq!(z, "zed");
        assert_eq!(cols(&mut c), 3);
        c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    }
}
