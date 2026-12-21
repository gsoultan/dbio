//! Spatial and vector types, connection attributes, LOAD DATA LOCAL INFILE
//! and MariaDB's ed25519 and parsec logins, against a running server.
//! Skipped unless MYSQL_URL is set.

use dbio_mysql::types::{Geometry, GeometryBuf, Vector, VectorRef};
use dbio_mysql::{Config, Conn, Error};

fn url() -> Option<String> {
    std::env::var("MYSQL_URL").ok().filter(|u| !u.is_empty())
}

macro_rules! conn {
    () => {
        match url() {
            Some(u) => Conn::connect(&u).unwrap(),
            None => {
                eprintln!("MYSQL_URL not set; skipping");
                return;
            }
        }
    };
}

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_f_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(format!("DROP TABLE IF EXISTS {name}").as_str(), &()).unwrap();
    c.execute(format!("CREATE TABLE {name} ({ddl}) ENGINE=InnoDB").as_str(), &()).unwrap();
    name
}

#[test]
fn geometry() {
    let mut c = conn!();
    let t = table(&mut c, "id INT, g GEOMETRY, p POINT");
    let point = GeometryBuf::point(0, 1.5, -2.25);
    c.execute(format!("INSERT INTO {t} VALUES (?, ?, ?)").as_str(), &(1, &point, &point)).unwrap();
    c.execute(format!("INSERT INTO {t} VALUES (2, ST_GeomFromText('LINESTRING(0 0, 1 1)'), NULL)").as_str(), &())
        .unwrap();
    // Prepared and text rows alike.
    let prepared: (GeometryBuf, Option<GeometryBuf>) =
        c.query_one(format!("SELECT g, p FROM {t} WHERE id = ?").as_str(), &(1,)).unwrap();
    let text: (GeometryBuf, Option<GeometryBuf>) =
        c.query_one(format!("SELECT g, p FROM {t} WHERE id = 1").as_str(), &()).unwrap();
    for (g, p) in [prepared, text] {
        assert_eq!(g, point);
        assert_eq!(p.unwrap().as_ref().point(), Some((1.5, -2.25)));
    }
    let x: f64 = c.query_scalar(format!("SELECT ST_X(g) FROM {t} WHERE id = 1").as_str(), &()).unwrap();
    assert_eq!(x, 1.5);
    let mut rows = c.query(format!("SELECT g FROM {t} WHERE id = 2").as_str(), &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    let g: Geometry<'_> = row.get(0).unwrap();
    assert_eq!(g.srid, 0);
    assert_eq!(g.point(), None);
    assert_eq!(g.wkb.len(), 1 + 4 + 4 + 4 * 8);
    drop(rows);
    let wkt: String = c.query_scalar("SELECT ST_AsText(?)", &(Geometry { srid: 0, wkb: &point.wkb },)).unwrap();
    assert_eq!(wkt.replace(' ', ""), "POINT(1.5-2.25)");
}

#[test]
fn vectors() {
    let mut c = conn!();
    let version: String = c.query_scalar("SELECT VERSION()", &()).unwrap();
    let mariadb = version.contains("MariaDB");
    let ok = if mariadb {
        c.execute("DROP TABLE IF EXISTS dbio_vec", &()).is_ok()
            && c.execute("CREATE TABLE dbio_vec (id INT, v VECTOR(3) NOT NULL)", &()).is_ok()
    } else {
        c.execute("DROP TABLE IF EXISTS dbio_vec", &()).is_ok()
            && c.execute("CREATE TABLE dbio_vec (id INT, v VECTOR(3))", &()).is_ok()
    };
    if !ok {
        eprintln!("{version} has no VECTOR type; skipping");
        return;
    }
    c.execute("INSERT INTO dbio_vec VALUES (?, ?)", &(1, Vector([1.0f32, -0.5, 3.25]))).unwrap();
    let v: Vector = c.query_scalar("SELECT v FROM dbio_vec WHERE id = ?", &(1,)).unwrap();
    assert_eq!(v.0, [1.0, -0.5, 3.25]);
    let v: Vector = c.query_scalar("SELECT v FROM dbio_vec WHERE id = 1", &()).unwrap();
    assert_eq!(v.0, [1.0, -0.5, 3.25]);
    let mut rows = c.query("SELECT v FROM dbio_vec", &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    let r: VectorRef<'_> = row.get(0).unwrap();
    assert_eq!((r.len(), r.get(2)), (3, Some(3.25)));
    drop(rows);
    c.execute("DROP TABLE dbio_vec", &()).unwrap();
}

#[test]
fn connection_attributes() {
    let Some(u) = url() else { return };
    let mut cfg: Config =
        format!("{u}{}connection-attributes=program_name:dbio-test", if u.contains('?') { "&" } else { "?" })
            .parse()
            .unwrap();
    cfg.connection_attribute("team", "drivers");
    let mut c = Conn::connect_config(&cfg).unwrap();
    // performance_schema may be off; then there is nothing to read back.
    let q = "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs \
             WHERE PROCESSLIST_ID = CONNECTION_ID() AND ATTR_NAME = ?";
    match c.query_opt::<(String,), _, _>(q, &("_client_name",)) {
        Ok(Some((name,))) => {
            assert_eq!(name, "dbio");
            let (p,): (String,) = c.query_one(q, &("program_name",)).unwrap();
            assert_eq!(p, "dbio-test");
            let (t,): (String,) = c.query_one(q, &("team",)).unwrap();
            assert_eq!(t, "drivers");
        }
        other => eprintln!("no connection attributes to read ({other:?}); skipping the check"),
    }
}

#[test]
fn load_data_local() {
    let mut c = conn!();
    let t = table(&mut c, "id INT, name VARCHAR(20)");
    let local: i64 = c.query_scalar("SELECT @@GLOBAL.local_infile", &()).unwrap();
    if local == 0 {
        eprintln!("local_infile is off; skipping");
        return;
    }
    let mut data = String::new();
    for i in 0..100_000 {
        data.push_str(&format!("{i}\tname {i}\n"));
    }
    let sql = format!("LOAD DATA LOCAL INFILE 'whatever.tsv' INTO TABLE {t}");
    let n = c.load_data_local(&sql, &mut data.as_bytes()).unwrap();
    assert_eq!(n, 100_000);
    let (count, last): (i64, String) =
        c.query_one(format!("SELECT COUNT(*), MAX(name) FROM {t}").as_str(), &()).unwrap();
    assert_eq!((count, last.as_str()), (100_000, "name 99999"));
    // A reader that fails ends the file early; the error comes back and the
    // connection goes on.
    struct Broken(usize);
    impl std::io::Read for Broken {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.0 == 0 {
                return Err(std::io::Error::other("disk on fire"));
            }
            self.0 -= 1;
            let line = b"7\tseven\n";
            buf[..line.len()].copy_from_slice(line);
            Ok(line.len())
        }
    }
    assert!(matches!(c.load_data_local(&sql, &mut Broken(3)), Err(Error::Io(_))));
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 1", &()).unwrap(), 1);
    // Not a LOAD DATA LOCAL statement.
    assert!(c.load_data_local("DO 1", &mut "".as_bytes()).is_err());
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 2", &()).unwrap(), 2);
    // An ordinary query on which the server asks for a file is refused.
    let e = c.execute(sql.as_str(), &()).unwrap_err();
    eprintln!("LOAD DATA LOCAL outside load_data_local: {e}");
}

/// MariaDB's ed25519 and parsec plugins, where DBIO_MARIADB_PLUGINS is set
/// and the users exist (see the CI workflow).
#[test]
fn mariadb_ed25519_and_parsec() {
    let Some(u) = url() else { return };
    if std::env::var("DBIO_MARIADB_PLUGINS").is_err() {
        eprintln!("DBIO_MARIADB_PLUGINS not set; skipping");
        return;
    }
    let version: String = Conn::connect(&u).unwrap().query_scalar("SELECT VERSION()", &()).unwrap();
    if !version.contains("MariaDB") {
        eprintln!("{version} is not MariaDB; skipping");
        return;
    }
    for (user, password) in [("dbio_ed", "sécret ed"), ("dbio_parsec", "pässec")] {
        for _ in 0..3 {
            let mut cfg: Config = u.parse().unwrap();
            cfg.user(user).password(password);
            let mut c = Conn::connect_config(&cfg).unwrap_or_else(|e| panic!("{user}: {e}"));
            let who: String = c.query_scalar("SELECT CURRENT_USER()", &()).unwrap();
            assert!(who.starts_with(user), "{who}");
        }
        let mut cfg: Config = u.parse().unwrap();
        cfg.user(user).password("wrong");
        assert!(Conn::connect_config(&cfg).is_err(), "{user}");
    }
}

#[test]
fn compressed_protocol() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.compress(true);
    compressed(&cfg, "zlib");
}

#[test]
fn compressed_protocol_zstd() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.compression(Some(dbio_mysql::Compression::Zstd(5)));
    let c = Conn::connect_config(&cfg).unwrap();
    // MariaDB has zlib only, which it gets instead.
    let want = if c.server_version().contains("MariaDB") { "zlib" } else { "zstd" };
    drop(c);
    compressed(&cfg, want);
    // From a URL, too.
    let sep = if u.contains('?') { '&' } else { '?' };
    let c: Config = format!("{u}{sep}compression-algorithms=lz4,zstd&zstd-compression-level=7").parse().unwrap();
    compressed(&c, want);
}

fn compressed(cfg: &Config, algorithm: &str) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let (_, on): (String, String) = c.query_one("SHOW SESSION STATUS LIKE 'Compression'", &()).unwrap();
    assert_eq!(on, "ON");
    if !c.server_version().contains("MariaDB") {
        let (_, alg): (String, String) = c.query_one("SHOW SESSION STATUS LIKE 'Compression_algorithm'", &()).unwrap();
        assert_eq!(alg, algorithm);
    }
    for i in 0..50i64 {
        assert_eq!(c.query_scalar::<i64, _, _>("SELECT ? + 1", &(i,)).unwrap(), i + 1);
    }
    // Rows the server compresses, read in many frames.
    let _ = c.execute("SET SESSION cte_max_recursion_depth = 30000", &());
    let _ = c.execute("SET SESSION max_recursive_iterations = 30000", &());
    let mut n = 0i64;
    c.for_each(
        "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 20000) SELECT n, REPEAT('x', 200) FROM s",
        &(),
        |r| {
            n += r.get::<i64, _>(0)?;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(n, 20000 * 20001 / 2);
    // Values larger than a frame, both ways.
    let max: i64 = c.query_scalar("SELECT @@max_allowed_packet", &()).unwrap();
    if max > 40 << 20 {
        let big: Vec<u8> = (0..20 << 20).map(|i: u32| (i % 251) as u8).collect();
        let back: Vec<u8> = c.query_scalar("SELECT ?", &(&big[..],)).unwrap();
        assert!(back == big);
    }
    let t = table(&mut c, "id INT, name VARCHAR(20)");
    let mut data = String::new();
    for i in 0..10_000 {
        data.push_str(&format!("{i}\tname {i}\n"));
    }
    let local: i64 = c.query_scalar("SELECT @@GLOBAL.local_infile", &()).unwrap();
    if local == 1 {
        let sql = format!("LOAD DATA LOCAL INFILE 'x' INTO TABLE {t}");
        assert_eq!(c.load_data_local(&sql, &mut data.as_bytes()).unwrap(), 10_000);
    }
    let mut tx = c.transaction().unwrap();
    tx.execute(format!("INSERT INTO {t} VALUES (?, ?)").as_str(), &(-1, "tx")).unwrap();
    tx.commit().unwrap();
    let k: i64 = c.query_scalar(format!("SELECT COUNT(*) FROM {t} WHERE id = -1").as_str(), &()).unwrap();
    assert_eq!(k, 1);
    let mut b = c.batch();
    for i in 0..1000 {
        b.add(format!("INSERT INTO {t} VALUES (?, 'b')").as_str(), &(i,));
    }
    b.send().unwrap().finish().unwrap();
    c.ping().unwrap();
}

#[test]
fn long_data_streams_a_parameter() {
    use dbio_mysql::LongData;
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY, b LONGBLOB");
    let st = c.prepare(&format!("INSERT INTO {t} VALUES (?, ?)")).unwrap();
    // 3 MiB in pieces of 700 KiB: more than one flush, never held whole
    // in one buffer.
    let piece: Vec<u8> = (0..700 * 1024).map(|i| (i % 251) as u8).collect();
    for _ in 0..4 {
        c.send_long_data(st, 1, &piece).unwrap();
    }
    c.send_long_data(st, 1, &piece[..100]).unwrap();
    assert_eq!(c.execute(&st, &(1, LongData)).unwrap(), 1);
    // The next execute starts the value afresh.
    c.send_long_data(st, 1, b"small").unwrap();
    c.execute(&st, &(2, LongData)).unwrap();
    let (n, sum): (i64, i64) = c.query_one(&format!("SELECT LENGTH(b), CRC32(b) FROM {t} WHERE id = 1"), &()).unwrap();
    let mut whole = Vec::new();
    for _ in 0..4 {
        whole.extend_from_slice(&piece);
    }
    whole.extend_from_slice(&piece[..100]);
    assert_eq!(n as usize, whole.len());
    let crc: i64 = c.query_scalar("SELECT CRC32(?)", &(&whole[..],)).unwrap();
    assert_eq!(sum, crc);
    let small: Vec<u8> = c.query_scalar(&format!("SELECT b FROM {t} WHERE id = 2"), &()).unwrap();
    assert_eq!(small, b"small");
    // A parameter the statement does not have is refused.
    assert!(c.send_long_data(st, 2, b"x").is_err());
    c.close_statement(st).unwrap();
    c.execute(format!("DROP TABLE {t}").as_str(), &()).unwrap();
}

#[test]
fn cursor_fetches_in_batches_between_other_statements() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY, name VARCHAR(20)");
    c.execute(
        format!(
            "INSERT INTO {t} WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 25) \
             SELECT n, CONCAT('n', n) FROM s"
        )
        .as_str(),
        &(),
    )
    .unwrap();
    let st = c.prepare(&format!("SELECT id, name FROM {t} WHERE id > ? ORDER BY id")).unwrap();
    c.open_cursor(st, &(0,)).unwrap();
    let mut seen = Vec::new();
    loop {
        let mut rows = c.fetch(st, 10).unwrap();
        let mut n = 0;
        while let Some(r) = rows.next().unwrap() {
            let id: i32 = r.get(0).unwrap();
            let name: &str = r.get(1).unwrap();
            assert_eq!(name, format!("n{id}"));
            seen.push(id);
            n += 1;
        }
        drop(rows);
        if n == 0 {
            break;
        }
        assert!(n <= 10);
        // Other statements run while the cursor stays open.
        let one: i64 = c.query_scalar("SELECT 1", &()).unwrap();
        assert_eq!(one, 1);
    }
    assert_eq!(seen, (1..=25).collect::<Vec<_>>());
    // Fetching past the end gives nothing; a new open starts again.
    assert!(c.fetch(st, 10).unwrap().next().unwrap().is_none());
    c.open_cursor(st, &(20,)).unwrap();
    let mut rows = c.fetch(st, 100).unwrap();
    let mut k = 0;
    while rows.next().unwrap().is_some() {
        k += 1;
    }
    drop(rows);
    assert_eq!(k, 5);
    // A statement with no rows cannot open one.
    let upd = c.prepare(&format!("UPDATE {t} SET name = name WHERE id = ?")).unwrap();
    assert!(c.open_cursor(upd, &(1,)).is_err());
    c.ping().unwrap();
    c.close_statement(st).unwrap();
    c.close_statement(upd).unwrap();
    c.execute(format!("DROP TABLE {t}").as_str(), &()).unwrap();
}

/// MySQL's optional result metadata: an execution whose columns are known
/// leaves them out, and every mix of text queries, prepares, executions,
/// batches, cursors and parameter types still reads right.
#[test]
fn optional_metadata() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.optional_metadata(true);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let t = table(&mut c, "id INT PRIMARY KEY, name VARCHAR(20), score DOUBLE");
    for i in 0..10i32 {
        c.execute(format!("INSERT INTO {t} VALUES (?, ?, ?)").as_str(), &(i, format!("n{i}"), i as f64 / 2.0)).unwrap();
    }
    let mysql = !c.server_version().contains("MariaDB");
    // The session variable the driver switches, read as an execution sees it.
    let var = "SELECT @@session.resultset_metadata, ?";
    let q = format!("SELECT name, score FROM {t} WHERE id = ?");
    for round in 0..3 {
        let (name, score): (String, f64) = c.query_one(q.as_str(), &(3i32,)).unwrap();
        assert_eq!((name.as_str(), score), ("n3", 1.5));
        // A text query in between takes the columns again.
        let n: i64 = c.query_scalar(format!("SELECT COUNT(*) FROM {t}").as_str(), &()).unwrap();
        assert_eq!(n, 10);
        if mysql {
            let (v, _): (String, i32) = c.query_one(var, &(1i32,)).unwrap();
            assert_eq!(v, if round == 0 { "FULL" } else { "NONE" }, "round {round}");
        }
    }
    // `SELECT ?` is typed by what its first execution binds, not by the
    // prepare: the columns are read from that execution.
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT ?", &(7i64,)).unwrap(), 7);
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT ?", &(8i64,)).unwrap(), 8);
    assert_eq!(c.query_scalar::<String, _, _>("SELECT CONCAT(?, '')", &("x",)).unwrap(), "x");
    assert_eq!(c.query_scalar::<String, _, _>("SELECT CONCAT(?, '')", &("z",)).unwrap(), "z");
    assert_eq!(c.query_scalar::<f64, _, _>("SELECT ? + 0.0e0", &(0.5f64,)).unwrap(), 0.5);
    // A batch mixing all three kinds, twice.
    for _ in 0..2 {
        let mut b = c.batch();
        b.add(q.as_str(), &(4i32,));
        b.add(format!("SELECT COUNT(*) FROM {t}").as_str(), &());
        b.add("SELECT CONCAT(?, '')", &("y",));
        b.add(q.as_str(), &(5i32,));
        let mut r = b.send().unwrap();
        assert_eq!(r.query_one::<(String, f64)>().unwrap(), ("n4".into(), 2.0));
        assert_eq!(r.query_scalar::<i64>().unwrap(), 10);
        assert_eq!(r.query_scalar::<String>().unwrap(), "y");
        assert_eq!(r.query_one::<(String, f64)>().unwrap(), ("n5".into(), 2.5));
    }
    // A batch dropped unread leaves the connection in step.
    {
        let mut b = c.batch();
        b.add(q.as_str(), &(6i32,));
        b.add(format!("SELECT COUNT(*) FROM {t}").as_str(), &());
        b.add(q.as_str(), &(7i32,));
        let _r = b.send().unwrap();
    }
    assert_eq!(c.query_one::<(String, f64), _, _>(q.as_str(), &(8i32,)).unwrap(), ("n8".into(), 4.0));
    // A transaction's BEGIN rides with the switch.
    let mut tx = c.transaction().unwrap();
    assert_eq!(tx.query_one::<(String, f64), _, _>(q.as_str(), &(1i32,)).unwrap(), ("n1".into(), 0.5));
    tx.commit().unwrap();
    // After a reset, the session's variable is the server's default again.
    c.reset().unwrap();
    assert_eq!(c.query_one::<(String, f64), _, _>(q.as_str(), &(2i32,)).unwrap(), ("n2".into(), 1.0));
    assert_eq!(c.query_one::<(String, f64), _, _>(q.as_str(), &(2i32,)).unwrap(), ("n2".into(), 1.0));
    // After DDL that changes the columns, a cleared cache reads them again.
    c.execute(format!("ALTER TABLE {t} MODIFY score VARCHAR(10)").as_str(), &()).unwrap();
    c.clear_statement_cache().unwrap();
    assert_eq!(c.query_one::<(String, String), _, _>(q.as_str(), &(2i32,)).unwrap(), ("n2".into(), "1".into()));
    c.execute(format!("DROP TABLE {t}").as_str(), &()).unwrap();
}
