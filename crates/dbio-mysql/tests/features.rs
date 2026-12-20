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
