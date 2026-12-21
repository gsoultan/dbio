//! Base backups (`BASE_BACKUP`). The live tests need DATABASE_URL and a
//! user that may replicate, with a `replication` line in pg_hba.conf, and
//! are skipped otherwise; the fake-server tests need nothing.

use dbio_postgres::replication::Lsn;
use dbio_postgres::{BackupEvent, BaseBackupOptions, Config, Conn, SslMode};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty())
}

fn physical(u: &str) -> Option<Conn> {
    let mut cfg: Config = u.parse().unwrap();
    cfg.physical_replication(true);
    match Conn::connect_config(&cfg) {
        Ok(c) => Some(c),
        Err(e) => {
            eprintln!("no physical replication connection ({e}); skipping");
            None
        }
    }
}

/// What a whole backup held: archive names and sizes, the manifest, and
/// the progress last reported.
#[derive(Default, Debug)]
struct Taken {
    archives: Vec<(String, String, Vec<u8>)>,
    manifest: Vec<u8>,
    progress: Option<u64>,
}

fn take(b: &mut dbio_postgres::BaseBackup<'_>) -> Taken {
    let mut t = Taken::default();
    let mut in_manifest = false;
    while let Some(ev) = b.next().unwrap() {
        match ev {
            BackupEvent::Archive { name, tablespace } => {
                in_manifest = false;
                t.archives.push((name.into(), tablespace.into(), Vec::new()));
            }
            BackupEvent::Manifest => in_manifest = true,
            BackupEvent::Data(d) if in_manifest => t.manifest.extend_from_slice(d),
            BackupEvent::Data(d) => t.archives.last_mut().unwrap().2.extend_from_slice(d),
            BackupEvent::Progress(n) => t.progress = Some(n),
        }
    }
    t
}

/// The names of the files in a tar archive.
fn tar_names(tar: &[u8]) -> Vec<String> {
    let mut names = Vec::new();
    let mut at = 0;
    while at + 512 <= tar.len() {
        let h = &tar[at..at + 512];
        if h.iter().all(|&b| b == 0) {
            break;
        }
        let name = String::from_utf8_lossy(&h[..100]).trim_end_matches('\0').to_string();
        let size = usize::from_str_radix(String::from_utf8_lossy(&h[124..135]).trim_matches(['\0', ' ']), 8).unwrap();
        names.push(name);
        at += 512 + size.div_ceil(512) * 512;
    }
    names
}

#[test]
fn takes_a_base_backup() {
    let Some(u) = url() else { return };
    let Some(mut c) = physical(&u) else { return };
    let sys = c.identify_system().unwrap();
    let mut o = BaseBackupOptions::new("dbio test");
    o.progress(true).fast_checkpoint(true).wal(true).manifest(true).manifest_checksums("SHA256");
    let mut b = c.base_backup(&o).unwrap();
    assert!(b.start() >= Lsn(1));
    assert_eq!(b.timeline(), sys.timeline);
    assert!(b.tablespaces().iter().any(|t| t.oid.is_none()), "{:?}", b.tablespaces());
    assert!(b.tablespaces().iter().all(|t| t.size_kb.is_some()));
    let t = take(&mut b);
    let (end, tli) = b.end().expect("end position");
    assert!(end >= b.start());
    assert_eq!(tli, sys.timeline);
    assert!(b.is_done());
    assert!(b.next().unwrap().is_none(), "the end stays the end");
    drop(b);

    let (name, ts, data) = t.archives.iter().find(|a| a.0 == "base.tar").expect("base.tar");
    assert_eq!(ts, "");
    assert!(name.ends_with(".tar"));
    let files = tar_names(data);
    assert!(files.iter().any(|f| f == "PG_VERSION"), "{files:?}");
    assert!(files.iter().any(|f| f == "backup_label"));
    assert!(files.iter().any(|f| f.starts_with("pg_wal/0")), "WAL included");
    assert!(t.manifest.starts_with(b"{"), "manifest is JSON");
    assert!(String::from_utf8_lossy(&t.manifest).contains("SHA256"));
    assert!(t.progress.unwrap_or(0) > 0);

    // The connection is usable again for the next command.
    assert_eq!(c.identify_system().unwrap().system_id, sys.system_id);
}

#[test]
fn compressed_backup_and_no_manifest() {
    let Some(u) = url() else { return };
    let Some(mut c) = physical(&u) else { return };
    let major: u32 = c.parameter("server_version").and_then(|v| v.split('.').next()?.parse().ok()).unwrap_or(0);
    if major < 15 {
        return;
    }
    let mut o = BaseBackupOptions::new("dbio gzip");
    o.fast_checkpoint(true).manifest(false).compression("gzip", Some("level=1"));
    let mut b = c.base_backup(&o).unwrap();
    let t = take(&mut b);
    assert!(t.manifest.is_empty());
    let (name, _, data) = &t.archives[0];
    assert!(name.ends_with(".tar.gz"), "{name}");
    assert_eq!(&data[..2], &[0x1f, 0x8b], "gzip magic");
}

#[test]
fn dropped_backup_closes_the_connection() {
    let Some(u) = url() else { return };
    let Some(mut c) = physical(&u) else { return };
    let mut o = BaseBackupOptions::new("dbio drop");
    o.fast_checkpoint(true);
    let mut b = c.base_backup(&o).unwrap();
    assert!(b.next().unwrap().is_some());
    drop(b);
    assert!(c.is_closed());
    assert!(c.identify_system().is_err());
}

#[test]
fn bad_options_and_connections_are_refused() {
    let Some(u) = url() else { return };
    // A plain connection may not take a backup.
    let mut plain = Conn::connect(&u).unwrap();
    assert!(plain.base_backup(&BaseBackupOptions::new("x")).is_err());
    assert_eq!(plain.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1, "still usable");
    let Some(mut c) = physical(&u) else { return };
    assert!(c.base_backup(BaseBackupOptions::new("x").compression("no such", None)).is_err());
    assert!(c.base_backup(BaseBackupOptions::new("x").manifest_checksums("NOPE")).is_err(), "server refuses");
    assert!(c.identify_system().is_ok(), "a refusal leaves the connection usable");
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_base_backup() {
    let Some(u) = url() else { return };
    kinetio::block_on(async move {
        let mut cfg: Config = u.parse().unwrap();
        cfg.physical_replication(true);
        let Ok(mut c) = dbio_postgres::kinetio::Conn::connect_config(&cfg).await else { return };
        let mut o = BaseBackupOptions::new("dbio kinetio");
        o.fast_checkpoint(true);
        let mut b = c.base_backup(&o).await.unwrap();
        let mut bytes = 0usize;
        let mut archives = 0;
        while let Some(ev) = b.next().await.unwrap() {
            match ev {
                BackupEvent::Archive { .. } => archives += 1,
                BackupEvent::Data(d) => bytes += d.len(),
                _ => {}
            }
        }
        assert!(b.end().is_some());
        assert!(archives >= 1);
        assert!(bytes > 1 << 20);
        drop(b);
        assert!(c.identify_system().await.is_ok());

        // A future dropped part way leaves the connection closed.
        let mut b = c.base_backup(&o).await.unwrap();
        let _ = b.next().await.unwrap();
        drop(b);
        assert!(c.is_closed());
    });
}

// ---- a fake server -------------------------------------------------------------

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn login(version: &str) -> Vec<u8> {
    let mut v = msg(b'R', &0i32.to_be_bytes());
    v.extend(msg(b'S', format!("server_version\0{version}\0").as_bytes()));
    v.extend(msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    v.extend(msg(b'Z', b"I"));
    v
}

fn row(cols: &[Option<&str>]) -> Vec<u8> {
    let mut b = (cols.len() as i16).to_be_bytes().to_vec();
    for c in cols {
        match c {
            Some(s) => {
                b.extend_from_slice(&(s.len() as i32).to_be_bytes());
                b.extend_from_slice(s.as_bytes());
            }
            None => b.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    msg(b'D', &b)
}

fn position(lsn: &str) -> Vec<u8> {
    let mut v = msg(b'T', b"\0\x02");
    v.extend(row(&[Some(lsn), Some("1")]));
    v.extend(msg(b'C', b"SELECT\0"));
    v
}

fn header() -> Vec<u8> {
    let mut v = position("0/2000028");
    v.extend(msg(b'T', b"\0\x03"));
    v.extend(row(&[Some("16400"), Some("/ts/one"), Some("8")]));
    v.extend(row(&[None, None, Some("30000")]));
    v.extend(msg(b'C', b"SELECT\0"));
    v
}

/// PostgreSQL 15's framing: one CopyOut with typed CopyData.
fn framed() -> Vec<u8> {
    let mut v = header();
    v.extend(msg(b'H', &[0, 0, 0]));
    v.extend(msg(b'd', b"n16400.tar\0/ts/one\0"));
    v.extend(msg(b'd', b"dAAAA"));
    v.extend(msg(b'd', &[b'p', 0, 0, 0, 0, 0, 0, 0, 4]));
    v.extend(msg(b'd', b"nbase.tar\0\0"));
    v.extend(msg(b'd', b"dBB"));
    v.extend(msg(b'd', b"dB"));
    v.extend(msg(b'd', b"m"));
    v.extend(msg(b'd', b"d{}"));
    v.extend(msg(b'c', b""));
    v.extend(position("0/2000100"));
    v.extend(msg(b'C', b"BASE_BACKUP\0"));
    v.extend(msg(b'Z', b"I"));
    v
}

/// The older framing: one CopyOut per tablespace, then the manifest's.
fn unframed() -> Vec<u8> {
    let mut v = header();
    for data in [&b"AAAA"[..], b"BBB", b"{}"] {
        v.extend(msg(b'H', &[0, 0, 0]));
        v.extend(msg(b'd', data));
        v.extend(msg(b'c', b""));
    }
    v.extend(position("0/2000100"));
    v.extend(msg(b'Z', b"I"));
    v
}

/// Serves one connection: the login, then `after` once the client's
/// BASE_BACKUP arrives, then holds the socket open without a word.
fn fake_server(version: &'static str, after: Vec<u8>) -> (u16, std::thread::JoinHandle<()>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let h = std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf);
        let _ = s.write_all(&login(version));
        let _ = s.read(&mut buf);
        let _ = s.write_all(&after);
        let end = Instant::now() + Duration::from_secs(3);
        while Instant::now() < end {
            if matches!(s.read(&mut buf), Ok(0) | Err(_)) {
                break;
            }
        }
    });
    (port, h)
}

fn fake_conn(port: u16) -> Conn {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).user("u").ssl_mode(SslMode::Disable).physical_replication(true);
    Conn::connect_config(&cfg).unwrap()
}

fn fake_opts() -> BaseBackupOptions {
    let mut o = BaseBackupOptions::new("x");
    o.timeout(Duration::from_millis(300)).manifest(true);
    o
}

fn expected(progress: bool) -> Taken {
    Taken {
        archives: vec![
            ("16400.tar".into(), "/ts/one".into(), b"AAAA".to_vec()),
            ("base.tar".into(), "".into(), b"BBB".to_vec()),
        ],
        manifest: b"{}".to_vec(),
        progress: progress.then_some(4),
    }
}

#[test]
fn reads_both_framings() {
    for (version, bytes, progress) in [("16.2", framed(), true), ("14.11", unframed(), false)] {
        let (port, h) = fake_server(version, bytes);
        let mut c = fake_conn(port);
        let mut b = c.base_backup(&fake_opts()).unwrap();
        assert_eq!(b.start(), "0/2000028".parse().unwrap());
        assert_eq!(b.tablespaces().len(), 2);
        assert_eq!(b.tablespaces()[0].oid, Some(16400));
        assert_eq!(b.tablespaces()[0].location.as_deref(), Some("/ts/one"));
        assert_eq!(b.tablespaces()[1].size_kb, Some(30000));
        let t = take(&mut b);
        let want = expected(progress);
        assert_eq!(t.archives, want.archives, "{version}");
        assert_eq!(t.manifest, want.manifest);
        assert_eq!(t.progress, want.progress);
        assert_eq!(b.end(), Some(("0/2000100".parse().unwrap(), 1)));
        drop(b);
        assert!(!c.is_closed());
        drop(c);
        h.join().unwrap();
    }
}

/// A server that goes silent mid-backup ends it after the timeout.
#[test]
fn silent_server_times_out() {
    let mut v = header();
    v.extend(msg(b'H', &[0, 0, 0]));
    v.extend(msg(b'd', b"nbase.tar\0\0"));
    let (port, h) = fake_server("16.0", v);
    let mut c = fake_conn(port);
    let mut b = c.base_backup(&fake_opts()).unwrap();
    assert!(matches!(b.next().unwrap(), Some(BackupEvent::Archive { .. })));
    let t0 = Instant::now();
    assert!(b.next().is_err());
    assert!(t0.elapsed() < Duration::from_secs(2));
    drop(b);
    assert!(c.is_closed());
    drop(c);
    h.join().unwrap();
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// Broken backups end in events or an error, never a panic or a hang.
#[test]
fn broken_backups_never_panic() {
    let mut rng = Rng(0x51_7cc1_b727_220a);
    for i in 0..300 {
        let (version, mut v) = if i % 2 == 0 { ("16.0", framed()) } else { ("14.0", unframed()) };
        for _ in 0..1 + rng.below(4) {
            if v.len() < 2 {
                break;
            }
            let at = 1 + rng.below(v.len() - 1);
            match rng.below(4) {
                0 => v[at] ^= 1 << rng.below(8),
                1 => v[at] = rng.next() as u8,
                2 => v.truncate(at),
                _ => {
                    let junk: Vec<u8> = (0..rng.below(16)).map(|_| rng.next() as u8).collect();
                    v.splice(at..at, junk);
                }
            }
        }
        let (port, h) = fake_server(version, v);
        let mut opts = fake_opts();
        opts.timeout(Duration::from_millis(20));
        let mut c = fake_conn(port);
        if let Ok(mut b) = c.base_backup(&opts) {
            for _ in 0..50 {
                match b.next() {
                    Ok(None) | Err(_) => break,
                    Ok(Some(_)) => {}
                }
            }
        }
        drop(c);
        h.join().unwrap();
    }
}
