//! A fake CockroachDB node for the changefeed tests: it answers the
//! queries a changefeed stream makes before it starts the feed, then plays
//! a script of feed rows. Each connection takes the next script.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What the fake does once the feed has started.
#[derive(Clone, Debug)]
pub enum Step {
    /// Feed rows: table (`None` for a resolved timestamp), key, value.
    Rows(Vec<(Option<String>, String, String)>),
    /// The same bytes many times, written as fast as the client reads.
    Repeat(Vec<u8>, usize),
    Sleep(Duration),
    /// An ErrorResponse, then ReadyForQuery.
    Error(&'static str),
    /// Closes the socket.
    Close,
    /// Raw bytes.
    Raw(Vec<u8>),
}

pub fn change(table: &str, key: &str, value: &str) -> (Option<String>, String, String) {
    (Some(table.into()), key.into(), value.into())
}

pub fn resolved(at: &str) -> (Option<String>, String, String) {
    (None, String::new(), format!(r#"{{"resolved":"{at}"}}"#))
}

pub fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    m.extend_from_slice(body);
    m
}

pub fn data_row(cols: &[Option<&[u8]>]) -> Vec<u8> {
    let mut b = (cols.len() as i16).to_be_bytes().to_vec();
    for c in cols {
        match c {
            Some(v) => {
                b.extend_from_slice(&(v.len() as i32).to_be_bytes());
                b.extend_from_slice(v);
            }
            None => b.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    msg(b'D', &b)
}

pub fn feed_row(t: Option<&str>, k: &str, v: &str) -> Vec<u8> {
    data_row(&[t.map(str::as_bytes), (!k.is_empty()).then_some(k.as_bytes()), Some(v.as_bytes())])
}

fn row_description(cols: &[(&str, u32)]) -> Vec<u8> {
    let mut b = (cols.len() as i16).to_be_bytes().to_vec();
    for (name, oid) in cols {
        b.extend_from_slice(name.as_bytes());
        b.push(0);
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&oid.to_be_bytes());
        b.extend_from_slice(&(-1i16).to_be_bytes());
        b.extend_from_slice(&(-1i32).to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes());
    }
    msg(b'T', &b)
}

fn login() -> Vec<u8> {
    let mut v = msg(b'R', &0i32.to_be_bytes());
    v.extend(msg(b'S', b"server_version\x0013.0.0\x00"));
    v.extend(msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    v.extend(msg(b'Z', b"I"));
    v
}

const TEXT: u32 = 25;
const BYTES: u32 = 17;

/// The columns and rows of each query the stream makes.
fn answer(sql: &str, families: bool) -> (Vec<(&'static str, u32)>, Vec<Vec<&'static str>>) {
    if sql.contains("REGCLASS") {
        (vec![("db", TEXT), ("schema", TEXT), ("name", TEXT)], vec![vec!["db", "public", "t"]])
    } else if sql.contains("key_column_usage") {
        (vec![("column_name", TEXT)], vec![vec!["id"]])
    } else if sql.contains("SHOW CREATE TABLE") {
        let create = if families {
            "CREATE TABLE public.t (\n\tid INT8 NOT NULL,\n\ta INT8,\n\tb STRING,\n\tFAMILY \"primary\" (id, a),\n\tFAMILY f2 (b)\n)"
        } else {
            "CREATE TABLE public.t (\n\tid INT8 NOT NULL,\n\tv STRING\n)"
        };
        (vec![("create_statement", TEXT)], vec![vec![create]])
    } else if sql.contains("cluster_logical_timestamp") {
        (vec![("ts", TEXT)], vec![vec!["5.0000000000"]])
    } else {
        (vec![], vec![])
    }
}

/// The fake: its port, and the `CREATE CHANGEFEED` statements it was sent.
pub struct Fake {
    pub port: u16,
    pub feeds: Arc<Mutex<Vec<String>>>,
    pub handle: std::thread::JoinHandle<()>,
}

/// Serves one connection per script, in order.
pub fn serve(scripts: Vec<Vec<Step>>, families: bool) -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let feeds = Arc::new(Mutex::new(Vec::new()));
    let f = feeds.clone();
    let handle = std::thread::spawn(move || {
        for script in scripts {
            let Ok((s, _)) = l.accept() else { return };
            one(s, script, families, &f);
        }
    });
    Fake { port, feeds, handle }
}

fn read_exact(s: &mut TcpStream, n: usize) -> Option<Vec<u8>> {
    let mut b = vec![0; n];
    s.read_exact(&mut b).ok()?;
    Some(b)
}

fn one(mut s: TcpStream, script: Vec<Step>, families: bool, feeds: &Mutex<Vec<String>>) {
    let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = s.set_nodelay(true);
    let Some(len) = read_exact(&mut s, 4) else { return };
    let len = i32::from_be_bytes(len.try_into().unwrap()) as usize;
    if read_exact(&mut s, len - 4).is_none() {
        return;
    }
    if s.write_all(&login()).is_err() {
        return;
    }
    let mut stmts: std::collections::HashMap<String, String> = Default::default();
    let mut bound = String::new();
    let mut out = Vec::new();
    loop {
        let Some(head) = read_exact(&mut s, 5) else { return };
        let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
        let Some(body) = read_exact(&mut s, len - 4) else { return };
        match head[0] {
            b'P' => {
                let name_end = body.iter().position(|&b| b == 0).unwrap();
                let name = String::from_utf8_lossy(&body[..name_end]).into_owned();
                let rest = &body[name_end + 1..];
                let sql = String::from_utf8_lossy(&rest[..rest.iter().position(|&b| b == 0).unwrap()]).into_owned();
                stmts.insert(name, sql);
                out.extend(msg(b'1', &[]));
            }
            b'D' => {
                let name = String::from_utf8_lossy(&body[1..body.len() - 1]).into_owned();
                let sql = stmts.get(&name).cloned().unwrap_or_default();
                let n = (1..10).filter(|i| sql.contains(&format!("${i}"))).count() as i16;
                let mut p = n.to_be_bytes().to_vec();
                for _ in 0..n {
                    p.extend_from_slice(&TEXT.to_be_bytes());
                }
                out.extend(msg(b't', &p));
                if sql.starts_with("CREATE CHANGEFEED") {
                    out.extend(row_description(&[("table", TEXT), ("key", BYTES), ("value", BYTES)]));
                } else {
                    let (cols, _) = answer(&sql, families);
                    out.extend(if cols.is_empty() { msg(b'n', &[]) } else { row_description(&cols) });
                }
            }
            b'B' => {
                let portal_end = body.iter().position(|&b| b == 0).unwrap();
                let rest = &body[portal_end + 1..];
                bound = String::from_utf8_lossy(&rest[..rest.iter().position(|&b| b == 0).unwrap()]).into_owned();
                out.extend(msg(b'2', &[]));
            }
            b'E' => {
                let sql = stmts.get(&bound).cloned().unwrap_or_default();
                if sql.starts_with("CREATE CHANGEFEED") {
                    feeds.lock().unwrap().push(sql);
                    // The rest of this request (Sync) is read on the way.
                    let _ = read_exact(&mut s, 5);
                    if s.write_all(&out).is_err() {
                        return;
                    }
                    play(&mut s, script);
                    return;
                }
                let (_, rows) = answer(&sql, families);
                for r in &rows {
                    let cols: Vec<Option<&[u8]>> = r.iter().map(|c| Some(c.as_bytes())).collect();
                    out.extend(data_row(&cols));
                }
                out.extend(msg(b'C', format!("SELECT {}\0", rows.len()).as_bytes()));
            }
            b'S' => {
                out.extend(msg(b'Z', b"I"));
                if s.write_all(&out).is_err() {
                    return;
                }
                out.clear();
            }
            b'C' => out.extend(msg(b'3', &[])),
            b'H' => {
                let _ = s.write_all(&out);
                out.clear();
            }
            b'X' => return,
            _ => return,
        }
    }
}

fn play(s: &mut TcpStream, script: Vec<Step>) {
    for step in script {
        let r = match step {
            Step::Rows(rows) => {
                let mut b = Vec::new();
                for (t, k, v) in &rows {
                    b.extend(feed_row(t.as_deref(), k, v));
                }
                s.write_all(&b)
            }
            Step::Repeat(bytes, n) => (0..n).try_for_each(|_| s.write_all(&bytes)),
            Step::Sleep(d) => {
                std::thread::sleep(d);
                Ok(())
            }
            Step::Error(m) => {
                let mut b = msg(b'E', format!("SERROR\0C40001\0M{m}\0\0").as_bytes());
                b.extend(msg(b'Z', b"I"));
                s.write_all(&b)
            }
            Step::Close => return,
            Step::Raw(b) => s.write_all(&b),
        };
        if r.is_err() {
            return;
        }
    }
    // Hold the socket until the client closes it.
    let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
    let mut b = [0u8; 256];
    while matches!(s.read(&mut b), Ok(n) if n > 0) {}
}

pub fn url(port: u16) -> String {
    format!("postgres://root@127.0.0.1:{port}/db?sslmode=disable")
}
