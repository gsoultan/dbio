#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

// Mutations Cassandra 5.0 wrote for a table
//
//     CREATE TABLE t (id int, ck text, v text, n bigint, l list<int>,
//         s set<text>, m map<text, int>, PRIMARY KEY (id, ck)) WITH cdc = true
//
// for an INSERT of every column, an UPDATE of v, and a DELETE of the row.
const FIXTURES: [&str; 3] = [
    "01da242240efbb11f19084576b7ac2b4cb040000000110fd417fe604bbfff01511de480005016e0176016c016d017301640001610108000000000000002a080568656c6c6f0000020810da3a6960efbb11f19084576b7ac2b4cb04000000010810da3a696aefbb11f19084576b7ac2b4cb040000000200000108016b04000000010000010c017801",
    "01da242240efbb11f19084576b7ac2b4cb040000000110fd417fe6050f310000010176012000016100000362796501",
    "01da242240efbb11f19084576b7ac2b4cb040000000110fd417fe6051d13f01511de4800000130000161000001",
];

const TABLE_ID: [u8; 16] =
    [0xda, 0x24, 0x22, 0x40, 0xef, 0xbb, 0x11, 0xf1, 0x90, 0x84, 0x57, 0x6b, 0x7a, 0xc2, 0xb4, 0xcb];

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn mutations() -> Vec<Vec<u8>> {
    FIXTURES.iter().map(|h| unhex(h)).collect()
}

fn schema() -> Schema {
    let names = ["id", "ck", "v", "n", "l", "s", "m"];
    let types = ["int", "text", "text", "bigint", "list<int>", "set<text>", "map<text, int>"];
    let cols: Vec<LogColumn> = names.iter().zip(types).map(|(n, t)| new_column(n, t, "ks", &[]).unwrap()).collect();
    let mut by_name: Vec<u16> = (0..cols.len() as u16).collect();
    by_name.sort_unstable_by_key(|&i| cols[usize::from(i)].name.clone());
    Schema {
        tables: vec![LogTable {
            id: TABLE_ID,
            keyspace: "ks".into(),
            name: "t".into(),
            cdc: true,
            wanted: true,
            cols,
            by_name,
            partition: vec![0],
            clustering: vec![1],
        }],
    }
}

/// A fresh directory under the system's temporary one.
fn temp_dir() -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "dbio-commitlog-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// A change as plain values, to compare.
#[derive(Debug, PartialEq)]
struct Seen {
    op: Op,
    kind: LogKind,
    id: i32,
    ck: String,
    written: BTreeMap<String, String>,
    removed: Vec<String>,
}

fn seen(c: &LogChange<'_>) -> Seen {
    let mut written = BTreeMap::new();
    for (name, _, _) in c.written() {
        let v = match name {
            "v" => c.get::<String>(name).unwrap(),
            "n" => c.get::<i64>(name).unwrap().to_string(),
            "l" => format!("{:?}", c.get::<Vec<i32>>(name).unwrap()),
            "s" => format!("{:?}", c.get::<Vec<String>>(name).unwrap()),
            "m" => format!("{:?}", c.get::<BTreeMap<String, i32>>(name).unwrap()),
            other => panic!("column {other}"),
        };
        written.insert(name.to_owned(), v);
    }
    Seen {
        op: c.op(),
        kind: c.kind(),
        id: c.key("id").unwrap(),
        ck: c.key("ck").unwrap(),
        written,
        removed: c.removed().map(str::to_owned).collect(),
    }
}

/// Reads everything synced in `st`, the changes with the position of the
/// commit after them.
fn drain(st: &mut LogState, schema: &Schema) -> Vec<(Seen, CommitLogPosition)> {
    let mut out = Vec::new();
    let mut pending = Vec::new();
    for _ in 0..1000 {
        match st.step(schema).unwrap() {
            Step::Wait => return out,
            Step::Schema => panic!("the schema was asked for again"),
            Step::Ready => match st.pop(schema).unwrap() {
                LogEvent::Change(c) => {
                    assert_eq!(c.table(), Table { database: "ks", schema: "", table: "t" });
                    pending.push(seen(&c));
                }
                LogEvent::Commit(c) => out.extend(pending.drain(..).map(|s| (s, c.position()))),
            },
        }
    }
    panic!("no end");
}

fn want() -> Vec<Seen> {
    let w = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
    vec![
        Seen {
            op: Op::Insert,
            kind: LogKind::Row,
            id: 1,
            ck: "a".into(),
            written: w(&[("l", "[1, 2]"), ("m", "{\"k\": 1}"), ("n", "42"), ("s", "[\"x\"]"), ("v", "hello")]),
            removed: vec![],
        },
        Seen {
            op: Op::Update,
            kind: LogKind::Row,
            id: 1,
            ck: "a".into(),
            written: w(&[("v", "bye")]),
            removed: vec![],
        },
        Seen { op: Op::Delete, kind: LogKind::Row, id: 1, ck: "a".into(), written: BTreeMap::new(), removed: vec![] },
    ]
}

#[test]
fn decode_mutation() {
    let schema = schema();
    let mut dec = Decoded::default();
    let opts = CommitLogOptions::new(".");
    let mut st = LogState::new(&opts).unwrap();
    let mut got = Vec::new();
    for m in mutations() {
        assert!(matches!(dec.mutation(&m, &schema).unwrap(), Outcome::Done));
        assert_eq!(dec.recs.len(), 1);
        std::mem::swap(&mut st.dec, &mut dec);
        st.sect.clone_from(&m);
        st.mut_at = 0;
        st.pos = 0;
        let Some(LogEvent::Change(c)) = st.pop(&schema) else { panic!("no change") };
        let time = c.time().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs();
        // In 2026.
        assert!((1_767_225_600..1_798_761_600).contains(&time), "{time}");
        got.push(seen(&c));
        std::mem::swap(&mut st.dec, &mut dec);
    }
    assert_eq!(got, want());
    // A table the schema does not have.
    assert!(matches!(dec.mutation(&mutations()[0], &Schema::default()).unwrap(), Outcome::Unknown));
}

#[test]
fn broken_mutations() {
    let schema = schema();
    let mut dec = Decoded::default();
    for m in mutations() {
        // Every prefix, and every byte flipped: an error or changes, never a panic.
        for n in 0..m.len() {
            let _ = dec.mutation(&m[..n], &schema);
        }
        for i in 0..m.len() {
            for x in [0x01, 0x80, 0xff] {
                let mut b = m.clone();
                b[i] ^= x;
                let _ = dec.mutation(&b, &schema);
            }
        }
    }
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut b = Vec::new();
    for _ in 0..20_000 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        b.clear();
        b.push(1);
        b.extend_from_slice(&TABLE_ID);
        b.extend((0..(seed % 64)).map(|i| (seed >> (i % 56)) as u8));
        let _ = dec.mutation(&b, &schema);
    }
}

#[test]
fn column_types() {
    let udts = [UdtDef {
        keyspace: "ks".into(),
        name: "addr".into(),
        fields: vec!["street".into(), "zip".into()],
        types: vec!["text".into(), "int".into()],
    }];
    let col = |t: &str| new_column("c", t, "ks", &udts);
    // The type, the type it is the same as, complex, fixed length.
    let cases: [(&str, &str, bool, Option<usize>); 14] = [
        ("int", "int", false, Some(4)),
        ("text", "text", false, None),
        ("date", "date", false, None),
        ("timeuuid", "timeuuid", false, Some(16)),
        ("list<int>", "list<int>", true, None),
        ("frozen<list<int>>", "list<int>", false, None),
        ("map<text, frozen<list<int>>>", "map<text, list<int>>", true, None),
        ("set<frozen<addr>>", "set<frozen<addr>>", true, None),
        ("addr", "frozen<addr>", true, None),
        ("frozen<addr>", "addr", false, None),
        ("tuple<int, text>", "tuple<int,text>", false, None),
        ("vector<float, 3>", "vector<float,3>", false, Some(12)),
        ("vector<text, 2>", "vector<text, 2>", false, None),
        ("'org.apache.cassandra.db.marshal.DurationType'", "duration", false, None),
    ];
    for (ty, same, complex, fixed) in cases {
        let c = col(ty).unwrap_or_else(|e| panic!("{ty}: {e}"));
        assert_eq!(c.ty, col(same).unwrap().ty, "{ty}");
        assert_eq!((c.complex, c.fixed), (complex, fixed), "{ty}");
    }
    assert_eq!(type_id(&col("int").unwrap().ty), 0x09);
    assert_eq!(type_id(&col("duration").unwrap().ty), 0x15);
    assert_eq!(type_id(&col("addr").unwrap().ty), 0x30);
    for bad in ["", "list<", "map<int>", "nosuchtype", "vector<float, 0>", "frozen<int", "list<int>>"] {
        assert!(col(bad).is_err(), "{bad:?} parsed");
    }
    // Nesting is bounded.
    let deep = format!("{}int{}", "list<".repeat(100), ">".repeat(100));
    assert!(col(&deep).is_err());
}

fn crc_id(id: i64) -> [u32; 2] {
    [id as u32, (id as u64 >> 32) as u32]
}

fn header(id: i64, params: &[u8]) -> Vec<u8> {
    let mut b = 7u32.to_be_bytes().to_vec();
    b.extend_from_slice(&id.to_be_bytes());
    b.extend_from_slice(&(params.len() as u16).to_be_bytes());
    b.extend_from_slice(params);
    let [lo, hi] = crc_id(id);
    let crc = crc32(crc_ints(0, &[7, lo, hi, params.len() as u32]), params);
    b.extend_from_slice(&crc.to_be_bytes());
    b
}

fn section_body(muts: &[Vec<u8>]) -> Vec<u8> {
    let mut b = Vec::new();
    for m in muts {
        b.extend_from_slice(&(m.len() as u32).to_be_bytes());
        let c = crc_ints(0, &[m.len() as u32]);
        b.extend_from_slice(&c.to_be_bytes());
        b.extend_from_slice(m);
        b.extend_from_slice(&crc32(c, m).to_be_bytes());
    }
    b
}

/// A segment as Cassandra writes one uncompressed, and each section's end.
fn segment(id: i64, sections: &[&[Vec<u8>]]) -> (Vec<u8>, Vec<usize>) {
    let mut b = header(id, b"{}");
    let mut ends = Vec::new();
    for muts in sections {
        let marker = b.len();
        b.extend_from_slice(&[0; 8]);
        b.extend(section_body(muts));
        let end = b.len() as u32;
        b[marker..marker + 4].copy_from_slice(&end.to_be_bytes());
        let [lo, hi] = crc_id(id);
        b[marker + 4..marker + 8].copy_from_slice(&crc_ints(0, &[lo, hi, marker as u32]).to_be_bytes());
        ends.push(b.len());
    }
    // The zeroed tail of a preallocated segment.
    b.extend_from_slice(&[0; 64]);
    (b, ends)
}

/// A compressed segment, each section's end in the file and uncompressed.
fn compressed_segment(id: i64, class: &str, sections: &[&[Vec<u8>]]) -> (Vec<u8>, Vec<usize>, Vec<usize>) {
    let params =
        format!("{{\"compressionClass\":\"org.apache.cassandra.io.compress.{class}\",\"compressionParameters\":{{}}}}");
    let mut b = header(id, params.as_bytes());
    let mut upos = b.len();
    let (mut ends, mut uends) = (Vec::new(), Vec::new());
    for muts in sections {
        let content = section_body(muts);
        let mut body = (content.len() as u32).to_be_bytes().to_vec();
        match class {
            "LZ4Compressor" => {
                body.extend_from_slice(&(content.len() as u32).to_le_bytes());
                let mut table = vec![0u32; crate::lz4::TABLE];
                crate::lz4::encode(&mut body, &content, &mut table);
            }
            // Snappy: the length, then the bytes as literals.
            "SnappyCompressor" => {
                let mut n = content.len();
                while n >= 0x80 {
                    body.push(n as u8 | 0x80);
                    n >>= 7;
                }
                body.push(n as u8);
                for chunk in content.chunks(60) {
                    body.push(((chunk.len() - 1) as u8) << 2);
                    body.extend_from_slice(chunk);
                }
            }
            // zlib with stored blocks.
            _ => {
                body.extend_from_slice(&[0x78, 0x01]);
                let chunks: Vec<&[u8]> = content.chunks(65535).collect();
                for (i, chunk) in chunks.iter().enumerate() {
                    body.push(u8::from(i + 1 == chunks.len()));
                    let n = chunk.len() as u16;
                    body.extend_from_slice(&n.to_le_bytes());
                    body.extend_from_slice(&(!n).to_le_bytes());
                    body.extend_from_slice(chunk);
                }
                let (mut a, mut s) = (1u32, 0u32);
                for &x in &content {
                    a = (a + u32::from(x)) % 65521;
                    s = (s + a) % 65521;
                }
                body.extend_from_slice(&(s << 16 | a).to_be_bytes());
            }
        }
        let marker = b.len();
        b.extend_from_slice(&((marker + 8 + body.len()) as u32).to_be_bytes());
        let [lo, hi] = crc_id(id);
        b.extend_from_slice(&crc_ints(0, &[lo, hi, marker as u32]).to_be_bytes());
        b.extend(body);
        upos += 8 + content.len();
        ends.push(b.len());
        uends.push(upos);
    }
    (b, ends, uends)
}

fn write(dir: &Path, name: &str, b: &[u8]) {
    std::fs::write(dir.join(name), b).unwrap();
}

#[test]
fn read_sections() {
    let m = mutations();
    let (seg, ends) = segment(42, &[&m[..2], &m[2..]]);
    let dir = temp_dir();
    write(&dir, "CommitLog-7-42.log", &seg);
    // Synced only to the first section's end.
    write(&dir, "CommitLog-7-42_cdc.idx", ends[0].to_string().as_bytes());
    let schema = schema();
    let mut st = LogState::new(&CommitLogOptions::new(&dir)).unwrap();
    let got = drain(&mut st, &schema);
    assert_eq!(got.len(), 2);
    write(&dir, "CommitLog-7-42_cdc.idx", format!("{}\nCOMPLETED", ends[1]).as_bytes());
    let more = drain(&mut st, &schema);
    let all: Vec<Seen> = got
        .into_iter()
        .chain(more)
        .map(|(s, p)| {
            assert_eq!(p.segment, 42);
            s
        })
        .collect();
    assert_eq!(all, want());
    assert!(st.done);

    // A second segment is read once the first is complete.
    let (seg2, ends2) = segment(43, &[&m[..1]]);
    write(&dir, "CommitLog-7-43.log", &seg2);
    write(&dir, "CommitLog-7-43_cdc.idx", ends2[0].to_string().as_bytes());
    let got = drain(&mut st, &schema);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].1.segment, 43);

    // Resuming after a position passes over what it covers.
    let mut opts = CommitLogOptions::new(&dir);
    let first: CommitLogPosition = {
        let mut st = LogState::new(&opts).unwrap();
        drain(&mut st, &schema)[0].1
    };
    opts.after(first);
    let mut st = LogState::new(&opts).unwrap();
    let got = drain(&mut st, &schema);
    assert_eq!(got.len(), 3);
    assert_eq!(got.iter().map(|(s, _)| s.op).collect::<Vec<_>>(), [Op::Update, Op::Delete, Op::Insert]);
    assert!(got.iter().all(|(_, p)| *p > first));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn damaged_segment() {
    let m = mutations();
    let (mut seg, ends) = segment(42, &[&m[..]]);
    let h = Header::read(&seg).unwrap().unwrap();
    seg[h.size + 8 + 12] ^= 0xff;
    let dir = temp_dir();
    write(&dir, "CommitLog-7-42.log", &seg);
    write(&dir, "CommitLog-7-42_cdc.idx", ends[0].to_string().as_bytes());
    let schema = schema();
    let mut st = LogState::new(&CommitLogOptions::new(&dir)).unwrap();
    let mut failed = false;
    for _ in 0..100 {
        match st.step(&schema) {
            Err(_) => {
                failed = true;
                break;
            }
            Ok(Step::Ready) => {
                st.pop(&schema);
            }
            Ok(_) => break,
        }
    }
    assert!(failed, "a damaged mutation was read");
    assert!(Header::read(&seg[..10]).unwrap().is_none());
    let mut bad = seg.clone();
    bad[5] ^= 1;
    assert!(Header::read(&bad).is_err());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn broken_segments() {
    // Every byte of a segment flipped: an error or changes, never a panic.
    let m = mutations();
    let schema = schema();
    for class in ["", "LZ4Compressor", "SnappyCompressor", "DeflateCompressor"] {
        let (seg, end) = if class.is_empty() {
            let (s, e) = segment(9, &[&m[..]]);
            (s, e[0])
        } else {
            let (s, _, u) = compressed_segment(9, class, &[&m[..]]);
            (s, u[0])
        };
        let dir = temp_dir();
        write(&dir, "CommitLog-7-9_cdc.idx", format!("{end}\nCOMPLETED").as_bytes());
        for i in (0..seg.len()).step_by(3) {
            let mut b = seg.clone();
            b[i] ^= 0x5a;
            write(&dir, "CommitLog-7-9.log", &b);
            let mut st = LogState::new(&CommitLogOptions::new(&dir)).unwrap();
            for _ in 0..50 {
                match st.step(&schema) {
                    Ok(Step::Ready) => {
                        st.pop(&schema);
                    }
                    Ok(Step::Schema) => st.retried = true,
                    _ => break,
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn compressed_segment_grows() {
    let m = mutations();
    let schema = schema();
    for class in ["LZ4Compressor", "SnappyCompressor", "DeflateCompressor"] {
        let (seg, ends, uends) = compressed_segment(42, class, &[&m[..1], &m[1..2], &m[2..]]);
        let dir = temp_dir();
        let mut st = LogState::new(&CommitLogOptions::new(&dir)).unwrap();
        write(&dir, "CommitLog-7-42.log", &seg[..ends[0]]);
        write(&dir, "CommitLog-7-42_cdc.idx", uends[0].to_string().as_bytes());
        assert_eq!(drain(&mut st, &schema).len(), 1, "{class}");
        // Two more sections written, the first of them synced.
        write(&dir, "CommitLog-7-42.log", &seg);
        write(&dir, "CommitLog-7-42_cdc.idx", uends[1].to_string().as_bytes());
        let got = drain(&mut st, &schema);
        assert_eq!(got.len(), 1, "{class}");
        assert_eq!(got[0].0.op, Op::Update);
        write(&dir, "CommitLog-7-42_cdc.idx", format!("{}\nCOMPLETED", uends[2]).as_bytes());
        let got = drain(&mut st, &schema);
        assert_eq!(got.len(), 1, "{class}");
        assert_eq!(got[0].0.op, Op::Delete);
        assert!(st.done, "{class}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn ack_removes_complete_segments() {
    let dir = temp_dir();
    write(&dir, "CommitLog-7-1.log", b"x");
    write(&dir, "CommitLog-7-1_cdc.idx", b"100\nCOMPLETED");
    write(&dir, "CommitLog-7-2.log", b"x");
    write(&dir, "CommitLog-7-2_cdc.idx", b"100");
    write(&dir, "CommitLog-7-3.log", b"x");
    write(&dir, "CommitLog-7-3_cdc.idx", b"100\nCOMPLETED");
    let mut opts = CommitLogOptions::new(&dir);
    opts.delete_acked();
    let mut st = LogState::new(&opts).unwrap();
    st.seg = 3;
    st.ack(&"3:0:0".parse().unwrap()).unwrap();
    let mut left: Vec<String> =
        std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    left.sort();
    assert_eq!(left, ["CommitLog-7-2.log", "CommitLog-7-2_cdc.idx", "CommitLog-7-3.log", "CommitLog-7-3_cdc.idx"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn positions() {
    let p: CommitLogPosition = "1700000000123:456:789".parse().unwrap();
    assert_eq!(p, CommitLogPosition { segment: 1_700_000_000_123, section: 456, end: 789 });
    assert_eq!(p.to_string(), "1700000000123:456:789");
    for bad in ["", "nonsense", "1:2", "1:2:3:4", "a:2:3", "1:-2:3", "1:2:99999999999"] {
        assert!(bad.parse::<CommitLogPosition>().is_err(), "{bad:?}");
    }
    let q: CommitLogPosition = "1700000000123:456:790".parse().unwrap();
    assert!(p < q);
    assert!(q < "1700000000124:0:0".parse().unwrap());
}

#[test]
fn options() {
    let mut o = CommitLogOptions::new("/x");
    o.tables(&["ks.t", "other.*"]);
    assert!(o.wants("ks", "t") && o.wants("other", "u"));
    assert!(!o.wants("ks", "u") && !o.wants("x", "t"));
    assert!(CommitLogOptions::new("/x").wants("any", "table"));
    o.tables(&["nodot"]);
    assert!(LogState::new(&o).is_err());
}

#[test]
fn dropped_tables_read_the_schema_once() {
    let m = mutations();
    let (seg, ends) = segment(42, &[&m[..]]);
    let dir = temp_dir();
    write(&dir, "CommitLog-7-42.log", &seg);
    write(&dir, "CommitLog-7-42_cdc.idx", format!("{}\nCOMPLETED", ends[0]).as_bytes());
    // A schema without the table: it was dropped.
    let schema = Schema::default();
    let mut st = LogState::new(&CommitLogOptions::new(&dir)).unwrap();
    let mut reloads = 0;
    for _ in 0..100 {
        match st.step(&schema).unwrap() {
            Step::Schema => {
                reloads += 1;
                st.retried = true;
            }
            Step::Ready => {
                st.pop(&schema);
            }
            Step::Wait => break,
        }
    }
    assert_eq!(reloads, 1);
    assert!(st.done);
    std::fs::remove_dir_all(&dir).unwrap();
}
