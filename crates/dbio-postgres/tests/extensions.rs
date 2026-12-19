//! pgvector, hstore and large objects against a running server. Skipped
//! unless DATABASE_URL is set; the extension tests are skipped where the
//! server does not have the extension.

use dbio_postgres::types::{Hstore, HstoreRef, SparseVector, SparseVectorRef, Vector, VectorRef};
use dbio_postgres::{Conn, LoMode};
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Seek, SeekFrom, Write};

fn conn() -> Option<Conn> {
    let u = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty());
    if u.is_none() {
        eprintln!("DATABASE_URL not set; skipping");
    }
    u.map(|u| Conn::connect(&u).unwrap())
}

fn extension(c: &mut Conn, name: &str) -> bool {
    match c.batch_execute(&format!("CREATE EXTENSION IF NOT EXISTS {name}")) {
        Ok(()) => true,
        Err(e) => {
            eprintln!("no {name} extension ({e}); skipping");
            false
        }
    }
}

#[test]
fn pgvector() {
    let Some(mut c) = conn() else { return };
    if !extension(&mut c, "vector") {
        return;
    }
    let t = format!("dbio_vec_{}", std::process::id());
    c.batch_execute(&format!("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id int, v vector(3))")).unwrap();
    let ins = format!("INSERT INTO {t} VALUES ($1, $2)");
    c.execute(&ins, &(1, Vector([1.0f32, 0.1, -3e-7]))).unwrap();
    c.execute(&ins, &(2, Option::<Vector>::None)).unwrap();
    c.execute(&ins, &(3, Vector(vec![5.0f32, 5.0, 5.0]))).unwrap();

    let sel = format!("SELECT v FROM {t} WHERE id = 1");
    let v: Vector = c.query_scalar(&sel, &()).unwrap();
    assert_eq!(v.0, [1.0, 0.1, -3e-7]);
    let mut rows = c.query(&sel, &()).unwrap();
    let row = rows.next().unwrap().unwrap();
    let v: VectorRef<'_> = row.get(0).unwrap();
    assert_eq!(v.len(), 3);
    assert_eq!(v.iter().collect::<Vec<_>>(), [1.0, 0.1, -3e-7]);
    let text: String = row.get(0).unwrap();
    assert_eq!(text, "[1,0.1,-3e-07]");
    drop(rows);

    let none: Option<Vector> = c.query_scalar(&format!("SELECT v FROM {t} WHERE id = 2"), &()).unwrap();
    assert_eq!(none, None);
    // A nearest-neighbour search with a vector parameter.
    let near = format!("SELECT id FROM {t} WHERE v IS NOT NULL ORDER BY v <-> $1 LIMIT 1");
    assert_eq!(c.query_scalar::<i32, _, _>(&near, &(Vector([1.0f32, 0.0, 0.0]),)).unwrap(), 1);
    assert_eq!(c.query_scalar::<i32, _, _>(&near, &(Vector([4.0f32, 6.0, 5.0]),)).unwrap(), 3);
    // pgvector's limits are checked before anything is sent.
    assert!(c.execute(&ins, &(4, Vector([f32::NAN, 0.0, 0.0]))).is_err());
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
    c.batch_execute(&format!("DROP TABLE {t}")).unwrap();
}

/// halfvec and sparsevec, from pgvector 0.7.
#[test]
fn pgvector_half_and_sparse() {
    let Some(mut c) = conn() else { return };
    if !extension(&mut c, "vector") {
        return;
    }
    if !c.query_scalar::<bool, _, _>("SELECT to_regtype('sparsevec') IS NOT NULL", &()).unwrap() {
        eprintln!("pgvector before 0.7; skipping");
        return;
    }
    let sparse = SparseVector { dim: 5, indices: vec![0, 3], values: vec![1.5, -2.0] };
    let (h, s): (Vector, SparseVector) =
        c.query_one("SELECT $1::halfvec(3), $2::sparsevec(5)", &(Vector([1.0f32, 0.5, 2.0]), &sparse)).unwrap();
    assert_eq!(h.0, [1.0, 0.5, 2.0]);
    assert_eq!(s, sparse);
    let mut rows = c.query("SELECT $1::sparsevec", &(&sparse,)).unwrap();
    let row = rows.next().unwrap().unwrap();
    let s: SparseVectorRef<'_> = row.get(0).unwrap();
    assert_eq!((s.dim(), s.nnz()), (5, 2));
    assert_eq!(s.iter().collect::<Vec<_>>(), [(0, 1.5), (3, -2.0)]);
    drop(rows);
    let none: Option<SparseVector> = c.query_scalar("SELECT NULL::sparsevec", &()).unwrap();
    assert_eq!(none, None);
}

#[test]
fn hstore() {
    let Some(mut c) = conn() else { return };
    if !extension(&mut c, "hstore") {
        return;
    }
    let tricky = "quote \" and \\ backslash, comma => arrow";
    let mut m: HashMap<String, Option<String>> = HashMap::new();
    m.insert("a".into(), Some("1".into()));
    m.insert("n".into(), None);
    m.insert(tricky.into(), Some(tricky.into()));
    m.insert("ünï".into(), Some("".into()));
    let back: HashMap<String, Option<String>> = c.query_scalar("SELECT $1::hstore", &(&m,)).unwrap();
    assert_eq!(back, m);
    let b: BTreeMap<String, Option<String>> =
        c.query_scalar("SELECT $1::hstore", &(Hstore(&[("x", Some("y")), ("z", None)]),)).unwrap();
    assert_eq!(b.len(), 2);
    assert_eq!(b["z"], None);
    let n: i64 = c.query_scalar("SELECT count(*) FROM each($1::hstore)", &(&m,)).unwrap();
    assert_eq!(n, 4);

    let mut rows = c.query("SELECT $1::hstore", &(&m,)).unwrap();
    let row = rows.next().unwrap().unwrap();
    let h: HstoreRef<'_> = row.get(0).unwrap();
    assert_eq!(h.len(), 4);
    assert_eq!(h.get("a").unwrap().as_deref(), Some("1"));
    assert_eq!(h.get("n"), Some(None));
    assert_eq!(h.get(tricky).unwrap().as_deref(), Some(tricky));
    drop(rows);
    let empty: BTreeMap<String, Option<String>> = c.query_scalar("SELECT ''::hstore", &()).unwrap();
    assert!(empty.is_empty());
}

#[test]
fn large_objects() {
    let Some(mut c) = conn() else { return };
    let data: Vec<u8> = (0..3 * 1024 * 1024 + 17).map(|i| (i * 7 % 251) as u8).collect();
    let mut tx = c.transaction().unwrap();
    let oid = tx.lo_create(0).unwrap();
    assert_ne!(oid, 0);
    {
        let mut lo = tx.lo_open(oid, LoMode::ReadWrite).unwrap();
        assert_eq!(lo.write(&data).unwrap(), data.len());
        assert_eq!(lo.tell().unwrap(), data.len() as u64);
        assert_eq!(lo.seek(SeekFrom::Start(0)).unwrap(), 0);
        let mut back = vec![0; data.len() + 100];
        assert_eq!(lo.read(&mut back).unwrap(), data.len());
        assert_eq!(&back[..data.len()], &data[..]);
        assert_eq!(lo.read(&mut back).unwrap(), 0);
        assert_eq!(lo.seek(SeekFrom::End(-17)).unwrap(), data.len() as u64 - 17);
        let mut tail = [0u8; 17];
        Read::read_exact(&mut lo, &mut tail).unwrap();
        assert_eq!(&tail[..], &data[data.len() - 17..]);
        lo.truncate(10).unwrap();
        assert_eq!(Seek::seek(&mut lo, SeekFrom::End(0)).unwrap(), 10);
        Write::write_all(&mut lo, b"!").unwrap();
        lo.close().unwrap();
    }
    tx.commit().unwrap();

    // Read in a new transaction, through std::io.
    let mut tx = c.transaction().unwrap();
    let mut lo = tx.lo_open(oid, LoMode::Read).unwrap();
    let mut all = Vec::new();
    lo.read_to_end(&mut all).unwrap();
    assert_eq!(all.len(), 11);
    assert_eq!(&all[..10], &data[..10]);
    assert_eq!(all[10], b'!');
    // Writing to one opened for reading fails, and the transaction with it.
    assert!(lo.write(b"x").is_err());
    tx.rollback().unwrap();

    let mut tx = c.transaction().unwrap();
    tx.lo_unlink(oid).unwrap();
    assert!(tx.lo_open(oid, LoMode::Read).is_err());
    drop(tx);
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
}
