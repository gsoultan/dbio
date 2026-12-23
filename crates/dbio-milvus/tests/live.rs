//! Against a running Milvus: skipped unless MILVUS_URL is set, such as
//! `milvus://root:Milvus@127.0.0.1:19530`.

use dbio_milvus::{
    CollectionOptions, Column, Config, Conn, ConsistencyLevel, Data, DataType, Error, Field, Floats, Grant,
    HybridSearch, Id, Import, ImportStatus, Index, LoadState, PoolConfig, Query, QueryIterator, Ranker,
    ResourceGroupConfig, Schema, Search, SearchIterator, SparseRef, SparseVector, Values, pool,
};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("MILVUS_URL").ok().filter(|u| !u.is_empty())
}

fn name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_{tag}_{nanos}")
}

const STRONG: CollectionOptions =
    CollectionOptions { shards: 1, consistency: ConsistencyLevel::STRONG, properties: &[] };

fn names(mut n: dbio_milvus::Names<'_>) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(s) = n.next().unwrap() {
        out.push(s.to_string());
    }
    out
}

/// Bulk import, when MILVUS_IMPORT names a directory the test can write
/// and the path it has in Milvus's object storage: `/host/dir:prefix`.
#[test]
fn bulk_import() {
    let (Some(u), Some(dir)) = (url(), std::env::var("MILVUS_IMPORT").ok().filter(|d| !d.is_empty())) else { return };
    let (host, prefix) = dir.split_once(':').unwrap();
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("import");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "title", data_type: DataType::VARCHAR, max_length: 64, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    let rows: Vec<String> =
        (0..500).map(|i| format!(r#"{{"id": {i}, "title": "t{i}", "v": [{}.0, 0.5]}}"#, i % 7)).collect();
    let file = format!("{coll}.json");
    std::fs::write(format!("{host}/{file}"), format!("[{}]", rows.join(","))).unwrap();
    let path = format!("{prefix}/{file}");
    let job = c.import(&Import { collection: &coll, files: &[&path], ..Default::default() }).unwrap();
    assert_eq!(c.wait_import(job, Duration::from_secs(120)).unwrap(), 500);
    {
        let j = c.import_job(job).unwrap();
        assert_eq!((j.id, j.status, j.rows), (job, ImportStatus::Completed, 500));
        assert_eq!(j.progress().unwrap(), Some(100));
    }
    // Listed with the collection's jobs (Milvus 2.5 lists their states and
    // details, not their ids).
    let mut jobs = c.import_jobs(&coll, 0).unwrap();
    let mut done = 0;
    while let Some(j) = jobs.next().unwrap() {
        assert!(j.id == 0 || j.id == job);
        done += (j.status == ImportStatus::Completed) as u32;
    }
    assert_eq!(done, 1);
    c.create_index(&coll, "v", &Index { metric: "L2", index_type: "FLAT", ..Default::default() }).unwrap();
    c.load_collection(&coll).unwrap();
    {
        let rs =
            c.query(&coll, &Query { filter: "id == 42", output_fields: &["title"], ..Default::default() }).unwrap();
        assert_eq!(rs.len(), 1);
        assert_eq!(rs.row(0).get::<&str>("title").unwrap(), "t42");
    }
    // A file that is not there: the job fails, with its reason.
    let job = c.import(&Import { collection: &coll, files: &["dbio_none/none.json"], ..Default::default() });
    match job {
        Err(e) => assert!(e.as_db().is_some(), "{e}"),
        Ok(job) => {
            let e = c.wait_import(job, Duration::from_secs(60)).unwrap_err();
            assert!(e.as_db().is_some(), "{e}");
        }
    }
    assert!(matches!(c.import(&Import { collection: &coll, ..Default::default() }), Err(Error::Usage(_))));
    c.drop_collection(&coll).unwrap();
    let _ = std::fs::remove_file(format!("{host}/{file}"));
}

#[test]
fn collections() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    assert!(!c.version().unwrap().is_empty());
    let coll = name("coll");
    let fields = [
        Field { name: "id", data_type: DataType::VARCHAR, primary_key: true, max_length: 64, ..Default::default() },
        Field { name: "n", data_type: DataType::INT32, ..Default::default() },
        Field {
            name: "tags",
            data_type: DataType::ARRAY,
            element_type: DataType::INT64,
            max_capacity: 8,
            ..Default::default()
        },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 4, ..Default::default() },
    ];
    let schema = Schema { name: &coll, description: "test", fields: &fields, enable_dynamic_field: true };
    c.create_collection(&schema, &STRONG).unwrap();
    assert!(c.has_collection(&coll).unwrap());
    assert!(names(c.collections().unwrap()).contains(&coll));
    {
        let info = c.describe_collection(&coll).unwrap();
        assert_eq!((info.shards, info.consistency), (1, ConsistencyLevel::STRONG));
        assert!(info.id != 0 && info.created_ms > 0);
        let s = info.schema;
        assert_eq!((s.name, s.description, s.enable_dynamic_field), (coll.as_str(), "test", true));
        let got: Vec<_> = s
            .fields()
            .map(|f| (f.name, f.data_type, f.dim, f.max_length, f.max_capacity, f.element_type, f.primary_key))
            .collect();
        assert_eq!(
            got,
            [
                ("id", DataType::VARCHAR, 0, 64, 0, DataType::NONE, true),
                ("n", DataType::INT32, 0, 0, 0, DataType::NONE, false),
                ("tags", DataType::ARRAY, 0, 0, 8, DataType::INT64, false),
                ("v", DataType::FLOAT_VECTOR, 4, 0, 0, DataType::NONE, false),
            ]
        );
    }
    c.create_partition(&coll, "p1").unwrap();
    assert!(c.has_partition(&coll, "p1").unwrap());
    c.drop_partition(&coll, "p1").unwrap();
    assert!(!c.has_partition(&coll, "p1").unwrap());
    let missing = name("none");
    assert!(c.describe_collection(&missing).unwrap_err().is_not_found());
    assert!(!c.has_collection(&missing).unwrap());
    c.drop_collection(&coll).unwrap();
    assert!(!c.has_collection(&coll).unwrap());
}

#[test]
fn insert_search_query() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("data");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "ok", data_type: DataType::BOOL, ..Default::default() },
        Field { name: "f", data_type: DataType::FLOAT, ..Default::default() },
        Field { name: "d", data_type: DataType::DOUBLE, ..Default::default() },
        Field { name: "s", data_type: DataType::VARCHAR, max_length: 32, ..Default::default() },
        Field { name: "j", data_type: DataType::JSON, ..Default::default() },
        Field {
            name: "tags",
            data_type: DataType::ARRAY,
            element_type: DataType::VARCHAR,
            max_capacity: 4,
            max_length: 8,
            ..Default::default()
        },
        Field { name: "n", data_type: DataType::INT64, nullable: true, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 3, ..Default::default() },
    ];
    c.create_collection(
        &Schema { name: &coll, fields: &fields, enable_dynamic_field: true, ..Default::default() },
        &STRONG,
    )
    .unwrap();
    c.create_index(
        &coll,
        "v",
        &Index { index_type: "HNSW", metric: "L2", params: r#"{"M": 8, "efConstruction": 64}"#, ..Default::default() },
    )
    .unwrap();
    {
        let mut idx = c.describe_indexes(&coll, "").unwrap();
        let i = idx.next().unwrap().unwrap();
        assert_eq!(i.field, "v");
        assert_eq!(i.params().get("index_type").unwrap(), Some("HNSW"));
        assert!(idx.next().unwrap().is_none());
    }
    assert!(c.create_index(&coll, "v", &Index { params: "[1]", ..Default::default() }).is_err());
    c.load_collection(&coll).unwrap();
    assert_eq!(c.load_state(&coll).unwrap(), LoadState::Loaded);

    let tags = [Data::Str(&["x"]), Data::Str(&[]), Data::Str(&["y", "z"]), Data::Str(&[])];
    let meta: [&[u8]; 4] = [br#"{"extra":"e1"}"#, b"{}", b"{}", b"{}"];
    let cols = [
        Column::int64("id", &[1, 2, 3, -4]),
        Column::bool("ok", &[true, false, true, false]),
        Column::float("f", &[1.5, 2.5, 3.5, -4.5]),
        Column::double("d", &[0.1, 0.2, 0.3, 0.4]),
        Column::varchar("s", &["a", "bé", "c", ""]),
        Column::json("j", &[br#"{"k":1}"#, b"[1,2]", br#""x""#, b"null"]),
        Column::array("tags", DataType::VARCHAR, &tags),
        Column::int64("n", &[10, 0, 30, 0]).with_valid(&[true, false, true, false]),
        Column::float_vector("v", 3, &[0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 10.0, 10.0, 10.0]),
        Column::dynamic(&meta),
    ];
    // An array column with the wrong number of rows is refused here.
    let mut short = cols;
    short[6] = Column::array("tags", DataType::VARCHAR, &[]);
    assert!(matches!(c.insert(&coll, "", &short), Err(Error::Usage(_))));
    {
        let m = c.insert(&coll, "", &cols).unwrap();
        assert_eq!(m.count, 4);
        assert_eq!(m.ids.iter().collect::<Vec<_>>(), [Id::Int(1), Id::Int(2), Id::Int(3), Id::Int(-4)]);
        assert!(m.timestamp > 0);
    }

    let q1: &[f32] = &[0.9, 0.9, 0.9];
    let q2: &[f32] = &[9.0, 9.0, 9.0];
    let search = Search {
        vectors: &[q1, q2],
        limit: 2,
        params: r#"{"ef": 32}"#,
        output_fields: &["s", "f", "tags", "n", "extra"],
        ..Default::default()
    };
    {
        let mut hits = c.search(&coll, &search).unwrap();
        assert_eq!((hits.queries(), hits.len()), (2, 4));
        let mut got = Vec::new();
        while let Some(h) = hits.next() {
            let tags: Values = h.fields.get("tags").unwrap();
            let n: Option<i64> = h.fields.get("n").unwrap();
            let extra = h.fields.dynamic("extra").unwrap().map(|b| String::from_utf8_lossy(b).into_owned());
            got.push((
                h.query,
                h.id,
                h.fields.get::<&str>("s").unwrap().to_string(),
                h.fields.get::<f32>("f").unwrap(),
                tags.len(),
                n,
                extra,
            ));
        }
        assert_eq!(got[0], (0, Id::Int(2), "bé".into(), 2.5, 0, None, None));
        assert_eq!(got[1], (0, Id::Int(1), "a".into(), 1.5, 1, Some(10), Some("\"e1\"".into())));
        assert_eq!((got[2].0, got[2].1), (1, Id::Int(-4)));
    }
    {
        let q: &[f32] = &[0.0, 0.0, 0.0];
        let s = Search { vectors: &[q], limit: 10, filter: r#"ok == false and s != """#, ..Default::default() };
        let mut hits = c.search(&coll, &s).unwrap();
        assert_eq!(hits.next().map(|h| h.id), Some(Id::Int(2)));
        assert!(hits.next().is_none());
    }
    {
        let rs = c.query(&coll, &Query { filter: "id > 0", output_fields: &["*"], ..Default::default() }).unwrap();
        assert_eq!(rs.len(), 3);
        let ids = rs.column("id").unwrap();
        let i = (0..rs.len()).find(|&i| ids.get::<i64>(i).unwrap() == 1).unwrap();
        let row = rs.row(i);
        assert!(row.get::<bool>("ok").unwrap());
        assert_eq!(row.get::<f64>("d").unwrap(), 0.1);
        assert_eq!(row.get::<&[u8]>("j").unwrap(), br#"{"k":1}"#);
        assert_eq!(row.dynamic("extra").unwrap(), Some(&br#""e1""#[..]));
        let tags: Values = row.get("tags").unwrap();
        assert_eq!(tags.iter().map(|v| format!("{v:?}")).collect::<Vec<_>>(), ["Str(\"x\")"]);
        let v: Floats = row.get("v").unwrap();
        assert_eq!(v.iter().collect::<Vec<_>>(), [0.0, 0.0, 0.0]);
        assert_eq!(row.get::<Option<i64>>("n").unwrap(), Some(10));
        // Column by column.
        let n = rs.column("n").unwrap();
        assert_eq!(n.iter().filter(|v| matches!(v, dbio_milvus::ValueRef::Null)).count(), 1);
    }
    {
        let tags = [Data::Str(&[])];
        let meta: [&[u8]; 1] = [b"{}"];
        let up = [
            Column::int64("id", &[3]),
            Column::bool("ok", &[false]),
            Column::float("f", &[9.0]),
            Column::double("d", &[9.0]),
            Column::varchar("s", &["up"]),
            Column::json("j", &[b"{}"]),
            Column::array("tags", DataType::VARCHAR, &tags),
            Column::int64("n", &[0]).with_valid(&[false]),
            Column::float_vector("v", 3, &[3.0, 3.0, 3.0]),
            Column::dynamic(&meta),
        ];
        assert_eq!(c.upsert(&coll, "", &up).unwrap().count, 1);
    }
    {
        let rs =
            c.query(&coll, &Query { filter: "id == 3", output_fields: &["s", "n"], ..Default::default() }).unwrap();
        assert_eq!(rs.len(), 1);
        assert_eq!(rs.row(0).get::<&str>("s").unwrap(), "up");
        assert_eq!(rs.row(0).get::<Option<i64>>("n").unwrap(), None);
    }
    assert_eq!(c.delete(&coll, "", "id in [1, 2]").unwrap(), 2);
    {
        let rs = c.query(&coll, &Query { output_fields: &["count(*)"], ..Default::default() }).unwrap();
        assert_eq!(rs.row(0).get::<i64>("count(*)").unwrap(), 2);
    }
    c.flush(&[&coll]).unwrap();
    let e = c.query(&coll, &Query { filter: "id >>> 1", ..Default::default() }).unwrap_err();
    assert!(e.as_db().is_some(), "{e}");
    c.release_collection(&coll).unwrap();
    assert_eq!(c.load_state(&coll).unwrap(), LoadState::NotLoaded);
    c.drop_collection(&coll).unwrap();
}

#[test]
fn sparse_vectors() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("sparse");
    let fields = [
        Field { name: "id", data_type: DataType::VARCHAR, primary_key: true, max_length: 8, ..Default::default() },
        Field { name: "sv", data_type: DataType::SPARSE_FLOAT_VECTOR, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(&coll, "sv", &Index { index_type: "SPARSE_INVERTED_INDEX", metric: "IP", ..Default::default() })
        .unwrap();
    c.load_collection(&coll).unwrap();
    let sv =
        [SparseVector { indices: &[9, 1], values: &[0.5, 2.0] }, SparseVector { indices: &[100000], values: &[1.0] }];
    c.insert(&coll, "", &[Column::varchar("id", &["a", "b"]), Column::sparse("sv", &sv)]).unwrap();
    {
        let q = [SparseVector { indices: &[1], values: &[1.0] }];
        let mut hits =
            c.search(&coll, &Search { sparse: &q, limit: 5, output_fields: &["sv"], ..Default::default() }).unwrap();
        let h = hits.next().unwrap();
        assert_eq!((h.id, h.score), (Id::Str("a"), 2.0));
        let s: SparseRef = h.fields.get("sv").unwrap();
        assert_eq!(s.iter().collect::<Vec<_>>(), [(1, 2.0), (9, 0.5)]);
        assert!(hits.next().is_none());
    }
    let dup = [SparseVector { indices: &[1, 1], values: &[1.0, 2.0] }];
    let e = c.insert(&coll, "", &[Column::varchar("id", &["c"]), Column::sparse("sv", &dup)]).unwrap_err();
    assert!(e.to_string().contains("twice"), "{e}");
    c.drop_collection(&coll).unwrap();
}

#[test]
fn large_requests_and_responses() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("large");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 128, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.load_collection(&coll).unwrap();
    // About 1 MB in one call: more than HTTP/2's first windows.
    let ids: Vec<i64> = (0..2000).collect();
    let flat: Vec<f32> = (0..2000 * 128).map(|i| (i % 13) as f32).collect();
    c.insert(&coll, "", &[Column::int64("id", &ids), Column::float_vector("v", 128, &flat)]).unwrap();
    {
        let rs = c
            .query(&coll, &Query { filter: "id >= 0", output_fields: &["v"], limit: 2000, ..Default::default() })
            .unwrap();
        assert_eq!(rs.len(), 2000);
        let v = rs.column("v").unwrap();
        assert_eq!(
            v.iter().filter(|x| matches!(x, dbio_milvus::ValueRef::FloatVector(f) if f.len() == 128)).count(),
            2000
        );
    }
    // A response past the limit is refused, and the client goes on.
    let mut cfg: Config = u.parse().unwrap();
    cfg.max_response(64 << 10);
    let mut small = Conn::connect_config(&cfg).unwrap();
    assert!(
        small
            .query(&coll, &Query { filter: "id >= 0", output_fields: &["v"], limit: 2000, ..Default::default() })
            .is_err()
    );
    assert!(small.has_collection(&coll).unwrap());
    c.drop_collection(&coll).unwrap();
}

#[test]
fn several_calls_in_flight() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("many");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 64, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.load_collection(&coll).unwrap();
    // 200 batches of 10 rows, then 8 of 2000 (about 4 MB in all, past the
    // flow-control windows), gzipped and not.
    let ids: Vec<i64> = (0..16000).collect();
    let flat: Vec<f32> = (0..16000 * 64).map(|i| (i % 13) as f32).collect();
    let small: Vec<[Column; 2]> = (0..200)
        .map(|b| {
            [
                Column::int64("id", &ids[b * 10..b * 10 + 10]),
                Column::float_vector("v", 64, &flat[b * 640..b * 640 + 640]),
            ]
        })
        .collect();
    let batches: Vec<&[Column]> = small.iter().map(|b| &b[..]).collect();
    let mut seen = Vec::new();
    c.insert_many(&coll, "", &batches, |i, m| {
        let m = m.unwrap();
        assert_eq!(m.count, 10);
        assert_eq!(m.ids.iter().next(), Some(dbio_milvus::Id::Int(i as i64 * 10)));
        seen.push(i);
    })
    .unwrap();
    assert_eq!(seen, (0..200).collect::<Vec<_>>());
    let large: Vec<[Column; 2]> = (0..8)
        .map(|b| {
            let (s, e) = (b * 2000, b * 2000 + 2000);
            [Column::int64("id", &ids[s..e]), Column::float_vector("v", 64, &flat[s * 64..e * 64])]
        })
        .collect();
    let batches: Vec<&[Column]> = large.iter().map(|b| &b[..]).collect();
    for url in [u.clone(), format!("{u}{sep}compress=gzip")] {
        let mut z = Conn::connect(&url).unwrap();
        let mut k = 0;
        z.upsert_many(&coll, "", &batches, |_, m| {
            assert_eq!(m.unwrap().count, 2000);
            k += 1;
        })
        .unwrap();
        assert_eq!(k, 8);
    }
    let rs = c
        .query(&coll, &Query { filter: "id >= 0", output_fields: &["id"], limit: 16384, ..Default::default() })
        .unwrap();
    assert_eq!(rs.len(), 16000);
    // A batch the server refuses: the others are written, and the
    // connection goes on.
    let bad = [Column::int64("id", &ids[..2]), Column::float_vector("nope", 64, &flat[..128])];
    let batches: [&[Column]; 3] = [&small[0], &bad, &small[1]];
    let mut out = Vec::new();
    c.upsert_many(&coll, "", &batches, |i, m| out.push((i, m.is_ok()))).unwrap();
    assert_eq!(out, [(0, true), (1, false), (2, true)]);
    // Calls of any methods; a bad method name is refused before sending.
    let calls: [(&str, &[u8]); 2] = [
        ("/milvus.proto.milvus.MilvusService/GetVersion", &[]),
        ("/milvus.proto.milvus.MilvusService/CheckHealth", &[]),
    ];
    let mut n = 0;
    c.invoke_many(&calls, |_, r| {
        assert!(!r.unwrap().is_empty());
        n += 1;
    })
    .unwrap();
    assert_eq!(n, 2);
    assert!(matches!(c.invoke_many(&[("nope", &[])], |_, _| ()), Err(Error::Usage(_))));
    c.invoke_many(&[], |_, _| panic!("no call")).unwrap();
    assert!(!c.version().unwrap().is_empty());
    c.drop_collection(&coll).unwrap();
}

#[test]
fn databases() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let db = name("db");
    c.create_database(&db).unwrap();
    assert!(names(c.databases().unwrap()).contains(&db));
    let mut cfg: Config = u.parse().unwrap();
    cfg.database(&db);
    let mut inner = Conn::connect_config(&cfg).unwrap();
    let coll = name("indb");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
    ];
    inner
        .create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &Default::default())
        .unwrap();
    assert!(inner.has_collection(&coll).unwrap());
    assert!(!c.has_collection(&coll).unwrap());
    inner.drop_collection(&coll).unwrap();
    c.drop_database(&db).unwrap();
}

#[test]
fn errors_and_connections() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let id = [Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() }];
    let e = c
        .create_collection(&Schema { name: "bad name!", fields: &id, ..Default::default() }, &Default::default())
        .unwrap_err();
    assert!(e.code().is_some_and(|c| c != 0), "{e}");
    let q: &[f32] = &[1.0];
    let e = c.search(&name("none"), &Search { vectors: &[q], limit: 1, ..Default::default() }).unwrap_err();
    assert!(e.is_not_found(), "{e}");
    // The client goes on after errors.
    assert!(c.version().is_ok());

    let mut cfg: Config = u.parse().unwrap();
    cfg.user("root", "dbio-wrong-password");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(!e.to_string().contains("dbio-wrong-password"), "{e}");
    assert!(e.as_db().is_some(), "{e}");
    let mut bad: Config = u.parse().unwrap();
    bad.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
    assert!(matches!(Conn::connect_config(&bad), Err(Error::Io(_))));
    let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
    for _ in 0..10 {
        let mut c = p.get().unwrap();
        assert!(c.version().is_ok());
    }
    // Many calls on one connection: stream ids move on.
    for _ in 0..500 {
        c.version().unwrap();
    }
    assert!(c.check_conn());
}

/// A loaded collection of 300 rows: `id` 0..300, `v` dense (dim 2, L2),
/// `sv` sparse (IP), `g` a group.
fn hybrid_fixture(c: &mut Conn) -> String {
    let coll = name("hybrid");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "g", data_type: DataType::INT64, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
        Field { name: "sv", data_type: DataType::SPARSE_FLOAT_VECTOR, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.create_index(&coll, "sv", &Index { index_type: "SPARSE_INVERTED_INDEX", metric: "IP", ..Default::default() })
        .unwrap();
    c.load_collection(&coll).unwrap();
    let ids: Vec<i64> = (0..300).collect();
    let g: Vec<i64> = (0..300).map(|i| i % 3).collect();
    let flat: Vec<f32> = (0..300).flat_map(|i| [i as f32, 0.0]).collect();
    let idx: Vec<[u32; 1]> = (0..300).map(|i| [i as u32 % 7]).collect();
    let vals: Vec<[f32; 1]> = (0..300).map(|i| [1.0 + i as f32 / 1000.0]).collect();
    let sv: Vec<SparseVector<'_>> = (0..300).map(|i| SparseVector { indices: &idx[i], values: &vals[i] }).collect();
    c.insert(
        &coll,
        "",
        &[
            Column::int64("id", &ids),
            Column::int64("g", &g),
            Column::float_vector("v", 2, &flat),
            Column::sparse("sv", &sv),
        ],
    )
    .unwrap();
    coll
}

#[test]
fn hybrid_search_and_iterators() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = hybrid_fixture(&mut c);
    let dense: [&[f32]; 1] = [&[10.0, 0.0]];
    let sparse = [SparseVector { indices: &[3], values: &[1.0] }];
    let reqs = [
        Search { field: "v", vectors: &dense, limit: 20, ..Default::default() },
        Search { field: "sv", sparse: &sparse, limit: 20, filter: "id < 200", ..Default::default() },
    ];
    for ranker in [Ranker::Rrf(60), Ranker::Weighted(&[0.8, 0.2])] {
        let mut hits = c
            .hybrid_search(
                &coll,
                &HybridSearch { requests: &reqs, ranker, limit: 5, output_fields: &["g"], ..Default::default() },
            )
            .unwrap();
        assert_eq!(hits.len(), 5, "{ranker:?}");
        let mut prev = f32::MAX;
        while let Some(h) = hits.next() {
            assert!(h.score <= prev);
            prev = h.score;
            let Id::Int(id) = h.id else { panic!() };
            assert_eq!(h.fields.get::<i64>("g").unwrap(), id % 3);
        }
    }
    // Usage errors are refused before anything is sent.
    let bad = HybridSearch { requests: &reqs, ranker: Ranker::Weighted(&[1.0]), limit: 5, ..Default::default() };
    assert!(matches!(c.hybrid_search(&coll, &bad).unwrap_err(), Error::Usage(_)));
    let bad =
        HybridSearch { requests: &reqs, ranker: Ranker::Weighted(&[f32::NAN, 1.0]), limit: 5, ..Default::default() };
    assert!(matches!(c.hybrid_search(&coll, &bad).unwrap_err(), Error::Usage(_)));

    // A query iterator reads every row once, in key order, filtered.
    let mut it = QueryIterator::new("id", 64);
    let q = Query { filter: "g != 1", output_fields: &["g"], ..Default::default() };
    let mut got = Vec::new();
    while let Some(page) = c.query_next(&coll, &q, &mut it).unwrap() {
        for i in 0..page.len() {
            got.push(page.row(i).get::<i64>("id").unwrap());
        }
    }
    let want: Vec<i64> = (0..300).filter(|i| i % 3 != 1).collect();
    assert_eq!(got, want);
    assert!(it.is_done() && c.query_next(&coll, &q, &mut it).unwrap().is_none());
    // With a limit, and again after a reset.
    let mut it = QueryIterator::new("id", 30).limit(45);
    let mut n = 0;
    while let Some(page) = c.query_next(&coll, &Query::default(), &mut it).unwrap() {
        n += page.len();
    }
    assert_eq!((n, it.seen()), (45, 45));
    it.reset();
    assert_eq!(c.query_next(&coll, &Query::default(), &mut it).unwrap().unwrap().len(), 30);

    // A search iterator walks hits nearest first, none twice.
    let mut it = SearchIterator::new(50).limit(170);
    let s = Search { field: "v", vectors: &dense, limit: 1, ..Default::default() };
    let mut seen = std::collections::HashSet::new();
    let mut last = -1.0f32;
    match c.search_next(&coll, &s, &mut it) {
        Err(Error::Protocol(m)) if m.contains("2.5.8") => {}
        first => {
            let mut page = first.unwrap();
            while let Some(mut hits) = page {
                while let Some(h) = hits.next() {
                    let Id::Int(id) = h.id else { panic!() };
                    assert!(seen.insert(id), "{id} twice");
                    assert!(h.score >= last - 1e-3, "{} after {last}", h.score);
                    last = h.score;
                }
                page = c.search_next(&coll, &s, &mut it).unwrap();
            }
            assert_eq!(seen.len(), 170);
            assert!(it.is_done());
        }
    }
    let two: [&[f32]; 2] = [&[1.0, 0.0], &[2.0, 0.0]];
    let mut it = SearchIterator::new(5);
    assert!(
        c.search_next(&coll, &Search { field: "v", vectors: &two, limit: 1, ..Default::default() }, &mut it).is_err()
    );

    // Aliases.
    let a = name("alias");
    c.create_alias(&coll, &a).unwrap();
    assert_eq!(c.describe_alias(&a).unwrap(), coll);
    assert_eq!(names(c.aliases(&coll).unwrap()), std::slice::from_ref(&a));
    assert!(names(c.aliases("").unwrap()).contains(&a));
    // Queries go through the alias.
    let rows = c.query(&a, &Query { filter: "id == 7", output_fields: &["g"], ..Default::default() }).unwrap();
    assert_eq!(rows.row(0).get::<i64>("g").unwrap(), 1);
    let other = hybrid_fixture(&mut c);
    c.alter_alias(&other, &a).unwrap();
    assert_eq!(c.describe_alias(&a).unwrap(), other);
    assert!(c.create_alias("", &a).is_err());
    c.drop_alias(&a).unwrap();
    assert!(c.describe_alias(&a).is_err());
    c.drop_collection(&other).unwrap();
    c.drop_collection(&coll).unwrap();
}

#[test]
fn users_roles_and_privileges() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let user = name("user");
    let role = name("role");
    c.create_user(&user, "first-Pass1").unwrap();
    assert!(names(c.users().unwrap()).contains(&user));
    c.update_password(&user, "first-Pass1", "second-Pass2").unwrap();
    // The new password logs in; the old one does not.
    let mut cfg: Config = u.parse().unwrap();
    cfg.user(&user, "second-Pass2");
    let good = Conn::connect_config(&cfg).and_then(|mut c| c.has_collection("x"));
    cfg.user(&user, "first-Pass1");
    let bad = Conn::connect_config(&cfg).and_then(|mut c| c.has_collection("x"));
    // The embedded etcd of a test server may refuse a new user's reads;
    // what matters is that the login itself passes, and the old one not.
    let unauthenticated =
        |r: &Result<bool, Error>| r.as_ref().err().and_then(|e| e.as_db()).is_some_and(|d| d.grpc_code == 16);
    assert!(!unauthenticated(&good), "{good:?}");
    assert!(unauthenticated(&bad), "{bad:?}");

    c.create_role(&role).unwrap();
    c.grant_role(&user, &role).unwrap();
    {
        let mut roles = c.roles(&role).unwrap();
        let mut r = roles.next().unwrap().unwrap();
        assert_eq!(r.name, role);
        assert_eq!(r.next().unwrap(), Some(user.as_str()));
        assert!(r.next().unwrap().is_none());
        assert!(roles.next().unwrap().is_none());
    }
    {
        let mut users = c.user_roles(&user).unwrap();
        let mut m = users.next().unwrap().unwrap();
        assert_eq!(m.name, user);
        assert_eq!(m.next().unwrap(), Some(role.as_str()));
    }
    let g = Grant { role: &role, object: "Collection", object_name: "*", privilege: "Search", ..Default::default() };
    c.grant_privilege(&g).unwrap();
    {
        let mut gs = c.grants(&role, "", "").unwrap();
        let got = gs.next().unwrap().unwrap();
        assert_eq!(
            (got.role, got.object, got.object_name, got.privilege),
            (role.as_str(), "Collection", "*", "Search")
        );
        assert!(!got.grantor.is_empty() && !got.db.is_empty());
        assert!(gs.next().unwrap().is_none());
    }
    c.revoke_privilege(&g).unwrap();
    assert!(c.grants(&role, "", "").unwrap().next().unwrap().is_none());
    assert!(matches!(c.grant_privilege(&Grant { role: &role, ..Default::default() }).unwrap_err(), Error::Usage(_)));
    c.revoke_role(&user, &role).unwrap();
    {
        let mut users = c.user_roles(&user).unwrap();
        let mut m = users.next().unwrap().unwrap();
        assert!(m.next().unwrap().is_none());
    }
    c.drop_role(&role, false).unwrap();
    c.drop_user(&user).unwrap();
    assert!(!names(c.users().unwrap()).contains(&user));
}

#[test]
fn gzip_compression() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    let mut c = Conn::connect(&format!("{u}{sep}compress=gzip")).unwrap();
    let coll = name("gzip");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 32, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.load_collection(&coll).unwrap();
    // Large enough to be sent packed, and to come back packed.
    let ids: Vec<i64> = (0..500).collect();
    let flat: Vec<f32> = (0..500 * 32).map(|i| (i % 7) as f32).collect();
    c.insert(&coll, "", &[Column::int64("id", &ids), Column::float_vector("v", 32, &flat)]).unwrap();
    for _ in 0..3 {
        let rs = c
            .query(&coll, &Query { filter: "id >= 0", output_fields: &["v"], limit: 500, ..Default::default() })
            .unwrap();
        assert_eq!(rs.len(), 500);
        let v = rs.column("v").unwrap();
        assert_eq!(
            v.iter().filter(|x| matches!(x, dbio_milvus::ValueRef::FloatVector(f) if f.len() == 32)).count(),
            500
        );
    }
    assert!(c.has_collection(&coll).unwrap());
    c.drop_collection(&coll).unwrap();
}

#[test]
fn resource_groups() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let rg = name("rg");
    c.create_resource_group(&rg, &ResourceGroupConfig { requests: 0, limits: 1, ..Default::default() }).unwrap();
    assert!(names(c.resource_groups().unwrap()).contains(&rg));
    {
        let g = c.resource_group(&rg).unwrap();
        assert_eq!((g.name, g.available_nodes, g.limits), (rg.as_str(), 0, 1));
    }
    c.update_resource_group(&rg, &ResourceGroupConfig { requests: 0, limits: 2, ..Default::default() }).unwrap();
    assert_eq!(c.resource_group(&rg).unwrap().limits, 2);
    // The default group holds the one query node, and a loaded collection.
    let coll = name("rgc");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
    ];
    c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.load_collection_in(&coll, 1, &["__default_resource_group"]).unwrap();
    {
        let g = c.resource_group("__default_resource_group").unwrap();
        assert!(g.available_nodes >= 1);
        let mut l = g.loaded_replicas();
        let mut found = false;
        while let Some((name, n)) = l.next().unwrap() {
            found |= name == coll && n == 1;
        }
        assert!(found);
    }
    // No nodes in the new group to load onto.
    c.release_collection(&coll).unwrap();
    assert!(c.transfer_replica("__default_resource_group", &rg, &coll, 1).is_err());
    assert!(c.resource_group("no_such_group").is_err());
    c.drop_collection(&coll).unwrap();
    // A group is dropped once it may hold no nodes.
    c.update_resource_group(&rg, &ResourceGroupConfig::default()).unwrap();
    c.drop_resource_group(&rg).unwrap();
    assert!(!names(c.resource_groups().unwrap()).contains(&rg));
}

#[test]
fn int8_vectors() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("i8");
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "v", data_type: DataType::INT8_VECTOR, dim: 4, ..Default::default() },
    ];
    // Int8Vector came with Milvus 2.6.
    if let Err(e) = c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &STRONG) {
        let _ = c.drop_collection(&coll);
        eprintln!("skipped: {e}");
        return;
    }
    c.create_index(
        &coll,
        "v",
        &Index { index_type: "HNSW", metric: "L2", params: r#"{"M": 8, "efConstruction": 64}"#, ..Default::default() },
    )
    .unwrap();
    c.load_collection(&coll).unwrap();
    let ids: Vec<i64> = (0..10).collect();
    let rows: Vec<i8> = (0..40).map(|i| (i % 9) as i8 - 4).collect();
    let mut flat = Vec::new();
    dbio_milvus::int8_bytes(&rows, &mut flat);
    c.insert(&coll, "", &[Column::int64("id", &ids), Column::byte_vector("v", DataType::INT8_VECTOR, 4, &flat)])
        .unwrap();
    let rs = c.query(&coll, &Query { filter: "id == 3", output_fields: &["v"], ..Default::default() }).unwrap();
    assert_eq!(rs.len(), 1);
    let v = rs.column("v").unwrap();
    let got: Vec<i8> = v
        .iter()
        .flat_map(|x| match x {
            dbio_milvus::ValueRef::ByteVector(b) => b.iter().map(|&b| b as i8).collect::<Vec<_>>(),
            _ => panic!("a byte vector"),
        })
        .collect();
    assert_eq!(got, rows[12..16]);
    let q: &[u8] = &flat[12..16];
    let s = Search { field: "v", bytes: &[q], byte_type: DataType::INT8_VECTOR, limit: 3, ..Default::default() };
    let mut hits = c.search(&coll, &s).unwrap();
    assert_eq!(hits.next().unwrap().id, Id::Int(3));
    c.drop_collection(&coll).unwrap();
}

/// A loaded collection of `id` (Int64 key), `name`, `gone` and a vector.
fn poll_collection(c: &mut Conn, coll: &str) {
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "name", data_type: DataType::VARCHAR, max_length: 32, ..Default::default() },
        Field { name: "gone", data_type: DataType::BOOL, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
    ];
    c.create_collection(&Schema { name: coll, fields: &fields, ..Default::default() }, &STRONG).unwrap();
    c.create_index(coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.load_collection(coll).unwrap();
}

fn put_rows(c: &mut Conn, coll: &str, ids: &[i64], gone: i64) {
    let names: Vec<String> = ids.iter().map(|i| format!("n{i}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let gone: Vec<bool> = ids.iter().map(|i| *i == gone).collect();
    let v: Vec<f32> = ids.iter().flat_map(|_| [1.0, 0.5]).collect();
    c.insert(
        coll,
        "",
        &[
            Column::int64("id", ids),
            Column::varchar("name", &names),
            Column::bool("gone", &gone),
            Column::float_vector("v", 2, &v),
        ],
    )
    .unwrap();
}

#[test]
fn poll_stream() {
    use dbio_milvus::{Op, PollOptions};
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("poll");
    poll_collection(&mut c, &coll);
    put_rows(&mut c, &coll, &[3, 1, 2, 0, 4, 5, 7, 6], 5);
    let mut o = PollOptions::new(&coll, "id");
    o.fields(&["name"]).deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut want = 0;
    let mut last = None;
    while want < 8 {
        let ch = s.next().unwrap();
        assert!(ch.len() <= 3 && !ch.is_empty());
        assert_eq!(ch.table().table, coll);
        for i in 0..ch.len() {
            assert_eq!(ch.row(i).get::<i64>("id").unwrap(), want);
            assert_eq!(ch.row(i).get::<&str>("name").unwrap(), format!("n{want}"));
            assert_eq!(ch.op(i).unwrap(), if want == 5 { Op::Delete } else { Op::Insert });
            let mut text = String::new();
            ch.write_position(i, &mut text).unwrap();
            assert_eq!(text, format!("[{want}]"));
            assert_eq!(ch.position(i).unwrap().to_string(), text);
            if want == 2 {
                last = Some(ch.position(i).unwrap());
            }
            want += 1;
        }
    }
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    put_rows(s.conn(), &coll, &[9], -1);
    let ch = s.next_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(ch.position(0).unwrap().to_string(), "[9]");
    let c = s.into_conn();

    // Resumes after a saved position.
    let mut o = PollOptions::new(&coll, "id");
    o.after(last.unwrap()).replacing().batch(100).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let ch = s.next().unwrap();
    assert_eq!(ch.len(), 6);
    assert_eq!((ch.row(0).get::<i64>("id").unwrap(), ch.op(0).unwrap()), (3, Op::Replace));
    let c = s.into_conn();

    // From now, with a filter.
    let mut o = PollOptions::new(&coll, "id");
    o.filter("id % 2 == 0").interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    put_rows(s.conn(), &coll, &[10, 11], -1);
    let ch = s.next().unwrap();
    assert_eq!((ch.len(), ch.row(0).get::<i64>("id").unwrap()), (1, 10));
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s.into_conn();
    c.drop_collection(&coll).unwrap();
    assert!(matches!(c.poll_stream(&PollOptions::new("", "id")), Err(Error::Usage(_))));
}
