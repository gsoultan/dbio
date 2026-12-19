//! Against a running Milvus: skipped unless MILVUS_URL is set, such as
//! `milvus://root:Milvus@127.0.0.1:19530`.

use dbio_milvus::{
    CollectionOptions, Column, Config, Conn, ConsistencyLevel, Data, DataType, Error, Field, Floats, Id, Index,
    LoadState, PoolConfig, Query, Schema, Search, SparseRef, SparseVector, Values, pool,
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
