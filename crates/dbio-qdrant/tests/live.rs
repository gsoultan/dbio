//! Against a running Qdrant: skipped unless QDRANT_URL is set, such as
//! `qdrant://api-key@127.0.0.1:6334`.

use dbio_qdrant::{
    AliasChange, Batch, CollectionConfig, CollectionStatus, Condition, Config, Conn, Distance, Error, FieldType,
    Filter, Fusion, GroupKey, Input, Match, Point, PointId, PoolConfig, Prefetch, Query, QueryKind, Range,
    RecommendStrategy, Search, ShardKey, ShardKeyOptions, Value, ValueRef, Vector, VectorParams, VectorRef, pool,
};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("QDRANT_URL").ok().filter(|u| !u.is_empty())
}

fn name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_{tag}_{nanos}")
}

fn create(c: &mut Conn, name: &str, size: u64) {
    c.create_collection(&CollectionConfig {
        name,
        vectors: Some(VectorParams { size, distance: Distance::Cosine, ..Default::default() }),
        ..Default::default()
    })
    .unwrap();
}

#[test]
fn collections_and_points() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    assert!(!c.health().unwrap().is_empty());
    let coll = name("points");
    create(&mut c, &coll, 3);
    assert!(c.collection_exists(&coll).unwrap());
    assert!(!c.collection_exists(&name("none")).unwrap());
    let mut names = c.collections().unwrap();
    let mut found = false;
    while let Some(n) = names.next().unwrap() {
        found |= n == coll;
    }
    assert!(found);
    // A second create is refused; the client goes on.
    let again = c.create_collection(&CollectionConfig {
        name: &coll,
        vectors: Some(VectorParams { size: 3, ..Default::default() }),
        ..Default::default()
    });
    assert!(again.unwrap_err().as_db().is_some());
    c.create_field_index(&coll, "city", FieldType::Keyword).unwrap();
    c.create_field_index(&coll, "n", FieldType::Integer).unwrap();

    let tags = [Value::from("a"), Value::from("b")];
    let inner = [("x", Value::Float(1.5)), ("none", Value::Null)];
    let cities = ["London", "Paris", "Tōkyō \"q\""];
    let vectors: Vec<[f32; 3]> = (0..30).map(|i| [1.0, i as f32 / 10.0, 0.5]).collect();
    let payloads: Vec<[(&str, Value<'_>); 5]> = (0..30)
        .map(|i| {
            [
                ("n", Value::Int(i)),
                ("city", Value::from(cities[i as usize % 3])),
                ("tags", Value::List(&tags)),
                ("obj", Value::Map(&inner)),
                ("ok", Value::Bool(i % 2 == 0)),
            ]
        })
        .collect();
    let points: Vec<Point<'_>> = (0..30)
        .map(|i| Point {
            id: PointId::Num(i as u64 + 1),
            vector: &vectors[i],
            payload: &payloads[i],
            ..Default::default()
        })
        .collect();
    let u = c.upsert(&coll, &points, true).unwrap();
    assert!(u.completed);
    let uuid = "5c56c793-69f3-4fbf-87e6-c4bf54c28c26";
    let mut batch = Batch::new();
    batch
        .add(&Point {
            id: uuid.into(),
            vector: &[0.0, 1.0, 0.0],
            payload: &[("n", Value::Int(100))],
            ..Default::default()
        })
        .unwrap();
    c.upsert_batch(&coll, &mut batch, true).unwrap();
    assert!(batch.is_empty());

    let mut got = c.get(&coll, &[PointId::Num(3), PointId::Uuid(uuid), PointId::Num(999)], true).unwrap();
    assert_eq!(got.count().unwrap(), 2);
    let p = got.next().unwrap().unwrap();
    assert_eq!(p.id, PointId::Num(3));
    assert_eq!(p.get::<&str>("city").unwrap(), "Tōkyō \"q\"");
    assert_eq!(p.get::<i64>("n").unwrap(), 2);
    assert!(p.get::<bool>("ok").unwrap());
    let ValueRef::Map(obj) = p.value("obj").unwrap().unwrap() else { panic!() };
    assert_eq!((obj.get::<f64>("x").unwrap(), obj.get::<Option<i64>>("none").unwrap()), (1.5, None));
    let tags: dbio_qdrant::List<'_> = p.get("tags").unwrap();
    assert_eq!(tags.iter().map(|v| v.unwrap().get::<&str>().unwrap()).collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(p.vectors.vector().unwrap().unwrap().dense().unwrap().len(), 3);
    let p = got.next().unwrap().unwrap();
    assert_eq!(p.id, PointId::Uuid(uuid));

    // Search, with a filter.
    let must =
        [Condition::keyword("city", "London"), Condition::range("n", Range { lt: Some(20.0), ..Default::default() })];
    let filter = Filter { must: &must, ..Default::default() };
    let s =
        Search { vector: &[1.0, 0.0, 0.5], filter: Some(&filter), limit: 3, with_payload: true, ..Default::default() };
    let mut hits = c.search(&coll, &s).unwrap();
    let mut n = 0;
    let mut last = f32::MAX;
    while let Some(h) = hits.next().unwrap() {
        assert_eq!(h.get::<&str>("city").unwrap(), "London");
        assert!(h.get::<i64>("n").unwrap() < 20 && h.score <= last);
        last = h.score;
        n += 1;
    }
    assert_eq!(n, 3);
    let any = [Condition::Match("n", Match::AnyInt(&[1, 2, 100]))];
    let f_any = Filter { should: &any, ..Default::default() };
    assert_eq!(c.count(&coll, Some(&f_any), true).unwrap(), 3);
    assert_eq!(c.count(&coll, None, true).unwrap(), 31);
    let not = [Condition::IsEmpty("city")];
    assert_eq!(c.count(&coll, Some(&Filter { must_not: &not, ..Default::default() }), true).unwrap(), 30);
    let ids = [PointId::Num(1), PointId::Uuid(uuid)];
    let has = [Condition::HasId(&ids)];
    assert_eq!(c.count(&coll, Some(&Filter { must: &has, ..Default::default() }), true).unwrap(), 2);

    // Scroll in pages.
    let mut seen = 0;
    let mut offset_n = None;
    loop {
        let offset = offset_n.map(PointId::Num);
        let mut page =
            c.scroll(&coll, Some(&Filter { must_not: &not, ..Default::default() }), offset, 7, false).unwrap();
        while let Some(p) = page.next().unwrap() {
            assert!(p.vectors.is_empty());
            seen += 1;
        }
        match page.next_offset() {
            Some(PointId::Num(n)) => offset_n = Some(n),
            _ => break,
        }
    }
    assert_eq!(seen, 30);

    // Payload and deletes.
    c.set_payload(&coll, &[PointId::Num(1)], &[("city", Value::from("Rome"))], true).unwrap();
    let mut p = c.get(&coll, &[PointId::Num(1)], false).unwrap();
    assert_eq!(p.next().unwrap().unwrap().get::<&str>("city").unwrap(), "Rome");
    c.delete(&coll, &[PointId::Num(1), PointId::Num(2)], true).unwrap();
    let paris = [Condition::keyword("city", "Paris")];
    c.delete_where(&coll, &Filter { must: &paris, ..Default::default() }, true).unwrap();
    assert_eq!(c.count(&coll, None, true).unwrap(), 31 - 2 - 9);
    let info = c.collection(&coll).unwrap();
    assert!(info.status == CollectionStatus::Green || info.status == CollectionStatus::Yellow);

    // Errors keep the connection.
    let e = c.upsert(&coll, &[Point { id: 5.into(), vector: &[1.0], ..Default::default() }], true).unwrap_err();
    assert!(e.is_invalid_argument() && !e.is_fatal(), "{e}");
    let e = c.count(&name("missing"), None, true).unwrap_err();
    assert!(e.is_not_found(), "{e}");
    assert!(c.collection(&name("missing")).unwrap_err().is_not_found());
    let e = c.invoke("/qdrant.Points/Nope", &[]).unwrap_err();
    assert_eq!(e.code(), Some(12), "{e}");
    let b = c.invoke("/qdrant.Qdrant/HealthCheck", &[]).unwrap();
    assert!(!b.is_empty());

    c.delete_collection(&coll).unwrap();
    assert!(!c.collection_exists(&coll).unwrap());
    c.close();
    assert!(matches!(c.health(), Err(Error::Closed)));
}

#[test]
fn payload_from_json_text() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("json");
    create(&mut c, &coll, 2);
    let doc = r#"{"title": "The \"Rust\" Book", "year": 2018, "price": 39.5, "tags": ["rust", "db", null],
        "meta": {"pages": 552, "isbn": "978-1", "deep": {"ok": true}}, "emoji": "\ud83e\udd80"}"#;
    let extra = [("n", Value::Int(1)), ("raw", Value::Json(r#"[1, 2.5, {"k": "v"}]"#))];
    let p = Point { id: 1.into(), vector: &[0.5, 0.5], payload: &extra, payload_json: doc, ..Default::default() };
    c.upsert(&coll, &[p], true).unwrap();
    {
        let mut got = c.get(&coll, &[1.into()], false).unwrap();
        let p = got.next().unwrap().unwrap();
        assert_eq!(p.get::<&str>("title").unwrap(), "The \"Rust\" Book");
        assert_eq!(p.get::<i64>("year").unwrap(), 2018);
        assert_eq!(p.get::<f64>("price").unwrap(), 39.5);
        assert_eq!(p.get::<i64>("n").unwrap(), 1);
        assert_eq!(p.get::<&str>("emoji").unwrap(), "🦀");
        let Some(ValueRef::Map(meta)) = p.value("meta").unwrap() else { panic!("meta") };
        assert_eq!(meta.get::<i64>("pages").unwrap(), 552);
        let Some(ValueRef::List(tags)) = p.value("tags").unwrap() else { panic!("tags") };
        assert_eq!(tags.len(), 3);
        let Some(ValueRef::List(raw)) = p.value("raw").unwrap() else { panic!("raw") };
        assert_eq!(raw.len(), 3);
    }
    // Merged into the payload, and filtered on.
    c.set_payload_json(&coll, &[1.into()], r#"{"year": 2019, "new": "yes"}"#, true).unwrap();
    {
        let mut got = c.get(&coll, &[1.into()], false).unwrap();
        let p = got.next().unwrap().unwrap();
        assert_eq!(p.get::<i64>("year").unwrap(), 2019);
        assert_eq!(p.get::<&str>("new").unwrap(), "yes");
        assert_eq!(p.get::<f64>("price").unwrap(), 39.5);
    }
    // Text that is not JSON, or not an object: refused before it is sent,
    // and the client goes on.
    assert!(matches!(c.set_payload_json(&coll, &[1.into()], r#"{"a": }"#, true), Err(Error::Usage(_))));
    assert!(matches!(c.set_payload_json(&coll, &[1.into()], "[1]", true), Err(Error::Usage(_))));
    let bad = Point { id: 2.into(), vector: &[0.5, 0.5], payload_json: "{", ..Default::default() };
    assert!(matches!(c.upsert(&coll, &[bad], true), Err(Error::Usage(_))));
    assert_eq!(c.count(&coll, None, true).unwrap(), 1);
    c.delete_collection(&coll).unwrap();
}

#[test]
fn several_calls_in_flight() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("many");
    create(&mut c, &coll, 2);
    // 300 batches of 10: three waves, each in one write.
    let vecs: Vec<[f32; 2]> = (0..3000).map(|i| [1.0, i as f32 + 1.0]).collect();
    let points: Vec<Point> =
        (0..3000).map(|i| Point { id: PointId::Num(i as u64), vector: &vecs[i], ..Default::default() }).collect();
    let batches: Vec<&[Point]> = points.chunks(10).collect();
    let mut seen = Vec::new();
    c.upsert_many(&coll, &batches, true, |i, r| {
        assert!(r.unwrap().completed);
        seen.push(i);
    })
    .unwrap();
    assert_eq!(seen, (0..300).collect::<Vec<_>>());
    assert_eq!(c.count(&coll, None, true).unwrap(), 3000);
    // Calls of different methods, one failing: the others are answered,
    // and the connection goes on.
    // Field 1, the collection's name.
    let field1 = |s: &[u8]| [&[0x0a, s.len() as u8][..], s].concat();
    let exists = field1(coll.as_bytes());
    let missing = field1(b"dbio_no_such_collection");
    let calls: [(&str, &[u8]); 4] = [
        ("/qdrant.Qdrant/HealthCheck", &[]),
        ("/qdrant.Collections/Get", &missing),
        ("/qdrant.Collections/CollectionExists", &exists),
        ("/qdrant.Points/Count", &exists),
    ];
    let mut outcomes = Vec::new();
    c.invoke_many(&calls, |i, r| outcomes.push((i, r.map(|b| b.len()).map_err(|e| e.is_not_found())))).unwrap();
    assert_eq!(outcomes.len(), 4);
    assert!(outcomes[0].1.as_ref().is_ok_and(|&n| n > 0));
    assert_eq!(outcomes[1].1, Err(true));
    assert!(outcomes[2].1.is_ok() && outcomes[3].1.is_ok());
    assert!(matches!(c.invoke_many(&[("nope", &[])], |_, _| ()), Err(Error::Usage(_))));
    assert!(!c.health().unwrap().is_empty());
    // An empty list makes no call.
    c.invoke_many(&[], |_, _| panic!("no call")).unwrap();
    c.delete_collection(&coll).unwrap();
    // Large batches, past the server's flow-control windows, gzipped and
    // not.
    let big = name("many_big");
    create(&mut c, &big, 256);
    let vecs: Vec<Vec<f32>> = (0..8000).map(|i| (0..256).map(|j| ((i * 7 + j) % 97) as f32 + 1.0).collect()).collect();
    let points: Vec<Point> =
        (0..8000).map(|i| Point { id: PointId::Num(i as u64), vector: &vecs[i], ..Default::default() }).collect();
    let batches: Vec<&[Point]> = points.chunks(1000).collect();
    let sep = if u.contains('?') { '&' } else { '?' };
    for url in [u.clone(), format!("{u}{sep}compress=gzip")] {
        let mut z = Conn::connect(&url).unwrap();
        let mut k = 0;
        z.upsert_many(&big, &batches, true, |_, r| {
            assert!(r.unwrap().completed);
            k += 1;
        })
        .unwrap();
        assert_eq!(k, 8);
        assert_eq!(z.count(&big, None, true).unwrap(), 8000);
    }
    c.delete_collection(&big).unwrap();
}

#[test]
fn named_and_sparse_vectors() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("named");
    c.create_collection(&CollectionConfig {
        name: &coll,
        named_vectors: &[("a", VectorParams { size: 2, distance: Distance::Dot, ..Default::default() })],
        sparse_vectors: &["s"],
        ..Default::default()
    })
    .unwrap();
    let vs = [("a", Vector::Dense(&[1.0, 2.0])), ("s", Vector::Sparse { indices: &[3, 10], values: &[0.5, 0.25] })];
    c.upsert(&coll, &[Point { id: 1.into(), vectors: &vs, ..Default::default() }], true).unwrap();
    let mut got = c.get(&coll, &[PointId::Num(1)], true).unwrap();
    let p = got.next().unwrap().unwrap();
    assert_eq!(p.vectors.named("a").unwrap().unwrap().dense().unwrap().iter().collect::<Vec<_>>(), [1.0, 2.0]);
    let Some(VectorRef::Sparse { indices, values }) = p.vectors.named("s").unwrap() else { panic!() };
    assert_eq!(indices.iter().collect::<Vec<_>>(), [3, 10]);
    assert_eq!(values.iter().collect::<Vec<_>>(), [0.5, 0.25]);
    let mut hits = c.search(&coll, &Search { vector: &[1.0, 1.0], vector_name: "a", ..Default::default() }).unwrap();
    assert_eq!(hits.next().unwrap().unwrap().score, 3.0);
    c.delete_collection(&coll).unwrap();
}

#[test]
fn large_requests_and_responses() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("large");
    create(&mut c, &coll, 128);
    // About 1.1 MB of points in one call: more than HTTP/2's first windows.
    let vectors: Vec<Vec<f32>> =
        (0..2000).map(|i| (0..128).map(|j| ((i * 7 + j) % 13) as f32 + 1.0).collect()).collect();
    let mut batch = Batch::new();
    for (i, v) in vectors.iter().enumerate() {
        batch
            .add(&Point {
                id: PointId::Num(i as u64),
                vector: v,
                payload: &[("i", Value::from(i as i64))],
                ..Default::default()
            })
            .unwrap();
    }
    c.upsert_batch(&coll, &mut batch, true).unwrap();
    let mut page = c.scroll(&coll, None, None, 2000, true).unwrap();
    let mut n = 0;
    while let Some(p) = page.next().unwrap() {
        assert_eq!(p.vectors.vector().unwrap().unwrap().dense().unwrap().len(), 128);
        n += 1;
    }
    assert_eq!(n, 2000);
    // A response past the limit is refused, and the client goes on.
    let mut cfg: Config = u.parse().unwrap();
    cfg.max_response(64 << 10);
    let mut small = Conn::connect_config(&cfg).unwrap();
    assert!(small.scroll(&coll, None, None, 2000, true).is_err());
    assert_eq!(small.count(&coll, None, true).unwrap(), 2000);
    c.delete_collection(&coll).unwrap();
}

#[test]
fn connections() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.api_key("wrong-key");
    // Qdrant 1.20 answers the health check without a key: the first call
    // that needs one is refused then.
    let e = match Conn::connect_config(&cfg) {
        Err(e) => e,
        Ok(mut c) => c.collections().map(|_| ()).unwrap_err(),
    };
    assert_eq!(e.code(), Some(16), "{e}");
    let mut bad: Config = u.parse().unwrap();
    bad.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
    assert!(matches!(Conn::connect_config(&bad), Err(Error::Io(_))));
    let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
    for _ in 0..10 {
        let mut c = p.get().unwrap();
        assert!(!c.health().unwrap().is_empty());
    }
    // Many calls on one connection: stream ids move on.
    let mut c = Conn::connect(&u).unwrap();
    for _ in 0..500 {
        c.health().unwrap();
    }
    assert!(c.check_conn());
}

#[test]
fn universal_queries_and_aliases() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("query");
    c.create_collection(&CollectionConfig {
        name: &coll,
        named_vectors: &[("d", VectorParams { size: 2, distance: Distance::Dot, ..Default::default() })],
        sparse_vectors: &["s"],
        ..Default::default()
    })
    .unwrap();
    c.create_field_index(&coll, "n", FieldType::Integer).unwrap();
    c.create_field_index(&coll, "g", FieldType::Keyword).unwrap();
    let dense: Vec<[f32; 2]> = (0..10).map(|i| [1.0, i as f32]).collect();
    let idx: Vec<[u32; 1]> = (0..10).map(|i| [i % 3]).collect();
    let groups = ["a", "b"];
    for i in 0..10usize {
        let vs = [("d", Vector::Dense(&dense[i])), ("s", Vector::Sparse { indices: &idx[i], values: &[1.0] })];
        let payload = [("n", Value::Int(i as i64)), ("g", Value::from(groups[i % 2]))];
        c.upsert(
            &coll,
            &[Point { id: PointId::Num(i as u64), vectors: &vs, payload: &payload, ..Default::default() }],
            true,
        )
        .unwrap();
    }
    let ids = |mut p: dbio_qdrant::Points<'_>| {
        let mut v = Vec::new();
        while let Some(x) = p.next().unwrap() {
            let PointId::Num(n) = x.id else { panic!() };
            v.push(n);
        }
        v
    };

    // Nearest by a dense vector: the largest second coordinate first.
    let q = Query {
        query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
        using: "d",
        limit: 3,
        with_payload: true,
        ..Default::default()
    };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [9, 8, 7]);
    // Nearest to a stored point, by id.
    let q = Query {
        query: Some(QueryKind::Nearest(Input::Id(PointId::Num(9)))),
        using: "d",
        limit: 2,
        ..Default::default()
    };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [8, 7]);

    // Hybrid: a dense and a sparse prefetch fused by RRF.
    let pre = [
        Prefetch {
            query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
            using: "d",
            limit: 5,
            ..Default::default()
        },
        Prefetch {
            query: Some(QueryKind::Nearest(Input::Sparse { indices: &[0], values: &[1.0] })),
            using: "s",
            limit: 5,
            ..Default::default()
        },
    ];
    for f in [Fusion::Rrf, Fusion::Dbsf] {
        let q = Query { prefetch: &pre, query: Some(QueryKind::Fusion(f)), limit: 3, ..Default::default() };
        let got = ids(c.query(&coll, &q).unwrap());
        assert_eq!(got.len(), 3);
        assert_eq!(got[0], 9, "{f:?}");
    }
    // A nested prefetch narrows by filter, then the outer query reranks.
    let filter =
        Filter { must: &[Condition::Range("n", Range { lt: Some(5.0), ..Default::default() })], ..Default::default() };
    let inner = [Prefetch { filter: Some(&filter), limit: 10, ..Default::default() }];
    let outer = [Prefetch {
        prefetch: &inner,
        query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
        using: "d",
        limit: 10,
        ..Default::default()
    }];
    let q = Query {
        prefetch: &outer,
        query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
        using: "d",
        limit: 2,
        ..Default::default()
    };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [4, 3]);

    // Recommend, both strategies.
    for strategy in [RecommendStrategy::AverageVector, RecommendStrategy::BestScore] {
        let pos = [Input::Id(PointId::Num(9))];
        let neg = [Input::Dense(&[0.0, -1.0])];
        let q = Query {
            query: Some(QueryKind::Recommend { positive: &pos, negative: &neg, strategy }),
            using: "d",
            limit: 1,
            ..Default::default()
        };
        assert_eq!(ids(c.query(&coll, &q).unwrap()).len(), 1);
    }
    // Discover and context.
    let pairs = [(Input::Id(PointId::Num(9)), Input::Id(PointId::Num(0)))];
    let q = Query {
        query: Some(QueryKind::Discover { target: Input::Dense(&[0.0, 1.0]), context: &pairs }),
        using: "d",
        limit: 2,
        ..Default::default()
    };
    assert_eq!(ids(c.query(&coll, &q).unwrap()).len(), 2);
    let q = Query { query: Some(QueryKind::Context(&pairs)), using: "d", limit: 2, ..Default::default() };
    assert_eq!(ids(c.query(&coll, &q).unwrap()).len(), 2);
    // Order by a payload key, both ways, with a filter.
    let q = Query { query: Some(QueryKind::OrderBy { key: "n", descending: true }), limit: 3, ..Default::default() };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [9, 8, 7]);
    let q = Query {
        query: Some(QueryKind::OrderBy { key: "n", descending: false }),
        filter: Some(&filter),
        limit: 10,
        ..Default::default()
    };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [0, 1, 2, 3, 4]);
    // A random sample, and no query at all (in id order), with an offset.
    let q = Query { query: Some(QueryKind::Sample), limit: 4, ..Default::default() };
    assert_eq!(ids(c.query(&coll, &q).unwrap()).len(), 4);
    let q = Query { limit: 2, offset: 3, ..Default::default() };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [3, 4]);
    // Exact search and a score threshold.
    let q = Query {
        query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
        using: "d",
        exact: true,
        hnsw_ef: 64,
        score_threshold: Some(7.5),
        limit: 10,
        ..Default::default()
    };
    assert_eq!(ids(c.query(&coll, &q).unwrap()), [9, 8]);

    // A batch: each query's points in order.
    let qs = [
        Query {
            query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
            using: "d",
            limit: 1,
            ..Default::default()
        },
        Query { query: Some(QueryKind::OrderBy { key: "n", descending: false }), limit: 2, ..Default::default() },
    ];
    let mut b = c.query_batch(&coll, &qs).unwrap();
    assert_eq!(ids(b.next().unwrap().unwrap()), [9]);
    assert_eq!(ids(b.next().unwrap().unwrap()), [0, 1]);
    assert!(b.next().unwrap().is_none());

    // Groups by a keyword.
    let q = Query {
        query: Some(QueryKind::Nearest(Input::Dense(&[0.0, 1.0]))),
        using: "d",
        limit: 2,
        with_payload: true,
        ..Default::default()
    };
    let mut gs = c.query_groups(&coll, &q, "g", 2).unwrap();
    let mut seen = Vec::new();
    while let Some(g) = gs.next().unwrap() {
        let GroupKey::Str(k) = g.key else { panic!("{:?}", g.key) };
        let hits = ids(g.hits);
        assert_eq!(hits.len(), 2);
        seen.push((k.to_string(), hits));
    }
    seen.sort();
    assert_eq!(seen, [("a".to_string(), vec![8, 6]), ("b".to_string(), vec![9, 7])]);
    // A grouped query takes no offset.
    assert!(c.query_groups(&coll, &Query { offset: 1, ..q }, "g", 2).is_err());
    // A refused query leaves the client usable.
    let bad = Query { query: Some(QueryKind::Nearest(Input::Dense(&[1.0]))), using: "d", ..Default::default() };
    assert!(c.query(&coll, &bad).unwrap_err().as_db().is_some());

    // Aliases.
    let a1 = name("alias1");
    let a2 = name("alias2");
    c.create_alias(&a1, &coll).unwrap();
    let has = |c: &mut Conn, alias: &str, all: bool| {
        let mut l = if all { c.aliases().unwrap() } else { c.collection_aliases(&coll).unwrap() };
        let mut found = false;
        while let Some((a, col)) = l.next().unwrap() {
            if a == alias {
                assert_eq!(col, coll);
                found = true;
            }
        }
        found
    };
    assert!(has(&mut c, &a1, true));
    assert!(has(&mut c, &a1, false));
    // A query through the alias.
    let q = Query { limit: 1, ..Default::default() };
    assert_eq!(ids(c.query(&a1, &q).unwrap()), [0]);
    c.rename_alias(&a1, &a2).unwrap();
    assert!(!has(&mut c, &a1, true));
    assert!(has(&mut c, &a2, false));
    c.update_aliases(&[AliasChange::Delete(&a2), AliasChange::Create { collection: &coll, alias: &a1 }]).unwrap();
    assert!(!has(&mut c, &a2, true));
    c.delete_alias(&a1).unwrap();
    assert!(!has(&mut c, &a1, false));
    c.delete_collection(&coll).unwrap();
}

#[test]
fn gzip_compression() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    let mut c = Conn::connect(&format!("{u}{sep}compress=gzip")).unwrap();
    let coll = name("gzip");
    create(&mut c, &coll, 64);
    // Large enough to be sent packed, and to come back packed.
    let vectors: Vec<Vec<f32>> = (0..500).map(|i| (0..64).map(|j| ((i + j) % 5) as f32 + 1.0).collect()).collect();
    let mut batch = Batch::new();
    for (i, v) in vectors.iter().enumerate() {
        batch
            .add(&Point {
                id: PointId::Num(i as u64),
                vector: v,
                payload: &[("i", Value::from(i as i64))],
                ..Default::default()
            })
            .unwrap();
    }
    c.upsert_batch(&coll, &mut batch, true).unwrap();
    for _ in 0..3 {
        let mut page = c.scroll(&coll, None, None, 500, true).unwrap();
        let mut n = 0;
        while let Some(p) = page.next().unwrap() {
            let PointId::Num(id) = p.id else { panic!("a numeric id") };
            let v = p.vectors.vector().unwrap().unwrap().dense().unwrap();
            assert_eq!(v.len(), 64);
            assert!(id < 500);
            n += 1;
        }
        assert_eq!(n, 500);
    }
    // Small calls go plain on the same connection.
    assert_eq!(c.count(&coll, None, true).unwrap(), 500);
    c.delete_collection(&coll).unwrap();
}

#[test]
fn snapshots() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("snap");
    create(&mut c, &coll, 4);
    c.upsert(&coll, &[Point { id: PointId::Num(1), vector: &[1.0, 2.0, 3.0, 4.0], ..Default::default() }], true)
        .unwrap();
    let s = c.create_snapshot(&coll).unwrap();
    let made = s.name.to_string();
    assert!(made.ends_with(".snapshot"), "{made}");
    assert!(s.size > 0 && s.created > 1_600_000_000);
    let mut names = Vec::new();
    let mut list = c.snapshots(&coll).unwrap();
    while let Some(s) = list.next().unwrap() {
        names.push(s.name.to_string());
    }
    assert!(names.contains(&made));
    c.delete_snapshot(&coll, &made).unwrap();
    assert!(c.snapshots(&coll).unwrap().next().unwrap().is_none());
    assert!(c.delete_snapshot(&coll, "no-such.snapshot").is_err());
    // The whole storage. It fails when a collection that other tests
    // running at once delete goes while the server copies it: tried again.
    let full = {
        let mut tries = 0;
        loop {
            match c.create_full_snapshot() {
                Ok(s) => break s.name.to_string(),
                Err(e) if e.is_not_found() && tries < 10 => {
                    tries += 1;
                    std::thread::sleep(Duration::from_millis(200));
                }
                Err(e) => panic!("{e}"),
            }
        }
    };
    let mut found = false;
    let mut list = c.full_snapshots().unwrap();
    while let Some(s) = list.next().unwrap() {
        found |= s.name == full;
    }
    assert!(found);
    c.delete_full_snapshot(&full).unwrap();
    c.delete_collection(&coll).unwrap();
}

#[test]
fn custom_sharding() {
    // Shard keys need a server in distributed mode: QDRANT_CLUSTER_URL.
    let Some(u) = std::env::var("QDRANT_CLUSTER_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("shards");
    c.create_collection(&CollectionConfig {
        name: &coll,
        vectors: Some(VectorParams { size: 2, distance: Distance::Dot, ..Default::default() }),
        custom_sharding: true,
        ..Default::default()
    })
    .unwrap();
    match c.create_shard_key(&coll, ShardKey::Keyword("eu"), &ShardKeyOptions::default()) {
        Ok(made) => assert!(made),
        // A server not in distributed mode has no shard keys.
        Err(e) if e.to_string().contains("Distributed mode disabled") => {
            c.delete_collection(&coll).unwrap();
            return;
        }
        Err(e) => panic!("{e}"),
    }
    assert!(c.create_shard_key(&coll, 7u64.into(), &ShardKeyOptions { shards: 1, ..Default::default() }).unwrap());
    match c.shard_keys(&coll) {
        Ok(mut ks) => {
            let mut keys = Vec::new();
            while let Some(k) = ks.next().unwrap() {
                keys.push(format!("{k:?}"));
            }
            keys.sort();
            assert_eq!(keys, ["Keyword(\"eu\")", "Number(7)"]);
        }
        // ListShardKeys came after Qdrant 1.13.
        Err(e) => assert_eq!(e.code(), Some(12), "{e}"),
    }
    // A write with no key is refused; with one, it goes to that key.
    let p = |id: u64| Point { id: PointId::Num(id), vector: &[1.0, 0.5], ..Default::default() };
    assert!(c.upsert(&coll, &[p(1)], true).is_err());
    c.set_shard_keys(&["eu".into()], None).unwrap();
    c.upsert(&coll, &[p(1), p(2)], true).unwrap();
    c.set_shard_keys(&[7u64.into()], None).unwrap();
    c.upsert(&coll, &[p(3)], true).unwrap();
    assert_eq!(c.count(&coll, None, true).unwrap(), 1);
    let s = Search { vector: &[1.0, 1.0], limit: 10, ..Default::default() };
    assert_eq!(c.search(&coll, &s).unwrap().count().unwrap(), 1);
    c.set_shard_keys(&["eu".into()], None).unwrap();
    assert_eq!(c.count(&coll, None, true).unwrap(), 2);
    assert_eq!(c.scroll(&coll, None, None, 10, false).unwrap().count().unwrap(), 2);
    let q = Query { limit: 10, ..Default::default() };
    assert_eq!(c.query(&coll, &q).unwrap().count().unwrap(), 2);
    // Every shard again.
    c.set_shard_keys(&[], None).unwrap();
    assert_eq!(c.count(&coll, None, true).unwrap(), 3);
    assert!(c.delete_shard_key(&coll, 7u64.into()).unwrap());
    assert_eq!(c.count(&coll, None, true).unwrap(), 2);
    c.delete_collection(&coll).unwrap();
}

/// Writes points `ids`, with `t` of each from `t_of`, and kind `k`.
fn put_points(c: &mut Conn, coll: &str, ids: std::ops::Range<u64>, t_of: impl Fn(u64) -> i64, gone: u64) {
    let payloads: Vec<[(&str, Value<'_>); 3]> = ids
        .clone()
        .map(|i| {
            [
                ("t", Value::Int(t_of(i))),
                ("kind", Value::from(if i % 2 == 0 { "even" } else { "odd" })),
                ("gone", Value::Bool(i == gone)),
            ]
        })
        .collect();
    let points: Vec<Point<'_>> = ids
        .clone()
        .zip(&payloads)
        .map(|(i, p)| Point { id: PointId::Num(i), vector: &[1.0, 0.5], payload: p, ..Default::default() })
        .collect();
    c.upsert(coll, &points, true).unwrap();
}

#[test]
fn poll_stream() {
    use dbio_qdrant::{Op, PollOptions};
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let coll = name("poll");
    create(&mut c, &coll, 2);
    c.create_field_index(&coll, "t", FieldType::Integer).unwrap();
    c.create_field_index(&coll, "kind", FieldType::Keyword).unwrap();
    // Two points a value: ties the stream tells apart by id.
    put_points(&mut c, &coll, 0..8, |i| (i / 2) as i64, 5);
    let mut o = PollOptions::new(&coll, "t");
    o.deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut seen = Vec::new();
    let mut last = None;
    for k in 0..8i64 {
        let ch = s.next().unwrap();
        let PointId::Num(id) = ch.point().id else { panic!() };
        assert_eq!(ch.table().table, coll);
        assert_eq!(ch.point().get::<i64>("t").unwrap(), k / 2);
        assert_eq!(ch.op(), if id == 5 { Op::Delete } else { Op::Insert });
        let text = ch.position().to_string();
        assert!(text.starts_with(&format!("[{},", k / 2)) && text.ends_with(&format!("{id}]")), "{text}");
        let mut w = String::new();
        ch.write_position(&mut w).unwrap();
        assert_eq!(w, text);
        if k == 2 {
            last = Some(ch.position());
        }
        seen.push(id);
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..8).collect::<Vec<_>>());
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    put_points(s.conn(), &coll, 9..10, |_| 9, 0);
    let ch = s.next_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(ch.position().to_string(), "[9,9]");
    let c = s.into_conn();

    // Resumes after a position inside a tie: the other point of it next.
    let p = last.unwrap();
    let mut o = PollOptions::new(&coll, "t");
    o.after(p.clone()).replacing().with_vectors().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let ch = s.next().unwrap();
    assert_eq!(ch.op(), Op::Replace);
    assert_eq!(ch.point().get::<i64>("t").unwrap(), 1);
    assert!(!p.to_string().ends_with(&format!(",{}]", ch.point().id)));
    assert!(ch.point().vectors.vector().unwrap().is_some());
    let mut n = 1;
    while s.next_timeout(Duration::from_millis(100)).unwrap().is_some() {
        n += 1;
    }
    assert_eq!(n, 6);
    let c = s.into_conn();

    // From now, and a filter.
    let mut o = PollOptions::new(&coll, "t");
    let must = [Condition::keyword("kind", "even")];
    o.filter(&Filter { must: &must, ..Default::default() }).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    put_points(s.conn(), &coll, 10..12, |i| i as i64, 0);
    assert_eq!(s.next().unwrap().point().id, PointId::Num(10));
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s.into_conn();
    c.delete_collection(&coll).unwrap();
    assert!(matches!(c.poll_stream(&PollOptions::new("", "t")), Err(Error::Usage(_))));
}
