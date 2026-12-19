//! Against a running Qdrant: skipped unless QDRANT_URL is set, such as
//! `qdrant://api-key@127.0.0.1:6334`.

use dbio_qdrant::{
    Batch, CollectionConfig, CollectionStatus, Condition, Config, Conn, Distance, Error, FieldType, Filter, Match,
    Point, PointId, PoolConfig, Range, Search, Value, ValueRef, Vector, VectorParams, VectorRef, pool,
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
    let e = Conn::connect_config(&cfg).unwrap_err();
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
