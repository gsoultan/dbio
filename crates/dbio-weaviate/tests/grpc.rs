//! The gRPC API against a live server: WEAVIATE_URL, such as
//! `weaviate://api-key@127.0.0.1:8080`, with its gRPC port at 50051 (or
//! the URL's `grpc_port`). Skipped when it is not set.

use dbio_weaviate::{
    Bm25, Conn, DeleteMany, GrpcBatch, GrpcConn, GrpcObject, GrpcSearch, GrpcValue, Hybrid, NearObject, NearVector,
    Prop, Where,
};

fn url() -> Option<String> {
    std::env::var("WEAVIATE_URL").ok().filter(|u| !u.is_empty())
}

fn fresh(c: &mut Conn, tag: &str, extra: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("DbioGrpc{tag}{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none"{extra},"properties":[{{"name":"title","dataType":["text"]}},{{"name":"year","dataType":["int"]}},{{"name":"tags","dataType":["text[]"]}},{{"name":"score","dataType":["number"]}},{{"name":"ok","dataType":["boolean"]}}]}}"#
    ))
    .unwrap();
    class
}

fn id(n: u32) -> String {
    format!("00000000-0000-0000-0000-{n:012}")
}

fn load(g: &mut GrpcConn, class: &str, tenant: &str, n: u32) {
    let ids: Vec<String> = (0..n).map(id).collect();
    let titles: Vec<String> = (0..n).map(|i| format!("book {i} about rust")).collect();
    let vectors: Vec<[f32; 3]> = (0..n).map(|i| [1.0, i as f32, 0.5]).collect();
    let mut batch = GrpcBatch::new();
    for i in 0..n as usize {
        let props = [
            ("title", Prop::Text(&titles[i])),
            ("year", Prop::Int(2000 + i as i64)),
            ("tags", Prop::Texts(if i % 2 == 0 { &["even", "x"] } else { &["odd"] })),
            ("score", Prop::Number(i as f64 / 2.0)),
            ("ok", Prop::Bool(i % 3 == 0)),
        ];
        batch
            .add(&GrpcObject {
                collection: class,
                id: &ids[i],
                tenant,
                properties: &props,
                vector: &vectors[i],
                ..Default::default()
            })
            .unwrap();
    }
    let mut reply = g.batch(&mut batch).unwrap();
    assert_eq!(reply.failed(), 0, "{:?}", reply.next());
    assert!(batch.is_empty());
}

#[test]
fn searches_batches_and_deletes() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let class = fresh(&mut c, "S", "");
    let mut g = GrpcConn::connect(&url).unwrap();
    load(&mut g, &class, "", 20);

    // Near a vector: the nearest first, with distances and vectors.
    let s = GrpcSearch {
        collection: &class,
        near_vector: Some(NearVector { vector: &[1.0, 3.0, 0.5], ..Default::default() }),
        with_vector: true,
        limit: 5,
        ..Default::default()
    };
    {
        let mut hits = g.search(&s).unwrap();
        assert_eq!(hits.len(), 5);
        let h = hits.next().unwrap().unwrap();
        assert_eq!(h.id, id(3));
        assert!(h.distance.is_some());
        assert_eq!(h.vector().unwrap().iter().collect::<Vec<_>>(), [1.0, 3.0, 0.5]);
        assert_eq!(h.get::<&str>("title").unwrap(), "book 3 about rust");
        assert_eq!(h.get::<i64>("year").unwrap(), 2003);
        assert_eq!(h.get::<f64>("score").unwrap(), 1.5);
        assert!(h.get::<bool>("ok").unwrap());
        let GrpcValue::List(tags) = h.get::<GrpcValue<'_>>("tags").unwrap() else { panic!("a list") };
        let mut t = tags.texts().unwrap();
        assert_eq!((t.next().unwrap(), t.next().unwrap()), (Some("odd"), None));
    }
    // Only some properties.
    {
        let only = GrpcSearch { properties: &["year"], with_vector: false, ..s };
        let mut hits = g.search(&only).unwrap();
        let h = hits.next().unwrap().unwrap();
        assert!(h.vector().is_none());
        assert_eq!(h.get::<i64>("year").unwrap(), 2003);
        assert!(h.get::<&str>("title").is_err());
    }
    // A filter: even tags and a year past 2010.
    let w = [Where::contains_any(&["tags"], &["even"][..]), Where::gt(&["year"], 2010i64)];
    let both = Where::And(&w);
    {
        let f = GrpcSearch { collection: &class, filter: Some(&both), limit: 100, ..Default::default() };
        let mut hits = g.search(&f).unwrap();
        let mut years = Vec::new();
        while let Some(h) = hits.next().unwrap() {
            years.push(h.get::<i64>("year").unwrap());
        }
        years.sort();
        assert_eq!(years, [2012, 2014, 2016, 2018]);
    }
    // Keywords and hybrid: scored.
    {
        let k = GrpcSearch {
            collection: &class,
            bm25: Some(Bm25 { query: "book 7", properties: &["title"] }),
            limit: 3,
            ..Default::default()
        };
        let mut hits = g.search(&k).unwrap();
        let h = hits.next().unwrap().unwrap();
        assert!(h.score.is_some_and(|s| s > 0.0));
        let hy = GrpcSearch {
            collection: &class,
            hybrid: Some(Hybrid { query: "rust", alpha: Some(0.5), vector: &[1.0, 9.0, 0.5], ..Default::default() }),
            limit: 3,
            ..Default::default()
        };
        let mut hits = g.search(&hy).unwrap();
        assert_eq!(hits.next().unwrap().unwrap().id, id(9));
        let near = GrpcSearch {
            collection: &class,
            near_object: Some(NearObject { id: &id(4), ..Default::default() }),
            limit: 1,
            ..Default::default()
        };
        assert_eq!(g.search(&near).unwrap().next().unwrap().unwrap().id, id(4));
    }
    // Sorted pages, and paging after an id.
    {
        let sorted = GrpcSearch { collection: &class, sort: &[("year", false)], limit: 2, ..Default::default() };
        let mut hits = g.search(&sorted).unwrap();
        assert_eq!(hits.next().unwrap().unwrap().get::<i64>("year").unwrap(), 2019);
        let after = id(17);
        let page = GrpcSearch { collection: &class, after: &after, limit: 10, ..Default::default() };
        assert_eq!(g.search(&page).unwrap().len(), 2);
    }
    // A failed object is named, and the rest go in.
    {
        let mut batch = GrpcBatch::new();
        let bad = [("year", Prop::Text("not a number"))];
        let good = [("year", Prop::Int(1))];
        let (a, b) = (id(100), id(101));
        batch.add(&GrpcObject { collection: &class, id: &a, properties: &good, ..Default::default() }).unwrap();
        batch.add(&GrpcObject { collection: &class, id: &b, properties: &bad, ..Default::default() }).unwrap();
        let mut reply = g.batch(&mut batch).unwrap();
        assert_eq!(reply.failed(), 1);
        let (at, why) = reply.next().unwrap().unwrap();
        assert_eq!(at, 1);
        assert!(!why.is_empty());
    }
    // Deletes by filter: a dry run, then the real one.
    let old = Where::lt(&["year"], 2005i64);
    let d = DeleteMany { collection: &class, filter: &old, dry_run: true, tenant: "" };
    let r = g.delete_many(&d).unwrap();
    // A dry run counts what would go, and takes nothing: the real one
    // finds the same.
    assert_eq!(r.matches, 6);
    let r = g.delete_many(&DeleteMany { dry_run: false, ..d }).unwrap();
    assert_eq!((r.matches, r.successful, r.failed), (6, 6, 0));
    assert_eq!(g.search(&GrpcSearch { collection: &class, limit: 100, ..Default::default() }).unwrap().len(), 15);
    // An unknown collection is the server's error, and the client goes on.
    let e = g.search(&GrpcSearch { collection: "DbioNoSuchClass", ..Default::default() }).unwrap_err();
    assert!(e.code().is_some(), "{e}");
    assert_eq!(g.search(&GrpcSearch { collection: &class, limit: 1, ..Default::default() }).unwrap().len(), 1);
    c.delete_class(&class).unwrap();
}

#[test]
fn tenants_and_compression() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let class = fresh(&mut c, "T", r#","multiTenancyConfig":{"enabled":true}"#);
    c.add_tenants(&class, &["alpha", "beta"]).unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let mut g = GrpcConn::connect(&format!("{url}{sep}grpc_compress=gzip")).unwrap();
    let mut names = Vec::new();
    let mut ts = g.tenants(&class).unwrap();
    while let Some((name, status)) = ts.next().unwrap() {
        names.push(name.to_string());
        assert!(!status.is_empty());
    }
    names.sort();
    assert_eq!(names, ["alpha", "beta"]);
    // A batch large enough to go packed, and answers that come back so.
    load(&mut g, &class, "alpha", 200);
    let s = GrpcSearch { collection: &class, tenant: "alpha", limit: 200, with_vector: true, ..Default::default() };
    assert_eq!(g.search(&s).unwrap().len(), 200);
    assert_eq!(g.search(&GrpcSearch { tenant: "beta", ..s }).unwrap().len(), 0);
    c.delete_class(&class).unwrap();
}

#[test]
fn a_wrong_key_is_refused() {
    let Some(url) = url() else { return };
    let Some((scheme, rest)) = url.split_once("://") else { return };
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let mut g = GrpcConn::connect(&format!("{scheme}://wrong-key@{host}")).unwrap();
    let e = g.search(&GrpcSearch { collection: "Anything", ..Default::default() }).unwrap_err();
    // Weaviate answers UNKNOWN (2) with the reason, not UNAUTHENTICATED.
    assert!(e.code().is_some() && e.to_string().contains("api key"), "{e}");
}
