//! Against a live server: WEAVIATE_URL, such as
//! `weaviate://api-key@127.0.0.1:8080`. Skipped when it is not set.

use dbio_weaviate::{Batch, Bm25, Config, Conn, GetRequest, Hybrid, NearObject, NearVector, Object, Where};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("WEAVIATE_URL").ok().filter(|u| !u.is_empty())
}

/// A fresh class name, and its schema: a title, a year, tags and a vector
/// of 3.
fn fresh(c: &mut Conn, tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("Dbio{tag}{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none","properties":[{{"name":"title","dataType":["text"]}},{{"name":"year","dataType":["int"]}},{{"name":"tags","dataType":["text[]"]}},{{"name":"score","dataType":["number"]}}]}}"#
    ))
    .unwrap();
    class
}

fn id(n: u32) -> String {
    format!("00000000-0000-0000-0000-{n:012}")
}

#[test]
fn objects() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    assert!(c.meta().unwrap().version.starts_with('1'));
    c.ping().unwrap();
    let class = fresh(&mut c, "Obj");
    assert!(c.class_exists(&class).unwrap());
    assert!(!c.class_exists("DbioNoSuchClass").unwrap());
    assert!(c.class(&class).unwrap().unwrap().contains("\"title\""));
    assert!(c.classes().unwrap().contains(&class));
    let e = c.create_class(&format!(r#"{{"class":"{class}"}}"#)).unwrap_err();
    assert!(e.status().is_some_and(|s| s >= 400), "{e}");

    let a = id(1);
    let props = r#"{"title":"o'neil \"q\" é 中文 😀","year":2018,"tags":["a","b"],"score":1.5}"#;
    let s = c
        .create(&Object { class: &class, id: &a, properties: props, vector: &[0.1, 0.2, 0.3], ..Default::default() })
        .unwrap();
    assert_eq!((s.id, s.class), (a.as_str(), class.as_str()));
    assert!(s.created > 0);
    let s = c.get(&class, &a, "", true).unwrap().unwrap();
    assert!(s.properties.contains("\"year\":2018"), "{}", s.properties);
    assert_eq!(s.vector.iter().collect::<Vec<_>>(), [0.1, 0.2, 0.3]);
    assert!(c.get(&class, &a, "", false).unwrap().unwrap().vector.is_empty());
    assert!(c.get(&class, &id(9), "", false).unwrap().is_none());
    assert!(c.exists(&class, &a, "").unwrap());
    assert!(!c.exists(&class, &id(9), "").unwrap());
    assert!(c.get(&class, "not-a-uuid", "", false).is_err());
    assert!(c.get("bad class", &a, "", false).is_err());

    c.merge(&Object { class: &class, id: &a, properties: r#"{"year":2019}"#, ..Default::default() }).unwrap();
    let s = c.get(&class, &a, "", false).unwrap().unwrap();
    assert!(s.properties.contains("\"year\":2019") && s.properties.contains("title"));
    c.replace(&Object {
        class: &class,
        id: &a,
        properties: r#"{"title":"new"}"#,
        vector: &[1.0, 0.0, 0.0],
        ..Default::default()
    })
    .unwrap();
    let s = c.get(&class, &a, "", false).unwrap().unwrap();
    assert!(!s.properties.contains("year"));
    let e = c.create(&Object { class: &class, properties: r#"{"year":"x"}"#, ..Default::default() }).unwrap_err();
    assert!(e.is_unprocessable(), "{e}");
    c.delete(&class, &a, "").unwrap();
    // Weaviate deletes what is not there without complaint.
    c.delete(&class, &a, "").unwrap();
    assert!(!c.exists(&class, &a, "").unwrap());
    c.add_property(&class, r#"{"name":"extra","dataType":["text"]}"#).unwrap();
    assert!(c.class(&class).unwrap().unwrap().contains("\"extra\""));
    let body = c.request("GET", "/v1/nodes", "").unwrap();
    assert!(body.contains("nodes"), "{body}");
    assert!(c.request("BREW", "/", "").is_err());
    c.delete_class(&class).unwrap();
    assert!(!c.class_exists(&class).unwrap());
    c.close().unwrap();
}

#[test]
fn batches_and_search() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let class = fresh(&mut c, "Search");
    let mut batch = Batch::new();
    let ids: Vec<String> = (1..=20).map(id).collect();
    let props: Vec<String> = (1..=20)
        .map(|i| format!(r#"{{"title":"book {i} rust","year":{},"tags":["t{}"],"score":{i}.5}}"#, 2000 + i, i % 3))
        .collect();
    let vectors: Vec<[f32; 3]> = (1..=20).map(|i| [i as f32, 1.0, 0.0]).collect();
    for i in 0..20 {
        batch
            .add(&Object {
                class: &class,
                id: &ids[i],
                properties: &props[i],
                vector: &vectors[i],
                ..Default::default()
            })
            .unwrap();
    }
    batch.add(&Object { class: &class, properties: r#"{"year":"bad"}"#, ..Default::default() }).unwrap();
    let r = c.batch_create(&mut batch).unwrap();
    assert_eq!((r.len(), r.failed()), (21, 1));
    assert_eq!(r.item(0).unwrap().id, ids[0]);
    let bad = r.item(20).unwrap();
    assert!(bad.failed && bad.error.contains("year"), "{bad:?}");
    assert!(batch.is_empty());
    assert!(c.batch_create(&mut batch).is_err());

    assert_eq!(c.count(&class, None, "").unwrap(), 20);
    let recent = Where::gte(&["year"], 2015);
    assert_eq!(c.count(&class, Some(&recent), "").unwrap(), 6);
    let kids = [Where::gte(&["year"], 2010), Where::contains_any(&["tags"], &["t0"][..])];
    let both = Where::And(&kids);
    assert_eq!(c.count(&class, Some(&both), "").unwrap(), 3);
    let like = Where::like(&["title"], "book 1*");
    assert_eq!(c.count(&class, Some(&like), "").unwrap(), 11);

    // Near a vector: the nearest by cosine distance are the smallest i.
    let req = GetRequest {
        class: &class,
        properties: &["title", "year", "score"],
        additional: &["distance", "certainty", "vector"],
        near_vector: Some(NearVector { vector: &[1.0, 1.0, 0.0], ..Default::default() }),
        limit: 3,
        ..Default::default()
    };
    let mut hits = c.search(&req).unwrap();
    assert_eq!(hits.len(), 3);
    let hit = hits.next().unwrap().unwrap();
    assert_eq!(hit.id, ids[0]);
    assert!(hit.distance.unwrap() < 1e-4 && hit.certainty.unwrap() > 0.99);
    assert_eq!((hit.get::<i64, _>("year").unwrap(), hit.get::<&str, _>("title").unwrap()), (2001, "book 1 rust"));
    assert_eq!(hit.get::<f64, _>("score").unwrap(), 1.5);
    assert_eq!(hit.vector.iter().collect::<Vec<_>>(), [1.0, 1.0, 0.0]);
    assert!(hits.next().unwrap().is_some() && hits.next().unwrap().is_some());
    assert!(hits.next().unwrap().is_none());

    // With a filter, near an object, by keywords, hybrid, and paged.
    let filter = Where::lt(&["year"], 2005);
    let req = GetRequest { filter: Some(&filter), limit: 10, ..req };
    assert_eq!(c.search(&req).unwrap().len(), 4);
    let near = GetRequest {
        class: &class,
        near_object: Some(NearObject { id: &ids[4], ..Default::default() }),
        limit: 1,
        ..Default::default()
    };
    assert_eq!(c.search(&near).unwrap().next().unwrap().unwrap().id, ids[4]);
    let words = GetRequest {
        class: &class,
        properties: &["title"],
        additional: &["score"],
        bm25: Some(Bm25 { query: "book 7", properties: &["title"] }),
        limit: 1,
        ..Default::default()
    };
    let mut hits = c.search(&words).unwrap();
    let hit = hits.next().unwrap().unwrap();
    assert_eq!(hit.get::<&str, _>("title").unwrap(), "book 7 rust");
    assert!(hit.score.unwrap() > 0.0);
    let hybrid = GetRequest {
        class: &class,
        additional: &["score"],
        hybrid: Some(Hybrid { query: "rust", alpha: Some(0.5), vector: &[3.0, 1.0, 0.0], ..Default::default() }),
        limit: 5,
        ..Default::default()
    };
    assert_eq!(c.search(&hybrid).unwrap().len(), 5);
    let page = GetRequest { class: &class, after: &ids[17], limit: 10, ..Default::default() };
    assert_eq!(c.search(&page).unwrap().len(), 2);
    let quoted = Where::eq(&["title"], "\"}) { evil }");
    assert_eq!(c.count(&class, Some(&quoted), "").unwrap(), 0);

    // GraphQL of one's own, and its errors.
    let data = c.graphql(&format!("{{Aggregate{{{class}{{meta{{count}}}}}}}}"), "").unwrap();
    assert!(data.contains("\"count\":20"), "{data}");
    let e = c.graphql("{Get{DbioNoSuchClass{x}}}", "").unwrap_err();
    assert!(e.is_graphql(), "{e}");
    assert_eq!(c.count(&class, None, "").unwrap(), 20);

    // Batch delete.
    let old = Where::lt(&["year"], 2011);
    assert_eq!(c.batch_delete(&class, &old, "", true).unwrap(), (10, 0));
    assert_eq!(c.count(&class, None, "").unwrap(), 20);
    assert_eq!(c.batch_delete(&class, &old, "", false).unwrap(), (10, 0));
    assert_eq!(c.count(&class, None, "").unwrap(), 10);
    c.delete_class(&class).unwrap();
}

#[test]
fn tenants() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("DbioTenant{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none","multiTenancyConfig":{{"enabled":true}},"properties":[{{"name":"n","dataType":["int"]}}]}}"#
    ))
    .unwrap();
    c.add_tenants(&class, &["alpha", "beta"]).unwrap();
    assert!(c.tenants(&class).unwrap().contains("alpha"));
    let a = id(1);
    c.create(&Object { class: &class, id: &a, properties: r#"{"n":1}"#, tenant: "alpha", ..Default::default() })
        .unwrap();
    assert_eq!(c.get(&class, &a, "alpha", false).unwrap().unwrap().tenant, "alpha");
    assert!(c.get(&class, &a, "beta", false).unwrap().is_none());
    assert_eq!(c.count(&class, None, "alpha").unwrap(), 1);
    assert_eq!(c.count(&class, None, "beta").unwrap(), 0);
    let req = GetRequest { class: &class, properties: &["n"], tenant: "alpha", ..Default::default() };
    assert_eq!(c.search(&req).unwrap().len(), 1);
    c.delete(&class, &a, "alpha").unwrap();
    c.delete_tenants(&class, &["beta"]).unwrap();
    assert!(!c.tenants(&class).unwrap().contains("beta"));
    c.delete_class(&class).unwrap();
}

#[test]
fn connections() {
    let Some(url) = url() else { return };
    let mut config: Config = url.parse().unwrap();
    config.read_timeout(Duration::from_secs(5));
    let mut c = Conn::connect_config(&config).unwrap();
    assert!(c.check_conn());

    // A wrong key.
    let mut bad = config.clone();
    bad.api_key("wrong");
    let e = Conn::connect_config(&bad).unwrap_err();
    assert_eq!(e.status(), Some(401), "{e}");

    // Nothing listening.
    let mut none = config.clone();
    none.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(2)));
    assert!(Conn::connect_config(&none).unwrap_err().is_fatal());

    // A header that would split the request.
    let mut split = config.clone();
    split.header("X-Evil", "a\r\nb: c");
    assert!(Conn::connect_config(&split).is_err());

    // A pool.
    let pool = dbio_weaviate::pool(&url, dbio_weaviate::PoolConfig::default()).unwrap();
    for _ in 0..3 {
        let mut p = pool.get().unwrap();
        p.ping().unwrap();
    }
    c.ping().unwrap();
    c.close().unwrap();
}
