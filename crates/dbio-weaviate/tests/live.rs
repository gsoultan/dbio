//! Against a live server: WEAVIATE_URL, such as
//! `weaviate://api-key@127.0.0.1:8080`. Skipped when it is not set.

use dbio_weaviate::{
    Aggregate, BackupState, Batch, Bm25, Config, Conn, Generate, GetRequest, Hybrid, Metrics, NearObject, NearVector,
    Object, RefProperty, Reference, Rerank, Value, Where,
};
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
        // One term: from 1.30, BlockMax WAND may rank "book 7" below other
        // books on a fresh index.
        bm25: Some(Bm25 { query: "7", properties: &["title"] }),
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

fn nanos() -> u128 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
}

/// A class `Author` and a class `Book` whose `writtenBy` refers to it, with
/// three authors and six books; returns (authors, books).
fn library(c: &mut Conn) -> (String, String) {
    let n = nanos();
    let authors = format!("DbioAuthor{n}");
    let books = format!("DbioBook{n}");
    c.create_class(&format!(
        r#"{{"class":"{authors}","vectorizer":"none","properties":[{{"name":"name","dataType":["text"]}}]}}"#
    ))
    .unwrap();
    c.create_class(&format!(
        r#"{{"class":"{books}","vectorizer":"none","moduleConfig":{{"generative-dummy":{{}},"reranker-dummy":{{}}}},"properties":[{{"name":"title","dataType":["text"]}},{{"name":"city","dataType":["text"],"tokenization":"field"}},{{"name":"price","dataType":["number"]}},{{"name":"writtenBy","dataType":["{authors}"]}}]}}"#
    ))
    .unwrap();
    let mut batch = Batch::new();
    for (i, name) in [r#"Ann \"A\""#, "Bob", "Cy"].iter().enumerate() {
        let props = format!(r#"{{"name":"{name}"}}"#);
        batch
            .add(&Object { class: &authors, id: &id(100 + i as u32), properties: &props, ..Default::default() })
            .unwrap();
    }
    for i in 0..6u32 {
        let city = ["London", "Paris"][i as usize % 2];
        let props = format!(r#"{{"title":"book {i}","city":"{city}","price":{}.5}}"#, i + 1);
        let v = [1.0, i as f32, 0.0];
        batch
            .add(&Object { class: &books, id: &id(i + 1), properties: &props, vector: &v, ..Default::default() })
            .unwrap();
    }
    assert_eq!(c.batch_create(&mut batch).unwrap().failed(), 0);
    (authors, books)
}

#[test]
fn aggregations() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let (authors, books) = library(&mut c);
    let fields = [
        Metrics { property: "price", metrics: &["count", "mean", "sum", "minimum", "maximum", "median"] },
        Metrics { property: "city", metrics: &["count", "topOccurrences"] },
    ];
    {
        let mut all = c.aggregate(&Aggregate { class: &books, fields: &fields, ..Default::default() }).unwrap();
        assert_eq!(all.len(), 1);
        let mut g = all.next().unwrap().unwrap();
        assert_eq!(g.count().unwrap(), 6);
        assert_eq!(g.number("price", "sum").unwrap(), Some(24.0));
        assert_eq!(g.number("price", "mean").unwrap(), Some(4.0));
        assert_eq!(g.number("price", "minimum").unwrap(), Some(1.5));
        assert_eq!(g.number("price", "maximum").unwrap(), Some(6.5));
        assert_eq!(g.grouped_by().unwrap(), Value::Null);
        let mut top = Vec::new();
        g.top_occurrences("city", |v, n| {
            let Value::Str(s) = v else { panic!("{v:?}") };
            top.push((s.to_string(), n));
        })
        .unwrap();
        top.sort();
        assert_eq!(top, [("London".to_string(), 3), ("Paris".to_string(), 3)]);
        assert!(all.next().unwrap().is_none());
    }
    // Grouped, filtered, near a vector.
    {
        let cheap = Where::lt(&["price"], 5.0);
        let a = Aggregate {
            class: &books,
            fields: &fields,
            group_by: &["city"],
            filter: Some(&cheap),
            ..Default::default()
        };
        let mut gs = c.aggregate(&a).unwrap();
        let mut got = Vec::new();
        while let Some(mut g) = gs.next().unwrap() {
            let n = g.count().unwrap();
            let Value::Str(city) = g.grouped_by().unwrap() else { panic!() };
            let city = city.to_string();
            got.push((city, n, g.number("price", "sum").unwrap()));
        }
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(got, [("London".to_string(), 2, Some(5.0)), ("Paris".to_string(), 2, Some(7.0))]);
    }
    {
        let near = NearVector { vector: &[1.0, 0.0, 0.0], ..Default::default() };
        let a = Aggregate { class: &books, near_vector: Some(near), object_limit: 2, ..Default::default() };
        assert!(c.aggregate(&a).unwrap().next().unwrap().unwrap().count().unwrap() >= 2);
    }
    // A refused query is an error; the client goes on.
    let bad = [Metrics { property: "nope", metrics: &["mean"] }];
    assert!(c.aggregate(&Aggregate { class: &books, fields: &bad, ..Default::default() }).is_err());
    assert_eq!(c.count(&books, None, "").unwrap(), 6);
    c.delete_class(&books).unwrap();
    c.delete_class(&authors).unwrap();
}

#[test]
fn references_generate_and_rerank() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let (authors, books) = library(&mut c);
    let (b1, b2, b3) = (id(1), id(2), id(3));
    let (ann, bob, cy) = (id(100), id(101), id(102));
    let r = Reference { class: &books, id: &b1, property: "writtenBy", to_class: &authors, to_id: &ann, tenant: "" };
    c.add_reference(&r).unwrap();
    c.add_reference(&Reference { to_id: &bob, ..r }).unwrap();
    let batch = [
        Reference { id: &b2, to_id: &cy, ..r },
        Reference { id: &b3, to_id: &cy, ..r },
        // To no such author: accepted or failed, not an error of the call.
        Reference { id: &b3, to_id: &id(999), ..r },
    ];
    let failed = c.batch_references(&batch).unwrap();
    assert!(failed <= 1);
    assert!(c.add_reference(&Reference { to_id: "nope", ..r }).is_err());

    let refs = [RefProperty { property: "writtenBy", class: &authors, properties: &["name"] }];
    let req = GetRequest {
        class: &books,
        properties: &["title"],
        references: &refs,
        filter: Some(&Where::eq(&["title"], "book 0")),
        ..Default::default()
    };
    {
        let mut hits = c.search(&req).unwrap();
        let h = hits.next().unwrap().unwrap();
        let mut got = Vec::new();
        h.references("writtenBy", |id, json| got.push((id.to_string(), json.contains("Ann") || json.contains("Bob"))))
            .unwrap();
        got.sort();
        assert_eq!(got, [(ann.clone(), true), (bob.clone(), true)]);
        // A property with no references, and one not asked for.
        h.references("title", |_, _| panic!()).unwrap_or(());
        h.references("missing", |_, _| panic!()).unwrap();
    }
    // Replace, then delete.
    c.replace_references(&r, &[(&authors, &cy)]).unwrap();
    {
        let mut hits = c.search(&req).unwrap();
        let mut ids = Vec::new();
        hits.next().unwrap().unwrap().references("writtenBy", |id, _| ids.push(id.to_string())).unwrap();
        assert_eq!(ids, std::slice::from_ref(&cy));
    }
    c.delete_reference(&Reference { to_id: &cy, ..r }).unwrap();
    {
        let mut hits = c.search(&req).unwrap();
        let mut n = 0;
        hits.next().unwrap().unwrap().references("writtenBy", |_, _| n += 1).unwrap();
        assert_eq!(n, 0);
    }

    // The dummy generative and reranker modules, when the server has them.
    let modules = c.meta().unwrap().modules;
    if !(modules.contains("generative-dummy") && modules.contains("reranker-dummy")) {
        c.delete_class(&books).unwrap();
        c.delete_class(&authors).unwrap();
        return;
    }
    let req = GetRequest {
        class: &books,
        properties: &["title"],
        near_vector: Some(NearVector { vector: &[1.0, 0.0, 0.0], ..Default::default() }),
        generate: Some(Generate {
            single_prompt: "say {title}",
            grouped_task: "sum up",
            grouped_properties: &["title"],
        }),
        rerank: Some(Rerank { property: "title", query: "book 1" }),
        limit: 2,
        ..Default::default()
    };
    let mut hits = c.search(&req).unwrap();
    let h = hits.next().unwrap().unwrap();
    let title: &str = h.get("title").unwrap();
    assert!(h.generated.contains(&format!("say {title}")), "{}", h.generated);
    assert!(h.grouped.contains("sum up"), "{}", h.grouped);
    assert!(h.generate_error.is_empty());
    assert!(h.rerank_score.is_some());
    let h = hits.next().unwrap().unwrap();
    assert!(h.grouped.is_empty() && !h.generated.is_empty());
    let none = GetRequest { class: &books, generate: Some(Generate::default()), ..Default::default() };
    assert!(c.search(&none).is_err());
    c.delete_class(&books).unwrap();
    c.delete_class(&authors).unwrap();
}

#[test]
fn backups() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    if !c.meta().unwrap().modules.contains("backup-filesystem") {
        return;
    }
    let class = fresh(&mut c, "Backup");
    let mut batch = Batch::new();
    for i in 0..5 {
        let p = format!(r#"{{"title":"t{i}"}}"#);
        batch.add(&Object { class: &class, id: &id(i + 1), properties: &p, ..Default::default() }).unwrap();
    }
    c.batch_create(&mut batch).unwrap();
    let backup = format!("dbio-{}", nanos());
    let st = c.create_backup("filesystem", &backup, &[&class], &[]).unwrap();
    assert_eq!(st.id, backup);
    assert!(!st.state.is_done() || st.state == BackupState::Success);
    let st = c.wait_backup("filesystem", &backup, false, Duration::from_secs(60)).unwrap();
    assert_eq!(st.state, BackupState::Success, "{}", st.error);
    assert_eq!(c.backup_status("filesystem", &backup).unwrap().state, BackupState::Success);
    c.delete_class(&class).unwrap();
    c.restore_backup("filesystem", &backup, &[&class], &[]).unwrap();
    let st = c.wait_backup("filesystem", &backup, true, Duration::from_secs(60)).unwrap();
    assert_eq!(st.state, BackupState::Success, "{}", st.error);
    assert_eq!(c.restore_status("filesystem", &backup).unwrap().state, BackupState::Success);
    assert_eq!(c.count(&class, None, "").unwrap(), 5);
    // Refused: a missing backup, a bad backend, include and exclude both.
    assert!(c.backup_status("filesystem", "dbio-none").is_err());
    assert!(c.create_backup("no/such", "x", &[], &[]).is_err());
    assert!(c.create_backup("filesystem", "x", &[&class], &[&class]).is_err());
    c.delete_class(&class).unwrap();
}

#[test]
fn users_and_roles() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    if c.own_info().is_err() {
        return; // RBAC is off.
    }
    let class = fresh(&mut c, "Rbac");
    let role = format!("dbio-role-{}", nanos());
    let user = format!("dbio-user-{}", nanos());
    c.create(&Object { class: &class, id: &id(1), properties: r#"{"title":"x"}"#, ..Default::default() }).unwrap();
    let perms = format!(r#"[{{"action":"read_data","data":{{"collection":"{class}"}}}}]"#);
    c.create_role(&role, &perms).unwrap();
    assert!(c.roles().unwrap().contains(&role));
    assert!(c.role(&role).unwrap().unwrap().contains("read_data"));
    assert!(c.role("dbio-no-such-role").unwrap().is_none());
    c.add_permissions(&role, &format!(r#"[{{"action":"read_collections","collections":{{"collection":"{class}"}}}}]"#))
        .unwrap();
    assert!(c.role(&role).unwrap().unwrap().contains("read_collections"));
    c.remove_permissions(
        &role,
        &format!(r#"[{{"action":"read_collections","collections":{{"collection":"{class}"}}}}]"#),
    )
    .unwrap();
    assert!(!c.role(&role).unwrap().unwrap().contains("read_collections"));
    assert!(c.create_role(&role, "{}").is_err());

    let key = c.create_user(&user).unwrap().to_string();
    assert!(!key.is_empty());
    assert!(c.users().unwrap().contains(&user));
    c.assign_roles(&user, &[&role]).unwrap();
    assert!(c.user_roles(&user).unwrap().contains(&role));
    // The user logs in with its key and reads what the role allows.
    let mut cfg: Config = url.parse().unwrap();
    cfg.api_key(&key);
    let mut u = Conn::connect_config(&cfg).unwrap();
    assert!(u.own_info().unwrap().contains(&user));
    assert!(u.get(&class, &id(1), "", false).unwrap().is_some());
    // Writing is not allowed.
    assert_eq!(u.delete(&class, &id(1), "").unwrap_err().status(), Some(403));
    let new_key = c.rotate_user_key(&user).unwrap().to_string();
    assert_ne!(new_key, key);
    c.set_user_active(&user, false).unwrap();
    c.set_user_active(&user, true).unwrap();
    c.revoke_roles(&user, &[&role]).unwrap();
    assert!(!c.user_roles(&user).unwrap().contains(&role));
    c.delete_user(&user).unwrap();
    assert!(!c.users().unwrap().contains(&user));
    c.delete_role(&role).unwrap();
    assert!(c.role(&role).unwrap().is_none());
    assert!(c.delete_user("bad/name").is_err());
    c.delete_class(&class).unwrap();
}

/// A class that indexes its timestamps, of `seq`, `k` and `gone`.
fn poll_class(c: &mut Conn, tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("Dbio{tag}{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none","invertedIndexConfig":{{"indexTimestamps":true}},"properties":[{{"name":"seq","dataType":["int"]}},{{"name":"k","dataType":["text"]}},{{"name":"gone","dataType":["boolean"]}}]}}"#
    ))
    .unwrap();
    class
}

fn put(c: &mut Conn, class: &str, i: u32, gone: bool) {
    let props = format!(r#"{{"seq":{i},"k":"k{i}","gone":{gone}}}"#);
    c.create(&Object { class, id: &id(i), properties: &props, ..Default::default() }).unwrap();
}

#[test]
fn poll_stream() {
    use dbio_weaviate::PollOptions;
    use dbio_weaviate::poll::Op;
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let class = poll_class(&mut c, "Poll");
    for i in 0..8 {
        put(&mut c, &class, i, i == 5);
    }
    let mut o = PollOptions::new(&class);
    o.properties(&["seq", "k"]).deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut last = None;
    for i in 0..8u32 {
        let ch = s.next().unwrap();
        assert_eq!(ch.table().table, class);
        assert_eq!(ch.id(), id(i));
        assert_eq!(ch.get::<i64, _>("seq").unwrap(), i64::from(i));
        assert_eq!(ch.op(), if i == 5 { Op::Delete } else { Op::Insert });
        let mut text = String::new();
        ch.write_position(&mut text).unwrap();
        assert!(text.ends_with(&format!(",\"{}\"]", id(i))), "{text}");
        assert_eq!(ch.position().to_string(), text);
        last = Some(ch.position());
    }
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    std::thread::sleep(Duration::from_millis(5));
    s.conn()
        .merge(&Object { class: &class, id: &id(2), properties: r#"{"k":"again"}"#, ..Default::default() })
        .unwrap();
    let ch = s.next_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!((ch.id(), ch.op(), ch.get::<&str, _>("k").unwrap()), (id(2).as_str(), Op::Replace, "again"));
    let c = s.into_conn();

    // Resumes after a saved position.
    let mut o = PollOptions::new(&class);
    o.after(last.unwrap()).with_vector().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert_eq!(s.next().unwrap().id(), id(2));
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let c = s.into_conn();

    // A property cursor, from now, with a filter.
    let mut o = PollOptions::new(&class);
    let odd = Where::ne(&["k"], "k11");
    o.cursor("seq").filter(&odd).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    put(s.conn(), &class, 10, false);
    put(s.conn(), &class, 11, false);
    let ch = s.next().unwrap();
    assert_eq!(ch.position().to_string(), format!("[10,\"{}\"]", id(10)));
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s.into_conn();
    c.delete_class(&class).unwrap();
    assert!(c.poll_stream(&PollOptions::new("no such")).is_err());
}
