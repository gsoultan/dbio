//! Against a live cluster: ELASTIC_URL, such as
//! `http://elastic:secret@127.0.0.1:9200`, and OPENSEARCH_URL, such as
//! `opensearch://127.0.0.1:9201`. Each test runs on each that is set, and
//! is skipped without either.

use dbio_elastic::{Bulk, Config, Conn, Refresh, Value};
use std::time::Duration;

fn urls() -> Vec<String> {
    ["ELASTIC_URL", "OPENSEARCH_URL"].iter().filter_map(|v| std::env::var(v).ok().filter(|u| !u.is_empty())).collect()
}

fn fresh_index(c: &mut Conn, tag: &str, body: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let index = format!("dbio_{tag}_{nanos}");
    c.create_index(&index, body).unwrap();
    index
}

#[test]
fn documents() {
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let info = c.info().unwrap();
        assert!(!info.version.is_empty());
        c.ping().unwrap();
        let index = fresh_index(&mut c, "docs", r#"{"settings":{"number_of_replicas":0}}"#);
        assert!(c.index_exists(&index).unwrap());
        assert!(!c.index_exists("dbio_no_such_index").unwrap());

        let w = c.index(&index, "a/1 ?", r#"{"name":"o'neil \"q\"","n":1}"#, Refresh::No).unwrap();
        assert_eq!((w.id, w.result, w.version), ("a/1 ?", "created", 1));
        let w = c.index(&index, "a/1 ?", r#"{"name":"second","n":2}"#, Refresh::WaitFor).unwrap();
        assert_eq!((w.result, w.version), ("updated", 2));
        let e = c.create(&index, "a/1 ?", "{}", Refresh::No).unwrap_err();
        assert!(e.is_conflict(), "{e}");
        assert_eq!(e.as_db().unwrap().error_type, "version_conflict_engine_exception");

        let src = c.get(&index, "a/1 ?").unwrap().unwrap();
        assert_eq!(src, r#"{"name":"second","n":2}"#);
        assert!(c.get(&index, "missing").unwrap().is_none());
        assert!(c.get("dbio_no_such_index", "x").unwrap_err().is_not_found());
        assert!(c.get(&index, "..").unwrap().is_none());

        let w = c.update(&index, "a/1 ?", r#"{"n":3}"#, false, Refresh::No).unwrap();
        assert_eq!(w.result, "updated");
        assert_eq!(c.get(&index, "a/1 ?").unwrap().unwrap(), r#"{"name":"second","n":3}"#);
        assert!(c.update(&index, "nope", r#"{"n":1}"#, false, Refresh::No).unwrap_err().is_not_found());
        assert_eq!(c.update(&index, "up", r#"{"n":9}"#, true, Refresh::No).unwrap().result, "created");

        let auto = c.index(&index, "", r#"{"n":4,"text":"é ü 中文 😀"}"#, Refresh::Yes).unwrap().id.to_owned();
        assert!(!auto.is_empty());
        assert_eq!(c.get(&index, &auto).unwrap().unwrap(), r#"{"n":4,"text":"é ü 中文 😀"}"#);
        assert_eq!(c.count(&index, "").unwrap(), 3);
        assert_eq!(c.count(&index, r#"{"range":{"n":{"gte":4}}}"#).unwrap(), 2);

        assert_eq!(c.delete(&index, &auto, Refresh::No).unwrap().result, "deleted");
        assert!(c.delete(&index, &auto, Refresh::No).unwrap_err().is_not_found());
        c.refresh(&index).unwrap();
        c.refresh("").unwrap();
        assert_eq!(c.count(&index, "").unwrap(), 2);

        let raw = c.request("GET", "/_cluster/health", "").unwrap();
        assert!(raw.contains("\"status\""));
        assert!(c.request("GET", "no-slash", "").is_err());
        let e = c.request("POST", &format!("/{index}/_search"), r#"{"query":{"bogus":{}}}"#).unwrap_err();
        assert_eq!(e.status(), Some(400), "{e}");
        assert!(!e.is_fatal());

        c.delete_index(&index).unwrap();
        assert!(c.delete_index(&index).unwrap_err().is_not_found());
        c.close().unwrap();
    }
}

#[test]
fn search_scroll_and_bulk() {
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let index = fresh_index(
            &mut c,
            "search",
            r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"long"},"kind":{"type":"keyword"},"text":{"type":"text"}}}}"#,
        );
        let mut bulk = Bulk::new();
        for i in 0..50 {
            let kind = if i % 2 == 0 { "even" } else { "odd" };
            bulk.index(
                &index,
                &format!("d{i}"),
                &format!("{{\"n\":{i},\n\"kind\":\"{kind}\",\"text\":\"doc number {i}\"}}"),
            );
        }
        bulk.create(&index, "d0", "{}").delete(&index, "d49").update(&index, "d48", r#"{"extra":true}"#);
        assert_eq!(bulk.len(), 53);
        let r = c.bulk(&mut bulk, Refresh::WaitFor).unwrap();
        assert!(bulk.is_empty());
        assert!(r.errors());
        assert_eq!(r.len(), 53);
        let items: Vec<_> = r.items().collect();
        assert_eq!((items[0].action, items[0].id, items[0].status, items[0].result), ("index", "d0", 201, "created"));
        assert!(items[50].failed() && items[50].status == 409 && items[50].error.contains("version_conflict"));
        assert_eq!((items[51].action, items[51].result), ("delete", "deleted"));
        assert_eq!((items[52].action, items[52].result), ("update", "updated"));
        assert!(c.bulk(&mut bulk, Refresh::No).is_err());

        let r = c
            .search(
                &index,
                r#"{"query":{"term":{"kind":"even"}},"sort":[{"n":"asc"}],"size":3,"aggs":{"total":{"sum":{"field":"n"}}}}"#,
            )
            .unwrap();
        assert_eq!((r.total(), r.len()), (25, 3));
        assert!(!r.timed_out());
        assert!(r.aggregations().contains("\"total\""));
        let hits: Vec<_> = r.hits().map(|h| (h.id, h.index.len(), h.score)).collect();
        assert_eq!(hits, [("d0", index.len(), None), ("d2", index.len(), None), ("d4", index.len(), None)]);
        assert!(r.hit(0).unwrap().raw.contains("\"sort\""));
        let r = c.search(&index, r#"{"query":{"match":{"text":"number"}},"size":1}"#).unwrap();
        assert!(r.max_score().is_some() && r.hit(0).unwrap().score.is_some());
        let r = c.search(&format!("{index},{index}"), r#"{"size":0}"#).unwrap();
        assert_eq!((r.total(), r.len()), (49, 0));

        // A scroll read to its end, a page of 7 at a time.
        let mut s = c.scroll(&index, r#"{"size":7,"sort":["_doc"]}"#, Duration::from_secs(30)).unwrap();
        assert_eq!(s.total(), 49);
        let (mut pages, mut seen) = (0, 0);
        while let Some(page) = s.next().unwrap() {
            pages += 1;
            seen += page.len();
        }
        assert_eq!((pages, seen), (7, 49));
        assert!(s.next().unwrap().is_none());

        // One left after a page: cleared before the next request.
        let mut s = c.scroll(&index, r#"{"size":5}"#, Duration::from_secs(30)).unwrap();
        assert_eq!(s.next().unwrap().unwrap().len(), 5);
        assert_eq!(c.count(&index, "").unwrap(), 49);
        let s = c.scroll(&index, r#"{"size":5}"#, Duration::from_secs(30)).unwrap();
        s.close();
        let stats = c.request("GET", "/_nodes/stats/indices/search", "").unwrap();
        assert!(stats.contains("\"scroll_current\":0"), "the scrolls were not cleared");

        c.delete_index(&index).unwrap();
    }
}

#[test]
fn sql() {
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let opensearch = c.info().unwrap().is_opensearch();
        let index = fresh_index(
            &mut c,
            "sql",
            r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"long"},"name":{"type":"keyword"},"score":{"type":"double"},"ok":{"type":"boolean"},"at":{"type":"date"}}}}"#,
        );
        let mut bulk = Bulk::new();
        for i in 0..23 {
            let name = if i == 0 { "o'neil \\\"q\\\"".to_owned() } else { format!("name{i:02}") };
            bulk.index(
                &index,
                &i.to_string(),
                &format!(
                    r#"{{"n":{i},"name":"{name}","score":{}.5,"ok":{},"at":"2026-01-0{}T00:00:00Z"}}"#,
                    i,
                    i % 2 == 0,
                    i % 9 + 1
                ),
            );
        }
        assert!(!c.bulk(&mut bulk, Refresh::WaitFor).unwrap().errors());

        let sql = format!("SELECT n, name, score, ok, at FROM {index} ORDER BY n");
        let mut rows = c.query(&sql, &()).unwrap();
        let cols: Vec<_> = rows.columns().iter().map(|c| c.name().to_owned()).collect();
        assert_eq!(cols, ["n", "name", "score", "ok", "at"]);
        let mut n = 0i64;
        while let Some(r) = rows.next().unwrap() {
            assert_eq!(r.get::<i64, _>("n").unwrap(), n);
            if n == 0 {
                assert_eq!(r.get::<&str, _>(1).unwrap(), "o'neil \"q\"");
                assert!(r.get::<bool, _>("ok").unwrap());
                assert!(r.get::<&str, _>("at").unwrap().starts_with("2026-01-01"));
            }
            assert_eq!(r.get::<f64, _>(2).unwrap(), n as f64 + 0.5);
            assert!(matches!(r.value(0).unwrap(), Value::Int(_)));
            n += 1;
        }
        assert_eq!(n, 23);

        // Pages of 5, by the cursor.
        let mut paged = Config::clone(&url.parse().unwrap());
        paged.fetch_size(5);
        let mut p = Conn::connect_config(&paged).unwrap();
        assert_eq!(p.query(&sql, &()).unwrap().finish().unwrap(), 23);
        // Dropped after the first page: its cursor is closed first.
        let mut rows = p.query(&sql, &()).unwrap();
        assert!(rows.next().unwrap().is_some());
        let count: i64 = p.query_scalar(&format!("SELECT COUNT(*) FROM {index}"), &()).unwrap();
        assert_eq!(count, 23);
        let all: Vec<(i64, String)> = p.query_all(&format!("SELECT n, name FROM {index} ORDER BY n"), &()).unwrap();
        assert_eq!(all.len(), 23);
        let mut sum = 0;
        let rows = p.for_each(&sql, &(), |r| {
            sum += r.get::<i64, _>(0)?;
            Ok(())
        });
        assert_eq!((rows.unwrap(), sum), (23, 253));

        if opensearch {
            assert!(c.query(&sql, &(1,)).is_err());
        } else {
            let (name, score): (String, f64) =
                c.query_one(&format!("SELECT name, score FROM {index} WHERE n = ? AND name <> ?"), &(7, "x")).unwrap();
            assert_eq!((name.as_str(), score), ("name07", 7.5));
            assert!(c.query_opt::<(i64,), _>(&format!("SELECT n FROM {index} WHERE n = ?"), &(99,)).unwrap().is_none());
            let e = c.query_one::<(i64,), _>(&format!("SELECT n FROM {index} WHERE n < ?"), &(3,)).unwrap_err();
            assert!(matches!(e, dbio_elastic::Error::TooManyRows));
        }
        assert!(c.query("SELECT bogus FROM nowhere_at_all", &()).is_err());
        c.delete_index(&index).unwrap();
    }
}

#[test]
fn knn() {
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let mapping = if c.info().unwrap().is_opensearch() {
            r#"{"settings":{"number_of_replicas":0,"index.knn":true},"mappings":{"properties":{"v":{"type":"knn_vector","dimension":3},"kind":{"type":"keyword"}}}}"#
        } else {
            r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"v":{"type":"dense_vector","dims":3,"index":true,"similarity":"l2_norm"},"kind":{"type":"keyword"}}}}"#
        };
        let index = fresh_index(&mut c, "knn", mapping);
        let mut bulk = Bulk::new();
        for i in 0..10 {
            bulk.index(&index, &i.to_string(), &format!(r#"{{"v":[{i}.0,0.0,1.0],"kind":"{}"}}"#, i % 2));
        }
        assert!(!c.bulk(&mut bulk, Refresh::WaitFor).unwrap().errors());
        let r = c.knn(&index, "v", &[3.1, 0.0, 1.0], 2, 0, "").unwrap();
        let ids: Vec<_> = r.hits().map(|h| h.id).collect();
        assert_eq!(ids, ["3", "4"]);
        let r = c.knn(&index, "v", &[3.1, 0.0, 1.0], 2, 20, r#"{"term":{"kind":"0"}}"#).unwrap();
        let ids: Vec<_> = r.hits().map(|h| h.id).collect();
        assert_eq!(ids, ["4", "2"]);
        assert!(c.knn(&index, "v", &[f32::NAN, 0.0, 0.0], 2, 0, "").is_err());
        c.delete_index(&index).unwrap();
    }
}

#[test]
fn failover() {
    for url in urls() {
        let mut config: Config = url.parse().unwrap();
        // A node that refuses connections, before the live one.
        let mut c2 = config.clone();
        let rest = url.split_once("://").unwrap().1;
        let live = rest.split('@').next_back().unwrap().split(['/', '?']).next().unwrap().to_owned();
        let (host, port) = live.rsplit_once(':').map_or((live.as_str(), 9200), |(h, p)| (h, p.parse().unwrap()));
        c2.clear_nodes().node("127.0.0.1", 1).node(host, port).dead_timeout(Duration::from_secs(60));
        // Its own index: a count over all of them races the other tests'
        // index deletions.
        let index = fresh_index(&mut Conn::connect_config(&config).unwrap(), "failover", "{}");
        for _ in 0..4 {
            let mut c = Conn::connect_config(&c2).unwrap();
            c.ping().unwrap();
            let n = c.count(&index, "");
            assert!(n.is_ok(), "{n:?}");
        }
        Conn::connect_config(&config).unwrap().delete_index(&index).unwrap();
        // Only a dead node: an I/O error, quickly.
        config.clear_nodes().node("127.0.0.1", 1);
        let e = Conn::connect_config(&config).unwrap_err();
        assert!(e.is_fatal(), "{e}");
    }
}
