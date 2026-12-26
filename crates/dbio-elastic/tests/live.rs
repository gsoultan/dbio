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
        // Every index: the server answers 404 when a test alongside deletes
        // its own index meanwhile, so that one answer is asked for again.
        let mut tries = 0;
        while let Err(e) = c.refresh("") {
            tries += 1;
            assert!(e.is_not_found() && !e.to_string().contains(&index) && tries < 20, "{e}");
        }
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

#[test]
fn point_in_time_mget_and_msearch() {
    use dbio_elastic::MultiSearch;
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let index = fresh_index(
            &mut c,
            "pit",
            r#"{"settings":{"number_of_replicas":0,"number_of_shards":3},"mappings":{"properties":{"n":{"type":"long"}}}}"#,
        );
        let mut bulk = Bulk::new();
        for i in 0..95 {
            bulk.index(&index, &format!("p{i}"), &format!("{{\"n\":{i}}}"));
        }
        assert!(!c.bulk(&mut bulk, Refresh::WaitFor).unwrap().errors());

        // Paged in index order, 10 at a time: every document once.
        let mut p = c.pit_search(&index, r#"{"size":10}"#, Duration::from_secs(30)).unwrap();
        assert_eq!(p.total(), 95);
        let (mut pages, mut seen) = (0, std::collections::BTreeSet::new());
        while let Some(page) = p.next().unwrap() {
            pages += 1;
            for h in page.hits() {
                assert!(h.sort.starts_with('['), "{}", h.raw);
                assert!(seen.insert(h.id.to_owned()), "{} twice", h.id);
            }
        }
        assert_eq!((pages, seen.len()), (10, 95));
        assert!(p.next().unwrap().is_none());

        // A sort of its own, and no size: one page of 1000 at most. On
        // OpenSearch the sort must be total; Elasticsearch adds its own
        // tiebreaker.
        let sort =
            if c.info().unwrap().is_opensearch() { r#"[{"n":"desc"},{"_id":"asc"}]"# } else { r#"[{"n":"desc"}]"# };
        let body = format!(r#"{{"query":{{"range":{{"n":{{"lt":40}}}}}},"sort":{sort}}}"#);
        let mut p = c.pit_search(&index, &body, Duration::from_secs(30)).unwrap();
        let page = p.next().unwrap().unwrap();
        assert_eq!(page.len(), 40);
        assert_eq!(page.hit(0).unwrap().id, "p39");
        assert!(p.next().unwrap().is_none());

        // Left after a page: closed before the next request.
        let mut p = c.pit_search(&index, r#"{"size":20}"#, Duration::from_secs(30)).unwrap();
        assert_eq!(p.next().unwrap().unwrap().len(), 20);
        assert_eq!(c.count(&index, "").unwrap(), 95);
        assert!(c.pit_search(&index, r#"{"search_after":[1]}"#, Duration::from_secs(5)).is_err());
        assert!(c.pit_search(&index, "[1]", Duration::from_secs(5)).is_err());

        // One of the user's own.
        let id = c.open_pit(&index, Duration::from_secs(30)).unwrap().to_owned();
        let r = c.search("", &format!(r#"{{"pit":{{"id":"{id}"}},"size":1}}"#)).unwrap();
        assert_eq!(r.total(), 95);
        c.close_pit(&id).unwrap();
        assert!(c.search("", &format!(r#"{{"pit":{{"id":"{id}"}},"size":1}}"#)).is_err());

        // _mget.
        let r = c.mget(&index, &["p3", "nope", "p90"]).unwrap();
        let docs: Vec<_> = r.docs().map(|d| (d.id, d.found, d.source)).collect();
        assert_eq!(docs, [("p3", true, r#"{"n":3}"#), ("nope", false, ""), ("p90", true, r#"{"n":90}"#)]);
        assert_eq!(r.doc(0).unwrap().version, 1);
        assert_eq!(r.doc(2).unwrap().json().get("n").and_then(|n| n.as_i64()), Some(90));
        let r = c.mget_docs(&[(index.as_str(), "p1"), ("dbio_no_such_index", "p1")]).unwrap();
        assert_eq!(r.len(), 2);
        assert!(r.doc(0).unwrap().found);
        let missing = r.doc(1).unwrap();
        assert!(!missing.found && missing.error.contains("index_not_found"), "{}", missing.raw);
        assert!(c.mget(&index, &[]).is_err());

        // _msearch: two searches and one that fails.
        let mut ms = MultiSearch::new();
        ms.add(&index, r#"{"query":{"term":{"n":7}}}"#).add("dbio_no_such_index", "").add_with(
            &format!("{{\"index\":\"{index}\"}}"),
            "{\"size\":0,\n\"query\":{\"range\":{\"n\":{\"gte\":90}}}}",
        );
        assert_eq!(ms.len(), 3);
        let mut r = c.msearch(&mut ms).unwrap();
        assert!(ms.is_empty());
        assert_eq!(r.len(), 3);
        let first = r.get(0).unwrap();
        assert_eq!((first.total(), first.hit(0).unwrap().id), (1, "p7"));
        let e = r.get(1).unwrap_err();
        assert!(e.is_not_found(), "{e}");
        assert_eq!(r.get(2).unwrap().total(), 5);
        assert!(r.get(3).is_err());
        assert!(c.msearch(&mut ms).is_err());

        c.delete_index(&index).unwrap();
        c.close().unwrap();
    }
}

#[test]
fn gzip_both_ways() {
    for url in urls() {
        let mut config: Config = url.parse().unwrap();
        config.compression(true);
        let mut c = Conn::connect_config(&config).unwrap();
        let index = fresh_index(&mut c, "gzip", r#"{"settings":{"number_of_replicas":0}}"#);
        // A bulk of some 200 KiB, packed, and searches whose answers come
        // packed.
        let mut bulk = Bulk::new();
        let text = "lorem ipsum dolor sit amet ".repeat(40);
        for i in 0..200 {
            bulk.index(&index, &format!("g{i}"), &format!("{{\"n\":{i},\"text\":\"{text}{i}\"}}"));
        }
        assert!(bulk.size() > 200_000);
        assert!(!c.bulk(&mut bulk, Refresh::WaitFor).unwrap().errors());
        let r = c.search(&index, r#"{"size":200,"sort":[{"n":"asc"}]}"#).unwrap();
        assert_eq!((r.total(), r.len()), (200, 200));
        assert!(r.hit(199).unwrap().source.ends_with("199\"}"));
        let big = format!("{{\"text\":\"{}\"}}", "x".repeat(5000));
        assert_eq!(c.index(&index, "big", &big, Refresh::Yes).unwrap().result, "created");
        assert_eq!(c.get(&index, "big").unwrap().unwrap(), big);
        // An error's body, packed too.
        let e = c.request("POST", &format!("/{index}/_search"), r#"{"query":{"bogus":{}}}"#).unwrap_err();
        assert_eq!(e.status(), Some(400), "{e}");
        assert!(e.as_db().unwrap().reason.contains("bogus") || !e.as_db().unwrap().error_type.is_empty(), "{e}");
        c.delete_index(&index).unwrap();
    }
}

#[test]
fn sniffs_the_nodes() {
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let raw = c.request("GET", "/_nodes/http?filter_path=nodes.*.http.publish_address", "").unwrap();
        let addr = raw.split("\"publish_address\":\"").nth(1).unwrap().split('"').next().unwrap();
        let addr = addr.rsplit('/').next().unwrap().to_owned();
        // A cluster in a container may publish an address this host cannot
        // reach.
        let reachable = addr
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|a| std::net::TcpStream::connect_timeout(&a, Duration::from_secs(2)).is_ok());
        if !reachable {
            eprintln!("skipped: {addr} is not reachable from here");
            continue;
        }
        assert_eq!(c.sniff().unwrap(), 1);
        assert!(format!("{c:?}").contains(&addr), "{c:?}");
        c.ping().unwrap();

        let mut config: Config = url.parse().unwrap();
        config.sniff_on_start(true).sniff_interval(Some(Duration::from_millis(1)));
        let mut c = Conn::connect_config(&config).unwrap();
        assert!(format!("{c:?}").contains(&addr), "{c:?}");
        for _ in 0..3 {
            std::thread::sleep(Duration::from_millis(2));
            c.ping().unwrap();
        }
    }
}

#[test]
fn poll_stream() {
    use dbio_elastic::{Op, PollOptions, PollPosition};
    for url in urls() {
        let mut c = Conn::connect(&url).unwrap();
        let index = fresh_index(
            &mut c,
            "poll",
            r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"seq":{"type":"long"},"k":{"type":"keyword"},"gone":{"type":"boolean"}}}}"#,
        );
        // Documents already there: one stream starts after them, another
        // reads them too.
        for i in 0..3 {
            c.index(&index, &format!("old{i}"), &format!(r#"{{"seq":{i},"k":"old{i}"}}"#), Refresh::WaitFor).unwrap();
        }
        let mut o = PollOptions::new(&index, "seq");
        o.tiebreak("k").interval(Duration::from_millis(20)).batch(2).deleted("gone");
        let mut now = Conn::connect(&url).unwrap().poll_stream(&o).unwrap();
        let mut all = Conn::connect(&url).unwrap().poll_stream(o.clone().from_beginning()).unwrap();
        assert!(now.next_timeout(Duration::from_millis(100)).unwrap().is_none());
        // Ties on the cursor, more than a batch of them.
        for (i, seq) in [5, 5, 5, 6, 7].iter().enumerate() {
            let gone = i == 4;
            c.index(
                &index,
                &format!("new{i}"),
                &format!(r#"{{"seq":{seq},"k":"new{i}","gone":{gone}}}"#),
                Refresh::WaitFor,
            )
            .unwrap();
        }
        let mut seen = Vec::new();
        let mut last = None;
        for _ in 0..5 {
            let ch = now.next_timeout(Duration::from_secs(5)).unwrap().expect("a change");
            assert_eq!(ch.table().table, index);
            seen.push((ch.id().to_string(), ch.op(), ch.json().get("seq").unwrap().as_i64().unwrap()));
            last = Some(ch.position());
            assert_eq!(ch.position().to_string(), ch.position_json());
        }
        assert_eq!(
            seen,
            [
                ("new0".to_string(), Op::Insert, 5),
                ("new1".to_string(), Op::Insert, 5),
                ("new2".to_string(), Op::Insert, 5),
                ("new3".to_string(), Op::Insert, 6),
                ("new4".to_string(), Op::Delete, 7)
            ]
        );
        assert!(now.next_timeout(Duration::from_millis(100)).unwrap().is_none());
        let mut n = 0;
        while let Some(ch) = all.next_timeout(Duration::from_millis(500)).unwrap() {
            n += 1;
            if n == 1 {
                assert_eq!(ch.id(), "old0");
            }
        }
        assert_eq!(n, 8);
        // Resumed after the third change: the last two again.
        let p: PollPosition = r#"[5,"new2"]"#.parse().unwrap();
        let mut again = Conn::connect(&url).unwrap().poll_stream(o.clone().after(p)).unwrap();
        let ids: Vec<String> =
            (0..2).map(|_| again.next_timeout(Duration::from_secs(5)).unwrap().unwrap().id().to_string()).collect();
        assert_eq!(ids, ["new3", "new4"]);
        assert_eq!(last.unwrap().to_string(), r#"[7,"new4"]"#);
        // A wrong position, an index that is not there.
        assert!(Conn::connect(&url).unwrap().poll_stream(o.clone().after("[1]".parse().unwrap())).is_err());
        let mut gone = PollOptions::new("dbio_no_such_index", "seq");
        gone.from_beginning();
        let mut s = Conn::connect(&url).unwrap().poll_stream(&gone).unwrap();
        assert!(s.next_timeout(Duration::from_millis(100)).is_err());
        c.delete_index(&index).unwrap();
    }
}
