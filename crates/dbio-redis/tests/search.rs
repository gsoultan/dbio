//! Redis Stack search and vector queries against a running server with the
//! search module (redis:8 has it). Skipped unless REDIS_URL is set, and
//! when the server has no `FT.SEARCH`.

use dbio_redis::search::{Hits, Search, vector_bytes};
use dbio_redis::{Conn, Error, Reply};

fn url() -> Option<String> {
    std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty())
}

fn with_protocol(u: &str, p: u8) -> String {
    let sep = if u.contains('?') { '&' } else { '?' };
    format!("{u}{sep}protocol={p}")
}

/// Creates the index `dbio:idx` over `dbio:doc:*`, with three documents;
/// `false` when the server has no search module.
fn setup(c: &mut Conn, idx: &str, prefix: &str) -> bool {
    let _ = c.cmd::<Reply, _>(&("FT.DROPINDEX", idx, "DD"));
    let r = c.cmd::<(), _>(&(
        "FT.CREATE",
        idx,
        "ON",
        "HASH",
        "PREFIX",
        1,
        prefix,
        ("SCHEMA", "title", "TEXT", "price", "NUMERIC", "SORTABLE"),
        ("v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2"),
    ));
    match r {
        Ok(()) => {}
        Err(Error::Server(e)) if e.to_string().to_lowercase().contains("unknown command") => return false,
        Err(e) => panic!("{e}"),
    }
    let mut blob = Vec::new();
    for (i, (title, price, v)) in
        [("red apple", 10, [0.0f32, 0.0]), ("green apple", 20, [1.0, 1.0]), ("blue pear", 30, [5.0, 5.0])]
            .iter()
            .enumerate()
    {
        vector_bytes(v, &mut blob);
        let key = format!("{prefix}{}", i + 1);
        c.cmd::<(), _>(&("HSET", key.as_str(), "title", *title, "price", *price, "v", &blob[..])).unwrap();
    }
    // Indexing is asynchronous: wait for the three.
    for _ in 0..200 {
        let n = c.search(&Search::new(idx, "*").limit(0, 0)).unwrap().total();
        if n == 3 {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("index never held three documents");
}

fn check(c: &mut Conn, idx: &str, prefix: &str) {
    // Text search with scores and sorted.
    let q = Search::new(idx, "apple").with_scores().sort_by("price", true);
    let hits = c.search(&q).unwrap();
    assert_eq!(hits.total(), 2);
    assert_eq!(hits.len(), 2);
    let got: Vec<(String, i64)> = hits
        .iter()
        .map(|h| {
            assert!(h.score().is_some());
            (h.id().to_string(), h.get("price").and_then(|p| p.as_i64()).unwrap())
        })
        .collect();
    assert_eq!(got, [(format!("{prefix}2"), 20), (format!("{prefix}1"), 10)]);

    // NOCONTENT, with and without scores; LIMIT.
    let hits = c.search(&Search::new(idx, "*").no_content().sort_by("price", false).limit(1, 5)).unwrap();
    assert_eq!(hits.total(), 3);
    let ids: Vec<&str> = hits.iter().map(|h| h.id()).collect();
    assert_eq!(ids, [format!("{prefix}2"), format!("{prefix}3")]);
    assert!(hits.iter().all(|h| h.fields().next().is_none()));
    let hits = c.search(&Search::new(idx, "apple").no_content().with_scores()).unwrap();
    assert_eq!(hits.len(), 2);
    assert!(hits.iter().all(|h| h.score().is_some() && h.id().starts_with(prefix)));

    // A vector query: the two nearest to (0.9, 0.9), with RETURN.
    let mut blob = Vec::new();
    vector_bytes(&[0.9, 0.9], &mut blob);
    let params = [("vec", &blob[..])];
    let fields = ["title", "dist"];
    let q = Search::new(idx, "*=>[KNN 2 @v $vec AS dist]")
        .params(&params)
        .return_fields(&fields)
        .sort_by("dist", false)
        .dialect(2)
        .timeout_ms(5000);
    let hits = c.search(&q).unwrap();
    assert_eq!(hits.len(), 2);
    let mut it = hits.iter();
    let first = it.next().unwrap();
    assert_eq!(first.id(), format!("{prefix}2"));
    assert_eq!(first.get("title").and_then(|t| t.as_str()), Some("green apple"));
    let d = first.get("dist").and_then(|d| d.as_f64()).unwrap();
    assert!((d - 0.02).abs() < 1e-4, "{d}");
    assert!(first.get("price").is_none());
    assert_eq!(first.fields().count(), 2);
    assert_eq!(it.next().unwrap().id(), format!("{prefix}1"));
    assert!(it.next().is_none());

    // FT.AGGREGATE rows.
    let rows: Hits = c.aggregate(&(idx, "*", "GROUPBY", 0, "REDUCE", "SUM", 1, "@price", "AS", "total")).unwrap();
    assert_eq!(rows.len(), 1);
    let row = rows.iter().next().unwrap();
    assert_eq!(row.id(), "");
    assert_eq!(row.get("total").and_then(|t| t.as_i64()), Some(60));

    // A syntax error is the server's error, and the connection goes on.
    assert!(matches!(c.search(&Search::new(idx, "@@(")), Err(Error::Server(_))));
    assert_eq!(c.cmd::<&str, _>(&("PING",)).unwrap(), "PONG");
}

#[test]
fn search_in_both_protocols() {
    let Some(u) = url() else {
        eprintln!("REDIS_URL not set; skipping");
        return;
    };
    for p in [2u8, 3] {
        let mut c = Conn::connect(&with_protocol(&u, p)).unwrap();
        let idx = format!("dbio:idx{p}");
        let prefix = format!("dbio:doc{p}:");
        if !setup(&mut c, &idx, &prefix) {
            eprintln!("no search module; skipping");
            return;
        }
        check(&mut c, &idx, &prefix);
        c.cmd::<(), _>(&("FT.DROPINDEX", idx.as_str(), "DD")).unwrap();
    }
}

#[cfg(feature = "kinetio")]
#[test]
fn search_on_kinetio() {
    let Some(u) = url() else { return };
    let mut b = Conn::connect(&u).unwrap();
    if !setup(&mut b, "dbio:idxk", "dbio:dock:") {
        return;
    }
    kinetio::block_on(async move {
        let mut c = dbio_redis::kinetio::Conn::connect(&u).await.unwrap();
        let mut blob = Vec::new();
        vector_bytes(&[5.0, 5.0], &mut blob);
        let params = [("vec", &blob[..])];
        let q = Search::new("dbio:idxk", "*=>[KNN 1 @v $vec AS dist]").params(&params).dialect(2);
        let hits = c.search(&q).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits.iter().next().unwrap().id(), "dbio:dock:3");
        let rows = c.aggregate(&("dbio:idxk", "*", "GROUPBY", 0, "REDUCE", "COUNT", 0, "AS", "n")).await.unwrap();
        assert_eq!(rows.iter().next().and_then(|r| r.get("n")).and_then(|n| n.as_i64()), Some(3));
    });
    b.cmd::<(), _>(&("FT.DROPINDEX", "dbio:idxk", "DD")).unwrap();
}
