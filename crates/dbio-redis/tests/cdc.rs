//! Change data capture against a live server: REDIS_URL=redis://127.0.0.1:6379.
//! Skipped when REDIS_URL is not set. Each test uses its own keys.

use dbio_redis::cdc::{EntryId, EntryOptions, Event, KeyspaceOptions, Op, StreamPosition};
use dbio_redis::{Conn, Error};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty())
}

fn conn(proto: &str) -> Option<Conn> {
    let u = url()?;
    let sep = if u.contains('?') { '&' } else { '?' };
    Some(Conn::connect(&format!("{u}{sep}protocol={proto}")).unwrap())
}

fn add(c: &mut Conn, stream: &str, n: u32) -> Vec<EntryId> {
    (0..n)
        .map(|i| {
            let id: String = c.cmd(&("XADD", stream, "*", "n", i, "who", "dbio")).unwrap();
            id.parse().unwrap()
        })
        .collect()
}

/// Reads events until `n` entries came, with every commit's position.
fn read(s: &mut dbio_redis::EntryStream, n: usize) -> (Vec<(String, EntryId, i64)>, Vec<StreamPosition>) {
    let mut got = Vec::new();
    let mut commits = Vec::new();
    while got.len() < n {
        match s.next_timeout(Duration::from_secs(5)).unwrap().expect("an entry in time") {
            Event::Change(e) => {
                assert_eq!(e.op(), Op::Insert);
                assert_eq!(e.table().table, e.stream());
                assert_eq!(e.len(), 2);
                assert_eq!(e.field("who").and_then(|v| v.as_str()), Some("dbio"));
                let n: i64 = e.field("n").unwrap().as_str().unwrap().parse().unwrap();
                got.push((e.stream().to_owned(), e.id(), n));
            }
            Event::Commit(c) => {
                let mut text = String::new();
                c.write_position(&mut text).unwrap();
                assert_eq!(text, c.position().to_string());
                commits.push(c.position());
            }
        }
    }
    (got, commits)
}

#[test]
fn reads_streams_and_resumes() {
    for proto in ["3", "2"] {
        let Some(mut c) = conn(proto) else { return };
        let (a, b) = (format!("dbio:cdc:a:{proto}"), format!("dbio:cdc:b,={proto}"));
        c.del(&(&a, &b)).unwrap();
        let ids_a = add(&mut c, &a, 3);
        let ids_b = add(&mut c, &b, 2);

        let mut opts = EntryOptions::new(&[&a, &b]);
        opts.from_beginning().count(2).block(Duration::from_millis(200));
        let mut s = conn(proto).unwrap().entry_stream(&opts).unwrap();
        let (got, commits) = read(&mut s, 5);
        let of = |st: &str| got.iter().filter(|g| g.0 == st).map(|g| g.1).collect::<Vec<_>>();
        assert_eq!(of(&a), ids_a);
        assert_eq!(of(&b), ids_b);
        // Then the last read's commit, and nothing more.
        let mut last = commits.last().cloned();
        while let Some(e) = s.next_timeout(Duration::from_millis(300)).unwrap() {
            match e {
                Event::Commit(c) => last = Some(c.position()),
                Event::Change(e) => panic!("{e:?}"),
            }
        }
        let pos = last.unwrap();
        assert_eq!(pos.get(&a), ids_a.last().copied());
        assert_eq!(pos.get(&b), ids_b.last().copied());
        let text = pos.to_string();
        assert_eq!(text.parse::<StreamPosition>().unwrap(), pos);

        // Resumed after the position: only what came since.
        let more = add(&mut c, &b, 2);
        let mut opts = EntryOptions::new(&[&a, &b]);
        opts.after(text.parse().unwrap());
        let mut s = conn(proto).unwrap().entry_stream(&opts).unwrap();
        let (got, _) = read(&mut s, 2);
        assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), more);

        // From now: only entries added after opening.
        let mut s = conn(proto).unwrap().entry_stream(&EntryOptions::new(&[&a, &b])).unwrap();
        assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
        let later = add(&mut c, &a, 1);
        let (got, _) = read(&mut s, 1);
        assert_eq!(got[0].1, later[0]);
        assert!(!s.is_closed());
        let mut back = s.into_conn();
        back.ping().unwrap();
        c.del(&(&a, &b)).unwrap();
    }
}

#[test]
fn consumer_groups_ack_and_redeliver() {
    for proto in ["3", "2"] {
        let Some(mut c) = conn(proto) else { return };
        let k = format!("dbio:cdc:group:{proto}");
        c.del(&(&k,)).unwrap();
        let ids = add(&mut c, &k, 4);
        let mut opts = EntryOptions::new(&[&k]);
        opts.group("g", "c1").create_group().from_beginning().block(Duration::from_millis(100));

        // Read 4, acknowledge none: they come again to the same consumer.
        let mut s = conn(proto).unwrap().entry_stream(&opts).unwrap();
        let (got, _) = read(&mut s, 4);
        assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), ids);
        drop(s);
        let mut s = conn(proto).unwrap().entry_stream(&opts).unwrap();
        let (got, _) = read(&mut s, 4);
        assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), ids);
        s.ack();
        // The acknowledgements go with the next read.
        while let Some(e) = s.next_timeout(Duration::from_millis(200)).unwrap() {
            assert!(matches!(e, Event::Commit(_)));
        }
        let pending: i64 =
            c.cmd(&("XPENDING", &k, "g")).map(|r: dbio_redis::Reply| r.get(0).unwrap().as_i64().unwrap()).unwrap();
        assert_eq!(pending, 0);
        let more = add(&mut c, &k, 2);
        let (got, _) = read(&mut s, 2);
        assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), more);
        s.ack();
        s.close().unwrap();
        let pending: dbio_redis::Reply = c.cmd(&("XPENDING", &k, "g")).unwrap();
        assert_eq!(pending.get(0).unwrap().as_i64(), Some(0));

        // An existing group is fine; a deleted entry is passed over.
        let mut s = conn(proto).unwrap().entry_stream(&opts).unwrap();
        let x = add(&mut c, &k, 2);
        let (got, _) = read(&mut s, 2);
        assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), x);
        drop(s);
        let _: i64 = c.cmd(&("XDEL", &k, x[0].to_string())).unwrap();
        let mut s = conn(proto).unwrap().entry_stream(&opts).unwrap();
        let (got, _) = read(&mut s, 1);
        assert_eq!(got[0].1, x[1]);
        c.del(&(&k,)).unwrap();
    }
}

#[test]
fn bad_options_are_refused() {
    let Some(_) = url() else { return };
    let e = conn("3").unwrap().entry_stream(&EntryOptions::new(&[])).unwrap_err();
    assert!(matches!(e, Error::Usage(_)));
    let mut opts = EntryOptions::new(&["x"]);
    opts.group("g", "c").after("x=1-0".parse().unwrap());
    assert!(matches!(conn("3").unwrap().entry_stream(&opts).unwrap_err(), Error::Usage(_)));
    // A group that does not exist, not created.
    let mut opts = EntryOptions::new(&["dbio:cdc:nogroup"]);
    opts.group("nope", "c");
    let mut s = conn("3").unwrap().entry_stream(&opts).unwrap();
    assert!(matches!(s.next_timeout(Duration::from_millis(100)), Err(Error::Server(_))));
}

#[test]
fn keyspace_events() {
    for proto in ["3", "2"] {
        let Some(mut c) = conn(proto) else { return };
        let k = format!("dbio:cdc:ks:{proto}");
        let mut opts = KeyspaceOptions::new();
        opts.pattern(&format!("{k}*")).configure("KA");
        let mut s = conn(proto).unwrap().keyspace_stream(&opts).unwrap();
        c.set(&k, "1").unwrap();
        let _: i64 = c.cmd(&("HSET", format!("{k}:h"), "f", "v")).unwrap();
        c.del(&(&k,)).unwrap();
        c.set("dbio:cdc:other", "x").unwrap();
        let mut seen = Vec::new();
        while seen.len() < 3 {
            let e = s.next().unwrap();
            assert_eq!(e.table().database, "0");
            seen.push((e.key_str().unwrap().to_owned(), e.event().to_owned(), e.op()));
        }
        assert_eq!(
            seen,
            [
                (k.clone(), "set".to_owned(), Op::Update),
                (format!("{k}:h"), "hset".to_owned(), Op::Update),
                (k.clone(), "del".to_owned(), Op::Delete),
            ]
        );
        assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
        c.del(&(format!("{k}:h"),)).unwrap();
        assert_eq!(s.next().unwrap().op(), Op::Delete);
    }
}
