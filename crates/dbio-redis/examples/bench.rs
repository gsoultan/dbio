//! dbio-redis on caduceus/benchmarks/redis_test.go's workloads, on the
//! blocking API and on kinetio's: one connection, one caller, RESP3.
//!
//!     REDIS_URL=... cargo run --release -p dbio-redis --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

const KEY: &str = "caduceus:bench:get";
const HASH: &str = "caduceus:bench:hash";

struct Fixture {
    small: String,
    sizes: Vec<(usize, String, Vec<u8>)>,
    pipe_keys: Vec<String>,
}

fn fixture(c: &mut dbio_redis::Conn) -> Fixture {
    let small = "v".repeat(64);
    c.set(KEY, &small).unwrap();
    let sizes: Vec<(usize, String, Vec<u8>)> = [16 << 10, 256 << 10, 1 << 20]
        .into_iter()
        .map(|n| (n, format!("caduceus:bench:get:{n}"), vec![b'v'; n]))
        .collect();
    for (_, k, v) in &sizes {
        c.set(k, &v[..]).unwrap();
    }
    let pipe_keys: Vec<String> = (0..100).map(|i| format!("caduceus:bench:pipe:{i}")).collect();
    let mut p = c.pipeline().unwrap();
    for k in &pipe_keys {
        p.cmd(&("SET", k, &small));
    }
    p.send().unwrap().finish().unwrap();
    let mut args: Vec<String> = vec!["HSET".into(), HASH.into()];
    for i in 0..50 {
        args.push(format!("field{i}"));
        args.push("v".repeat(32));
    }
    let _: i64 = c.cmd(&args).unwrap();
    Fixture { small, sizes, pipe_keys }
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = dbio_redis::Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    if want("RedisGet") {
        bench("RedisGet/dbio", |_| {
            let v: Option<&[u8]> = c.get(KEY).unwrap();
            assert_eq!(v.map(<[u8]>::len), Some(64));
        });
    }
    if want("RedisSet") {
        bench("RedisSet/dbio", |_| c.set("caduceus:bench:set:64", &f.small).unwrap());
        for (n, name) in [(256 << 10, "RedisSet256K/dbio"), (1 << 20, "RedisSet1M/dbio")] {
            let v = vec![b'v'; n];
            let k = format!("caduceus:bench:set:{n}");
            bench(name, |_| c.set(&k, &v[..]).unwrap());
        }
    }
    for (n, k, _) in &f.sizes {
        let name = match n {
            16384 => "RedisGet16K/dbio",
            262144 => "RedisGet256K/dbio",
            _ => "RedisGet1M/dbio",
        };
        if want(name) {
            bench(name, |_| {
                let v: Option<&[u8]> = c.get(k).unwrap();
                assert_eq!(v.map(<[u8]>::len), Some(*n));
            });
        }
    }
    if want("RedisPipeline100") {
        bench("RedisPipeline100/dbio", |_| {
            let mut p = c.pipeline().unwrap();
            for k in &f.pipe_keys {
                p.cmd(&("SET", k, &f.small));
            }
            p.send().unwrap().finish().unwrap();
        });
    }
    if want("RedisMGet100") {
        bench("RedisMGet100/dbio", |_| {
            let r: dbio_redis::Reply = c.cmd(&("MGET", &f.pipe_keys)).unwrap();
            let mut n = 0;
            for v in r.iter() {
                let v: &[u8] = v.to().unwrap();
                assert_eq!(v.len(), 64);
                n += 1;
            }
            assert_eq!(n, 100);
        });
    }
    if want("RedisHGetAll50") {
        bench("RedisHGetAll50/dbio", |_| {
            let r: dbio_redis::Reply = c.cmd(&("HGETALL", HASH)).unwrap();
            let mut n = 0;
            for (k, v) in r.pairs() {
                let _: &str = k.to().unwrap();
                let _: &[u8] = v.to().unwrap();
                n += 1;
            }
            assert_eq!(n, 50);
        });
    }
    kinetio(url, want, &f);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, f: &Fixture) {
    runtime().block_on(async {
        let mut c = dbio_redis::kinetio::Conn::connect(url).await.unwrap();
        if want("RedisGet") {
            bench_async!("RedisGet/dbio-kinetio", |_i| {
                let v: Option<&[u8]> = c.get(KEY).await.unwrap();
                assert_eq!(v.map(<[u8]>::len), Some(64));
            });
        }
        if want("RedisSet") {
            bench_async!("RedisSet/dbio-kinetio", |_i| {
                c.set("caduceus:bench:set:64", &f.small).await.unwrap();
            });
            for (n, name) in [(256 << 10, "RedisSet256K/dbio-kinetio"), (1 << 20, "RedisSet1M/dbio-kinetio")] {
                let v = vec![b'v'; n];
                let k = format!("caduceus:bench:set:{n}");
                bench_async!(name, |_i| {
                    c.set(&k, &v[..]).await.unwrap();
                });
            }
        }
        for (n, k, _) in &f.sizes {
            let name = match n {
                16384 => "RedisGet16K/dbio-kinetio",
                262144 => "RedisGet256K/dbio-kinetio",
                _ => "RedisGet1M/dbio-kinetio",
            };
            if want(name) {
                bench_async!(name, |_i| {
                    let v: Option<&[u8]> = c.get(k).await.unwrap();
                    assert_eq!(v.map(<[u8]>::len), Some(*n));
                });
            }
        }
        if want("RedisPipeline100") {
            bench_async!("RedisPipeline100/dbio-kinetio", |_i| {
                let mut p = c.pipeline().await.unwrap();
                for k in &f.pipe_keys {
                    p.cmd(&("SET", k, &f.small));
                }
                p.send().await.unwrap().finish().await.unwrap();
            });
        }
        if want("RedisMGet100") {
            bench_async!("RedisMGet100/dbio-kinetio", |_i| {
                let r: dbio_redis::Reply = c.cmd(&("MGET", &f.pipe_keys)).await.unwrap();
                let mut n = 0;
                for v in r.iter() {
                    let v: &[u8] = v.to().unwrap();
                    assert_eq!(v.len(), 64);
                    n += 1;
                }
                assert_eq!(n, 100);
            });
        }
        if want("RedisHGetAll50") {
            bench_async!("RedisHGetAll50/dbio-kinetio", |_i| {
                let r: dbio_redis::Reply = c.cmd(&("HGETALL", HASH)).await.unwrap();
                let mut n = 0;
                for (k, v) in r.pairs() {
                    let _: &str = k.to().unwrap();
                    let _: &[u8] = v.to().unwrap();
                    n += 1;
                }
                assert_eq!(n, 50);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("REDIS_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set REDIS_URL to the server to measure"),
    }
}
