//! Redis over RESP3: dbio, redis-rs (blocking and async), fred.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;

const TASKS: usize = 64;
const EACH: usize = 20;
const TOGETHER: u32 = (TASKS * EACH) as u32;
const HASH: &str = "cmp:hash";

struct Data {
    small: String,
    keys: Vec<String>,
    big: Vec<u8>,
}

fn fixture(u: &str) -> Data {
    let mut c = dbio_redis::Conn::connect(u).unwrap();
    let d = Data {
        small: "v".repeat(64),
        keys: (0..100).map(|i| format!("cmp:{i}")).collect(),
        big: vec![b'v'; 256 << 10],
    };
    c.set("cmp:get", &d.small).unwrap();
    c.set("cmp:big", &d.big[..]).unwrap();
    for k in &d.keys {
        c.set(k, &d.small).unwrap();
    }
    let _: i64 = c.cmd(&("DEL", HASH)).unwrap();
    for i in 0..50 {
        let _: i64 = c.cmd(&("HSET", HASH, format!("field{i}"), "v".repeat(32))).unwrap();
    }
    d
}

pub fn run(driver: &str) {
    let u = url("REDIS_URL");
    let d = fixture(&u);
    match driver {
        "dbio" => dbio(&u, &d),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u, &d)),
        "redis" => redis_sync(&u, &d),
        "redis-async" => tokio_block_on(redis_async(&u, &d)),
        "fred" => tokio_block_on(fred(&u, &d)),
        _ => panic!("unknown driver {driver}"),
    }
}

macro_rules! dbio_workloads {
    ($c:ident, $d:ident $(, $aw:tt)?) => {
        bench!("Get", |_i| {
            let v: Option<&[u8]> = $c.get("cmp:get")$(.$aw)?.unwrap();
            assert_eq!(v.unwrap().len(), 64);
        });
        bench!("Set", |_i| {
            $c.set("cmp:set", &$d.small)$(.$aw)?.unwrap();
        });
        bench!("Get256K", |_i| {
            let v: Option<&[u8]> = $c.get("cmp:big")$(.$aw)?.unwrap();
            assert_eq!(v.unwrap().len(), $d.big.len());
        });
        bench!("Set256K", |_i| {
            $c.set("cmp:bigset", &$d.big[..])$(.$aw)?.unwrap();
        });
        bench!("Pipeline100", |_i| {
            let mut p = $c.pipeline()$(.$aw)?.unwrap();
            for k in &$d.keys {
                p.cmd(&("SET", k, &$d.small));
            }
            p.send()$(.$aw)?.unwrap().finish()$(.$aw)?.unwrap();
        });
        bench!("MGet100", |_i| {
            let r: dbio_redis::Reply = $c.cmd(&("MGET", &$d.keys))$(.$aw)?.unwrap();
            let mut n = 0;
            for v in r.iter() {
                assert_eq!(v.to::<&[u8]>().unwrap().len(), 64);
                n += 1;
            }
            assert_eq!(n, 100);
        });
        bench!("HGetAll50", |_i| {
            let r: dbio_redis::Reply = $c.cmd(&("HGETALL", HASH))$(.$aw)?.unwrap();
            let mut n = 0;
            for (k, v) in r.pairs() {
                let (_, _): (&str, &[u8]) = (k.to().unwrap(), v.to().unwrap());
                n += 1;
            }
            assert_eq!(n, 50);
        });
    };
}

fn dbio(u: &str, d: &Data) {
    let mut c = dbio_redis::Conn::connect(u).unwrap();
    dbio_workloads!(c, d);
}

async fn dbio_kinetio(u: &str, d: &Data) {
    let mut c = dbio_redis::kinetio::Conn::connect(u).await.unwrap();
    dbio_workloads!(c, d, await);
    let shared = dbio_redis::kinetio::SharedConn::connect(u).await.unwrap();
    bench!("Shared64", per = TOGETHER, |_i| {
        let tasks: Vec<_> = (0..TASKS)
            .map(|_| {
                let c = shared.clone();
                kinetio::spawn(async move {
                    for _ in 0..EACH {
                        let v: Vec<u8> = c.cmd(&("GET", "cmp:get")).await.unwrap();
                        assert_eq!(v.len(), 64);
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
    });
}

fn pipe(d: &Data) -> redis::Pipeline {
    let mut p = redis::pipe();
    for k in &d.keys {
        p.set(k, &d.small).ignore();
    }
    p
}

fn redis_sync(u: &str, d: &Data) {
    use redis::Commands;
    let mut c = redis::Client::open(format!("{u}/?protocol=resp3")).unwrap().get_connection().unwrap();
    bench!("Get", |_i| {
        let v: Vec<u8> = c.get("cmp:get").unwrap();
        assert_eq!(v.len(), 64);
    });
    bench!("Set", |_i| {
        let () = c.set("cmp:set", &d.small).unwrap();
    });
    bench!("Get256K", |_i| {
        let v: Vec<u8> = c.get("cmp:big").unwrap();
        assert_eq!(v.len(), d.big.len());
    });
    bench!("Set256K", |_i| {
        let () = c.set("cmp:bigset", &d.big[..]).unwrap();
    });
    bench!("Pipeline100", |_i| {
        pipe(d).exec(&mut c).unwrap();
    });
    bench!("MGet100", |_i| {
        let v: Vec<Vec<u8>> = c.mget(&d.keys).unwrap();
        assert!(v.len() == 100 && v.iter().all(|v| v.len() == 64));
    });
    bench!("HGetAll50", |_i| {
        let v: Vec<(String, Vec<u8>)> = c.hgetall(HASH).unwrap();
        assert_eq!(v.len(), 50);
    });
}

async fn redis_async(u: &str, d: &Data) {
    use redis::AsyncCommands;
    let client = redis::Client::open(format!("{u}/?protocol=resp3")).unwrap();
    let mut c = client.get_multiplexed_async_connection().await.unwrap();
    bench!("Get", |_i| {
        let v: Vec<u8> = c.get("cmp:get").await.unwrap();
        assert_eq!(v.len(), 64);
    });
    bench!("Set", |_i| {
        let () = c.set("cmp:set", &d.small).await.unwrap();
    });
    bench!("Get256K", |_i| {
        let v: Vec<u8> = c.get("cmp:big").await.unwrap();
        assert_eq!(v.len(), d.big.len());
    });
    bench!("Set256K", |_i| {
        let () = c.set("cmp:bigset", &d.big[..]).await.unwrap();
    });
    bench!("Pipeline100", |_i| {
        pipe(d).exec_async(&mut c).await.unwrap();
    });
    bench!("MGet100", |_i| {
        let v: Vec<Vec<u8>> = c.mget(&d.keys).await.unwrap();
        assert!(v.len() == 100 && v.iter().all(|v| v.len() == 64));
    });
    bench!("HGetAll50", |_i| {
        let v: Vec<(String, Vec<u8>)> = c.hgetall(HASH).await.unwrap();
        assert_eq!(v.len(), 50);
    });
    bench!("Shared64", per = TOGETHER, |_i| {
        let tasks: Vec<_> = (0..TASKS)
            .map(|_| {
                let mut c = c.clone();
                tokio::spawn(async move {
                    for _ in 0..EACH {
                        let v: Vec<u8> = c.get("cmp:get").await.unwrap();
                        assert_eq!(v.len(), 64);
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
    });
}

async fn fred(u: &str, d: &Data) {
    use fred::bytes::Bytes;
    use fred::prelude::*;
    let mut config = Config::from_url(u).unwrap();
    config.version = fred::types::RespVersion::RESP3;
    let c = Builder::from_config(config).build().unwrap();
    c.init().await.unwrap();
    // Bytes made once: fred's own way to send a value without copying it.
    let (small, big) = (Bytes::from(d.small.clone()), Bytes::from(d.big.clone()));
    let keys: Vec<Key> = d.keys.iter().map(|k| Key::from(k.clone())).collect();
    bench!("Get", |_i| {
        let v: Bytes = c.get("cmp:get").await.unwrap();
        assert_eq!(v.len(), 64);
    });
    bench!("Set", |_i| {
        let () = c.set("cmp:set", small.clone(), None, None, false).await.unwrap();
    });
    bench!("Get256K", |_i| {
        let v: Bytes = c.get("cmp:big").await.unwrap();
        assert_eq!(v.len(), d.big.len());
    });
    bench!("Set256K", |_i| {
        let () = c.set("cmp:bigset", big.clone(), None, None, false).await.unwrap();
    });
    bench!("Pipeline100", |_i| {
        let p = c.pipeline();
        for k in &keys {
            let () = p.set(k, small.clone(), None, None, false).await.unwrap();
        }
        let v: Vec<Value> = p.all().await.unwrap();
        assert_eq!(v.len(), 100);
    });
    bench!("MGet100", |_i| {
        let v: Vec<Bytes> = c.mget(keys.clone()).await.unwrap();
        assert!(v.len() == 100 && v.iter().all(|v| v.len() == 64));
    });
    bench!("HGetAll50", |_i| {
        let v: Vec<(String, Bytes)> = c.hgetall(HASH).await.unwrap();
        assert_eq!(v.len(), 50);
    });
    bench!("Shared64", per = TOGETHER, |_i| {
        let tasks: Vec<_> = (0..TASKS)
            .map(|_| {
                let c = c.clone();
                tokio::spawn(async move {
                    for _ in 0..EACH {
                        let v: Bytes = c.get("cmp:get").await.unwrap();
                        assert_eq!(v.len(), 64);
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
    });
    c.quit().await.unwrap();
}
