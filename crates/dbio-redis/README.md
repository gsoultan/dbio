# dbio-redis

Redis and Valkey, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

| | |
| :--- | :--- |
| **Connect** | `redis://`, `rediss://` (TLS with the `tls` feature: verified, `tls=verify_ca` or `tls=insecure`, a CA file, client certificates) and `unix://` URLs; ACL user and password, database, client name, connect and I/O timeouts. RESP3 through `HELLO 3`, with the login and `SELECT` in one write; RESP2 on request or with a server older than Redis 6. Several hosts (`redis://h1,h2`) tried in turn |
| **Cluster** | `Cluster::connect("redis://node1:7000,node2:7000")`: the slot map from `CLUSTER SLOTS`, each command sent to the master of its key's slot (CRC16, hash tags; the key found for `EVAL`/`FCALL`, `XREAD`, `ZUNION` and the like), `MOVED` and `ASK` followed, `TRYAGAIN` and `CLUSTERDOWN` waited out, the map asked for again after a redirection. A connection per node, opened on first use. `conn_for_key` for a pipeline, a transaction or a shard channel on one slot; `conn_to` and `masters` to reach each master. A command is sent again only when it never reached a server or was redirected. `read_from=replica` (or `Config::replica_reads`) sends read-only commands to a replica of the slot (`READONLY` sent once per connection), falling back to the master when no replica answers. `cluster.pipeline()` takes keys on any slot: commands are grouped by node, each node gets one write, replies come back in the order given, and a redirected command is run again alone |
| **Sentinel** | `redis+sentinel://s1:26379,s2:26379/mymaster`: the sentinels asked where the master is (or a replica, `sentinel_role=replica`), the server's `ROLE` checked, a few rounds through a failover; `sentinel_user` and `sentinel_password` for the sentinels |
| **Client-side caching** | `enable_cache(n)`: `CLIENT TRACKING ON`, and `cached(...)` answers read-only commands on a key (`GET`, `HGETALL`, `HGET`, `LRANGE`, ...) from up to `n` replies kept on the client. The server's invalidations come on the same connection and are read, without waiting, before each hit: a hit costs no round trip and no allocation. `cache_stats()` |
| **Auto-pipelining** | `kinetio::SharedConn`: one connection the tasks of a core share; the commands queued while a round trip is out go in one write, the replies read back in order. 10,000 tasks each running one `INCR` finish in 22 ms against 890 ms one after another on one connection. For the blocking API, `SharedConn` (`Send` and `Sync`) does the same for threads: they take turns leading a round trip that writes every command queued so far and hands each reply to its thread; once warm it allocates nothing |
| **Commands** | `cmd` runs any command: arguments as tuples, slices or `Vec`s of strings, bytes and numbers, with no dynamic dispatch (`("MGET", &keys[..])` expands the keys in place); the reply converted to what you ask for, `&str`, `&[u8]` and `Reply` borrowed from the read buffer, `String`, `Vec<T>`, `HashMap`, tuples, numbers and `Option` owned. `get`, `set`, `set_ex`, `del`, `exists`, `incr`, `expire`, `publish`, `ping` for the common ones. A value of 64 KiB or more is sent from where it lies, not copied |
| **Replies** | every RESP3 type (maps, sets, doubles, booleans, big numbers, verbatim strings, attributes, pushes) and RESP2's, read in place: `Reply` walks arrays and maps, `pairs()` reads RESP3 maps and RESP2's flat arrays alike |
| **Pipelines** | `pipeline()`: any number of commands in one write and one round trip, replies read in order, an error reply failing only its own command. `transaction()`: the same between `MULTI` and `EXEC`, all or none (`TxAborted` on a refused command or a changed `WATCH`ed key) |
| **Pub/sub** | `subscriber()`: `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` and their opposites, messages read in place, `recv_timeout` that leaves the connection as it was; dropped, it unsubscribes (RESP3) |
| **Change data capture** | `entry_stream()`: the entries added to streams as change events, with `XREAD` waiting on the server, or as a consumer of a consumer group with `XREADGROUP` (unacknowledged entries first, `ack()` sent with the next read, the group created on request); a commit after each read carries a position (`stream=ms-seq,...`) to resume after. `keyspace_stream()`: keyspace notifications, which key changed and how, with a `PING` to a silent server. Entries and events read in place, allocating nothing once warm |
| **Search and vectors** | `search(&Search::new("idx", "*=>[KNN 3 @v $vec AS dist]").params(&[("vec", &blob)]).dialect(2))`: Redis Stack's `FT.SEARCH` built without allocating (`NOCONTENT`, `WITHSCORES`, `VERBATIM`, `RETURN`, `SORTBY`, `LIMIT`, `PARAMS`, `TIMEOUT`, `DIALECT`), its documents read in RESP2 and RESP3 alike (`id`, `score`, `get(field)`), `aggregate(...)` for `FT.AGGREGATE` rows, `vector_bytes` for a `FLOAT32` vector's bytes. `cmd` runs the rest (`FT.CREATE`, `FT.INFO`, ...) |
| **More** | `check_conn` (no round trip), a pool (`Pool`, and one per core on kinetio) that settles replies or a subscriber dropped half-way before lending a connection again |

### Performance

On the workloads of caduceus's `benchmarks/redis_test.go`, one connection,
one caller, RESP3, Redis 8.12 on the same 4-core machine. Medians of three
rounds, run alternately with caduceus; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 74.9 µs | **68.0 µs** | 71.4 µs | 31.4 µs | **14.2 µs** (−55%) | 15.5 µs | 1 / **0** |
| Set | 82.2 µs | **68.1 µs** | 74.1 µs | 34.8 µs | **14.2 µs** (−59%) | 16.1 µs | 0 / **0** |
| Get16K | 78.3 µs | **66.2 µs** | 76.5 µs | 38.8 µs | **14.3 µs** (−63%) | 17.0 µs | 1 / **0** |
| Get256K | 211.1 µs | **172.1 µs** | 186.1 µs | 204.6 µs | **45.2 µs** (−78%) | 61.4 µs | 1 / **0** |
| Get1M | 684.7 µs | **533.9 µs** | 537.9 µs | 721.4 µs | **171.6 µs** (−76%) | 218.3 µs | 1 / **0** |
| Set256K | 177.9 µs | **130.4 µs** | 132.3 µs | 76.8 µs | **45.3 µs** (−41%) | 55.7 µs | 0 / **0** |
| Set1M | 566.4 µs | **520.7 µs** | 563.8 µs | 212.6 µs | **137.4 µs** (−35%) | 181.8 µs | 0 / **0** |
| Pipeline100 | 145.6 µs | **125.3 µs** | 135.6 µs | 53.7 µs | **22.4 µs** (−58%) | 25.7 µs | 1 / **0** |
| MGet100 | 119.5 µs | **88.8 µs** | 97.1 µs | 59.5 µs | **18.2 µs** (−69%) | 20.6 µs | 2 / **0** |
| HGetAll50 | 90.0 µs | 77.2 µs | **75.5 µs** | 45.7 µs | **17.4 µs** (−62%) | 17.7 µs | 5 / **0** |

## Benchmarks

The workloads of caduceus's `benchmarks/redis_test.go`, one connection and
one caller, RESP3, no client-side caching:

| workload | what |
| :--- | :--- |
| Get, Set | a 64-byte value |
| Get16K, Get256K, Get1M | a value of that size, read whole |
| Set256K, Set1M | a value of that size, written |
| Pipeline100 | a hundred `SET`s of 64 bytes in one round trip |
| MGet100 | `MGET` of a hundred 64-byte values |
| HGetAll50 | `HGETALL` of a hash of fifty 32-byte fields |

Redis 8.12.2 (the `redis:8` image) on the same 4-core Linux machine, over
127.0.0.1 without TLS. caduceus v0.3's `redis.Client` on Go 1.27.5 (its
client-ns/op is the process's CPU, as dbio's is); dbio-redis from this
repository, blocking and on kinetio (`KINETIO_SPIN_US=0`). The two ran
alternately, three rounds of two seconds a workload; each cell is the
median. dbio reads values as `&[u8]`, borrowed from the read buffer;
caduceus returns Go strings, one allocation a value.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 74.9 µs | **68.0 µs** | 71.4 µs | 31.4 µs | **14.2 µs** (−55%) | 15.5 µs | 1 / **0** |
| Set | 82.2 µs | **68.1 µs** | 74.1 µs | 34.8 µs | **14.2 µs** (−59%) | 16.1 µs | 0 / **0** |
| Get16K | 78.3 µs | **66.2 µs** | 76.5 µs | 38.8 µs | **14.3 µs** (−63%) | 17.0 µs | 1 / **0** |
| Get256K | 211.1 µs | **172.1 µs** | 186.1 µs | 204.6 µs | **45.2 µs** (−78%) | 61.4 µs | 1 / **0** |
| Get1M | 684.7 µs | **533.9 µs** | 537.9 µs | 721.4 µs | **171.6 µs** (−76%) | 218.3 µs | 1 / **0** |
| Set256K | 177.9 µs | **130.4 µs** | 132.3 µs | 76.8 µs | **45.3 µs** (−41%) | 55.7 µs | 0 / **0** |
| Set1M | 566.4 µs | **520.7 µs** | 563.8 µs | 212.6 µs | **137.4 µs** (−35%) | 181.8 µs | 0 / **0** |
| Pipeline100 | 145.6 µs | **125.3 µs** | 135.6 µs | 53.7 µs | **22.4 µs** (−58%) | 25.7 µs | 1 / **0** |
| MGet100 | 119.5 µs | **88.8 µs** | 97.1 µs | 59.5 µs | **18.2 µs** (−69%) | 20.6 µs | 2 / **0** |
| HGetAll50 | 90.0 µs | 77.2 µs | **75.5 µs** | 45.7 µs | **17.4 µs** (−62%) | 17.7 µs | 5 / **0** |

A large value is read straight into the connection's buffer, which grows
for it once and is given back after a run of small replies, and a large
argument is written from where it lies after its first 16 KiB; neither is
copied. caduceus's Set256K and Set1M do the same, so there the gap is
smaller.

### Running it

    # dbio
    REDIS_URL=redis://127.0.0.1:6379 cargo run --release -p dbio-redis --example bench Redis

    # caduceus, from its repository
    cd benchmarks && REDIS_URL=redis://127.0.0.1:6379 go test -run x \
        -bench 'Redis(Get|Set|Set256K|Set1M|Get16K|Get256K|Get1M|Pipeline100|MGet100|HGetAll50)$/caduceus$' \
        -benchtime 2s -benchmem .
