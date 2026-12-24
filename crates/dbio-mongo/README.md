# dbio-mongo

MongoDB, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_mongo::{Conn, doc};

let mut conn = Conn::connect("mongodb://app:secret@db:27017/shop?authSource=admin")?;
let mut items = conn.collection("shop", "items");
items.insert_one(&doc! { "_id": 1, "name": "widget", "tags": ["a", "b"] })?;
let mut cur = items.find(&doc! { "tags": "a" })?;
while let Some(d) = cur.next()? {
    let name: &str = d.get("name")?; // points into the read buffer: no copy
}
```

| | |
| :--- | :--- |
| **Connect** | `mongodb://` URLs with one or more hosts, and `mongodb+srv://` (SRV and TXT records looked up by a small built-in DNS client, `srvServiceName`, `srvMaxHosts`). Server selection across a replica set or mongos: the members each server lists are searched, `replicaSet` is checked, and `serverSelectionTimeoutMS` bounds the search; read preferences `primary`, `primaryPreferred`, `secondary`, `secondaryPreferred` and `nearest` with tag sets, `maxStalenessSeconds` and `localThresholdMS`. Connect and socket timeouts, `appName`, `directConnection`. SCRAM-SHA-256 (with SASLprep), SCRAM-SHA-1, PLAIN and X.509, and Kerberos (`authMechanism=GSSAPI` with `SERVICE_NAME`, `SERVICE_HOST`, `SERVICE_REALM`; the `gssapi` feature, through cross-krb5: the system's Kerberos on Unix, SSPI on Windows), `authSource`, `authMechanism`. Wire compression with `compressors=zstd,snappy,zlib` (all three written in the crate). TLS with the `tls` feature: `tls`/`ssl`, `tlsCAFile`, `tlsCertificateKeyFile`, `tlsInsecure`. MongoDB 4.2 and newer |
| **Commands** | OP_MSG, one write and one read each. `find`, `find_one`, cursors with `getMore` (a dropped cursor's `killCursors` rides ahead of the next request in the same write), `insert_one`, `insert_many` (document sequences, split by the server's message and batch limits), `update_one`/`update_many`/`replace_one` with upsert, `delete_one`/`delete_many`, `find_one_and_*`, `count`, `distinct`, `aggregate`, `create_index`, `drop`, and `run_command` for anything else. Write and read concern from the URL. `count` counts with an aggregation (right inside a transaction too); `estimated_count` reads the collection's metadata |
| **Sessions and transactions** | an implicit session per connection. `transaction()` and `transaction_with(opts)` (read concern, write concern) start a multi-document transaction; `commit` retries once with `w: majority` on an unknown commit result, `abort` and a dropped transaction abort it (the abort rides ahead of the next request). Errors carry their labels: `has_label("TransientTransactionError")` and the rest |
| **Retries** | `retryWrites` and `retryReads` (on by default): a retryable write (one-document inserts, updates, deletes and `find_one_and_*`, and `insert_many`) or read (`find`, `distinct`, `count`, `aggregate` without `$out` or `$merge`) that fails on a network error or a retryable server error is sent once more on a new connection to the server selected again, with the same transaction number |
| **GridFS** | `gridfs(db, bucket)`: `upload` and `open_upload` (written in chunks, 255 KiB by default), `download` and `open_download` (each chunk's number and size checked), `find`, `find_by_name` by revision, `delete`, `rename`, `drop`. The indexes are made on first use |
| **BSON** | read in place: a `Doc` is a view of the reply's bytes, and a string, a binary or a nested document is a slice of it. Every BSON type: doubles, strings, documents, arrays, binaries, `ObjectId`, booleans, dates, null, regexes, JavaScript, `int32`, timestamps, `int64`, `Decimal128`, min and max keys. Written straight into the request by the `doc!` and `arr!` macros (built on the stack) or a `Document` impl of your own; read with `FromDoc` |
| **Change data capture** | change streams over a collection (`watch`), a database (`watch_database`) or the cluster (`watch_cluster`), with stages of your own after `$changeStream`. Start now, after a resume token (`resume_after`, or `start_after` past an `invalidate`) or at a cluster time; `fullDocument` and `fullDocumentBeforeChange`, expanded DDL events. Each `ChangeEvent` is read in place: operation type, namespace, document key, the document after and before, what an update changed, cluster and wall time, transaction. The stream keeps the latest resume token (the event's, or the batch's `postBatchResumeToken`) and, on a resumable error or a lost connection, resumes once after it on a new connection. Every `getMore` waits on the server up to the await time, and the socket is bounded past it. Once warm, reading events allocates nothing |
| **Server monitor** | `Monitor::start(&config)` watches the deployment from a thread of its own: one connection per server (the seeds, the members a replica set lists, SRV hosts looked up again each time), a `hello` every `heartbeatFrequencyMS` (10 s by default) or at once on `request_check`, round trip times as a moving average, members the primary no longer lists dropped. `servers()` describes each (primary, secondary, mongos, standalone, other, unknown, with its error). `Conn::connect_monitored` opens a connection straight to the server the read preference picks, with no search; `pool_monitored` (blocking and kinetio) builds a pool that closes, rather than lends, a connection to a server that is no longer one the read preference allows, as a primary that stepped down. Without a monitor, the topology is read at connect and again when a retry looks for a server |
| **Field level encryption** | client-side field level encryption, explicit, with the `csfle` feature (adds the `aes` and `getrandom` crates): `ClientEncryption::new(key_vault, master_key)` with a 96-byte `local` master key; `create_data_key`, `data_key_id` by alternate name, `encrypt` (deterministic or random) and `decrypt`, and `encrypt_into`/`decrypt_into` that reuse their buffers and, once a data key is cached, allocate nothing. The format is libmongocrypt's `AEAD_AES_256_CBC_HMAC_SHA_512` (BSON binary subtype 6), checked byte for byte against libmongocrypt 1.21, so other drivers read what dbio writes and the other way round. Deterministic values can be matched in a filter. Data keys can also be wrapped by a cloud KMS: `ClientEncryption::with_kms(key_vault, KmsProviders)` with AWS KMS (requests signed with Signature Version 4, checked against AWS's test suite; session tokens), Azure Key Vault (`wrapkey`/`unwrapkey`, a token from a client secret or given) and Google Cloud KMS (a token given, or from a service account key with the `csfle-gcp` feature, which adds `rsa`), and `create_data_key_with(ce, &MasterKey::aws(region, key))`; each is one HTTPS request per data key, bounded by a timeout, and unwrapped keys are kept. A KMIP key manager wraps them too (`KmsProviders::kmip(endpoint)` with a client certificate, `MasterKey::kmip()`), in KMIP's TTLV over TLS as libmongocrypt speaks it: by default the server holds a 96-byte secret (registered and activated when a data key is made without a key id) that the client gets to wrap with, and a `delegated()` key is an AES-256 key the server keeps and encrypts and decrypts with itself. Tested against PyKMIP. **Automatic encryption**: `run_encrypted(&mut AutoEncryption, &mut cryptd, db, cmd)` asks mongocryptd to mark the fields a collection's JSON schema encrypts (a schema given with `AutoEncryption::schema`, or the collection's own `$jsonSchema` validator read from the server), encrypts them, and returns the reply with every encrypted value decrypted; once warm it allocates nothing on the client |
| **More** | `ping`, `server_info`, write errors with their index and code, `is_retryable`, `is_duplicate_key`, `check_conn`, a pool |

### Performance

On the workloads of caduceus's `mongo/bench_live_test.go`, one connection,
one caller, MongoDB 8.3 on the same 4-core machine. Medians of three
rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| FindOne | 165 µs | **116 µs** | 118 µs | 77.7 µs | **20.5 µs** (−74%) | 22.1 µs | 49 / **0** |
| Find1000 | 2.55 ms | **1.03 ms** | 1.08 ms | 1.86 ms | **313 µs** (−83%) | 338 µs | 3079 / **0** |
| InsertMany1000 | 8.98 ms | **8.60 ms** | 8.66 ms | 1.71 ms | 198 µs | **196 µs** (−89%) | 3099 / **0** |

The row workloads read strings as `&str`, borrowed from the read buffer;
copied out into `String`s as Go does, FindOne costs 4 allocations and the
same time.

## Benchmarks

The workloads of caduceus's `mongo/bench_live_test.go`, on its fixture: the
collection `bench.docs` of `{_id: int32, name: string, amount: double,
tags: [string, string]}`.

| workload | what |
| :--- | :--- |
| FindOne | `find_one` by `_id`, every field decoded |
| Find1000 | `find` over 1000 documents, every field of each decoded; one `find` and the `getMore`s its batches need |
| InsertMany1000 | `insert_many` of 1000 documents, then a `delete_many` to reset, as caduceus does |

MongoDB 8.3.18 (a single `mongod`) on the same 4-core Linux machine, over
127.0.0.1 without TLS, SCRAM-SHA-256. caduceus e297ee3's `mongo` package on
Go 1.27.5; dbio-mongo from this repository, blocking and on kinetio
(`KINETIO_SPIN_US=0`). In turn, three rounds; each cell is the median. The
dbio workloads read `name` and the tags as `&str`, borrowed from the read
buffer; caduceus decodes into its `benchDoc` struct.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| FindOne | 165 µs | **116 µs** | 118 µs | 77.7 µs | **20.5 µs** (−74%) | 22.1 µs | 49 / **0** |
| Find1000 | 2.55 ms | **1.03 ms** | 1.08 ms | 1.86 ms | **313 µs** (−83%) | 338 µs | 3079 / **0** |
| InsertMany1000 | 8.98 ms | **8.60 ms** | 8.66 ms | 1.71 ms | 198 µs | **196 µs** (−89%) | 3099 / **0** |

FindOneOwned and Find1000Owned decode into `String`s and `Vec<String>`s as
Go's struct does: 117 µs wall and 21 µs CPU with 4 allocations for one
document, 4 per document for the thousand. The copies cost allocations, not
time worth measuring.

InsertMany1000's wall time is the server's: it writes a thousand documents
and their index entries. The client's share is the 0.2 ms of CPU.

### Running it

    # dbio
    MONGO_URL='mongodb://user:pass@127.0.0.1:27017/?authSource=admin' \
        KINETIO_SPIN_US=0 cargo run --release -p dbio-mongo --example bench Mongo

    # caduceus, from its repository
    cd mongo && MONGO_URL='mongodb://user:pass@127.0.0.1:27017/?authSource=admin' \
        go test -run x -bench 'Live(FindOne|Find1000|InsertMany1000)' -benchmem -benchtime 2s .

## Still to come

Field level encryption: the crypt shared library in
place of mongocryptd, and queryable encryption. The monitor polls each server with `hello`; the
streaming protocol (awaitable `hello` with `topologyVersion`), which hears
of a new primary sooner, is still to come.
