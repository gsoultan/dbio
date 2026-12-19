# dbio: rules for every change

dbio is the Rust port of caduceus (github.com/gsoultan/caduceus): database
drivers written from the wire protocols up. These rules come from the
project owner and apply to every task, whatever it is.

## Standing rules, each with the check that enforces it

| rule | how it is checked |
| :--- | :--- |
| **No crash, no panic** | Library code denies `unwrap`, `expect`, `panic!`, `unreachable!`, `todo!`, `unimplemented!` and unchecked indexing or slicing (the `deny` list at the top of each `lib.rs`). Every length or count a server sends is checked before use. The parsers are fuzzed with broken input (`tests/fuzz.rs` in each driver) and must return an error, never panic. |
| **Zero allocation** | Once a connection is warm, statements, parameters, rows, transactions, batches, COPY and pipelines allocate nothing. `tests/alloc.rs` in each driver counts with a global allocator, on the blocking and the kinetio API. A new hot path gets a case there. |
| **No error, no bugs** | Live tests against PostgreSQL, MariaDB and MySQL 8.4 (`tests/live.rs`, `tests/kinetio.rs`) pass; new behaviour comes with tests. `cargo clippy --workspace --all-targets --all-features -- -D warnings` and the same per crate with `--no-default-features` (the blocking API alone) and with the default features are clean. |
| **No hang** | Every wait has a bound: connect, I/O and pool timeouts. Tests cover a server that goes silent and futures dropped mid-exchange; a dropped future closes its connection rather than leaving it half-read. |
| **No race condition** | `#![forbid(unsafe_code)]`, so safe Rust rules out data races; shared state (the pools) is behind `Mutex` or atomics only. A kinetio connection stays on the core that opened it (not `Send`). Tests use a pool from many threads (`pool_across_threads`, `pool_lends_and_takes_back`) and drop futures part way; a new piece of shared state gets such a test. |
| **Low storage** | No dependency beyond the list below; `cargo tree` stays as short. Buffers are sized by what arrives, not by what a server claims, and shrink back after a large result, batch or COPY (64 KiB read buffer kept, 1 MiB at most held idle). The blocking API builds without the runtime (`--no-default-features`). |
| **No bottleneck, low CPU** | `cargo run --release -p dbio-bench` against caduceus's own benchmarks (and pgx for PostgreSQL). A change may not raise wall time or client CPU per operation on any workload. Measure kinetio with `KINETIO_SPIN_US=0` so its idle spin does not hide the driver's cost. Prefer fewer syscalls: one write and one read per round trip, more statements per write where the protocol allows. |

## Other constraints

- No third-party crates except cryptography and TLS (sha2, hmac, md-5, sha1,
  rsa, rustls, webpki-roots). The async runtime is kinetio
  (github.com/gsoultan/kinetio). No tokio.
- `#![forbid(unsafe_code)]` in the libraries.
- Each driver's protocol is written once, generic over its transport; the
  blocking and kinetio APIs come from the same macros in `api.rs`.

## Local test setup

    DATABASE_URL=postgres://user:pass@127.0.0.1:5432/dbio_test
    MYSQL_URL=mysql://user:pass@127.0.0.1:3306/dbio_test
    DBIO_TEST_ROOT_CERT=/path/to/ca.crt   # TLS tests
    cargo test --workspace --all-features
