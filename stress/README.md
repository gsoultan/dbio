# dbio-stress

Hours of load on a driver while everything around it goes wrong, to find
the bugs that take a race, a dropped future or a dying server to show.

    cargo run --profile stress -p dbio-stress -- postgres --secs 3600 \
        --restart 'docker kill pg && docker start pg' --restart-every 90

What a run does:

- Threads on the blocking pool and tasks on the kinetio pool, on two cores,
  run a mix of the driver's operations: values of every size there and
  back, results read to the end and left half read, transactions committed,
  rolled back and dropped, batches, pipelines, COPY, bad statements.
- They reach the server through a proxy that cuts connections, resets them,
  goes silent, and hands bytes over a few at a time. It never changes one:
  whatever is wrong, the driver did.
- kinetio operations are dropped part way, and their connection given back
  to the pool.
- One thread changes the tables under the cached statements.
- `--restart` runs a command that kills the server and brings it back.
- Trouble and calm take turns. In the calm nothing may fail.

What it holds the driver to:

- Every value read is the one expected.
- A write the server acknowledged is there after a restart, and one rolled
  back is not. Each worker keeps such a ledger, where the server is durable.
- No operation takes longer than its timeouts allow, and no worker is
  without a turn for a whole calm.
- No panic; no connection the pool counts that is not there; memory and
  file descriptors stay level (each report has them).

Anything else prints a line that starts with `BAD`, and the exit status is
1. The last line is the total.

| option | |
| :--- | :--- |
| `--secs N` | how long; 60 |
| `--port P` | the server's port on 127.0.0.1; the driver's own |
| `--threads N`, `--tasks N` | blocking threads, kinetio tasks a core. Give a slow server (Trino, Hive, Druid) few |
| `--trouble S`, `--calm S` | the length of each |
| `--restart CMD`, `--restart-every S` | kills and starts the server |
| `--seed N` | of the workload; a run prints its own |
| `STRESS_CACHE` | statements a connection caches; 0 for none |

The servers are the ones the workflows in `.github/workflows` start, with
the users and passwords they have there.

A new driver is a module in `src/drivers`: how to connect, what its errors
mean, and its operations, written once for both APIs.
