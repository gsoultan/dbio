#!/usr/bin/env python3
"""Runs every driver in turn, for several rounds, and prints Markdown tables.

    run.py [--rounds 5] [--save results.json] [database ...]

Each cell is the median over the rounds. One process per driver and round;
the drivers take turns within a round, in an order that rotates, so a slow
minute on the machine does not land on one driver. BENCH_MS sets how long
each workload is timed (1000).
"""
import argparse, json, os, statistics, subprocess, sys

DRIVERS = {
    "postgres": ["dbio", "postgres", "dbio-kinetio", "tokio-postgres", "sqlx"],
    "mysql": ["dbio", "mysql", "dbio-kinetio", "mysql_async", "sqlx"],
    "redis": ["dbio", "redis", "dbio-kinetio", "redis-async", "fred"],
    "mssql": ["dbio", "dbio-kinetio", "tiberius"],
    "mongo": ["dbio", "dbio-kinetio", "mongodb"],
    "scylla": ["dbio", "dbio-kinetio", "scylla"],
    "clickhouse": ["dbio", "dbio-kinetio", "clickhouse"],
}


def binary():
    here = os.path.dirname(os.path.abspath(__file__))
    subprocess.run(["cargo", "build", "--release", "--locked", "--quiet"], cwd=here, check=True)
    target = os.environ.get("CARGO_TARGET_DIR", os.path.join(here, "target"))
    return os.path.join(target, "release", "dbio-compare")


def us(ns):
    if ns is None:
        return ""
    return f"{ns / 1e6:.2f} ms" if ns >= 1e6 else f"{ns / 1e3:.1f} µs"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("databases", nargs="*", metavar="database", help=", ".join(DRIVERS))
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--save", help="write every sample to this JSON file")
    args = ap.parse_args()
    exe = binary()
    saved = {}
    for db in args.databases or DRIVERS:
        drivers = DRIVERS[db]
        samples = {}  # workload -> driver -> [(wall, cpu, allocs)]
        for r in range(args.rounds):
            k = r % len(drivers)
            for d in drivers[k:] + drivers[:k]:
                print(f"{db} round {r + 1}: {d}", file=sys.stderr, flush=True)
                out = subprocess.run([exe, db, d], check=True, capture_output=True, text=True, timeout=300).stdout
                for line in out.splitlines():
                    name, wall, cpu, allocs = line.split("\t")
                    samples.setdefault(name, {}).setdefault(d, []).append((float(wall), float(cpu), float(allocs)))
        saved[db] = samples
        print(f"\n## {db}\n")
        for i, what in enumerate(["wall", "client CPU", "allocations"]):
            print(f"| {what} | " + " | ".join(drivers) + " |")
            print("| :--- |" + " ---: |" * len(drivers))
            for name, by in samples.items():
                cells = [statistics.median(s[i] for s in by[d]) if d in by else None for d in drivers]
                show = us if i < 2 else (lambda v: "" if v is None else f"{v:.0f}" if v >= 10 or v == int(v) else f"{v:.2f}")
                print(f"| {name} | " + " | ".join(map(show, cells)) + " |")
            print()
        sys.stdout.flush()
    if args.save:
        with open(args.save, "w") as f:
            json.dump(saved, f)


if __name__ == "__main__":
    main()
