#!/usr/bin/env python3
"""Checks what each feature of the dbio crate brings in.

    ci/features.py            look at the dependency trees, and build each driver alone
    ci/features.py --trees    only look at the dependency trees

A driver's feature must compile that driver and no other, and the runtime
only with the kinetio feature. The default is PostgreSQL on both APIs.
Every driver crate in the workspace must have a feature.
"""
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

NOT_DRIVERS = {"dbio", "dbio-core", "dbio-bench", "dbio-bench-harness", "dbio-stress"}
# A driver built on another one.
NEEDS = {"cockroach": {"postgres"}}
# Drivers that have TLS without the tls feature: the login needs it.
ALWAYS_TLS = {"mssql"}


def output(*command):
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout


def tree(*flags):
    """The crates that `dbio` compiles with these flags."""
    out = output("cargo", "tree", "--locked", "-p", "dbio", "-e", "normal", "--prefix", "none", *flags)
    return {line.split()[0] for line in out.splitlines() if line.strip()}


def lint(drivers, more, lane):
    """Runs clippy on dbio with each driver alone; returns what failed."""
    failed = []
    for driver in drivers:
        done = subprocess.run(
            ["cargo", "clippy", "--locked", "-p", "dbio", "--all-targets", "--no-default-features",
             "--features", driver + more, "--target-dir", f"target/features-{lane}", "--", "-D", "warnings"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        print(f"dbio with {driver}{more}: {'failed' if done.returncode else 'ok'}", flush=True)
        if done.returncode:
            failed.append(f"dbio with {driver}{more}:\n{done.stdout}")
    return failed


def main():
    packages = json.loads(output("cargo", "metadata", "--format-version=1", "--no-deps", "--locked"))["packages"]
    drivers = sorted(p["name"].removeprefix("dbio-") for p in packages if p["name"] not in NOT_DRIVERS)
    features = next(p for p in packages if p["name"] == "dbio")["features"]
    wrong = []

    def expect(what, crates, enabled, kinetio, tls):
        got = {d for d in drivers if f"dbio-{d}" in crates}
        if got != enabled:
            wrong.append(f"{what}: compiles the drivers {sorted(got)}, not {sorted(enabled)}")
        for crate, wanted in (("kinetio", kinetio), ("rustls", tls)):
            if (crate in crates) != wanted:
                wrong.append(f"{what}: {crate} is {'missing' if wanted else 'compiled'}")

    expect("default", tree(), {"postgres"}, True, False)
    expect("no features", tree("--no-default-features"), set(), False, False)
    for driver in drivers:
        if driver not in features:
            wrong.append(f"dbio has no feature for dbio-{driver}")
            continue
        enabled = {driver} | NEEDS.get(driver, set())
        always = driver in ALWAYS_TLS
        alone = ("--no-default-features", "--features")
        expect(driver, tree(*alone, driver), enabled, False, always)
        expect(f"{driver},kinetio", tree(*alone, f"{driver},kinetio"), enabled, True, always)
        expect(f"{driver},tls", tree(*alone, f"{driver},tls"), enabled, False, True)
    if wrong:
        sys.exit("\n".join(wrong))
    print(f"{len(drivers)} drivers: each feature brings in its own driver only")

    if "--trees" in sys.argv[1:]:
        return
    # The blocking API alone, and both APIs with TLS: side by side, each in a
    # target directory of its own, since cargo locks the one it builds in.
    with ThreadPoolExecutor() as pool:
        lanes = [pool.submit(lint, drivers, "", "blocking"), pool.submit(lint, drivers, ",kinetio,tls", "async")]
        failed = [line for lane in lanes for line in lane.result()]
    if failed:
        sys.exit("\n".join(failed))
    print("each builds alone, without warnings")


if __name__ == "__main__":
    main()
