#!/usr/bin/env python3
"""Publishes the workspace's crates to crates.io, dependencies first.

    ci/publish.py v0.1.0            publish (needs CARGO_REGISTRY_TOKEN)
    ci/publish.py v0.1.0 --plan     print the order and what is already there

The version given must be the one in Cargo.toml. A crate whose version is
already on crates.io is skipped, so a run that stopped part way can be run
again. crates.io lets an account publish five new crates at once and then
one every ten minutes, so when it answers 429 this waits and tries again.
"""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

WAIT = 610  # seconds: crates.io's ten minutes for a new crate, and a little
TRIES = 4  # attempts for one crate before giving up


def workspace():
    """The crates to publish, as (name, version), dependencies first."""
    out = subprocess.run(
        ["cargo", "metadata", "--format-version=1", "--no-deps", "--locked"],
        check=True, stdout=subprocess.PIPE, text=True,
    ).stdout
    # `publish = false` reads as an empty list of registries.
    crates = {p["name"]: p for p in json.loads(out)["packages"] if p["publish"] != []}
    order = []

    def visit(name, above=()):
        if name in above:
            sys.exit(f"dependency cycle: {' -> '.join((*above, name))}")
        if name in order:
            return
        for dep in crates[name]["dependencies"]:
            if dep["name"] in crates and dep["kind"] != "dev":
                visit(dep["name"], (*above, name))
        order.append(name)

    for name in sorted(crates):
        visit(name)
    return [(n, crates[n]["version"]) for n in order]


def published(name, version):
    """Whether crates.io's index has this version."""
    # Index paths for names of four letters or more, as all of these are.
    url = f"https://index.crates.io/{name[:2]}/{name[2:4]}/{name}"
    for attempt in range(1, 4):
        try:
            with urllib.request.urlopen(url, timeout=30) as reply:
                lines = reply.read().decode().splitlines()
            return any(json.loads(line)["vers"] == version for line in lines)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            error = e
        except OSError as e:
            error = e
        time.sleep(5 * attempt)
    sys.exit(f"cannot read {url}: {error}")


def publish(name):
    for attempt in range(1, TRIES + 1):
        run = subprocess.run(
            ["cargo", "publish", "--locked", "-p", name],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        print(run.stdout, flush=True)
        if run.returncode == 0:
            return
        if "429" not in run.stdout and "Too Many Requests" not in run.stdout:
            sys.exit(f"{name}: cargo publish failed")
        if attempt < TRIES:
            print(f"{name}: rate limited, trying again in {WAIT} s", flush=True)
            time.sleep(WAIT)
    sys.exit(f"{name}: still rate limited after {TRIES} tries; run this again later")


def main():
    args = [a for a in sys.argv[1:] if a != "--plan"]
    if len(args) != 1:
        sys.exit(__doc__)
    wanted = args[0].removeprefix("v")
    crates = workspace()
    wrong = [f"{n} {v}" for n, v in crates if v != wanted]
    if wrong:
        sys.exit(f"Cargo.toml does not say {wanted}: {', '.join(wrong)}")
    for name, version in crates:
        there = published(name, version)
        print(f"{name} {version}: {'already published' if there else 'to publish'}", flush=True)
        if not there and "--plan" not in sys.argv:
            publish(name)


main()
