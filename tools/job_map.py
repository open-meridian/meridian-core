#!/usr/bin/env python3
"""The job map: which of CI's jobs, and which crates' unit tests, a pull
request's changed crates select, generated from the workspace graph by the
parser the fast gate uses (tools/pre_push.py; v31b item 7).

A changed path under crates/<dir>/ is that crate's. The crates depending on
it through what they link (normal and build edges, not dev), directly or not,
are reached, and the binary crates among them name the binaries the change
builds again. A job runs where it declares one of those binaries: its
`binaries`, beside the job in tools/ci_tier.py, the only hand-kept part. A
path under crates/ that is in no crate of the workspace selects everything.
Paths outside crates/ keep ci_tier.py's hand rules, which only add.

The unit tests are the fast gate's for the same paths: the Makefile's
PRE_PUSH_MAP, read by pre_push.py, gives the crates changed (`crate`,
`workspace`), and those and every crate depending on them, dev edges
included, are tested; of them, those with a library whose tests are built.

    job_map.py --self-test

Standard library only, as the gate's other tools.
"""
from __future__ import annotations

import pathlib
import re
import sys
import tempfile

import pre_push

ROOT = pathlib.Path(__file__).resolve().parent.parent
LINKED = ("dependencies", "build-dependencies")


def manifests(root: pathlib.Path) -> dict[str, dict]:
    """Each workspace crate's manifest, by its directory under crates/."""
    members = pre_push.parse_toml(root / "Cargo.toml").get("workspace", {}).get("members", [])
    return {pathlib.PurePosixPath(m).name: pre_push.parse_toml(root / m / "Cargo.toml") for m in members}


def binaries(root: pathlib.Path) -> dict[str, list[str]]:
    """Each crate that builds a binary: its package, and its binaries' names."""
    found = {}
    for directory, manifest in manifests(root).items():
        names = [b["name"] for b in manifest.get("bin", []) if isinstance(b, dict) and "name" in b]
        if not names and (root / "crates" / directory / "src" / "main.rs").is_file():
            names = [manifest["package"]["name"]]
        if names:
            found[manifest["package"]["name"]] = names
    return found


def unit_tested(root: pathlib.Path) -> set[str]:
    """The crates with a library whose unit tests are built."""
    out = set()
    for directory, manifest in manifests(root).items():
        lib = manifest.get("lib", {})
        path = root / "crates" / directory / (lib.get("path") or "src/lib.rs")
        if path.is_file() and lib.get("test", True) is not False:
            out.add(manifest["package"]["name"])
    return out


def reached(root: pathlib.Path, paths: list[str]) -> set[str] | None:
    """The binaries the changed crates are linked into, by name; None where a
    path under crates/ is in no crate of the workspace (everything runs)."""
    by_dir, _ = pre_push.workspace(root)
    _, linked = pre_push.workspace(root, LINKED)
    touched = set()
    for path in paths:
        parts = path.split("/")
        if parts[0] != "crates" or len(parts) < 3:
            continue
        if parts[1] not in by_dir:
            return None
        touched.add(by_dir[parts[1]])
    bins = binaries(root)
    return {name for crate in pre_push.dependents(linked, touched) for name in bins.get(crate, [])}


def chosen(jobs: list[tuple[str, str, list[str]]], names: set[str]) -> dict[str, list[str]]:
    """The jobs, by kind, that declare one of the binaries named."""
    out: dict[str, list[str]] = {}
    for kind, job, declared in jobs:
        if names & set(declared):
            out.setdefault(kind, []).append(job)
    return out


def pre_push_map(makefile: pathlib.Path) -> str:
    """The Makefile's PRE_PUSH_MAP, its entries one string."""
    found = re.search(r"^PRE_PUSH_MAP := \\\n((?:\t[^\n]*\\\n)*\t[^\n]*)$", makefile.read_text(encoding="utf-8"), re.M)
    return " ".join(line.strip().rstrip("\\").strip() for line in found.group(1).splitlines()) if found else ""


def unit_tests(root: pathlib.Path, paths: list[str] | None) -> list[str]:
    """The crates whose unit tests a pull request changing paths runs (None:
    every crate's), those with a library whose tests are built."""
    rules = pre_push.parse_map(pre_push_map(root / "Makefile"))
    _, tested, _, _ = pre_push.plan(root, rules, [], [], paths)
    return sorted(set(tested) & unit_tested(root))


def check(root: pathlib.Path, jobs: list[tuple[str, str, list[str] | None]]) -> list[str]:
    """A job with no declaration, a declared name that is no binary of the
    workspace, and a crate no job covers: one some binary links, where no job
    declares any binary it is linked into. A crate no binary links is the unit
    tests' alone, which test every crate."""
    missed = []
    bins = binaries(root)
    every = {name for names in bins.values() for name in names}
    declared = set()
    for kind, job, names in jobs:
        if names is None:
            missed.append(f"{kind} {job} declares no binaries")
            continue
        declared |= set(names)
        for name in sorted(set(names) - every):
            missed.append(f"{kind} {job} declares {name}, which is no binary crate's binary")
    by_dir, _ = pre_push.workspace(root)
    for directory, crate in sorted(by_dir.items()):
        names = reached(root, [f"crates/{directory}/Cargo.toml"])
        if names and not names & declared:
            missed.append(f"crate {crate} maps to no job: no job declares {', '.join(sorted(names))}")
    return missed


def self_test() -> int:
    problems = []
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/bus", "crates/store", "crates/store-bin", '
                                         '"crates/web-bin", "crates/fixtures", "crates/sim"]\n')
        crates = {
            "bus": ("meridian-bus", "", True),
            "store": ("meridian-store", "[dependencies]\nmeridian-bus = { path = \"../bus\" }\n", True),
            "store-bin": ("meridian-store-bin", "[[bin]]\nname = \"meridian-store\"\npath = \"src/main.rs\"\n"
                          "[dependencies]\nmeridian-store = { path = \"../store\" }\n", False),
            "web-bin": ("meridian-web-bin", "[lib]\ntest = false\n[dependencies]\nmeridian-bus = { path = \"../bus\" }\n"
                        "[dev-dependencies]\nmeridian-fixtures = { path = \"../fixtures\" }\n", True),
            "fixtures": ("meridian-fixtures", "", True),
            "sim": ("meridian-sim", "", True),
        }
        for d, (name, body, lib) in crates.items():
            (root / "crates" / d / "src").mkdir(parents=True)
            (root / "crates" / d / "Cargo.toml").write_text(f'[package]\nname = "{name}"\n{body}')
            (root / "crates" / d / "src" / ("lib.rs" if lib else "main.rs")).write_text("")
        (root / "crates" / "web-bin" / "src" / "main.rs").write_text("")
        (root / "Makefile").write_text("PRE_PUSH_MAP := \\\n\tcrates/*=crate \\\n\tCargo.lock=workspace\nX := 1\n")
        jobs = [("harness", "orders", ["meridian-store"]), ("clusters", "base", ["meridian-store", "meridian-web-bin"]),
                ("clusters", "k3s", [])]
        for paths, want in [
            (["crates/store/src/lib.rs"], {"harness": ["orders"], "clusters": ["base"]}),
            (["crates/bus/src/lib.rs"], {"harness": ["orders"], "clusters": ["base"]}),
            (["crates/web-bin/src/main.rs"], {"clusters": ["base"]}),
            # A dev edge builds no binary, and a crate no binary links selects none.
            (["crates/fixtures/src/lib.rs"], {}),
            (["crates/sim/src/lib.rs"], {}),
            (["README.md", "e2e/x.py"], {}),
        ]:
            got = chosen(jobs, reached(root, paths))
            if got != want:
                problems.append(f"{paths}: chose {got}, want {want}")
        if reached(root, ["crates/gone/src/lib.rs"]) is not None:
            problems.append("a path under crates/ in no crate does not select everything")
        for paths, want in [
            (["crates/bus/src/lib.rs"], ["meridian-bus", "meridian-store"]),
            (["crates/fixtures/src/lib.rs"], ["meridian-fixtures"]),
            (["crates/store-bin/src/main.rs"], []),
            (["README.md"], []),
            (["Cargo.lock"], ["meridian-bus", "meridian-fixtures", "meridian-sim", "meridian-store"]),
            (None, ["meridian-bus", "meridian-fixtures", "meridian-sim", "meridian-store"]),
        ]:
            got = unit_tests(root, paths)
            if got != want:
                problems.append(f"unit tests of {paths}: {got}, want {want}")
        if check(root, jobs):
            problems.append(f"the fixture's own jobs fail the check: {check(root, jobs)}")
        for planted, said in [
            (jobs + [("harness", "tickets", None)], "harness tickets declares no binaries"),
            (jobs + [("harness", "lake", ["meridian-lake"])], "declares meridian-lake, which is no binary"),
            ([("harness", "orders", ["meridian-store"])], "crate meridian-web-bin maps to no job"),
        ]:
            if not any(said in line for line in check(root, planted)):
                problems.append(f"planted case not refused: {said}")
    for p in problems:
        print(f"job_map.py self-test FAILED: {p}", file=sys.stderr)
    if not problems:
        print("job_map.py self-test OK")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else 2)
