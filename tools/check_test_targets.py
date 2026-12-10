#!/usr/bin/env python3
"""Every integration test is reached by something.

A `tests/` file compiles into its own binary, and cargo runs it only when a
target names it. `cargo test --lib` names none of them, which is how this
repository ran four integration test suites for a while and executed one of
them -- the two store suites through `make test-store`, `end_to_end` and
`outage` through `make demo`, and the runtime's wiring test through nothing at
all. It passed locally, it passed in CI, and it had never run.

That is the same shape as every other gate failure here: green that means
"nothing was checked". So the rule is that a `crates/*/tests/*.rs` file must be
named by a make target or by the test stage, and a new one that is named nowhere
fails rather than joining quietly.

Naming it is not the same as running it, and this gate does not claim to check
the second thing. What it removes is the case nobody notices.

A crate's tests can also be one binary of modules, `tests/<name>/main.rs`
(the member's and the conductor binary crate's, ruling 354, so each crate is
linked once rather than once a file). The binary is then named as a file's
would be, `--test <name>`, and each of its modules by the filter a target
selects it with, `<module>::`:
a module no target filters for is the same absent test one binary down.

The stores' Postgres suites are run by one script, tools/store-suites.sh, in
both places (test-store, and the fast gate's store stage), from its own list.
A crate with a `postgres` test target that the list leaves out would be
compiled by the store stage and run by neither; one the list names with no
such target would fail only when run. So the crates with a `postgres` test
target must be exactly the script's list (decisions log 2026-12-08, "one
definition").

Of those, the stores' are the ones whose crate depends on no other crate with
a suite (tools/pre_push.py's `stores`, from the workspace graph): the fast
gate's store stage runs no suite for a change reaching two or more of them.
That derived set must be the design's five stores (book, lake, street,
instrument and configuration), so a new edge between crates that changes it
fails here by name, so the change is seen and decided rather than made
quietly by a new dependency.
"""

import argparse
import pathlib
import re
import subprocess
import sys

STORE_SUITES = "tools/store-suites.sh"
STORES = {"meridian-bor", "meridian-config", "meridian-instrument", "meridian-lake", "meridian-street"}

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import pre_push  # noqa: E402  (tools/, beside this file)


def reachable(root: pathlib.Path) -> tuple[set[str], set[str], list[str]]:
    """Test names, and module filters, mentioned by the places that run tests."""
    sources = ["Makefile", "Dockerfile.rust", STORE_SUITES]
    mentioned: set[str] = set()
    filtered: set[str] = set()
    for name in sources:
        path = root / name
        if not path.is_file():
            sys.exit(f"check-test-targets FAILED: no {name} at {root}")
        text = path.read_text()
        for match in re.finditer(r"--test\s+([A-Za-z0-9_]+)", text):
            mentioned.add(match.group(1))
        for match in re.finditer(r"(?<![A-Za-z0-9_:])([A-Za-z0-9_]+)::(?![A-Za-z0-9_:])", text):
            filtered.add(match.group(1))
    return mentioned, filtered, sources


def postgres_crates(root: pathlib.Path) -> set[str]:
    """The packages with a `postgres` test target, a file or a binary of
    modules."""
    found = set()
    for path in [*root.glob("crates/*/tests/postgres.rs"), *root.glob("crates/*/tests/postgres/main.rs")]:
        crate = path.relative_to(root).parts[1]
        manifest = (root / "crates" / crate / "Cargo.toml").read_text()
        name = re.search(r'^name\s*=\s*"([^"]+)"', manifest, re.M)
        found.add(name.group(1) if name else crate)
    return found


def suites_differ(having: set[str], listed: list[str]) -> list[str]:
    """What keeps the crates with a `postgres` test target from being exactly
    the store suites' list."""
    problems = []
    unlisted = sorted(having - set(listed))
    if unlisted:
        problems.append(f"{', '.join(unlisted)} has a postgres test target that {STORE_SUITES} does not list, "
                        "so neither test-store nor the store stage runs it")
    absent = sorted(set(listed) - having)
    if absent:
        problems.append(f"{STORE_SUITES} lists {', '.join(absent)}, which has no postgres test target")
    return problems


def stores_differ(derived: set[str], design: set[str]) -> list[str]:
    """What keeps the stores taken from the graph from being the design's."""
    problems = []
    if derived - design:
        problems.append(f"{', '.join(sorted(derived - design))} depends on no other crate with a postgres suite, "
                        "so the store stage counts it as a store, and the design has no such store")
    if design - derived:
        problems.append(f"{', '.join(sorted(design - derived))} depends on another crate with a postgres suite "
                        "(or has none), so the store stage does not count it as a store")
    return problems


def modules(main: str) -> set[str]:
    """The modules a `tests/<name>/main.rs` binary's text declares."""
    return set(re.findall(r"^\s*mod\s+([A-Za-z0-9_]+)\s*;", main, re.M))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", default=".", type=pathlib.Path)
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="prove the gate fails on an unreached test before trusting it to pass",
    )
    args = parser.parse_args()
    root = args.repo_root.resolve()

    mentioned, filtered, sources = reachable(root)
    present = {p.stem for p in root.glob("crates/*/tests/*.rs")}
    binaries = sorted(root.glob("crates/*/tests/*/main.rs"))
    present |= {binary.parent.name for binary in binaries}

    if args.self_test:
        invented = "a_test_no_target_names"
        assert invented not in mentioned, "the self-test's invented name is real"
        declared = modules("//! a binary\nmod named;\nmod a_module_no_target_filters;\n")
        assert declared == {"named", "a_module_no_target_filters"}, declared
        assert "a_module_no_target_filters" not in filtered, "the invented module is filtered"
        listed = ["meridian-a", "meridian-b"]
        assert not suites_differ({"meridian-a", "meridian-b"}, listed)
        assert suites_differ({"meridian-a", "meridian-b", "meridian-new"}, listed), "an unlisted suite passed"
        assert suites_differ({"meridian-a"}, listed), "a listed crate with no suite passed"
        assert not stores_differ(set(STORES), STORES)
        assert stores_differ(STORES | {"meridian-member"}, STORES), "a sixth store passed"
        assert stores_differ(STORES - {"meridian-street"}, STORES), "a store the graph lost passed"
        print("check-test-targets self-test OK: an unreached test, a store suite the script's list "
              "leaves out or names wrongly, and stores from the graph other than the design's, would be caught")
        return 0

    if not present:
        sys.exit("check-test-targets FAILED: no integration tests found; has the layout moved?")

    unfiltered = sorted(
        f"{binary.parent.name}::{module} ({binary.relative_to(root)})"
        for binary in binaries
        for module in modules(binary.read_text()) - filtered
    )
    if unfiltered:
        joined = ", ".join(unfiltered)
        sys.exit(
            f"check-test-targets FAILED: {joined} is compiled and never run.\n"
            f"  Select it with `--test <binary> -- <module>::` in one of: {', '.join(sources)}.\n"
            "  A test no target reaches is not a slow test, it is an absent one."
        )

    orphans = sorted(present - mentioned)
    if orphans:
        joined = ", ".join(orphans)
        sys.exit(
            f"check-test-targets FAILED: {joined} is compiled and never run.\n"
            f"  Name it with --test <name> in one of: {', '.join(sources)}.\n"
            "  A test no target reaches is not a slow test, it is an absent one."
        )

    listing = subprocess.run(["bash", str(root / STORE_SUITES), "list"], capture_output=True, text=True)
    if listing.returncode != 0:
        sys.exit(f"check-test-targets FAILED: {STORE_SUITES} list: {listing.stderr.strip()}")
    listed = listing.stdout.split()
    having = postgres_crates(root)
    differ = suites_differ(having, listed)
    if differ:
        sys.exit("check-test-targets FAILED: " + "; ".join(differ) + ".")
    by_dir, deps = pre_push.workspace(root)
    derived = pre_push.stores(deps, having)
    differ = stores_differ(derived, STORES)
    if differ:
        sys.exit("check-test-targets FAILED: " + "; ".join(differ) + ".")

    print(
        f"check-test-targets OK: {len(present)} integration test(s), "
        f"each named by a target that runs it; the {len(having)} crates with a postgres "
        f"test target are {STORE_SUITES}'s list, and the {len(derived)} of them depending on no other "
        f"are the design's stores"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
