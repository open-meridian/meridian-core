#!/usr/bin/env python3
"""One clock for the deployment, injected. decisions/024: time is the deployment's.

meridian-core once had five `Clock` traits, one per component, and the bus and
the sidecar read the wall clock directly. Times in one journal came from as
many sources as there were components, and a component that reads the wall
clock cannot be replayed. Nobody argues for a sixth; somebody writes
`SystemTime::now()` because it is the shortest way to a number, and nothing
objects. This objects.

The rules, for code that ships (tests are free to read the wall clock, and
usually have to, to name a scratch database):

  * `SystemTime::now` appears only in crates/clock, inside `SystemClock`.
  * `trait Clock` is defined only in crates/clock.
  * `SystemClock` is named only in crates/clock and in the member crate, whose
    `clock()` every binary's process takes its clock from: the composition
    root that chooses the clock and hands it to every component. A component
    that constructs one has stopped taking the clock it is given.
  * A process that hands the change log the deployment it writes in
    (`meridian_changes::set_origin`) hands it the clock too
    (`meridian_changes::set_clock`): the log dates each change and takeover
    by it, and by 0 where none was handed over (decisions/031, honest about
    time; review A1 F1: the book's and the lake's processes never did).

Test code is a file named tests.rs, anything under a tests/, examples/ or
benches/ directory, and a `#[cfg(test)] mod name { ... }` block.

S12 (CLAUDE.md, "Code structure"): every other read of time in shipped code
outside crates/clock is a site, counted per file against
tools/clock-baseline.tsv: a file not listed may have none, and no file's count
rises. A site is a path, called or passed, to `Instant::now` (std's or
tokio's), tokio's timers (`sleep`, `sleep_until`, `interval`, `interval_at`,
`timeout`, `timeout_at`), `std::thread::sleep`, anything of `SystemTime::`, or
`UNIX_EPOCH`, followed through the file's `use` aliases and groups. Here test
code is also a file a `#[cfg(test)] mod name;` declares, and what that file
declares (tools/structure/rust.py).

Usage:  python3 tools/check_one_clock.py [--repo-root .] [--self-test | --write]
        --write lowers the baseline to today's counts; it never raises or adds a row
Exit:   0 one clock, 1 a second source of time
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys
import tempfile

from structure.rust import is_test_file, shipped, shipped_files, sites

CLOCK_CRATE = "crates/clock"
COMPOSITION_ROOT = "crates/member"
BASELINE = "tools/clock-baseline.tsv"
SITES = (
    "std::time::Instant::now", "tokio::time::Instant::now",
    "tokio::time::sleep", "tokio::time::sleep_until", "tokio::time::interval",
    "tokio::time::interval_at", "tokio::time::timeout", "tokio::time::timeout_at",
    "std::thread::sleep", "std::time::SystemTime::", "std::time::UNIX_EPOCH",
)

WALL_CLOCK = re.compile(r"\bSystemTime::now\b")
TRAIT = re.compile(r"\btrait\s+Clock\b")
SYSTEM_CLOCK = re.compile(r"\bSystemClock\b")
ORIGIN = re.compile(r"\bmeridian_changes::set_origin\s*\(")
CHANGE_CLOCK = re.compile(r"\bmeridian_changes::set_clock\s*\(")


def findings(relative: pathlib.PurePosixPath, text: str) -> list[str]:
    path = relative.as_posix()
    if is_test_file(relative) or path.startswith(CLOCK_CRATE + "/"):
        return []
    found = []
    code = shipped(text)
    for number, line in enumerate(code.splitlines(), 1):
        where = f"{path}:{number}"
        if WALL_CLOCK.search(line):
            found.append(f"{where}: reads the wall clock; take the deployment's `Clock` instead")
        if TRAIT.search(line):
            found.append(f"{where}: defines a `Clock` of its own; use meridian_clock::Clock")
        if SYSTEM_CLOCK.search(line) and not path.startswith(COMPOSITION_ROOT + "/"):
            found.append(
                f"{where}: constructs the wall clock; a component takes the clock it is given, "
                "and only the member crate chooses one"
            )
    return found


def scan(root: pathlib.Path) -> tuple[int, list[str]]:
    files = sorted(root.glob("crates/*/**/*.rs"))
    found: list[str] = []
    for file in files:
        relative = pathlib.PurePosixPath(file.relative_to(root).as_posix())
        found.extend(findings(relative, file.read_text(encoding="utf-8")))
    return len(files), found


def unclocked(root: pathlib.Path) -> list[str]:
    """Each crate whose shipped code hands the change log its origin and
    never its clock."""
    found = []
    for crate in sorted(d for d in (root / "crates").iterdir() if d.is_dir()):
        code = shipped_files(root, [crate.relative_to(root).as_posix()])
        origins = [f"{path}:{text[:m.start()].count(chr(10)) + 1}"
                   for path, text in code.items() for m in ORIGIN.finditer(text)]
        if origins and not any(CHANGE_CLOCK.search(text) for text in code.values()):
            found.extend(f"{where}: hands the change log its origin and never its clock; "
                         "`meridian_changes::set_clock(clock())` beside it, or every change and "
                         "takeover it records is dated 0" for where in origins)
    return found


def counts(root: pathlib.Path) -> dict[str, int]:
    """Each shipped file's time sites outside the clock crate, where it has any."""
    crates = [d.relative_to(root).as_posix() for d in sorted((root / "crates").iterdir())
              if d.is_dir() and d.relative_to(root).as_posix() != CLOCK_CRATE]
    found = {path: len(sites(code, SITES)) for path, code in shipped_files(root, crates).items()}
    return {path: n for path, n in found.items() if n}


def read_baseline(root: pathlib.Path) -> dict[str, int]:
    held = {}
    for line in (root / BASELINE).read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.startswith("#"):
            path, n = line.split("\t")
            held[path] = int(n)
    return held


HEADER = ("# S12: each file's count of time sites outside crates/clock (tools/check_one_clock.py).\n"
          "# Lowered as each moves; never raised, and a file not listed has none (CLAUDE.md, "
          "\"Code structure\").\n")


def check_counts(root: pathlib.Path) -> list[str]:
    held = read_baseline(root)
    failures = []
    found = counts(root)
    for path, n in sorted(found.items()):
        if n > held.get(path, 0):
            failures.append(f"S12: {path} has {n} time sites, above its {held.get(path, 0)} in {BASELINE}: "
                            "time comes from the deployment's Clock")
    for path, n in sorted(held.items()):
        if found.get(path, 0) < n:
            failures.append(f"S12: {path} has {found.get(path, 0)} time sites, below its {n}: lower "
                            f"{BASELINE} (`python3 tools/check_one_clock.py --write`) with a "
                            "`Baseline-Change:` trailer")
    return failures


def write(root: pathlib.Path) -> None:
    """The baseline lowered to today's counts; never a row raised or added.
    With no baseline yet, today's counts are it."""
    held = read_baseline(root) if (root / BASELINE).exists() else None
    found = counts(root)
    rows = found if held is None else {p: min(n, held[p]) for p, n in found.items() if p in held}
    (root / BASELINE).write_text(HEADER + "".join(f"{p}\t{n}\n" for p, n in sorted(rows.items())),
                                 encoding="utf-8")


def self_test_counts() -> None:
    timers = ("use tokio::time::{self, sleep as nap, Instant as At};\nuse std::thread;\n"
              "async fn f() { At::now(); nap(d).await; time::timeout(d, g()).await; thread::sleep(d);\n"
              "    let _ = std::time::SystemTime::UNIX_EPOCH; tokio::time::interval(d); }\n")
    assert len(sites(timers, SITES)) == 6, "an aliased, grouped or qualified time site was missed"
    assert not sites("fn sleep(d: u64) {}\nfn g() { sleep(1); x.sleep(); Instant(); }\n", SITES), (
        "a name that is not time's was counted")
    assert not sites(shipped("// Instant::now()\n#[cfg(test)]\nmod tests { fn t() { Instant::now(); } }\n"),
                     SITES), "a comment or an inline test module was counted"
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)

        def put(path: str, text: str) -> None:
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text, encoding="utf-8")

        put("crates/clock/src/lib.rs", "fn now() { std::time::Instant::now(); }\n")
        put("crates/a/src/lib.rs", "use std::time::Instant;\nfn f() { Instant::now(); }\n"
            "#[cfg(test)]\nmod a_tests;\n")
        put("crates/a/src/a_tests.rs", "#[path = \"more.rs\"]\nmod more;\nfn t() { Instant::now(); }\n")
        put("crates/a/src/more.rs", "fn t() { Instant::now(); }\n")
        put(BASELINE, "crates/a/src/lib.rs\t1\n")
        assert check_counts(root) == [], "the counts at their baseline failed (the clock crate, or a test module)"
        put("crates/b/src/lib.rs", "fn f() { std::time::Instant::now(); }\n")
        assert any("crates/b/src/lib.rs has 1" in f for f in check_counts(root)), (
            "an Instant::now in a file not listed passed")
        put("crates/b/src/lib.rs", "")
        put("crates/a/src/lib.rs", "use std::time::Instant;\nfn f() { Instant::now(); Instant::now(); }\n")
        assert any("above its 1" in f for f in check_counts(root)), "a listed file's count above its row passed"
        put("crates/a/src/lib.rs", "")
        assert any("below its 1" in f for f in check_counts(root)), "a count below its row was not asked lowered"
        put("crates/a/src/lib.rs", "fn f() { Instant::now(); tokio::time::sleep(d); }\n")
        put("crates/b/src/lib.rs", "fn f() { Instant::now(); }\n")
        write(root)
        assert read_baseline(root) == {"crates/a/src/lib.rs": 1}, "--write raised or added a row"

        origin = "fn main() {\n    meridian_changes::set_origin(&id);\n}\n"
        put("crates/c-bin/src/main.rs", origin)
        assert unclocked(root) == [
            "crates/c-bin/src/main.rs:2: hands the change log its origin and never its clock; "
            "`meridian_changes::set_clock(clock())` beside it, or every change and takeover it "
            "records is dated 0"], "a process handing over its origin and no clock passed"
        put("crates/c-bin/src/main.rs", origin + "#[cfg(test)]\nmod tests { fn t() { meridian_changes::set_clock(c); } }\n")
        assert unclocked(root), "a clock handed over only in a test module passed"
        put("crates/c-bin/src/main.rs", origin + "// meridian_changes::set_clock(clock());\n")
        assert unclocked(root), "a clock handed over only in a comment passed"
        put("crates/c-bin/src/main.rs", origin)
        put("crates/c-bin/src/wire.rs", "pub fn wire() { meridian_changes::set_clock(clock()); }\n")
        assert unclocked(root) == [], "a clock handed over in another file of the process was refused"


def self_test() -> None:
    self_test_counts()
    p = pathlib.PurePosixPath
    reads = "fn now() -> i64 { std::time::SystemTime::now(); 0 }\n"
    assert findings(p("crates/street/src/service.rs"), reads), "a component's wall-clock read passed"
    assert findings(p("crates/member/src/lib.rs"), reads), "the composition root's own wall-clock read passed"
    assert not findings(p("crates/clock/src/lib.rs"), reads), "the clock itself was refused"
    assert not findings(p("crates/street/tests/postgres.rs"), reads), "a test file was refused"
    assert not findings(p("crates/street/src/x/tests.rs"), reads), "a tests.rs was refused"

    inline = "fn a() {}\n#[cfg(test)]\nmod tests {\n    fn b() { let _ = SystemClock; SystemTime::now(); }\n}\n"
    assert not findings(p("crates/street/src/service.rs"), inline), "an inline test module was refused"
    after = inline + "fn c() { SystemTime::now(); }\n"
    assert findings(p("crates/street/src/service.rs"), after), "code after a test module passed"

    constructs = "fn wire() -> Arc<dyn Clock> { Arc::new(SystemClock) }\n"
    assert findings(p("crates/sidecar/src/service.rs"), constructs), "a component chose its clock"
    assert not findings(p("crates/member/src/lib.rs"), constructs), "the composition root was refused"

    second = "pub trait Clock: Send + Sync { fn now_ns(&self) -> i64; }\n"
    assert findings(p("crates/street/src/service.rs"), second), "a second Clock trait passed"
    assert not findings(p("crates/street/src/service.rs"), "// SystemTime::now is not read here\n"), (
        "a comment was refused"
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", default=".", type=pathlib.Path)
    parser.add_argument("--write", action="store_true", help=f"lower {BASELINE} to today's counts")
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="prove the gate fails on a second clock before trusting it to pass",
    )
    args = parser.parse_args()

    if args.self_test:
        self_test()
        print("check-one-clock self-test OK: a second source of time, or a new time site, would be caught")
        return 0

    root = args.repo_root.resolve()
    if not (root / CLOCK_CRATE / "src" / "lib.rs").exists():
        sys.exit(f"check-one-clock FAILED: no {CLOCK_CRATE}; has the layout moved?")

    if args.write:
        write(root)
        print(f"check-one-clock: {BASELINE} written")
        return 0

    scanned, found = scan(root)
    found += unclocked(root)
    found += check_counts(root)
    if found:
        print("check-one-clock FAILED: time read from somewhere other than the deployment's clock", file=sys.stderr)
        for line in found:
            print(f"  {line}", file=sys.stderr)
        return 1

    held = read_baseline(root)
    print(f"check-one-clock OK: {scanned} source files, one clock, chosen by the member crate; "
          f"{sum(held.values())} time sites in {len(held)} files, none new")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
