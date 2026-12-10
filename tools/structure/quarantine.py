"""S7's quarantine: a test held out of the runs has a record and an owner.
Detected, not declared: a Rust `#[ignore]`, a per-test retry override in
.config/nextest.toml, a pytest `skip` or `xfail`. Each is one of two kinds:

- run elsewhere: its reason names `make <target>`, the target is in
  ignored_run_by, and that target's recipe, or a recipe of one it depends
  on, runs ignored tests (`--ignored`, `--include-ignored`) selecting this
  one: by its exact name, a filter it matches, or its whole binary. A
  variable the test reads is no proof: only the runner is;
- quarantined: a row of the quarantine file names it, with its owner (the
  component that must fix it, a directory under crates/) and its end (a
  version, as S4's markers; due at the roadmap version or before, it
  fails; where the reason carries INTERIM(vNN), it is that version).

A row whose test is gone, or no longer held out, fails, as does an
ignored_run_by target whose recipe runs no ignored test. A listed target
the gate (`make ci-local`) never reaches is run by hand, by nobody obliged
to: each of its runs names every test it runs exactly (`--exact` and the
test's whole name), never a filter or a whole binary, so no flaky test
slides under it."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

from .common import MARKER, OWN_FILES, matches, text_of, tracked, version_key

COLUMNS = ["test", "since", "owner", "reason", "ends"]
IGNORE = re.compile(r'^\s*#\[(?:ignore(?:\s*=\s*"((?:[^"\\]|\\.)*)")?|cfg_attr\(.*\bignore\b.*)\]')
FN = re.compile(r"\bfn\s+([A-Za-z_]\w*)")
MOD = re.compile(r"^(\s*)(?:pub(?:\([\w:]+\))?\s+)?mod\s+([A-Za-z_]\w*)\s*\{")
PY_MARK = re.compile(r"^\s*@(?:pytest\.mark\.(?:skip|skipif|xfail)|unittest\.(?:skip|skipIf|skipUnless|expectedFailure))\b")
PY_CALL = re.compile(r"\b(?:pytest\.(?:skip|xfail)|self\.skipTest)\(")
PY_DEF = re.compile(r"^(\s*)(?:async\s+)?def\s+([A-Za-z_]\w*)")
TARGET = re.compile(r"\bmake ([A-Za-z0-9][\w.-]*[A-Za-z0-9])")
NEXTEST = ".config/nextest.toml"
GATE = "ci-local"
SUBMAKE = re.compile(r"\$\(MAKE\)(?:\s+-\S+)*\s+([A-Za-z][\w.-]*)")
# Options of cargo test and run-tests.sh that take a value, so the value is
# no test filter.
VALUED = {"-p", "--package", "--test", "--bin", "--example", "--bench", "--features", "-F", "--target",
          "--target-dir", "--manifest-path", "--profile", "-j", "--jobs", "--color", "--message-format", "-Z"}


def held_out(root: Path, files: list[str]) -> dict[str, tuple[str, str]]:
    """Each test held out of the runs, `<file>::<name>`, to (reason, place)."""
    found: dict[str, tuple[str, str]] = {}
    skip = [*OWN_FILES]
    for path in files:
        if matches(path, skip):
            continue
        if path.endswith(".rs"):
            lines = (text_of(root, path) or "").split("\n")
            for i, line in enumerate(lines):
                m = IGNORE.match(line)
                if not m:
                    continue
                name = next((f.group(1) for f in (FN.search(l) for l in lines[i + 1:i + 12]) if f), None)
                if name:
                    found[f"{path}::{name}"] = ((m.group(1) or "").replace('\\"', '"'), f"{path}:{i + 1}")
        elif path.endswith(".py"):
            lines = (text_of(root, path) or "").split("\n")
            for i, line in enumerate(lines):
                if PY_MARK.match(line):
                    name = next((d.group(2) for d in (PY_DEF.match(l) for l in lines[i + 1:i + 12]) if d), None)
                elif PY_CALL.search(line):
                    indent = len(line) - len(line.lstrip())
                    name = next((d.group(2) for d in (PY_DEF.match(l) for l in reversed(lines[:i]))
                                 if d and len(d.group(1)) < indent), None)
                else:
                    continue
                if name:
                    found[f"{path}::{name}"] = ("", f"{path}:{i + 1}")
    if NEXTEST in files:
        nextest = tomllib.loads(text_of(root, NEXTEST) or "")
        for profile, settings in nextest.get("profile", {}).items():
            for override in settings.get("overrides", []):
                if "retries" in override:
                    found[f"{NEXTEST}::{override.get('filter', '')}"] = ("", f"{NEXTEST} [profile.{profile}]")
    return found


def where_tested(root: Path, path: str) -> tuple[str, str, str, list[str]] | None:
    """A Rust test file's package, binary kind (lib, bin or test), binary
    name and module path, or None where it is no crate's."""
    m = re.match(r"(crates/[^/]+)/(src|tests)/(.+)\.rs$", path)
    if not m:
        return None
    manifest = text_of(root, f"{m.group(1)}/Cargo.toml") or ""
    package = tomllib.loads(manifest).get("package", {}).get("name", "") if manifest else ""
    parts = m.group(3).split("/")
    if m.group(2) == "tests":
        return package, "test", parts[0], [p for p in parts[1:] if p not in ("main", "mod")]
    kind = "lib" if (root / m.group(1) / "src/lib.rs").is_file() else "bin"
    return package, kind, "", [p for p in parts if p not in ("lib", "main", "mod")]


def test_path(lines: list[str], at: int, name: str, modules: list[str]) -> str:
    """The test's path as libtest names it: the file's modules, the inline
    ones it sits in (read by indentation), then its name."""
    fn_at = next((j for j in range(at, min(at + 12, len(lines))) if FN.search(lines[j])), at)
    indent = len(lines[fn_at]) - len(lines[fn_at].lstrip())
    inline = []
    for line in reversed(lines[:at]):
        m = MOD.match(line)
        if m and len(m.group(1)) < indent:
            inline.insert(0, m.group(2))
            indent = len(m.group(1))
        if indent == 0:
            break
    return "::".join([*modules, *inline, name])


def makefile_rules(text: str) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """Each target's prerequisites and its recipe's commands (continuation
    lines joined)."""
    prereqs: dict[str, list[str]] = {}
    recipes: dict[str, list[str]] = {}
    lines = text.replace("\\\n", " ").split("\n")
    current: list[str] = []
    for line in lines:
        if line.startswith("\t"):
            for target in current:
                recipes.setdefault(target, []).append(line.strip())
            continue
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = re.match(r"^([^\s:=#][^:=]*?)\s*::?(?!=)\s*(.*)$", line)
        if m and "=" not in m.group(2):
            current = m.group(1).split()
            for target in current:
                prereqs.setdefault(target, []).extend(m.group(2).split(";")[0].split())
                if ";" in m.group(2):
                    recipes.setdefault(target, []).append(m.group(2).split(";", 1)[1].strip())
        else:
            current = []
    return prereqs, recipes


def ignored_runs(prereqs: dict[str, list[str]], recipes: dict[str, list[str]], target: str) -> list[str]:
    """Each shell command, in the target's recipe or a recipe of one it
    depends on, that runs ignored tests."""
    seen, todo, found = set(), [target], []
    while todo:
        t = todo.pop()
        if t in seen:
            continue
        seen.add(t)
        for line in recipes.get(t, []):
            for command in re.split(r"\|\||&&|[;|&<>]", line):
                if re.search(r"(?:^|\s)--(?:include-)?ignored(?:\s|$)", command):
                    found.append(command)
        todo.extend(p for p in prereqs.get(t, []) if not p.startswith("$"))
    return found


def reached(prereqs: dict[str, list[str]], recipes: dict[str, list[str]], target: str) -> set[str]:
    """Every target `make <target>` runs: its prerequisites and the targets
    its recipes make, and theirs."""
    seen, todo = set(), [target]
    while todo:
        t = todo.pop()
        if t in seen:
            continue
        seen.add(t)
        todo.extend(p for p in prereqs.get(t, []) if not p.startswith("$"))
        for line in recipes.get(t, []):
            todo.extend(SUBMAKE.findall(line))
    return seen


def named_exactly(command: str) -> bool:
    """Whether a command running ignored tests names each one exactly:
    `--exact` and at least one name, no filter, no whole binary."""
    tokens = command.split()
    args = tokens[tokens.index("--"):] if "--" in tokens else tokens
    if "--exact" not in args:
        return False
    return any(not t.startswith("-") and t != "--" and args[j - 1] not in ("--skip", "--test-threads")
               for j, t in enumerate(args) if j)


def selects(command: str, package: str, kind: str, binary: str, path: str) -> bool:
    """Whether a command running ignored tests selects the test at `path`."""
    tokens = command.split()
    split = tokens.index("--") if "--" in tokens else next(
        i for i, t in enumerate(tokens) if t in ("--ignored", "--include-ignored"))
    before, args = tokens[:split], tokens[split:]
    packages, lib, tests, filters = [], False, [], []
    cargo_test = any(a == "cargo" and b == "test" for a, b in zip(before, before[1:]))
    after_test = False
    i = 0
    while i < len(before):
        t = before[i]
        if t in ("-p", "--package") and i + 1 < len(before):
            packages.append(before[i + 1])
        elif t == "--test" and i + 1 < len(before):
            tests.append(before[i + 1])
        elif t == "--lib":
            lib = True
        elif cargo_test and after_test and not t.startswith("-") and before[i - 1] not in VALUED:
            filters.append(t)
        after_test = after_test or (t == "test" and i > 0 and before[i - 1] == "cargo")
        if t in VALUED:
            i += 1
        i += 1
    if packages and package not in packages:
        return False
    if lib or tests:
        if not ((lib and kind == "lib") or (kind == "test" and binary in tests)):
            return False
    exact = "--exact" in args
    skips = [args[j + 1] for j, t in enumerate(args[:-1]) if t == "--skip"]
    filters += [t for j, t in enumerate(args) if not t.startswith("-") and (j == 0 or args[j - 1] != "--skip")]
    if any(s in path for s in skips):
        return False
    if not filters:
        return True
    return any(f == path if exact else f in path for f in filters)


def read_rows(text: str) -> tuple[list[dict[str, str]], list[str]]:
    rows, failures = [], []
    lines = [l for l in text.splitlines() if l.strip() and not l.startswith("#")]
    if not lines or lines[0].split("\t") != COLUMNS:
        return [], [f"S7: the quarantine file's first line is not its columns: {chr(9).join(COLUMNS)}"]
    for n, line in enumerate(lines[1:], 2):
        cells = line.split("\t")
        if len(cells) != len(COLUMNS):
            failures.append(f"S7: quarantine row {n} has {len(cells)} cells, not {len(COLUMNS)}: {line}")
            continue
        rows.append(dict(zip(COLUMNS, (c.strip() for c in cells))))
    return rows, failures


def check_quarantine(root: Path, cfg: dict) -> list[str]:
    files = tracked(root)
    name = cfg.get("quarantine", "tools/quarantine.tsv")
    run_by = cfg.get("ignored_run_by", [])
    rows, failures = read_rows(text_of(root, name) or "")
    prereqs, recipes = makefile_rules(text_of(root, "Makefile") or "")
    runs = {target: ignored_runs(prereqs, recipes, target) for target in run_by}
    gate = reached(prereqs, recipes, GATE)
    for target, commands in runs.items():
        if not commands:
            failures.append(f"S7: ignored_run_by names make {target}, whose recipe runs no ignored test")
        if target in gate:
            continue
        for command in commands:
            if not named_exactly(command):
                failures.append(f"S7: make {target} is run by hand, never by make {GATE}, and runs ignored tests "
                                f"by a filter or a whole binary: `{command.strip()}`; name each test exactly "
                                "(`--exact` and its whole name)")
    held = held_out(root, files)
    quarantined = {}
    for test, (reason, place) in held.items():
        named = [t for t in TARGET.findall(reason)]
        for target in named:
            if target not in run_by:
                failures.append(f"S7: {place}: `{test}` names make {target}, which is not in ignored_run_by "
                                "(tools/code-structure.toml); a run elsewhere is a listed target's")
        file, fn = test.split("::", 1)
        where = where_tested(root, file) if file.endswith(".rs") else None
        if where and any(t in run_by for t in named):
            lines = (text_of(root, file) or "").split("\n")
            at = int(place.rsplit(":", 1)[1]) - 1
            path = test_path(lines, at, fn, where[3])
            if any(selects(c, *where[:3], path) for t in named if t in runs for c in runs[t]):
                continue
            failures.append(f"S7: {place}: `{test}` names make {', '.join(named)}, whose recipe runs no "
                            f"ignored test selecting {path}")
        quarantined[test] = (reason, place)
    version = cfg.get("roadmap_version", "")
    seen = set()
    for row in rows:
        test = row["test"]
        if test in seen:
            failures.append(f"S7: {name}: `{test}` has two rows")
        seen.add(test)
        if test not in quarantined:
            failures.append(f"S7: {name}: `{test}` is not held out of the runs (gone, or run by a listed "
                            "target): drop its row")
            continue
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", row["since"]):
            failures.append(f"S7: {name}: `{test}`'s since is not a date (YYYY-MM-DD)")
        if not row["owner"]:
            failures.append(f"S7: {name}: `{test}` has no owner")
        elif not (root / "crates" / row["owner"]).is_dir():
            failures.append(f"S7: {name}: `{test}`'s owner {row['owner']} is no component (a crate's directory)")
        if not row["reason"]:
            failures.append(f"S7: {name}: `{test}` gives no reason")
        try:
            version_key(row["ends"])
        except ValueError:
            failures.append(f"S7: {name}: `{test}` has no end: ends is a version (v32), from the ruling "
                            "that placed its fix")
            continue
        marker = MARKER.search(quarantined[test][0])
        if marker and marker.group(1) != row["ends"]:
            failures.append(f"S7: {name}: `{test}` ends {row['ends']}, but its reason's marker is "
                            f"INTERIM({marker.group(1)})")
        if version and version_key(row["ends"]) <= version_key(version):
            failures.append(f"S7: {name}: `{test}` was to end at {row['ends']}: the roadmap version is "
                            f"{version}. Fix it, or its end moves with the ruling that moves it")
    for test, (reason, place) in sorted(quarantined.items()):
        if test not in seen:
            failures.append(f"S7: {place}: `{test}` is held out of the runs"
                            f"{f' ({reason})' if reason else ''} with no row in {name}: give it a row "
                            "(owner, end), or name the listed make target that runs it")
    return failures
