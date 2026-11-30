#!/usr/bin/env python3
"""Every internal topic core's code names is a row of the contract it vendors.

An internal row (`subject_form` `internal` in deploy/contract/topics.json) is
a component's own subject, which no plugin holds: a change log, a write handed
to a writer group, the analytics component's units. The broker grants each one
from its row and from nothing else (crates/sidecar/src/broker_tables.rs), so a
subject core's code uses that the bundle does not carry is one no credential
is granted, refused at the broker the first time it is used.

This reads core's live Rust code -- comments, `#[cfg(test)]` items and test
files left out, as meridian-design's tools/check_topics.py does -- for
literals of the form `platform.<domain>.internal.<...>`, `format!` patterns
included, and fails naming each one that matches no internal row. A literal
matches a row when it has as many segments and each pair agrees: equal, or
either a placeholder (`{partition}`) or `*`. Its domain may be a placeholder
too (`platform.{domain}.internal.raise-shard.{group}`), matching every row it
could name. A literal ending `.>` matches a row whose leading segments it
gives.

Usage:  python3 tools/check_internal_topics.py [--root .] | --self-test
Exit:   0 every internal literal is a row, 1 one is not, 2 usage
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOPICS = "deploy/contract/topics.json"
SOURCES = "crates"
SEGMENT = r"[A-Za-z0-9_{}*>:?-]+"
INTERNAL_LITERAL = re.compile(rf"platform\.[a-z0-9{{}}_-]+\.internal(?:\.{SEGMENT})+")
TEST_DIR_NAMES = {"tests"}
RS_TEST_FILE = re.compile(r"\A(?:.+_test|test_.+|tests)\.rs\Z")
# `#[cfg(test)]` and `#[cfg(all(test, ...))]`, never `#[cfg(not(test))]`.
RUST_CFG_TEST = re.compile(r"#\[\s*cfg\s*\((?P<body>[^\]]*)\)\s*\]")


def _skip_rust_string(text: str, i: int) -> int:
    """Index just past the string literal beginning at `i`, raw forms included."""
    n = len(text)
    if text[i] == "r":
        j, hashes = i + 1, 0
        while j < n and text[j] == "#":
            hashes, j = hashes + 1, j + 1
        if j < n and text[j] == '"':
            end = text.find('"' + "#" * hashes, j + 1)
            return n if end == -1 else end + 1 + hashes
        return i + 1
    j = i + 1
    while j < n:
        if text[j] == "\\":
            j += 2
            continue
        if text[j] == '"':
            return j + 1
        j += 1
    return n


def _strip_comments(text: str) -> str:
    """`//`, `///`, `//!` and nesting `/* */` blanked, strings kept."""
    out: list[str] = []
    i, n, block = 0, len(text), 0
    while i < n:
        c, nxt = text[i], text[i + 1] if i + 1 < n else ""
        if block:
            if c == "/" and nxt == "*":
                block, i = block + 1, i + 2
                out.append("  ")
            elif c == "*" and nxt == "/":
                block, i = block - 1, i + 2
                out.append("  ")
            else:
                out.append("\n" if c == "\n" else " ")
                i += 1
            continue
        if c == "/" and nxt == "*":
            block, i = 1, i + 2
            out.append("  ")
            continue
        if c == "/" and nxt == "/":
            while i < n and text[i] != "\n":
                out.append(" ")
                i += 1
            continue
        if c == '"' or (c == "r" and nxt in ('"', "#") and not (i and (text[i - 1].isalnum() or text[i - 1] == "_"))):
            end = _skip_rust_string(text, i)
            out.append(text[i:end])
            i = end
            continue
        out.append(c)
        i += 1
    return "".join(out)


def _match_brace(text: str, start: int) -> int:
    """Index just past the `}` closing the `{` at `start`."""
    depth, i, n = 0, start, len(text)
    while i < n:
        c = text[i]
        if c == '"':
            i = _skip_rust_string(text, i)
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return n


def _strip_cfg_test(text: str) -> str:
    """`#[cfg(test)]` items blanked. Expects comments already blanked."""
    searched = 0
    while True:
        target = None
        for found in RUST_CFG_TEST.finditer(text, searched):
            body = found.group("body").replace(" ", "")
            if "not(" not in body and re.search(r"\btest\b", body):
                target = found
                break
        if target is None:
            return text
        semi, brace = text.find(";", target.end()), text.find("{", target.end())
        if brace == -1 or (semi != -1 and semi < brace):
            end = semi + 1 if semi != -1 else len(text)
        else:
            end = _match_brace(text, brace)
        text = text[:target.start()] + " " * (end - target.start()) + text[end:]
        searched = target.start()


def live_code(text: str) -> str:
    return _strip_cfg_test(_strip_comments(text))


def is_test_file(path: pathlib.Path) -> bool:
    return any(part in TEST_DIR_NAMES for part in path.parts) or bool(RS_TEST_FILE.match(path.name))


def internal_rows(topics: pathlib.Path) -> list[str]:
    rows = json.loads(topics.read_text(encoding="utf-8"))["rows"]
    return [row["topic"] for row in rows if row.get("subject_form") == "internal"]


def _wild(segment: str) -> bool:
    return segment == "*" or (segment.startswith("{") and segment.endswith("}"))


def matches(literal: str, row: str) -> bool:
    said, wanted = literal.split("."), row.split(".")
    if said[-1] == ">":
        said = said[:-1]
        if len(wanted) <= len(said):
            return False
        wanted = wanted[:len(said)]
    elif len(said) != len(wanted):
        return False
    return all(a == b or _wild(a) or _wild(b) for a, b in zip(said, wanted))


def unlisted(root: pathlib.Path) -> list[str]:
    """Each internal literal in live code that is no row, with where it is."""
    rows = internal_rows(root / TOPICS)
    out = []
    for path in sorted((root / SOURCES).rglob("*.rs")):
        inside = path.relative_to(root)
        if "target" in inside.parts or is_test_file(inside):
            continue
        text = live_code(path.read_text(encoding="utf-8"))
        for found in INTERNAL_LITERAL.finditer(text):
            literal = found.group(0)
            if not any(matches(literal, row) for row in rows):
                line = text.count("\n", 0, found.start()) + 1
                out.append(f"{inside}:{line}: {literal} is no internal row of {TOPICS}")
    return out


# ── The self-test ──────────────────────────────────────────────────────────

ROWS = ["platform.lake.internal.record", "platform.lake.internal.changes.{partition}",
        "platform.book.internal.raise-shard.{group}", "platform.lake.internal.raise-shard.{group}",
        "platform.lake.internal.write-ahead.{instance}.{key}"]
CLEAN = '''\
//! platform.analytics.internal.unlisted, in prose.
pub const RECORD: &str = "platform.lake.internal.record";
/* platform.analytics.internal.unlisted
   /* nested */ still prose: platform.analytics.internal.unlisted */
fn changes(partition: u32) -> String {
    format!("platform.lake.internal.changes.{partition}")
}
fn raise(domain: &str, group: &str) -> String {
    format!("platform.{domain}.internal.raise-shard.{group}")
}
const STREAM: &str = "platform.lake.internal.write-ahead.>";
const TAIL: &str = "platform.lake.internal.changes.*";
#[cfg(test)]
mod tests {
    const FIXTURE: &str = "platform.analytics.internal.unlisted";
}
'''
LIVE = "crates/a/src/lib.rs"


def self_test() -> int:
    failures: list[str] = []

    def run(files: dict[str, str]) -> list[str]:
        with tempfile.TemporaryDirectory() as scratch:
            root = pathlib.Path(scratch)
            rows = [{"topic": row, "subject_form": "internal"} for row in ROWS]
            rows.append({"topic": "platform.lake.query.read-dataset", "subject_form": "request"})
            for rel, text in {TOPICS: json.dumps({"rows": rows}), **files}.items():
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                (root / rel).write_text(text, encoding="utf-8")
            return unlisted(root)

    found = run({LIVE: CLEAN, "crates/a/src/tests.rs": 'const X: &str = "platform.lake.internal.gone";\n',
                 "crates/a/tests/bus.rs": 'const X: &str = "platform.lake.internal.gone";\n'})
    if found:
        failures.append(f"the clean tree fails: {found}")

    cases = [
        ("a planted literal in live code", 'const X: &str = "platform.analytics.internal.unlisted";\n'),
        ("a literal after a test module", CLEAN + 'const X: &str = "platform.analytics.internal.unlisted";\n'),
        ("a placeholder domain no row has the rest of",
         'fn x(domain: &str) -> String { format!("platform.{domain}.internal.unlisted") }\n'),
        ("a row's subject with a segment more", 'const X: &str = "platform.lake.internal.record.extra";\n'),
        ("a request row's subject written internal", 'const X: &str = "platform.lake.internal.read-dataset";\n'),
        ("a tail no row is under", 'const X: &str = "platform.lake.internal.record.>";\n'),
    ]
    for label, planted in cases:
        found = run({LIVE: CLEAN, "crates/b/src/lib.rs": planted})
        if not any(line.startswith("crates/b/src/lib.rs:") for line in found):
            failures.append(f"{label} passes, or fails without naming its file: {found}")

    if failures:
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        print(f"check-internal-topics self-test FAILED: {len(failures)}", file=sys.stderr)
        return 1
    print(f"check-internal-topics self-test OK: the clean tree passes, {len(cases)} planted literals each "
          "fail naming their file")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Every internal topic core's code names is a row of "
                                                 "the vendored contract.")
    parser.add_argument("--root", default=str(ROOT))
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    found = unlisted(pathlib.Path(args.root))
    if found:
        print("check-internal-topics FAILED: an internal subject the contract does not carry, which the "
              "broker grants nobody:", file=sys.stderr)
        for line in found:
            print(f"  {line}", file=sys.stderr)
        print("Use the row's subject, or add the row in meridian-design's matrix/topics.tsv and move the "
              "schema pin to the bundle carrying it.", file=sys.stderr)
        return 1
    print(f"check-internal-topics OK: every internal subject core's code names is a row of {TOPICS}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
