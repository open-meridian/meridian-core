"""S11: no silent loss on a write path. In a module `write_paths` lists, a
non-blocking send or acquire (`try_send`, `try_reserve`, `try_acquire`,
`try_acquire_owned`, `try_lock`) in shipped code carries `// S11: counted
<where>; re-sent by <who>` on its line or in the comment over its statement.

What such a site carries that nothing re-sends is listed, each in
`write_path_exceptions` with the topic, its subscriber and `why`, an
`INTERIM(vNN): reason`; a change to that list, or a module leaving
`write_paths`, needs a `Baseline-Change:` line naming it (structure/baselines.py).
The SDK's tools/code_structure.py holds the same check for Python and Rust."""

from __future__ import annotations

import re
from pathlib import Path

from .common import MARKER, matches, text_of, tracked
from .rust import shipped

TOKEN = re.compile(r"\b(?:try_send|try_reserve|try_acquire|try_acquire_owned|try_lock)\s*\(")
S11_LINE = re.compile(r"S11: counted \S.*; re-sent by \S")


def check_write_paths(root: Path, cfg: dict) -> list[str]:
    failures = []
    listed = cfg.get("write_paths", [])
    files = [path for path in tracked(root) if path.endswith(".rs") and matches(path, listed)]
    for glob in listed:
        if not any(matches(path, [glob]) for path in files):
            failures.append(f"S11: write_paths names {glob}, and no Rust file here is there: a write "
                            "path that moved is listed where it went")
    for path in files:
        text = text_of(root, path) or ""
        lines = text.splitlines()
        # Comments and test modules blanked, lines kept: a token said in a
        # comment, or sent in a test, is not a site.
        for n, code in enumerate(shipped(text).splitlines()):
            found = TOKEN.search(code)
            if not found:
                continue
            said = lines[n][found.end():]
            if S11_LINE.search(said) or said_above(lines, n):
                continue
            failures.append(f"S11: {path}:{n + 1}: `{found.group(0).rstrip('( ')}` on a write path, with "
                            "no `// S11: counted <where>; re-sent by <who>` on its line or above its "
                            "statement: name where the loss is counted and who re-sends it, or block")
    for entry in cfg.get("write_path_exceptions", []):
        topic, subscriber, why = entry.get("topic", ""), entry.get("subscriber", ""), entry.get("why", "")
        marker = MARKER.search(why)
        if not topic or not subscriber:
            failures.append(f"S11: a write_path_exceptions entry names no topic or no subscriber: {entry}")
        elif not (root / subscriber).is_file():
            failures.append(f"S11: write_path_exceptions: {topic}'s subscriber {subscriber} is not a file here")
        if not marker or not marker.group(2):
            failures.append(f"S11: write_path_exceptions: {topic or entry}'s `why` carries no "
                            "`INTERIM(vNN): reason`: an exception says what ends it, and when")
    return failures


def said_above(lines: list[str], n: int) -> bool:
    """Whether the comment lines over line `n`'s statement say S11's line: up
    through the statement's earlier lines, then the comment block over it."""
    i = n - 1
    while i >= 0 and lines[i].rstrip().endswith(("(", ",", "[", "{", "=")):
        i -= 1
    while i >= 0 and lines[i].strip().startswith("//"):
        if S11_LINE.search(lines[i]):
            return True
        i -= 1
    return False
