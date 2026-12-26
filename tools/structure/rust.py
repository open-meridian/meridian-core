"""What of a crate's Rust ships, and the paths its code names, read as text
(S12's time sites, S13's blocking calls; check_one_clock.py's rules).

Shipped is everything but test code: a file named tests.rs, anything under a
tests/, examples/ or benches/ directory, a file a `#[cfg(test)] mod name;`
declares (and every module such a file declares, `#[cfg(test)]` or not), and
a `#[cfg(test)] mod name { ... }` block. Comments are not code.

A path is resolved through the file's `use` declarations, aliases and
groups included (`use tokio::time::{self, Instant as At};` makes `At::now`
tokio's `Instant::now` and `time::sleep` tokio's `sleep`), and through a glob
of a module whose names are known (`use tokio::time::*;`).
"""

from __future__ import annotations

import pathlib
import re

TEST_MODULE = re.compile(r"#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{")
DECLARED_MODULE = re.compile(r"((?:#\[[^\]]*\]\s*)*)(?:pub(?:\([^)]*\))?\s+)?\bmod\s+(\w+)\s*;")
PATH_ATTRIBUTE = re.compile(r'#\[path\s*=\s*"([^"]+)"\s*\]')
# What a brace or a comment's `//` is read past in: comments and literals.
BRACE = re.compile(r"""//[^\n]*|/\*.*?\*/|\bb?r(#*)".*?"\1|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\\n])'|[{}]""", re.S)
USE = re.compile(r"\b(?:pub(?:\([^)]*\))?\s+)?use\s+([^;]+);")
PATH = re.compile(r"(?<![\w:.])(?:::\s*)?([A-Za-z_]\w*(?:\s*::\s*[A-Za-z_]\w*)*)")

# A name used with no `use` that brings it, as the standard library's prelude
# and its usual imports would have it: the time types and std's thread.
UNBOUND = {"Instant": "std::time::Instant", "SystemTime": "std::time::SystemTime",
           "UNIX_EPOCH": "std::time::UNIX_EPOCH", "thread": "std::thread"}
# The names a glob of these modules brings that a check counts.
GLOBBED = {
    "tokio::time": {"sleep", "sleep_until", "interval", "interval_at", "timeout", "timeout_at", "Instant"},
    "std::time": {"Instant", "SystemTime", "UNIX_EPOCH"},
    "std::thread": {"sleep"},
    "tokio::task": {"block_in_place"},
}


def is_test_file(relative: pathlib.PurePosixPath) -> bool:
    parts = relative.parts
    return relative.name == "tests.rs" or any(p in ("tests", "examples", "benches") for p in parts)


def uncommented(text: str) -> str:
    """The text with each `//` comment blanked, columns kept: one in a
    literal is no comment, and hides nothing after it."""
    return BRACE.sub(lambda m: " " * len(m.group(0)) if m.group(0).startswith("//") else m.group(0), text)


def shipped(text: str) -> str:
    """The text with comments and every inline test module blanked, line
    numbers kept."""
    said = text
    text = uncommented(text)
    out = list(text)
    for match in TEST_MODULE.finditer(text):
        depth, at = 1, len(text)
        for brace in BRACE.finditer(said, match.end()):
            depth += {"{": 1, "}": -1}.get(brace.group(0), 0)
            if not depth:
                at = brace.end()
                break
        for i in range(match.start(), at):
            if out[i] != "\n":
                out[i] = " "
    return "".join(out)


def declared(relative: pathlib.PurePosixPath, text: str, tests_only: bool) -> list[str]:
    """The files and directories (ending `/`) the `mod name;` declarations in
    this file declare: those under `#[cfg(test)]`, or every one."""
    found = []
    directory = relative.parent
    own = directory if relative.name in ("lib.rs", "main.rs", "mod.rs") else directory / relative.stem
    for match in DECLARED_MODULE.finditer(uncommented(text)):
        attributes, name = match.group(1), match.group(2)
        if tests_only and "#[cfg(test)]" not in re.sub(r"\s+", "", attributes):
            continue
        path = PATH_ATTRIBUTE.search(attributes)
        if path:
            file = pathlib.PurePosixPath(*(directory / path.group(1)).parts)
            sub = file.parent if file.name == "mod.rs" else file.parent / file.stem
            found += [file.as_posix(), sub.as_posix() + "/"]
        else:
            found += [(own / f"{name}.rs").as_posix(), (own / name).as_posix() + "/"]
    return found


def bindings(code: str) -> tuple[dict[str, str], list[str]]:
    """Each name the file's `use` declarations bind, to the path it stands
    for, and the modules it globs."""
    bound: dict[str, str] = {}
    globs: list[str] = []

    def join(prefix: str, path: str) -> str:
        path = path.strip().strip(":").strip()
        return f"{prefix}::{path}" if prefix and path else (prefix or path)

    def split(group: str) -> list[str]:
        parts, depth, start = [], 0, 0
        for at, char in enumerate(group):
            depth += {"{": 1, "}": -1}.get(char, 0)
            if char == "," and depth == 0:
                parts.append(group[start:at])
                start = at + 1
        return parts + [group[start:]]

    def walk(tree: str, prefix: str) -> None:
        tree = tree.strip()
        if not tree:
            return
        brace = tree.find("{")
        if brace != -1 and tree.endswith("}"):
            inner = join(prefix, tree[:brace])
            for part in split(tree[brace + 1:-1]):
                walk(part, inner)
            return
        named = re.fullmatch(r"(.+?)(?:\s+as\s+(\w+))?", tree)
        if not named:
            return
        full = join(prefix, named.group(1))
        if full.endswith("*"):
            globs.append(full.rstrip("*").rstrip(":"))
            return
        if full.split("::")[-1] == "self":
            full = full[: -len("::self")]
        name = named.group(2) or full.split("::")[-1]
        if name != "_":
            bound[name] = full

    for use in USE.finditer(code):
        walk(re.sub(r"\s+", " ", use.group(1)).lstrip(":"), "")
    return bound, globs


def paths(code: str) -> list[tuple[int, str]]:
    """Each path the code names outside its `use` declarations, resolved, with
    its line."""
    bound, globs = bindings(code)
    code = USE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), code)
    found = []
    for match in PATH.finditer(code):
        segments = re.sub(r"\s+", "", match.group(1)).split("::")
        first = segments[0]
        if first in bound:
            head = bound[first]
        elif first in ("std", "core", "tokio"):
            head = first
        elif any(first in GLOBBED.get(glob, ()) for glob in globs):
            head = next(f"{glob}::{first}" for glob in globs if first in GLOBBED.get(glob, ()))
        elif first in UNBOUND:
            head = UNBOUND[first]
        else:
            continue
        found.append((code.count("\n", 0, match.start()) + 1, "::".join([head, *segments[1:]])))
    return found


def sites(code: str, named: tuple[str, ...]) -> list[int]:
    """The lines of each path the code names that is one of `named`, or under
    one ending `::`."""
    return [line for line, path in paths(code)
            if any(path == site or (site.endswith("::") and path.startswith(site)) for site in named)]


def shipped_files(root: pathlib.Path, under: list[str]) -> dict[str, str]:
    """Each shipped .rs file under the directories `under`, to its shipped
    text."""
    texts = {}
    for directory in under:
        for file in sorted((root / directory).glob("**/*.rs")):
            relative = pathlib.PurePosixPath(file.relative_to(root).as_posix())
            if "target" in relative.parts or is_test_file(relative):
                continue
            texts[relative.as_posix()] = file.read_text(encoding="utf-8")
    def under(path: str, held: set[str]) -> bool:
        return any(path == d or (d.endswith("/") and path.startswith(d)) for d in held)

    # A module a test module declares is test code too, `#[cfg(test)]` or not.
    tests = {d for path, text in texts.items() for d in declared(pathlib.PurePosixPath(path), text, True)}
    while True:
        more = {d for path, text in texts.items() if under(path, tests)
                for d in declared(pathlib.PurePosixPath(path), text, False)} - tests
        if not more:
            break
        tests |= more
    return {path: shipped(text) for path, text in texts.items() if not under(path, tests)}
