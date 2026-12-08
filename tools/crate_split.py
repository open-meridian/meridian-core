#!/usr/bin/env python3
"""Code moved between crates, made by this script from its map and proved a
move and nothing else.

INTERIM(v31b): this script and its map are deleted by the change that ends the crate split.
The map is tools/crate-split.toml.

The map names a base commit and what moves from there:

    [[move]]     a whole file, `from` -> `to`; `leave`, if given, is what
                 stays at `from` (a re-export), else `from` goes; a file
                 that is not UTF-8 text (an image) moves as its bytes
    [[take]]     the lines of `from` starting at the line `start` and ending
                 before the line `stop_before` (each found once), or at its
                 end where `stop_before` is not given, appended to
                 `to` in the map's order, or put before its line `before`
                 (found once) where given; a `to` the base has starts as the
                 base has it
    [[new]]      a file the move needs that has no source: a manifest, or a
                 crate root of `mod`s and `use`s; a [[take]]'s `to` starts
                 with its text
    [[rewrite]]  in `path`, after the moves, `old` -> `new`, every place it is
                 found (at least one): a path or a `use` a move made wrong

    crate_split.py apply              write what the map makes from its base
    crate_split.py check --base REV   the proof, for make check-baselines
    crate_split.py --self-test

`check` runs when the map changed on the branch (git diff REV...HEAD): every
file the map names must be exactly what `apply` makes from the map's base,
and the Rust text the map adds by hand (`leave`, a [[new]] .rs file) must be
`mod`, `use`, attributes and comments alone, so what a move carries is the
source's own text and the map's listed rewrites. Whether or not the map
changed, a file under crates/ that went to another crate's directory on the
branch -- renamed, or copied from a file the branch also changed -- with no
[[move]] or [[take]] saying so is refused: a move is made by this script, so
it can be made again on a newer base. A [[new]] file git reads as a copy (a
new crate's manifest is much like its source crate's) passes where the map
changed, since the proof then holds it to the map's text.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import os
import pathlib
import re
import subprocess
import sys
import tempfile

try:
    import tomllib
except ModuleNotFoundError:  # Python before 3.11
    sys.exit("crate_split: needs Python 3.11 or later (tomllib)")

ROOT = pathlib.Path(__file__).resolve().parent.parent
MAP = "tools/crate-split.toml"

# What a hand-written Rust line the map adds may be: a module, a use, an
# attribute, a comment, nothing; or a line inside a `use { ... };` list.
ADDED_LINE = re.compile(r"^\s*(?:(?:pub(?:\([a-z]+\))?\s+)?(?:mod|use)\s|//|#!?\[|$)")


def git(root: pathlib.Path, *args: str, check: bool = True) -> str:
    env = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE")}
    done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, env=env)
    if check and done.returncode != 0:
        raise SystemExit(f"crate_split: git {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout if done.returncode == 0 else ""


def shown(root: pathlib.Path, base: str, path: str) -> str | bytes:
    """A file at the base: its text, or its bytes where it is not UTF-8
    text (an image, which only a [[move]] carries)."""
    env = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE")}
    done = subprocess.run(["git", "-C", str(root), "show", f"{base}:{path}"], capture_output=True, env=env)
    if done.returncode != 0:
        raise SystemExit(f"crate_split: git show {base}:{path}: {done.stderr.decode(errors='replace').strip()}")
    try:
        # As text=True reads it, newlines universal.
        return done.stdout.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
    except UnicodeDecodeError:
        return done.stdout


def read_map(root: pathlib.Path, text: str | None = None) -> dict:
    data = tomllib.loads(text if text is not None else (root / MAP).read_text(encoding="utf-8"))
    for key in ("move", "take", "new", "rewrite"):
        data.setdefault(key, [])
    if not data.get("base"):
        raise SystemExit(f"crate_split: {MAP} names no base commit")
    return data


def crate_dir(path: str) -> str | None:
    parts = path.split("/")
    return parts[1] if len(parts) > 2 and parts[0] == "crates" else None


def made(root: pathlib.Path, m: dict) -> tuple[dict[str, str | bytes | None], list[str]]:
    """What the map makes, by path (None: the path goes), from its base; and
    what is wrong with the map itself."""
    base = m["base"]
    problems: list[str] = []
    out: dict[str, str | bytes | None] = {}

    def exists_at_base(path: str) -> bool:
        return subprocess.run(["git", "-C", str(root), "cat-file", "-e", f"{base}:{path}"],
                              capture_output=True).returncode == 0

    for entry in m["new"]:
        out[entry["path"]] = entry["text"]
        if entry["path"].endswith(".rs"):
            problems += hand_written(entry["path"], entry["text"])
    for entry in m["move"]:
        src, dst = entry["from"], entry["to"]
        if not exists_at_base(src):
            problems.append(f"[[move]] {src}: not a file at the base {base[:12]}")
            continue
        out[dst] = shown(root, base, src)
        if "leave" in entry:
            out[src] = entry["leave"]
            problems += hand_written(src, entry["leave"])
        else:
            out[src] = None
    for entry in m["take"]:
        src, dst = entry["from"], entry["to"]
        if not exists_at_base(src) and src not in out:
            problems.append(f"[[take]] {src}: not a file at the base {base[:12]}")
            continue
        whole = out[src] if src in out and out[src] is not None else shown(root, base, src)
        if isinstance(whole, bytes):
            problems.append(f"[[take]] {src}: not text; only a [[move]] carries a file's bytes")
            continue
        lines = whole.splitlines(keepends=True)
        starts = [i for i, line in enumerate(lines) if line.rstrip("\n") == entry["start"]]
        stops = ([i for i, line in enumerate(lines) if line.rstrip("\n") == entry["stop_before"]]
                 if "stop_before" in entry else [len(lines)])
        if len(starts) != 1 or len(stops) != 1 or stops[0] <= starts[0]:
            problems.append(f"[[take]] {src}: `start` and `stop_before` must each be one line of it, "
                            f"in that order (found {len(starts)} and {len(stops)})")
            continue
        taken = lines[starts[0]:stops[0]]
        out[src] = "".join(lines[:starts[0]] + lines[stops[0]:])
        if dst not in out and exists_at_base(dst):
            out[dst] = git(root, "show", f"{base}:{dst}")
        if "before" in entry:
            into = (out.get(dst) or "").splitlines(keepends=True)
            at = [i for i, line in enumerate(into) if line.rstrip("\n") == entry["before"]]
            if len(at) != 1:
                problems.append(f"[[take]] {dst}: `before` must be one line of it (found {len(at)})")
                continue
            out[dst] = "".join(into[:at[0]] + taken + into[at[0]:])
            continue
        # One newline at the end, as rustfmt has it, whatever the last take
        # carried after it.
        out[dst] = ((out.get(dst) or "") + "".join(taken)).rstrip("\n") + "\n"
    for entry in m["rewrite"]:
        path = entry["path"]
        text = out[path] if path in out else (shown(root, base, path) if exists_at_base(path) else None)
        if text is None:
            problems.append(f"[[rewrite]] {path}: no such file at the base or made by the map")
            continue
        if isinstance(text, bytes):
            problems.append(f"[[rewrite]] {path}: not text; only a [[move]] carries a file's bytes")
            continue
        count = text.count(entry["old"])
        if count == 0:
            problems.append(f"[[rewrite]] {path}: {entry['old']!r} is not found there")
            continue
        out[path] = text.replace(entry["old"], entry["new"])
    return out, problems


def hand_written(path: str, text: str) -> list[str]:
    """The Rust lines a map adds by hand: a crate root's or a re-export's."""
    problems, inside = [], False
    for n, line in enumerate(text.splitlines(), 1):
        if inside:
            inside = not line.rstrip().endswith(";")
            continue
        if not ADDED_LINE.match(line):
            problems.append(f"{path}: line {n} the map writes by hand is not a mod, a use, an attribute "
                            f"or a comment: {line.strip()[:80]!r}")
            continue
        stripped = line.strip()
        if re.match(r"^(pub(\([a-z]+\))?\s+)?use\s", stripped) and not stripped.endswith(";"):
            inside = True
    return problems


def apply(root: pathlib.Path) -> int:
    out, problems = made(root, read_map(root))
    if problems:
        print("crate_split apply FAILED:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 1
    for path, text in sorted(out.items()):
        target = root / path
        if text is None:
            target.unlink(missing_ok=True)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(text, bytes):
            target.write_bytes(text)
        else:
            target.write_text(text, encoding="utf-8")
    print(f"crate_split apply: {len(out)} file(s) written from {MAP} at its base")
    return 0


def crossings(root: pathlib.Path, base: str) -> list[tuple[str, str]]:
    """Each (from, to) under crates/ that changed crate directory on the
    branch, renamed or copied."""
    found = []
    for line in git(root, "diff", "--name-status", "-M", "-C", f"{base}...HEAD").splitlines():
        parts = line.split("\t")
        if len(parts) == 3 and parts[0][:1] in ("R", "C"):
            a, b = parts[1], parts[2]
            if crate_dir(a) and crate_dir(b) and crate_dir(a) != crate_dir(b):
                found.append((a, b))
    return found


def check(root: pathlib.Path, base: str) -> int:
    if subprocess.run(["git", "-C", str(root), "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}"],
                      capture_output=True).returncode != 0:
        print(f"crate_split check FAILED: the base {base} is not a commit here; fetch it", file=sys.stderr)
        return 1
    changed = set(git(root, "diff", "--name-only", f"{base}...HEAD").split())
    have_map = (root / MAP).is_file()
    m = read_map(root) if have_map else {"move": [], "take": [], "new": []}
    failures = []
    listed = {(e["from"], e["to"]) for e in m["move"] + m["take"]}
    proved_new = {e["path"] for e in m["new"]} if have_map and MAP in changed else set()
    for a, b in crossings(root, base):
        if (a, b) not in listed and b not in proved_new:
            failures.append(f"{a} -> {b} went to another crate's directory with no [[move]], [[take]] or "
                            f"[[new]] in {MAP}: make it with tools/crate_split.py apply")
    proved = 0
    if have_map and MAP in changed:
        if subprocess.run(["git", "-C", str(root), "merge-base", "--is-ancestor", m["base"], "HEAD"],
                          capture_output=True).returncode != 0:
            failures.append(f"{MAP}'s base {m['base'][:12]} is not under HEAD: make the map again on "
                            "this branch's base")
        else:
            out, problems = made(root, m)
            failures += problems
            for path, text in sorted(out.items()):
                there = root / path
                if text is None:
                    if there.exists():
                        failures.append(f"{path}: the map moves it away, and it is still here")
                elif not there.is_file():
                    failures.append(f"{path}: the map makes it, and it is not here")
                elif (there.read_bytes() if isinstance(text, bytes) else there.read_text(encoding="utf-8")) != text:
                    failures.append(f"{path}: not what the map makes from its base; a move carries "
                                    "nothing else (run tools/crate_split.py apply and diff)")
                else:
                    proved += 1
    if failures:
        print("crate-split FAILED:\n  " + "\n  ".join(failures), file=sys.stderr)
        return 1
    if have_map and MAP in changed:
        print(f"crate-split OK: {proved} file(s) are what {MAP} makes from its base, and nothing moved "
              "crate without it")
    else:
        print("crate-split OK: the map did not change, and nothing moved crate without it")
    return 0


def self_test() -> int:
    failures = []

    def expect(what: str, ok: bool) -> None:
        if not ok:
            failures.append(what)

    quiet = io.StringIO()
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(quiet), \
            contextlib.redirect_stderr(quiet):
        root = pathlib.Path(tmp)
        g = lambda *a: git(root, *a)
        g("init", "-q", "-b", "main")
        g("config", "user.email", "t@example.invalid")
        g("config", "user.name", "t")

        def write(path: str, text: str) -> None:
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text, encoding="utf-8")

        write("crates/a/src/lib.rs",
              "pub mod x;\n\nfn kept() {}\n\nfn taken() {}\n\nfn after() {}\n\nfn last() {}\n// end\n"
              "// the rest\n")
        write("crates/a/src/x.rs", "use crate::y;\npub fn x() {}\n")
        write("crates/c/src/lib.rs", "pub fn c() {}\n\n#[cfg(test)]\nmod tests;\n")
        write("crates/c/src/more.rs", "pub fn more() {}\n")
        write("tools/.keep", "")
        MANIFEST = "".join(f'[dependencies.d{i}]\npath = "../d{i}"\n' for i in range(12))
        write("crates/a/Cargo.toml", '[package]\nname = "a"\n' + MANIFEST)
        IMAGE = b"\x89PNG\r\n\x1a\n\x00\xff\r"
        (root / "crates/a/icon.png").write_bytes(IMAGE)
        g("add", "-A")
        g("commit", "-qm", "base")
        base = g("rev-parse", "HEAD").strip()
        mapped = (f'base = "{base}"\n'
                  '[[move]]\nfrom = "crates/a/src/x.rs"\nto = "crates/b/src/x.rs"\n'
                  'leave = "pub use b::x;\\n"\n'
                  '[[new]]\npath = "crates/b/src/lib.rs"\ntext = "//! b\\npub mod x;\\n"\n'
                  '[[take]]\nfrom = "crates/a/src/lib.rs"\nto = "crates/b/src/lib.rs"\n'
                  'start = "fn taken() {}"\nstop_before = "fn after() {}"\n'
                  '[[take]]\nfrom = "crates/a/src/lib.rs"\nto = "crates/c/src/lib.rs"\n'
                  'start = "fn after() {}"\nstop_before = "fn last() {}"\nbefore = "#[cfg(test)]"\n'
                  '[[take]]\nfrom = "crates/a/src/lib.rs"\nto = "crates/c/src/more.rs"\n'
                  'start = "fn last() {}"\nstop_before = "// end"\n'
                  '[[take]]\nfrom = "crates/a/src/lib.rs"\nto = "crates/c/src/rest.rs"\n'
                  'start = "// the rest"\n'
                  '[[rewrite]]\npath = "crates/b/src/x.rs"\nold = "crate::y"\nnew = "a::y"\n'
                  '[[move]]\nfrom = "crates/a/icon.png"\nto = "crates/b/icon.png"\n'
                  '[[new]]\npath = "crates/b/Cargo.toml"\n'
                  f'text = """[package]\nname = "b"\n{MANIFEST}"""\n')
        write(MAP, mapped)
        expect("apply runs", apply(root) == 0)
        expect("apply moved x.rs", (root / "crates/b/src/x.rs").read_text() == "use a::y;\npub fn x() {}\n")
        expect("apply left the re-export", (root / "crates/a/src/x.rs").read_text() == "pub use b::x;\n")
        expect("apply took the lines",
               (root / "crates/b/src/lib.rs").read_text() == "//! b\npub mod x;\nfn taken() {}\n")
        expect("apply put lines before a line of a file the base has",
               (root / "crates/c/src/lib.rs").read_text()
               == "pub fn c() {}\n\nfn after() {}\n\n#[cfg(test)]\nmod tests;\n")
        expect("apply appended to a file the base has",
               (root / "crates/c/src/more.rs").read_text() == "pub fn more() {}\nfn last() {}\n")
        expect("apply took the lines to the file's end where no `stop_before` is given",
               (root / "crates/c/src/rest.rs").read_text() == "// the rest\n")
        expect("apply moved an image's bytes as they were", (root / "crates/b/icon.png").read_bytes() == IMAGE
               and not (root / "crates/a/icon.png").exists())
        expect("apply left the rest", (root / "crates/a/src/lib.rs").read_text()
               == "pub mod x;\n\nfn kept() {}\n\n// end\n")
        write("crates/a/Cargo.toml", '[package]\nname = "a"\n' + MANIFEST + "[features]\n")
        g("add", "-A")
        g("commit", "-qm", "the move")
        expect("a new manifest is read as a copy of one the branch changed",
               ("crates/a/Cargo.toml", "crates/b/Cargo.toml") in crossings(root, base))
        expect("a move as the map makes it passes, a new manifest read as a copy too", check(root, base) == 0)

        # A file the map makes, copied by hand with something else in it.
        write("crates/b/Cargo.toml", '[package]\nname = "b"\n' + MANIFEST + "[lib]\n")
        g("commit", "-qam", "a new manifest not as the map makes it")
        expect("a [[new]] file not as the map makes it is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # A change carried inside a moved file.
        (root / "crates/b/src/x.rs").write_text("use a::y;\npub fn x() { let _ = 1; }\n")
        g("commit", "-qam", "an edit inside the move")
        expect("an edit carried with a move is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # An image moved with a byte changed.
        (root / "crates/b/icon.png").write_bytes(IMAGE + b"\x00")
        g("commit", "-qam", "a byte added to a moved image")
        expect("an image moved with a byte changed is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # A rewrite of an image.
        write(MAP, mapped + '[[rewrite]]\npath = "crates/b/icon.png"\nold = "PNG"\nnew = "GIF"\n')
        g("commit", "-qam", "a rewrite of an image")
        expect("a rewrite of a file that is not text is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # Hand-written Rust in the map that is not a mod or a use.
        write(MAP, mapped.replace('leave = "pub use b::x;\\n"', 'leave = "pub fn x() {}\\n"'))
        apply(root)
        g("commit", "-qam", "a function written by hand")
        expect("a function the map writes by hand is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # A `before` line the file does not have.
        write(MAP, mapped.replace('before = "#[cfg(test)]"', 'before = "#[cfg(not(test))]"'))
        g("commit", "-qam", "a before that is not there")
        expect("a `before` line not in the file is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # A rewrite that finds nothing.
        write(MAP, mapped.replace('old = "crate::y"', 'old = "crate::z"'))
        g("commit", "-qam", "a stale rewrite")
        expect("a rewrite that finds nothing is refused", check(root, base) == 1)
        g("reset", "-q", "--hard", "HEAD~1")

        # A file gone to another crate with no entry; the map unchanged.
        later = g("rev-parse", "HEAD").strip()
        (root / "crates/d/src").mkdir(parents=True)
        g("mv", "crates/a/src/lib.rs", "crates/d/src/lib.rs")
        g("commit", "-qm", "a move by hand")
        expect("a move with no map entry is refused, the map unchanged", check(root, later) == 1)
        g("reset", "-q", "--hard", "HEAD~1")
        expect("no move and the map unchanged passes", check(root, later) == 0)

        # A map whose base is not under HEAD.
        write(MAP, mapped.replace(base, "0" * 40))
        g("commit", "-qam", "a map from elsewhere")
        expect("a map whose base is not under HEAD is refused", check(root, base) == 1)

    if failures:
        print("crate_split self-test FAILED:\n  " + "\n  ".join(failures), file=sys.stderr)
        return 1
    print("crate_split self-test OK: a move as the map makes it passes, a take put before a line of a "
          "file the base has, a take to a file's end, an image's bytes and a new manifest git reads as a "
          "copy too; an edit "
          "carried with it, a new file not as the map makes it, an image with a byte "
          "changed, a rewrite of an image, a function written by hand, a `before` "
          "line not there, a rewrite finding nothing, a move with no entry and a map from "
          "another base are refused")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("apply")
    c = sub.add_parser("check")
    c.add_argument("--base", required=True)
    args = p.parse_args()
    return apply(ROOT) if args.cmd == "apply" else check(ROOT, args.base)


if __name__ == "__main__":
    sys.exit(main())
