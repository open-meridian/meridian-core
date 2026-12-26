"""S7's trailer: a fix names the test that failed first. The same function as
the SDK's and the CLI's check_failing_first, kept so by hand, but for one arm
theirs lack until they follow: a named file this same change made and moved
since (`moved`)."""

from __future__ import annotations

import ast
import os
import re
import subprocess
from pathlib import Path

from .common import change_base, git, range_lines, text_of

FAILING_FIRST = re.compile(r"^Failing-First:\s*(\S+?)::([A-Za-z_]\w*(?:::[A-Za-z_]\w*)*)(\[[^\]]*\])?$")
# What of Rust is not code, or is text: raw strings, strings, characters,
# comments. A `fn` in one is a mention.
NOT_CODE = re.compile(r'''\br(#*)".*?"\1|"(?:[^"\\]|\\.)*"|'(?:\\[^']+|[^'\\])'|//[^\n]*|/\*.*?\*/''', re.S)
# The test attributes alone make a function a test; others may stand among them.
RUST_FN = re.compile(r"((?:#\[[^\]]*\]\s*)*)(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?\bfn\s+([A-Za-z_]\w*)")
RUST_TEST = re.compile(r"#\[(?:tokio::)?test(?:\([^)]*\))?\]")
RUST_BLOCK = re.compile(r"(?:\bmod\s+([A-Za-z_]\w*)\s*)?(\{)|(\})")
QUEUE_REF = re.compile(r"^(?:refs/heads/)?gh-readonly-queue/[^/]+(?:/[^/]+)*/pr-(\d+)-[0-9a-f]{40}$")


def queue_branch(repository: str, ref: str) -> tuple[str | None, str]:
    """A merge queue's run: its pull request's head ref, read with `gh api`
    from the PR number in the queue's ref (gh-readonly-queue/<base>/pr-<N>-
    <sha>), as (branch, what was said); (None, why) where it is no queue's
    ref or the pull request could not be read."""
    m = QUEUE_REF.match(ref)
    if not m:
        return None, f"{ref} is no merge queue's ref (gh-readonly-queue/<base>/pr-<N>-<sha>)"
    try:
        out = subprocess.run(["gh", "api", f"repos/{repository}/pulls/{m.group(1)}", "--jq", ".head.ref"],
                             capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired) as e:
        return None, f"pull request {m.group(1)} of {repository} could not be read: {e}"
    branch = out.stdout.strip()
    if out.returncode != 0 or not branch:
        return None, (f"pull request {m.group(1)} of {repository} could not be read: "
                      f"{out.stderr.strip() or 'no head ref'}")
    return branch, f"pull request {m.group(1)}'s branch is {branch}"


def branch_of(root: Path, given: str | None = None) -> str:
    """The branch this change is on: the one given (a merge queue's run is
    given its pull request's head ref, which its own event does not carry),
    else CI's head ref, else the local branch."""
    return given or os.environ.get("GITHUB_HEAD_REF") or git(root, "rev-parse", "--abbrev-ref", "HEAD").strip()


def rust_tests(text: str) -> list[tuple[list[str], str, bool]]:
    """Each test function the text defines: the inline modules it is in, its
    name, and whether it takes cases (`name[case]`), which Rust's do not."""
    code = NOT_CODE.sub(lambda m: "" if m.group(0).startswith("/") else '""', text)
    blocks = list(RUST_BLOCK.finditer(code))
    found = []
    for m in RUST_FN.finditer(code):
        if not RUST_TEST.search(m.group(1)):
            continue
        within: list[str | None] = []
        for block in blocks:
            if block.start() >= m.start():
                break
            if block.group(2):
                within.append(block.group(1))
            elif within:
                within.pop()
        found.append(([name for name in within if name], m.group(2), False))
    return found


def python_tests(text: str) -> list[tuple[list[str], str, bool]]:
    """The same of Python's `def test_...`, with the classes each is in."""
    found = []

    def cased(node: ast.AST) -> bool:
        return any("parametrize" in ast.unparse(decorator) for decorator in node.decorator_list)

    def walk(body: list[ast.stmt], classes: list[str], cases: bool) -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                walk(node.body, [*classes, node.name], cases or cased(node))
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_"):
                found.append((classes, node.name, cases or cased(node)))

    try:
        walk(ast.parse(text).body, [], False)
    except (SyntaxError, ValueError):
        return []
    return found


def defined(path: str, text: str, test: str, case: str | None) -> int:
    """How many tests in the file are the one a line names: its last part the
    function, the parts before it the end of the modules (or classes) the
    function is in, the file's own path among them, and a case only of a test
    that takes them."""
    *modules, name = test.split("::")
    parts = list(Path(path).with_suffix("").parts)
    if parts[-1] in ("lib", "main", "mod"):
        parts.pop()
    tests = rust_tests(text) if path.endswith(".rs") else python_tests(text)
    return sum(1 for within, found, cases in tests
               if found == name and (cases or not case)
               and (not modules or [*parts, *within][-len(modules):] == modules))


def carriers(root: Path, base: str, line: str) -> list[str]:
    """The change's commits whose message carries the line."""
    commits = git(root, "log", "--format=%x01%H%n%B", f"{base}..HEAD").split("\x01")[1:]
    return [commit.split("\n", 1)[0] for commit in commits
            if line in (said.strip() for said in commit.splitlines()[1:])]


def moved(root: Path, base: str, since: str, line: str, touched: set[str]) -> tuple[str | None, str]:
    """Where the test is that a line names in a file no longer here, as
    (file, ""), or (None, why the line does not hold). It holds only for a
    test this change made and moved: the commit that carries the line has the
    file, the test's whole name in it; the change's base has no such file; and
    the files here that the change touches define the test exactly once."""
    m = FAILING_FIRST.match(line)
    path, test, case = m.group(1), m.group(2), m.group(3)
    commits = carriers(root, base, line)
    if not commits:
        return None, "and no commit of this change was found carrying the line"
    for commit in commits:
        text = git(root, "show", f"{commit}:{path}")
        if not all(re.search(rf"\b{re.escape(part)}\b", text) for part in test.split("::")):
            return None, f"and {commit[:12]}, which carries the line, has no {path} with {test} in it"
    if git(root, "ls-tree", "--name-only", since, "--", path):
        return None, f"and {path} is older than this change, so the test is not known to be this change's own"
    name = test.split("::")[-1]
    defining, naming = [], []
    for candidate in sorted(touched):
        if not candidate.endswith((".rs", ".py")) or not (root / candidate).is_file():
            continue
        text = text_of(root, candidate) or ""
        defining += [candidate] * defined(candidate, text, test, case)
        if re.search(rf"\b{re.escape(name)}\b", text):
            naming.append(candidate)
    if not defining:
        return None, (f"and no file this change touches defines the test {test}"
                      + (f"; named, but not as that test, in {', '.join(naming)}" if naming else ""))
    if len(defining) > 1:
        return None, (f"and the test {test} is defined {len(defining)} times, in {', '.join(defining)}: "
                      "which it became is not known")
    return defining[0], ""


def check_failing_first(root: Path, base: str, branch: str, notes: list[str] | None = None) -> list[str]:
    """Every `Failing-First:` line in the change is `Failing-First: <file>::<test
    name>`, its file there at the head, the name in it, and the file touched by
    the change; a fix, a branch named `fix-...`, carries one. A file gone from
    the head is followed to where this change moved its test (`moved`), said
    in `notes`."""
    since = change_base(root, base)
    if since is None:
        return [f"S7: the base {base} is not a commit here, so what changed cannot be read: fetch it"]
    touched = set(git(root, "diff", "--name-only", since, "HEAD").split())
    lines = range_lines(root, base, "Failing-First:")
    failures = []
    for line in lines:
        m = FAILING_FIRST.match(line)
        if not m:
            failures.append(f"S7: `{line}` is not `Failing-First: <file>::<test name>`")
            continue
        path, test = m.group(1), m.group(2)
        if not (root / path).is_file():
            place, why = moved(root, base, since, line, touched)
            if place is None:
                failures.append(f"S7: `{line}` names {path}, which is not a file here, {why}")
            elif notes is not None:
                notes.append(f"S7: `{line}`: {path} moved to {place}")
            continue
        text = text_of(root, path) if (root / path).is_file() else None
        if text is None:
            failures.append(f"S7: `{line}` names {path}, which is not a file here")
            continue
        missing = [part for part in test.split("::") if not re.search(rf"\b{re.escape(part)}\b", text)]
        if missing:
            failures.append(f"S7: `{line}`: {path} holds no {missing[-1]}")
        if path not in touched:
            failures.append(f"S7: `{line}`: this change does not touch {path}, so its test is not the fix's")
    if branch.startswith("fix-") and not lines:
        failures.append(f"S7: the branch {branch} is a fix, and no `Failing-First: <file>::<test name>` line "
                        "in its commits names the test it made pass")
    return failures
