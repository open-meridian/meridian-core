"""S7's trailer: a fix names the test that failed first. The same function as
the SDK's and the CLI's check_failing_first, kept so by hand, but for what
theirs lack until they follow: a named file this same change made and moved
since (`moved`), a name resolved to a definition in code (`resolves`), and a
test this same change reversed since (`reversal`; ruling of 2027-01-01)."""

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


def rust_functions(text: str) -> list[tuple[list[str], str, bool]]:
    """Each function the text defines, in code: the inline modules it is in,
    its name, and whether an attribute makes it a test."""
    code = NOT_CODE.sub(lambda m: "" if m.group(0).startswith("/") else '""', text)
    blocks = list(RUST_BLOCK.finditer(code))
    found = []
    for m in RUST_FN.finditer(code):
        within: list[str | None] = []
        for block in blocks:
            if block.start() >= m.start():
                break
            if block.group(2):
                within.append(block.group(1))
            elif within:
                within.pop()
        found.append(([name for name in within if name], m.group(2), bool(RUST_TEST.search(m.group(1)))))
    return found


def rust_tests(text: str) -> list[tuple[list[str], str, bool]]:
    """Each test function the text defines: the inline modules it is in, its
    name, and whether it takes cases (`name[case]`), which Rust's do not."""
    return [(within, name, False) for within, name, a_test in rust_functions(text) if a_test]


def python_functions(text: str) -> list[tuple[list[str], str, bool]]:
    """Each function the text defines: the classes it is in, its name, and
    whether pytest or unittest reads it as a test. A class that holds a test
    is one too, as both run it by its name."""
    found = []

    def walk(body: list[ast.stmt], classes: list[str]) -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                inner = len(found)
                walk(node.body, [*classes, node.name])
                if any(a_test for _, _, a_test in found[inner:]):
                    found.append((classes, node.name, False))
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                found.append((classes, node.name, node.name.startswith("test_")))

    try:
        walk(ast.parse(text).body, [])
    except (SyntaxError, ValueError):
        return []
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
    name = test.split("::")[-1]
    tests = rust_tests(text) if path.endswith(".rs") else python_tests(text)
    return sum(1 for within, found, cases in tests
               if found == name and (cases or not case) and in_modules(path, within, test))


def in_modules(path: str, within: list[str], test: str) -> bool:
    """Whether a function in these modules of the file is in the ones the
    line gives before its name, if it gives any."""
    modules = test.split("::")[:-1]
    parts = list(Path(path).with_suffix("").parts)
    if parts[-1] in ("lib", "main", "mod"):
        parts.pop()
    return not modules or [*parts, *within][-len(modules):] == modules


def says(text: str, test: str) -> bool:
    """Whether the text has each part of the name, as a word, anywhere."""
    return all(re.search(rf"\b{re.escape(part)}\b", text) for part in test.split("::"))


def definitions(path: str, text: str, test: str) -> int:
    """How many times the file's code defines what a line names: a test of
    that name (`defined`, its cases aside: a fixture can give them); or, where
    no test has the name, a function that does, as a suite's case its tests
    call and a self-test are. A comment or a string that says the name defines
    nothing. A file neither Rust nor Python is read for the words."""
    if not path.endswith((".rs", ".py")):
        return int(says(text, test))
    name = test.split("::")[-1]
    functions = rust_functions(text) if path.endswith(".rs") else python_functions(text)
    if any(found == name and a_test for _, found, a_test in functions):
        return defined(path, text, test, None)
    return sum(1 for within, found, _ in functions if found == name and in_modules(path, within, test))


def defines(root: Path, commit: str, path: str, test: str) -> bool:
    """Whether the commit's own file defines what a line names."""
    return definitions(path, git(root, "show", f"{commit}:{path}"), test) > 0


def change_commits(root: Path, base: str) -> list[tuple[str, list[str], list[str]]]:
    """The change's commits, each after every one that descends from it: its
    ID, its parents, and its message's lines."""
    log = git(root, "log", "--topo-order", "--format=%x01%H %P%n%B", f"{base}..HEAD").split("\x01")[1:]
    found = []
    for commit in log:
        ids, _, message = commit.partition("\n")
        found.append((ids.split()[0], ids.split()[1:], [said.strip() for said in message.splitlines()]))
    return found


def carriers(root: Path, base: str, line: str) -> list[str]:
    """The change's commits whose message carries the line."""
    return [commit for commit, _, said in change_commits(root, base) if line in said]


def reversal(root: Path, base: str, line: str, touched: set[str]) -> tuple[str | None, str]:
    """The commit of this change that reversed the test a line names, as
    (commit, ""), or (None, why the line does not hold). A line whose test is
    no longer defined, where it says or in another file the change touches,
    holds only if every commit that carries it defined the test; a later
    commit of the change took the definition out, and its message names the
    test, outside its `Failing-First:` lines; and that commit carries a
    `Failing-First:` line of its own, whose test its tree defines."""
    m = FAILING_FIRST.match(line)
    path, test = m.group(1), m.group(2)
    name = test.split("::")[-1]
    still = [at for at in sorted(touched) if at.endswith((".rs", ".py")) and (root / at).is_file()
             and definitions(at, text_of(root, at) or "", test)]
    if still:
        return None, f"{test} is still defined, in {', '.join(still)}"
    commits = change_commits(root, base)
    carrying = [commit for commit, _, said in commits if line in said]
    if not carrying:
        return None, "no commit of this change was found carrying the line"
    for commit in carrying:
        if not defines(root, commit, path, test):
            return None, f"{commit[:12]}, which carries the line, does not define {test} in {path}"
    later = set.intersection(*(set(git(root, "rev-list", "--ancestry-path", f"{commit}..HEAD").split())
                               for commit in carrying))
    for commit, parents, said in commits:
        if (commit not in later or defines(root, commit, path, test)
                or not all(defines(root, parent, path, test) for parent in parents)):
            continue
        prose = "\n".join(one for one in said if not one.startswith("Failing-First:"))
        if not re.search(rf"\b{re.escape(name)}\b", prose):
            return None, f"{commit[:12]} took {name} out of {path}, and its message does not name it"
        own = [FAILING_FIRST.match(one) for one in said if one.startswith("Failing-First:")]
        if not any(one and defines(root, commit, one.group(1), one.group(2)) for one in own):
            return None, (f"{commit[:12]} took {name} out of {path}, and carries no `Failing-First:` line of its own "
                          "naming a test it defines")
        return commit, ""
    return None, f"no later commit of this change took {name} out of {path}"


def moved(root: Path, base: str, since: str, line: str, touched: set[str],
          here: str | None) -> tuple[str | None, str]:
    """Where the test is that a line names in a file no longer here, as
    (file, ""), or (None, why the line does not hold). It holds only for a
    test this change made and moved: the commit that carries the line defines
    it in the file; the change's base has no such file; and the files here
    that the change touches define the test exactly once. A file still here
    (`here`, its text) that no longer defines the test is followed too, where
    it still says the test's name; that it is older than the change is no
    matter there, as for a test that stayed."""
    m = FAILING_FIRST.match(line)
    path, test, case = m.group(1), m.group(2), m.group(3)
    if here is not None and not says(here, test):
        return None, "and it does not say where the test went"
    commits = carriers(root, base, line)
    if not commits:
        return None, "and no commit of this change was found carrying the line"
    for commit in commits:
        if not defines(root, commit, path, test):
            return None, f"and {commit[:12]}, which carries the line, has no {path} with {test} in it"
    if here is None and git(root, "ls-tree", "--name-only", since, "--", path):
        return None, f"and {path} is older than this change, so the test is not known to be this change's own"
    name = test.split("::")[-1]
    defining, naming = [], []
    for candidate in sorted(touched):
        if not candidate.endswith((".rs", ".py")) or not (root / candidate).is_file():
            continue
        text = text_of(root, candidate) or ""
        defining += [candidate] * (defined(candidate, text, test, case) if here is None
                                   else definitions(candidate, text, test))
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
    name>`, its file there at the head, the name defined in its code, and the
    file touched by the change; a fix, a branch named `fix-...`, carries one. A
    test its file no longer defines is followed to where this change moved it
    (`moved`), or to the commit of this change that reversed it (`reversal`),
    said in `notes`."""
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
        text = text_of(root, path) if (root / path).is_file() else None
        if text is None or not definitions(path, text, test):
            place, why = moved(root, base, since, line, touched, text)
            by, not_reversed = reversal(root, base, line, touched) if place is None else (None, "")
            if place is None and by is None:
                failures.append((f"S7: `{line}` names {path}, which is not a file here, " if text is None else
                                 f"S7: `{line}`: {path} holds no {test} in its code, ")
                                + f"{why}; nor did this change reverse it: {not_reversed}")
                continue
            if notes is not None:
                notes.append(f"S7: `{line}`: " + (f"{path} moved to {place}" if text is None and place else
                                                 f"moved to {place}" if place else f"reversed by {by[:12]}"))
            if text is None or by is not None:
                continue
        if path not in touched:
            failures.append(f"S7: `{line}`: this change does not touch {path}, so its test is not the fix's")
    if branch.startswith("fix-") and not lines:
        failures.append(f"S7: the branch {branch} is a fix, and no `Failing-First: <file>::<test name>` line "
                        "in its commits names the test it made pass")
    return failures
