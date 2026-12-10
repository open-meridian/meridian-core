"""S7's trailer: a fix names the test that failed first. The same function as
the SDK's and the CLI's check_failing_first, kept so by hand."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

from .common import change_base, git, range_lines, text_of

FAILING_FIRST = re.compile(r"^Failing-First:\s*(\S+?)::([A-Za-z_]\w*(?:::[A-Za-z_]\w*)*)(\[[^\]]*\])?$")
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


def check_failing_first(root: Path, base: str, branch: str) -> list[str]:
    """Every `Failing-First:` line in the change is `Failing-First: <file>::<test
    name>`, its file there at the head, the name in it, and the file touched by
    the change; a fix, a branch named `fix-...`, carries one."""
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
