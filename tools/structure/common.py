"""What every check shares: the limit, the marker and trailer forms, and
reading the repository."""

from __future__ import annotations

import fnmatch
import re
import subprocess
from pathlib import Path

LIMIT = 1500
MARKER = re.compile(r"INTERIM\((v\d+[a-z]?)\)(:\s*\S.*)?")
SHA = re.compile(r"^[0-9a-f]{40}$")
VERSION = re.compile(r"^v?\d+(\.\d+)*$")
TRAILER = "Baseline-Change:"


def version_key(version: str) -> tuple[int, str]:
    m = re.fullmatch(r"v(\d+)([a-z]?)", version)
    if not m:
        raise ValueError(f"{version!r} is not a roadmap version (v31a, v32)")
    return int(m.group(1)), m.group(2)


def tracked(root: Path) -> list[str]:
    out = subprocess.run(["git", "-C", str(root), "ls-files"], capture_output=True, text=True)
    if out.returncode != 0:
        raise SystemExit(f"code-structure: git ls-files: {out.stderr.strip()}")
    return [line for line in out.stdout.splitlines() if (root / line).is_file()]


def matches(path: str, globs: list[str]) -> bool:
    return any(fnmatch.fnmatch(path, glob) for glob in globs)


def text_of(root: Path, path: str) -> str | None:
    try:
        return (root / path).read_text(encoding="utf-8")
    except (UnicodeDecodeError, OSError):
        return None


def git(root: Path, *args: str) -> str:
    out = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    return out.stdout if out.returncode == 0 else ""

# The checks' own files: their self-test plants markers, so S4 reads past them.
OWN_FILES = ["tools/code_structure.py", "tools/structure/*"]


def change_base(root: Path, base: str) -> str | None:
    """Where this change left `base`: their merge base, or None where `base`
    is not a commit here."""
    if not git(root, "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}"):
        return None
    return git(root, "merge-base", base, "HEAD").strip() or None


def renamed_from(root: Path, since: str) -> dict[str, str]:
    """Each path at HEAD that a rename since `since` brought, to the path it had."""
    found = {}
    for line in git(root, "diff", "-M", "--name-status", since, "HEAD").splitlines():
        parts = line.split("\t")
        if parts[0].startswith("R") and len(parts) == 3:
            found[parts[2]] = parts[1]
    return found


def range_lines(root: Path, base: str, prefix: str) -> list[str]:
    """Each line of the change's commit messages (`base`..HEAD) that starts
    with `prefix`."""
    return [line.strip() for line in git(root, "log", "--format=%B", f"{base}..HEAD").splitlines()
            if line.strip().startswith(prefix)]
