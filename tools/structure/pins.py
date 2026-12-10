"""S5: a dependency on another repository is an immutable reference."""

from __future__ import annotations

import posixpath
import re
import tomllib
from pathlib import Path

from .common import MARKER, SHA, VERSION, matches, text_of, tracked


def cargo_pins(path: str, text: str) -> list[str]:
    failures = []
    data = tomllib.loads(text)
    tables = []
    for key in ("dependencies", "dev-dependencies", "build-dependencies"):
        tables.append((key, data.get(key, {})))
        tables.append((f"workspace.{key}", data.get("workspace", {}).get(key, {})))
    for target, spec in data.get("target", {}).items():
        for key in ("dependencies", "dev-dependencies", "build-dependencies"):
            tables.append((f"target.{target}.{key}", spec.get(key, {})))
    for where, table in tables:
        for name, dep in table.items():
            if not isinstance(dep, dict):
                continue
            if "git" in dep:
                if "branch" in dep or "tag" in dep or not SHA.match(str(dep.get("rev", ""))):
                    failures.append(f"S5: {path} [{where}] {name}: a git dependency at "
                                    f"{dep.get('branch') or dep.get('tag') or dep.get('rev') or 'its default branch'}; "
                                    "pin `rev` to a full commit SHA")
            # A path inside the repository is a workspace member; one that
            # leaves it is a sibling checkout.
            if "path" in dep and posixpath.normpath(
                    posixpath.join(posixpath.dirname(path), str(dep["path"]))).startswith(".."):
                failures.append(f"S5: {path} [{where}] {name}: a sibling checkout ({dep['path']}); "
                                "depend on a release or a full commit SHA")
    return failures


def pyproject_pins(path: str, text: str) -> list[str]:
    failures = []
    data = tomllib.loads(text)
    project = data.get("project", {})
    deps = list(project.get("dependencies", []))
    for extra in project.get("optional-dependencies", {}).values():
        deps += extra
    for group in data.get("dependency-groups", {}).values():
        deps += [d for d in group if isinstance(d, str)]
    for dep in deps:
        if "git+" in dep:
            ref = dep.rsplit("@", 1)[-1] if dep.count("@") >= 2 else ""
            if not SHA.match(ref.split("#")[0]):
                failures.append(f"S5: {path}: {dep}: a git dependency not at a full commit SHA")
        if "file:" in dep or re.search(r"@\s*\.\.?/", dep):
            failures.append(f"S5: {path}: {dep}: a sibling checkout")
    return failures


OWNER_EXPR = re.compile(r"^\$\{\{\s*github\.repository_owner\s*\}\}/")
REF_EXPR = re.compile(r"^\$\{\{\s*([\w.-]+)\s*\}\}$")


def pinned_in(root: Path, file: str) -> str:
    """The first value a pin file holds: its first line that is not blank or a
    comment, with any trailing comment and spaces taken off."""
    for line in (text_of(root, file) or "").splitlines():
        value = line.split("#", 1)[0].strip()
        if value:
            return value
    return ""


def workflow_pins(path: str, text: str, own: str, refs: dict[str, str] | None = None,
                  root: Path | None = None) -> list[str]:
    """`refs` names, for a ref a workflow takes from an expression (a step's
    output), the file holding the pin that expression gives; the pin there is
    what is held to a version or a full SHA."""
    failures = []
    refs = refs or {}
    steps = re.split(r"\n(?=\s*- )", text)
    for step in steps:
        for m in re.finditer(r"uses:\s*([^\s#'\"]+)", step):
            used = m.group(1)
            if used.startswith(("./", "docker://")):
                continue
            ref = used.rsplit("@", 1)[-1] if "@" in used else ""
            if not (SHA.match(ref) or VERSION.match(ref)):
                failures.append(f"S5: {path}: uses {used}: not a released version or a full SHA")
        repo = re.search(r"\brepository:\s*['\"]?((?:\$\{\{\s*github\.repository_owner\s*\}\}|[\w.-]+)/[\w.-]+)",
                         step)
        name = OWNER_EXPR.sub(own.split("/")[0] + "/", repo.group(1)) if repo else ""
        if repo and name != own:
            ref = re.search(r"\bref:\s*['\"]?(\$\{\{[^}]*\}\}|[^\s'\"#]+)", step)
            value = ref.group(1) if ref else "its default branch"
            expr = REF_EXPR.match(value)
            if expr and expr.group(1) in refs and root is not None:
                file = refs[expr.group(1)]
                held = pinned_in(root, file)
                if not (SHA.match(held) or VERSION.match(held)):
                    failures.append(f"S5: {path}: checks out {name} at {held or 'nothing'} ({file}): "
                                    "not a released version or a full SHA")
                continue
            if not (SHA.match(value) or VERSION.match(value)):
                failures.append(f"S5: {path}: checks out {name} at {value}: not a "
                                "released version or a full SHA")
    return failures


def check_pins(root: Path, cfg: dict) -> list[str]:
    failures = []
    own = cfg["repository"]
    for path in tracked(root):
        name = Path(path).name
        text = text_of(root, path)
        if text is None:
            continue
        if name == "Cargo.toml":
            failures += cargo_pins(path, text)
        elif name == "pyproject.toml" and not matches(path, cfg.get("pins_skip", [])):
            failures += pyproject_pins(path, text)
        elif path.startswith(".github/workflows/") and name.endswith((".yml", ".yaml")):
            failures += workflow_pins(path, text, own, cfg.get("pins_refs", {}), root)
    listed = cfg.get("pins_allowlist")
    allowed: list[str] = []
    if listed and (root / listed).exists():
        for n, line in enumerate((root / listed).read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip() or line.startswith("#"):
                continue
            entry, _, why = line.partition(" # ")
            if not MARKER.search(why) or not MARKER.search(why).group(2):
                failures.append(f"S5: {listed}:{n}: an exception with no `INTERIM(vNN): reason`")
            allowed.append(entry.strip())
    return [f for f in failures if not any(a and a in f for a in allowed)]
