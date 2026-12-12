"""S7's conformance clause: every crate in `store_crates` runs the shared
store suite (`meridian_changes::conformance::suite`) from a test of its own,
under `tests/`, outside a comment, so a store that skips it turns the gate
red; and runs it through a hook of its own (`impl Writes for ..`, the
suite's `conformance::Writes`), so the suite runs the store's own writes,
not the helper alone (review A1 F2). A store the suite does not reach today
has no exception: it joins the suite when it joins `store_crates`."""

from __future__ import annotations

import re
from pathlib import Path

from .blocking import crate_dirs
from .transactions import lexed

SUITE = re.compile(r"\bconformance\s*::\s*suite\s*\(")
HOOK = re.compile(r"\bimpl\s+(?:[\w:]*::)?Writes\s+for\b")


def check_conformance(root: Path, cfg: dict) -> list[str]:
    found = []
    for package, at in zip(cfg.get("store_crates", []), crate_dirs(root, cfg.get("store_crates", []))):
        if at.startswith("<"):
            found.append(f"S7: store_crates names {package}: no crates/*/Cargo.toml has that name")
            continue
        tests = [lexed(test.read_text(encoding="utf-8"))[1] for test in sorted((root / at / "tests").rglob("*.rs"))]
        if not any(SUITE.search(code) for code in tests):
            found.append(f"S7: {package} ({at}) does not run the shared store suite: no test under "
                         f"{at}/tests calls meridian_changes::conformance::suite (CLAUDE.md, S7)")
        elif not any(HOOK.search(code) for code in tests):
            found.append(f"S7: {package} ({at}) runs the shared store suite with no hook of its own: no test "
                         f"under {at}/tests implements meridian_changes::conformance::Writes, so the suite runs "
                         "the helper alone and none of the store's writes (review A1 F2)")
    return found
