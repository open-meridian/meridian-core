"""S7's conformance clause: every crate in `store_crates` runs the shared
store suite (`meridian_changes::conformance::suite`) from a test of its own,
under `tests/`, outside a comment, so a store that skips it turns the gate
red. A store the suite does not reach today has no exception: it joins the
suite when it joins `store_crates`."""

from __future__ import annotations

import re
from pathlib import Path

from .blocking import crate_dirs
from .transactions import lexed

SUITE = re.compile(r"\bconformance\s*::\s*suite\s*\(")


def check_conformance(root: Path, cfg: dict) -> list[str]:
    found = []
    for package, at in zip(cfg.get("store_crates", []), crate_dirs(root, cfg.get("store_crates", []))):
        if at.startswith("<"):
            found.append(f"S7: store_crates names {package}: no crates/*/Cargo.toml has that name")
            continue
        runs = any(SUITE.search(lexed(test.read_text(encoding="utf-8"))[1])
                   for test in sorted((root / at / "tests").rglob("*.rs")))
        if not runs:
            found.append(f"S7: {package} ({at}) does not run the shared store suite: no test under "
                         f"{at}/tests calls meridian_changes::conformance::suite (CLAUDE.md, S7)")
    return found
