"""S13: a store crate's shipped code blocks no async worker. Each call of
`std::thread::sleep` (a bare `sleep` its `use` brings from std::thread
included; tokio's `sleep` is not one) and of tokio's `block_in_place`, per
file, counted against the baseline: a file not listed may have none, and no
file's count rises."""

from __future__ import annotations

import tomllib
from pathlib import Path

from .rust import shipped_files, sites

SITES = ("std::thread::sleep", "meridian_clock::wait_on_own_thread", "tokio::task::block_in_place")
HEADER = ("# S13: each store crate file's blocking calls, thread::sleep and block_in_place "
          "(tools/code_structure.py blocking).\n# Lowered as each moves; never raised, and a file "
          "not listed has none (CLAUDE.md, \"Code structure\").\n")


def crate_dirs(root: Path, packages: list[str]) -> list[str]:
    """The directory of each package named, read from its Cargo.toml."""
    found = {}
    for manifest in sorted(root.glob("crates/*/Cargo.toml")):
        name = tomllib.loads(manifest.read_text(encoding="utf-8")).get("package", {}).get("name")
        found[name] = manifest.parent.relative_to(root).as_posix()
    return [found.get(package, f"<no crate {package}>") for package in packages]


def blocking_counts(root: Path, cfg: dict) -> dict[str, int]:
    dirs = crate_dirs(root, cfg.get("store_crates", []))
    found = {path: len(sites(code, SITES))
             for path, code in shipped_files(root, [d for d in dirs if not d.startswith("<")]).items()}
    return {path: n for path, n in found.items() if n}


def read_rows(text: str) -> dict[str, int]:
    return {line.split("\t")[0]: int(line.split("\t")[1]) for line in text.splitlines()
            if line.strip() and not line.startswith("#")}


def check_blocking(root: Path, cfg: dict, write: bool = False) -> list[str]:
    at = root / cfg["blocking_baseline"]
    missing = [d for d in crate_dirs(root, cfg.get("store_crates", [])) if d.startswith("<")]
    if missing:
        return [f"S13: store_crates names {', '.join(missing)}: no crates/*/Cargo.toml has that name"]
    found = blocking_counts(root, cfg)
    if write:
        held = read_rows(at.read_text(encoding="utf-8")) if at.exists() else None
        rows = found if held is None else {p: min(n, held[p]) for p, n in found.items() if p in held}
        at.write_text(HEADER + "".join(f"{p}\t{n}\n" for p, n in sorted(rows.items())), encoding="utf-8")
        return []
    held = read_rows(at.read_text(encoding="utf-8")) if at.exists() else {}
    failures = []
    for path, n in sorted(found.items()):
        if n > held.get(path, 0):
            failures.append(f"S13: {path} has {n} blocking calls, above its {held.get(path, 0)} in "
                            f"{cfg['blocking_baseline']}: a store's work waits without holding a worker "
                            "(tokio's sleep, spawn_blocking)")
    for path, n in sorted(held.items()):
        if found.get(path, 0) < n:
            failures.append(f"S13: {path} has {found.get(path, 0)} blocking calls, below its {n}: lower "
                            f"{cfg['blocking_baseline']} (`python3 tools/code_structure.py blocking "
                            "--write`) with a `Baseline-Change:` trailer")
    return failures
