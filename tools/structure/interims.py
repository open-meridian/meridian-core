"""S4: the INTERIM(vNN) markers and their register."""

from __future__ import annotations

from pathlib import Path

from .common import MARKER, OWN_FILES, git, matches, text_of, tracked, version_key


def markers(root: Path, files: list[str], skip: list[str]) -> tuple[list[tuple[str, str, str]], list[str]]:
    """Each marker as (version, place, reason), and each one naming no reason
    said. A marker naming no reason is held too, with an empty reason: it is
    still due at its version, and how many there are only goes down."""
    found, malformed = [], []
    for path in files:
        if matches(path, skip):
            continue
        text = text_of(root, path)
        if text is None or "INTERIM(v" not in text:
            continue
        for n, line in enumerate(text.splitlines(), 1):
            for m in MARKER.finditer(line):
                if not m.group(2):
                    malformed.append(f"S4: {path}:{n}: INTERIM({m.group(1)}) names no reason; "
                                     f"write `INTERIM({m.group(1)}): <why, and what ends it>`")
                    found.append((m.group(1), f"{path}:{n}", ""))
                    continue
                reason = m.group(2)[1:].strip().rstrip("*/#-> \"").strip()
                found.append((m.group(1), f"{path}:{n}", reason))
    return found, malformed


def register(found: list[tuple[str, str, str]], version: str, lines_too: bool = True) -> str:
    """With lines_too false a marker's place is its file alone, so an edit
    above a marker leaves the register as it was."""
    lines = [f"# Interims (S4), generated from the INTERIM(vNN) markers by "
             f"`tools/code_structure.py interims --write`. Roadmap version: {version}.",
             "# version\tplace\treason"]
    rows = [(v, place if lines_too else place.rsplit(":", 1)[0], reason) for v, place, reason in found]
    for v, place, reason in sorted(rows, key=lambda f: (version_key(f[0]), f[1], f[2])):
        lines.append(f"{v}\t{place}\t{reason}")
    return "\n".join(lines) + "\n"


def check_interims(root: Path, cfg: dict, write: bool, warnings: list[str] | None = None) -> list[str]:
    """What fails; each marker naming no reason goes into `warnings`, and
    check_baselines holds their number to the base's."""
    version = cfg["roadmap_version"]
    version_key(version)
    out = root / cfg["interims_register"]
    found, unreasoned = markers(root, tracked(root), [cfg["interims_register"], *OWN_FILES])
    if warnings is not None:
        warnings += unreasoned
    failures = []
    for v, place, reason in found:
        if version_key(v) <= version_key(version):
            failures.append(f"S4: {place}: INTERIM({v}) is due: the roadmap version is {version}. "
                            "End the stop-gap, or move its version with the product owner's word "
                            "and a trailer saying so")
    wanted = register(found, version, cfg.get("interims_register_lines", True))
    if write:
        out.write_text(wanted, encoding="utf-8")
    elif text_of(root, cfg["interims_register"]) != wanted:
        failures.append(f"S4: {cfg['interims_register']} is not the markers' register; run "
                        "`python3 tools/code_structure.py interims --write`")
    return failures


def moved_interims(root: Path, cfg: dict, base: str) -> list[tuple[str, str, str]]:
    """Each marker now at a later version than the base's register held it,
    as (place, version then, version now). A marker is the same one when its
    file and reason are."""
    then: dict[tuple[str, str], str] = {}
    for line in git(root, "show", f"{base}:{cfg['interims_register']}").splitlines():
        parts = line.split("\t")
        if line.startswith("#") or len(parts) != 3:
            continue
        version, place, reason = parts
        then[(place.rsplit(":", 1)[0], reason)] = version
    found, _ = markers(root, tracked(root), [cfg["interims_register"], *OWN_FILES])
    moved = []
    for version, place, reason in found:
        was = then.get((place.rsplit(":", 1)[0], reason))
        if was and version_key(version) > version_key(was):
            moved.append((place, was, version))
    return moved
