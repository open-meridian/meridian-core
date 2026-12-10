"""S10: licences by layer, and the notices each image ships."""

from __future__ import annotations

import posixpath
import re
import tomllib
from pathlib import Path

from .common import matches, text_of, tracked

COPYLEFT = re.compile(r"GNU (Affero )?General Public License|SPDX-License-Identifier:\s*\(?\s*A?GPL")


def check_licences(root: Path, cfg: dict) -> list[str]:
    """What licence_scan names ships under Apache-2.0, whatever this
    repository's own licence: no GPL or AGPL text in it. With notice set,
    NOTICE ships beside LICENSE."""
    failures = []
    files = tracked(root)
    if cfg.get("notice") and "NOTICE" not in files:
        failures.append("S10: no NOTICE beside LICENSE")
    for path in files:
        if path == "LICENSE" or not matches(path, cfg.get("licence_scan", [])):
            continue
        text = text_of(root, path)
        if text and COPYLEFT.search(text):
            failures.append(f"S10: {path} carries a GPL or AGPL licence, and it ships under "
                            "Apache-2.0")
    return failures + crate_licences(root, files) + image_notices(root, cfg)


COPYLEFT_SPDX = re.compile(r"\bA?GPL")


def crate_licences(root: Path, files: list[str]) -> list[str]:
    """A crate whose licence is not GPL or AGPL (Apache-2.0, say) holds no
    GPL or AGPL text and depends on no crate of this repository that is GPL
    or AGPL: what it links is shipped with it. Dev-dependencies ship nothing."""
    manifests = {p: tomllib.loads(text_of(root, p) or "") for p in files if Path(p).name == "Cargo.toml"}
    workspace = manifests.get("Cargo.toml", {}).get("workspace", {}).get("package", {}).get("license", "")

    def licence(data: dict) -> str:
        held = data.get("package", {}).get("license", "")
        return workspace if isinstance(held, dict) and held.get("workspace") else str(held)

    crates = {posixpath.dirname(p): (data, licence(data)) for p, data in manifests.items()
              if "package" in data}
    failures = []
    for here, (data, own) in sorted(crates.items()):
        if not own or COPYLEFT_SPDX.search(own):
            continue
        name = data["package"].get("name", here)
        prefix = f"{here}/" if here else ""
        for path in files:
            if path.startswith(prefix) and not any(path.startswith(f"{d}/") for d in crates
                                                   if d != here and d.startswith(prefix)):
                text = text_of(root, path)
                if text and COPYLEFT.search(text):
                    failures.append(f"S10: {path} carries a GPL or AGPL licence, in {name}, "
                                    f"which ships under {own}")
        for key in ("dependencies", "build-dependencies"):
            for dep, spec in data.get(key, {}).items():
                if not isinstance(spec, dict) or "path" not in spec:
                    continue
                at = posixpath.normpath(posixpath.join(here, str(spec["path"])))
                theirs = crates.get("" if at == "." else at, ({}, ""))[1]
                if COPYLEFT_SPDX.search(theirs):
                    failures.append(f"S10: {name} ({own}) depends on {dep} ({theirs}) in [{key}]: "
                                    f"what it links ships under {theirs}")
    return failures


def dockerfile_stages(text: str) -> dict[str, list[str]]:
    """Each named stage's instructions, one per entry, continuations joined."""
    stages: dict[str, list[str]] = {}
    current: list[str] | None = None
    joined, held = [], ""
    for line in text.splitlines():
        if not held and line.lstrip().startswith("#"):
            continue
        held += line.rstrip()
        if held.endswith("\\"):
            held = held[:-1] + " "
            continue
        joined.append(held.strip())
        held = ""
    for instruction in joined:
        m = re.match(r"FROM\s+\S+(?:\s+AS\s+(\S+))?", instruction, re.I)
        if m:
            current = stages.setdefault(m.group(1) or "", [])
        elif current is not None and instruction:
            current.append(instruction)
    return stages


def image_notices(root: Path, cfg: dict) -> list[str]:
    """Each image named in `notices` ships the licence and notice files it
    names: `FILE` copied from the build context, `STAGE:PATH` copied from
    another stage (a bundled component's own)."""
    failures = []
    for entry in cfg.get("notices", []):
        dockerfile, stage = entry["dockerfile"], entry["stage"]
        instructions = dockerfile_stages(text_of(root, dockerfile) or "").get(stage)
        if instructions is None:
            failures.append(f"S10: {dockerfile} has no stage {stage!r} to hold its notices")
            continue
        copied: set[tuple[str, str]] = set()
        for instruction in instructions:
            words = instruction.split()
            if not words or words[0].upper() != "COPY":
                continue
            source = next((w.split("=", 1)[1] for w in words if w.startswith("--from=")), "")
            paths = [w for w in words[1:] if not w.startswith("--")]
            copied |= {(source, p) for p in paths[:-1]}
        for wanted in entry["files"]:
            source, _, path = wanted.rpartition(":")
            if (source, path) not in copied:
                where = f" from the {source} stage" if source else ""
                failures.append(f"S10: {dockerfile}'s {stage} image ships no {path}{where}: COPY it "
                                "into the image beside what it ships")
            elif not source and not (root / path).is_file():
                failures.append(f"S10: {dockerfile}'s {stage} image copies {path}, which is not here")
    return failures
