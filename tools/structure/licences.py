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
    return (failures + crate_licences(root, files) + image_notices(root, cfg)
            + published_images(root, cfg) + generated_notices(root, cfg, files)
            + notices_extra(root, cfg) + chart_notices(root, cfg) + licence_lists(root, cfg))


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
    return {name: instructions for name, (_, instructions) in dockerfile_stage_bases(text).items()}


def dockerfile_stage_bases(text: str) -> dict[str, tuple[str, list[str]]]:
    """Each named stage's base (what it is FROM) and its instructions."""
    stages: dict[str, tuple[str, list[str]]] = {}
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
        m = re.match(r"FROM\s+(?:--\S+\s+)*(\S+)(?:\s+AS\s+(\S+))?", instruction, re.I)
        if m:
            current = stages.setdefault(m.group(2) or "", (m.group(1), []))[1]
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


PUBLISHED = re.compile(r"ghcr\.io/open-meridian/(meridian-[a-z0-9-]+)")


def published_images(root: Path, cfg: dict) -> list[str]:
    """Every image the publish workflow (`notices_published`) names is one
    `notices` says what it ships: an image added to publish without its
    notices fails here, before it is ever pushed."""
    workflow = cfg.get("notices_published")
    if not workflow:
        return []
    named = set(PUBLISHED.findall(text_of(root, workflow) or ""))
    listed = {entry.get("image") for entry in cfg.get("notices", [])}
    return [f"S10: {workflow} publishes {image}, and no [[notices]] entry says what it ships: "
            "add one naming its Dockerfile's stage, its licence and notice files and its "
            "generated third-party notices" for image in sorted(named - listed)]


def copies(instructions: list[str]) -> set[tuple[str, str]]:
    """Each (stage, source) a stage's COPY instructions copy."""
    copied: set[tuple[str, str]] = set()
    for instruction in instructions:
        words = instruction.split()
        if not words or words[0].upper() != "COPY":
            continue
        source = next((w.split("=", 1)[1] for w in words if w.startswith("--from=")), "")
        paths = [w for w in words[1:] if not w.startswith("--")]
        copied |= {(source, p) for p in paths[:-1]}
    return copied


def generated_notices(root: Path, cfg: dict, files: list[str]) -> list[str]:
    """With `notices_generators` set, an image built on anything but scratch
    ships third-party notices one of the generators wrote in its build
    (`generated`, a `STAGE:PATH` the image copies), never a file written by
    hand: the stage it comes from runs or copies a generator, and no file of
    that name is in the repository to copy instead."""
    generators = cfg.get("notices_generators") or []
    if not generators:
        return []
    failures = []
    names = {posixpath.basename(p) for p in files}
    for entry in cfg.get("notices", []):
        dockerfile, stage = entry["dockerfile"], entry["stage"]
        stages = dockerfile_stage_bases(text_of(root, dockerfile) or "")
        if stage not in stages:
            continue  # image_notices says so
        base, instructions = stages[stage]
        wanted = entry.get("generated")
        if not wanted:
            if base.lower() != "scratch":
                failures.append(f"S10: {dockerfile}'s {stage} image is built on {base}, and its entry "
                                "names no generated third-party notices (`generated`) for what that "
                                "holds")
            continue
        source, _, path = wanted.rpartition(":")
        if not source or (source, path) not in copies(instructions):
            failures.append(f"S10: {dockerfile}'s {stage} image does not COPY its generated notices "
                            f"{path} from the stage that writes them (`generated` is STAGE:PATH)")
            continue
        writer = stages.get(source)
        if writer is None or not any(g in i for i in writer[1] for g in generators):
            failures.append(f"S10: {dockerfile}'s {source} stage, where {stage}'s notices come from, "
                            f"runs no generator ({', '.join(generators)}): notices are generated in "
                            "the build, never written by hand")
        if posixpath.basename(path) in names:
            held = sorted(p for p in files if posixpath.basename(p) == posixpath.basename(path))
            failures.append(f"S10: {', '.join(held)} is in the repository: {posixpath.basename(path)} "
                            "is generated in the image's build, never kept or written by hand")
    return failures


def notices_extra(root: Path, cfg: dict) -> list[str]:
    """Each row of `notices_extra` (crate, version, file, what it is) names a
    crate at a version Cargo.lock holds, and a file that is here (or
    `crate:<path>`, one the crate's package carries): once the lock moves the
    crate, the file is read again for the new version, never carried over."""
    table = cfg.get("notices_extra")
    if not table:
        return []
    lock = tomllib.loads(text_of(root, "Cargo.lock") or "")
    held = {(p.get("name"), p.get("version")) for p in lock.get("package", [])}
    failures = []
    for n, line in enumerate((text_of(root, table) or "").splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cols = line.split("\t")
        if len(cols) != 4 or not all(c.strip() for c in cols):
            failures.append(f"S10: {table}:{n} is not crate, version, file and what it is, tab-separated")
            continue
        crate, version, file, _ = cols
        if (crate, version) not in held:
            failures.append(f"S10: {table}:{n} names {crate} {version}, which Cargo.lock does not hold: "
                            f"read {file} again for the version it holds, and name that")
        if not file.startswith("crate:") and not (root / file).is_file():
            failures.append(f"S10: {table}:{n} names {file}, which is not here")
    return failures


def chart_notices(root: Path, cfg: dict) -> list[str]:
    """The chart (`notices_chart`) carries the repository's LICENSE and NOTICE,
    byte for byte: copies, so `helm package` takes them, kept equal here."""
    chart = cfg.get("notices_chart")
    if not chart:
        return []
    failures = []
    for name in ("LICENSE", "NOTICE"):
        mine, theirs = root / name, root / chart / name
        if not theirs.is_file():
            failures.append(f"S10: {chart} carries no {name}: copy the repository's into it")
        elif mine.is_file() and mine.read_bytes() != theirs.read_bytes():
            failures.append(f"S10: {chart}/{name} is not the repository's {name}: copy it again")
    return failures


def licence_lists(root: Path, cfg: dict) -> list[str]:
    """The licence lists `licence_lists` names (`FILE:dotted.key`) agree: the
    gate's allow-list and the notices generator's accepted list are one list."""
    named = cfg.get("licence_lists") or []
    found: dict[str, list[str]] = {}
    failures = []
    for spec in named:
        path, _, key = spec.partition(":")
        value: object = tomllib.loads(text_of(root, path) or "")
        for part in key.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        if not isinstance(value, list):
            failures.append(f"S10: {path} has no list at {key}")
            continue
        found[spec] = [str(v) for v in value]
    lists = list(found.items())
    for spec, value in lists[1:]:
        first, theirs = lists[0]
        if set(value) != set(theirs):
            failures.append(f"S10: {spec} ({', '.join(sorted(set(value) ^ set(theirs)))} differ) is not "
                            f"{first}: the licences allowed and the licences accepted are one list")
    return failures
