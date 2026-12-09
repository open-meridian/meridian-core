"""Baselines and allowlists change in the open."""

from __future__ import annotations

import tomllib
from pathlib import Path

from .common import OWN_FILES, TRAILER, git, text_of, tracked
from .interims import markers, moved_interims
from .shellouts import read_kinds
from .size import read_size_baseline


# INTERIM(v31b): the crate split's map (tools/crate_split.py), read so a file it moves keeps its size row's figure at its new path; deleted with the map.
SPLIT_MAP = "tools/crate-split.toml"


def split_moves(root: Path) -> dict[str, str]:
    """Each path the crate split's map moves a whole file to, and where from."""
    text = text_of(root, SPLIT_MAP)
    if not text:
        return {}
    return {entry["to"]: entry["from"] for entry in tomllib.loads(text).get("move", [])}


def check_baselines(root: Path, cfg: dict, base: str) -> list[str]:
    files = [cfg["size_baseline"], cfg["interims_register"]]
    for key in ("pins_allowlist",):
        if cfg.get(key):
            files.append(cfg[key])
    if cfg.get("shellouts"):
        files.append(cfg["shellouts"]["kinds"])
    if cfg.get("output_baseline"):
        files.append(cfg["output_baseline"])
    if not git(root, "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}"):
        return [f"the base {base} is not a commit here, so what changed cannot be read: fetch it"]
    changed = set(git(root, "diff", "--name-only", f"{base}...HEAD").split())
    watched = [f for f in files if f in changed and f != cfg["interims_register"]]
    failures = []
    trailers = [line for line in git(root, "log", "--format=%B", f"{base}..HEAD").splitlines()
                if line.startswith(TRAILER)]
    if watched and not trailers:
        failures.append(f"{', '.join(watched)} changed with no `{TRAILER}` trailer saying why")
    kinds_at = cfg.get("shellouts", {}).get("kinds")
    was = git(root, "show", f"{base}:{kinds_at}") if kinds_at in watched else ""
    if was:
        before, after = read_kinds(was), read_kinds(text_of(root, kinds_at) or "")
        for kind in sorted(set(after) - set(before)):
            if not after[kind]:
                failures.append(f"S9: {kinds_at}: `{kind}` is new and gives no reason; a new kind "
                                "enters with its reason")
            if not any(kind in line for line in trailers):
                failures.append(f"S9: `{kind}` is new in {kinds_at} with no `{TRAILER}` trailer line "
                                "naming it")
        unexplained = [sum(1 for reason in kinds.values() if not reason) for kinds in (before, after)]
        if unexplained[1] > unexplained[0]:
            failures.append(f"S9: {kinds_at} lists {unexplained[1]} kinds with no reason, up from "
                            f"{unexplained[0]}; that number only goes down")
    # A baseline new on this branch starts at today's figures: nothing to rise from.
    was = git(root, "show", f"{base}:{cfg['size_baseline']}")
    if cfg["size_baseline"] in watched and was:
        old = {l.split("\t")[0]: int(l.split("\t")[1]) for l in was.splitlines()
               if l.strip() and not l.startswith("#")}
        moved = split_moves(root)
        for path, lines in read_size_baseline(root, cfg).items():
            if lines > old.get(path, old.get(moved.get(path, ""), 0)):
                failures.append(f"S2: {cfg['size_baseline']} raises {path} to {lines}; it only goes down")
    # The output budget (src/budget.rs measures it): each figure only goes down.
    at = cfg.get("output_baseline")
    was = git(root, "show", f"{base}:{at}") if at in watched else ""
    if was:
        def figures(text: str) -> dict[str, int]:
            return {l.split("\t")[0]: int(l.split("\t")[1]) for l in text.splitlines()
                    if l.strip() and not l.startswith("#")}
        old, new = figures(was), figures(text_of(root, at) or "")
        for name, figure in new.items():
            if name in old and figure > old[name]:
                failures.append(f"output: {at} raises {name} to {figure}; it only goes down")
    # The markers naming no reason: their number only goes down.
    was = git(root, "show", f"{base}:{cfg['interims_register']}")
    if was:
        before = sum(1 for line in was.splitlines()
                     if not line.startswith("#") and len(line.split("\t")) == 3
                     and not line.split("\t")[2].strip())
        found, _ = markers(root, tracked(root), [cfg["interims_register"], *OWN_FILES])
        now = sum(1 for _, _, reason in found if not reason)
        if now > before:
            failures.append(f"S4: {now} INTERIM markers name no reason, up from {before}; that number "
                            "only goes down: write `INTERIM(vNN): reason`")
    for place, was, now in moved_interims(root, cfg, base):
        if not any(f"INTERIM({was})" in line for line in trailers):
            failures.append(f"S4: {place}: INTERIM({was}) moved to INTERIM({now}) with no "
                            f"`{TRAILER}` trailer line naming INTERIM({was}); moving a marker's "
                            "version needs the product owner's word and a trailer saying so")
    return failures
