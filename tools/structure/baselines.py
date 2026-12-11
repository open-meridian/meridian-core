"""Baselines and allowlists change in the open."""

from __future__ import annotations

import tomllib
from pathlib import Path

from .common import OWN_FILES, TRAILER, change_base, git, renamed_from, text_of, tracked
from .blocking import read_rows
from .interims import markers, moved_interims
from .shellouts import read_kinds
from .size import read_size_baseline


CONFIG = "tools/code-structure.toml"


def check_baselines(root: Path, cfg: dict, base: str) -> list[str]:
    files = [cfg["size_baseline"], cfg["interims_register"]]
    for key in ("pins_allowlist", "clock_baseline", "blocking_baseline", "transactions_baseline"):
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
        # A file renamed since the merge base keeps its row's figure at its new path.
        since = change_base(root, base)
        moved = renamed_from(root, since) if since else {}
        for path, lines in read_size_baseline(root, cfg).items():
            if lines > old.get(path, old.get(moved.get(path, ""), 0)):
                failures.append(f"S2: {cfg['size_baseline']} raises {path} to {lines}; it only goes down")
    # S12's, S13's and S6's ratchets: no row rises, and a file not listed may
    # not join; a ratchet new on this branch starts at today's figures.
    for rule, key in (("S12", "clock_baseline"), ("S13", "blocking_baseline"), ("S6", "transactions_baseline")):
        name = cfg.get(key)
        was = git(root, "show", f"{base}:{name}") if name in watched else ""
        if was:
            old = read_rows(was)
            for path, figure in read_rows(text_of(root, name) or "").items():
                if figure > old.get(path, 0):
                    failures.append(f"{rule}: {name} raises {path} to {figure}; it only goes down")
    # S2's exemptions and stop-gaps are its bounds: a change to either is said in
    # a trailer, a new entry by name, and a stop-gap's lines only go down.
    was_cfg = git(root, "show", f"{base}:{CONFIG}")
    if was_cfg:
        then = tomllib.loads(was_cfg)
        # S7's run-elsewhere targets likewise: a target joins in the open; and
        # S11's exceptions, each new one named.
        for rule, key, name in (("S2", "size_exempt", lambda e: e),
                                ("S2", "size_interim", lambda e: e.get("path", "")),
                                ("S7", "ignored_run_by", lambda e: e),
                                ("S11", "write_path_exceptions", lambda e: e.get("topic", ""))):
            before, after = then.get(key, []), cfg.get(key, [])
            if before == after:
                continue
            if not trailers:
                failures.append(f"{rule}: {CONFIG}'s {key} changed with no `{TRAILER}` trailer saying why")
            for entry in after:
                if entry not in before and not any(str(name(entry)) in line for line in trailers):
                    failures.append(f"{rule}: {name(entry)} is new in {CONFIG}'s {key} with no `{TRAILER}` "
                                    "trailer line naming it")
        # S13's scope: a store crate leaves it in the open.
        for crate in sorted(set(then.get("store_crates", [])) - set(cfg.get("store_crates", []))):
            if not any(crate in line for line in trailers):
                failures.append(f"S13: {crate} left {CONFIG}'s store_crates with no `{TRAILER}` "
                                "trailer line naming it")
        # S11's write paths: one leaves the list in the open, as a store crate does.
        for glob in sorted(set(then.get("write_paths", [])) - set(cfg.get("write_paths", []))):
            if not any(glob in line for line in trailers):
                failures.append(f"S11: write_paths no longer lists {glob}, with no `{TRAILER}` trailer "
                                "line naming it; a write path stays listed while it writes")
        held = {e.get("path"): e.get("lines") for e in then.get("size_interim", [])}
        for entry in cfg.get("size_interim", []):
            was = held.get(entry.get("path"))
            if isinstance(was, int) and isinstance(entry.get("lines"), int) and entry["lines"] > was:
                failures.append(f"S2: {CONFIG}'s size_interim raises {entry['path']} to {entry['lines']}; "
                                "it only goes down")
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
