"""S2: a hand-written file over the limit, per change against the merge base."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

from .common import (LIMIT, MARKER, change_base, git, matches, range_lines, renamed_from, text_of,
                     tracked)


def sizes(root: Path, cfg: dict) -> dict[str, int]:
    out = {}
    for path in tracked(root):
        if matches(path, cfg.get("size_exempt", [])):
            continue
        text = text_of(root, path)
        if text is not None:
            lines = text.count("\n")
            if lines > LIMIT:
                out[path] = lines
    return out


def read_size_baseline(root: Path, cfg: dict) -> dict[str, int]:
    held = {}
    for line in (root / cfg["size_baseline"]).read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.startswith("#"):
            path, lines = line.split("\t")
            held[path] = int(lines)
    return held


SIZE_EXCEPTION = re.compile(r"^Size-Exception:\s*(\S+?):\s+(\S.*)$")


def lines_at(root: Path, rev: str, path: str) -> int | None:
    """`path`'s lines at `rev`, or None where it is not there (or not text)."""
    out = subprocess.run(["git", "-C", str(root), "show", f"{rev}:{path}"], capture_output=True)
    if out.returncode != 0:
        return None
    try:
        return out.stdout.decode("utf-8").count("\n")
    except UnicodeDecodeError:
        return None


def size_interims(cfg: dict) -> dict[str, dict]:
    """The files `size_interim` holds over the limit until a stop-gap ends,
    each by its path: its `lines`, and `why`, its INTERIM(vNN): reason."""
    return {entry.get("path", ""): entry for entry in cfg.get("size_interim", [])}


def check_size_interims(root: Path, cfg: dict) -> list[str]:
    """An entry of `size_interim` is a registered stop-gap, stricter than a
    row: its file stays at its lines, trailer or not, and the figure follows
    the file down. It names its INTERIM(vNN): reason, and a file at or under
    the limit has no entry."""
    failures = []
    for path, entry in sorted(size_interims(cfg).items()):
        marker = MARKER.search(str(entry.get("why", "")))
        if not marker or not marker.group(2):
            failures.append(f"S2: size_interim's {path} names no `INTERIM(vNN): reason` in `why`; an entry "
                            "is a registered stop-gap")
        text = text_of(root, path) if (root / path).is_file() else None
        now = text.count("\n") if text is not None else None
        held = entry.get("lines")
        if now is None or now <= LIMIT:
            failures.append(f"S2: size_interim's {path} is {'not here' if now is None else f'{now} lines'}, "
                            f"at or under {LIMIT}: remove its entry")
        elif not isinstance(held, int) or now > held:
            failures.append(f"S2: {path} has {now} lines, and size_interim holds it at {held}; it cannot "
                            "grow, with or without a `Size-Exception:` line")
        elif now < held:
            failures.append(f"S2: {path} has {now} lines, under the {held} size_interim holds it at: "
                            f"lower its entry to {now}")
    return failures


def check_size(root: Path, cfg: dict, base: str) -> tuple[list[str], list[str]]:
    """S2, per change: against the merge base with `base`, a listed file may
    grow only where a `Size-Exception: <path>: <reason>` line in the change's
    commits names it; a new file over the limit, or one that crosses it, has
    no trailer route. A file `size_interim` holds stays at its lines. The
    failures, and a note per row the file has passed, so the gap is seen."""
    since = change_base(root, base)
    if since is None:
        return [f"S2: the base {base} is not a commit here, so what changed cannot be read: fetch it"], []
    held = read_size_baseline(root, cfg)
    listed = set(held)
    was = git(root, "show", f"{since}:{cfg['size_baseline']}")
    listed |= {l.split("\t")[0] for l in was.splitlines() if l.strip() and not l.startswith("#")}
    interims = size_interims(cfg)
    failures, named = check_size_interims(root, cfg), set()
    for line in range_lines(root, base, "Size-Exception:"):
        m = SIZE_EXCEPTION.match(line)
        if not m:
            failures.append(f"S2: `{line}` is not `Size-Exception: <path>: <reason>`, one line per file")
        elif m.group(1) not in listed:
            failures.append(f"S2: `{line}` names {m.group(1)}, which has no row in {cfg['size_baseline']}; "
                            "only a listed file may grow, and any other is split")
        else:
            named.add(m.group(1))
    moved = renamed_from(root, since)
    now = sizes(root, cfg)
    for path, lines in sorted(now.items()):
        if path in interims:
            continue
        before = lines_at(root, since, moved.get(path, path))
        if before is None or before <= LIMIT:
            how = "is new" if before is None else f"had {before} at the merge base"
            failures.append(f"S2: {path} has {lines} lines, over {LIMIT}, and {how}: a file under the "
                            "limit stays under it, with no trailer route; split it")
        elif path not in held:
            failures.append(f"S2: {path} has {lines} lines, over {LIMIT}, and is not in "
                            f"{cfg['size_baseline']}: split it")
        elif lines > before and path not in named:
            failures.append(f"S2: {path} grew from {before} to {lines} lines in this change, over {LIMIT}; "
                            f"a line `Size-Exception: {path}: <reason>` in its commits names a growth")
    notes = [f"S2: {path} has {now[path]} lines today; its row is {row}"
             for path, row in sorted(held.items()) if now.get(path, 0) > row]
    return failures, notes
