"""S2: a hand-written file over the limit."""

from __future__ import annotations

from pathlib import Path

from .common import LIMIT, matches, text_of, tracked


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


def check_size(root: Path, cfg: dict) -> list[str]:
    held = read_size_baseline(root, cfg)
    warnings = []
    for path, lines in sorted(sizes(root, cfg).items()):
        if path not in held:
            warnings.append(f"S2: {path} has {lines} lines, over {LIMIT}, and is not in "
                            f"{cfg['size_baseline']}: split it")
        elif lines > held[path]:
            warnings.append(f"S2: {path} grew from {held[path]} to {lines} lines, over {LIMIT}; "
                            "from v31b this needs a `Size-Exception:` trailer")
    return warnings
