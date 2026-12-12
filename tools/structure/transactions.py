"""S6: transactions in one place. A crate's shipped code opens a database
transaction only through the one helper module (`transaction_helper`): no
`.transaction()`, `.build_transaction()` or `.savepoint(..)` call and no
`BEGIN`, `START TRANSACTION`, `COMMIT`, `ROLLBACK` or `SAVEPOINT` statement
text anywhere else, counted per file against the ratchet
(`transactions_baseline`) while the stores move onto it: a file not listed
may have none, and no row rises. And rule 1, a connection is held only
while its own statements run: the helper module uses no bus, HTTP or timer,
a closure handed to it (`transaction::write(..)`, `transaction::read(..)`,
their `_ending` and `_async` forms) neither sleeps nor calls the bus, and the
helper's crate holds clippy's `disallowed-methods` to the same (its
`clippy.toml` names each of `RULE_1`)."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

from .blocking import read_rows
from .rust import TEST_MODULE, bindings, paths, shipped_files

OPENS = re.compile(r"\.\s*(?:build_transaction|transaction)\s*\(\s*\)|\.\s*savepoint\s*\(")
STATEMENT = re.compile(r'"\s*(?:BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|SAVEPOINT)\b')
# What may not run while a transaction holds its connection: a timer, the
# bus, an HTTP client, by the path the code names.
HELD = ("std::thread::sleep", "tokio::time::", "meridian_bus::", "async_nats::", "reqwest::", "hyper::")
# A bus reached through a value (`bus.call(..)`, `self.bus.publish(..)`).
BUS_VALUE = re.compile(r"\bbus\s*\.\s*\w+\s*\(")
# The helper's calls, and a captured store's own `write_named` over it,
# which names the writer in the transaction and hands it the closure.
CALL = re.compile(r"\btransaction\s*::\s*(?:write|read)(?:_ending|_async)?\s*\(|\bwrite_named\s*\(")
# Rule 1's clippy half, crate-wide in the helper's crate (coordinator,
# 2026-12-11): what its `clippy.toml` disallows, at the least.
RULE_1 = ("std::thread::sleep", "tokio::time::sleep", "meridian_bus::Bus::call")
HEADER = ("# S6: each file's transactions opened outside the one helper "
          "(tools/code_structure.py transactions).\n# Lowered as each store moves onto it; never raised, "
          "and a file not listed has none (CLAUDE.md, \"Code structure\").\n")


def lexed(text: str) -> tuple[str, str]:
    """The text with comments blanked, and the same with every string
    literal's contents blanked too, line numbers kept: a word in SQL is not
    code, and `//` in a string is not a comment."""
    keep, plain = list(text), list(text)
    at, n = 0, len(text)

    def blank(start: int, end: int, out: list[str]) -> None:
        for i in range(start, end):
            if out[i] != "\n":
                out[i] = " "

    while at < n:
        two = text[at:at + 2]
        if two == "//":
            end = text.find("\n", at)
            end = n if end == -1 else end
            blank(at, end, keep), blank(at, end, plain)
            at = end
        elif two == "/*":
            depth, end = 1, at + 2
            while end < n and depth:
                depth += {"/*": 1, "*/": -1}.get(text[end:end + 2], 0)
                end += 2 if text[end:end + 2] in ("/*", "*/") else 1
            blank(at, end, keep), blank(at, end, plain)
            at = end
        elif text[at] == "r" and (at == 0 or not (text[at - 1].isalnum() or text[at - 1] == "_")) \
                and text[at + 1:at + 2] in ('"', "#"):
            hashes = len(text[at + 1:]) - len(text[at + 1:].lstrip("#"))
            if text[at + 1 + hashes:at + 2 + hashes] != '"':
                at += 1
                continue
            close = '"' + "#" * hashes
            end = text.find(close, at + 2 + hashes)
            end = n if end == -1 else end + len(close)
            blank(at + 2 + hashes, end - len(close), plain)
            at = end
        elif text[at] == '"':
            end = at + 1
            while end < n and text[end] != '"':
                end += 2 if text[end] == "\\" else 1
            blank(at + 1, end, plain)
            at = end + 1
        elif text[at] == "'" and (text[at + 1:at + 2] == "\\" or text[at + 2:at + 3] == "'"):
            end = text.find("'", at + 2 if text[at + 1] != "\\" else at + 3)
            end = n if end == -1 else end + 1
            blank(at + 1, end - 1, plain)
            at = end
        else:
            at += 1
    return "".join(keep), "".join(plain)


def shipped_code(root: Path) -> dict[str, tuple[str, str]]:
    """Each shipped file of every crate, lexed, its inline test modules
    blanked."""
    found = {}
    for path in shipped_files(root, ["crates"]):
        keep, plain = lexed((root / path).read_text(encoding="utf-8"))
        keep, plain = list(keep), list(plain)
        text = "".join(plain)
        for match in TEST_MODULE.finditer(text):
            depth, at = 1, match.end()
            while at < len(text) and depth:
                depth += {"{": 1, "}": -1}.get(text[at], 0)
                at += 1
            for i in range(match.start(), at):
                if plain[i] != "\n":
                    keep[i] = plain[i] = " "
        found[path] = ("".join(keep), "".join(plain))
    return found


def opened(keep: str, plain: str) -> list[int]:
    """The lines where the code opens or ends a transaction itself."""
    found = [plain.count("\n", 0, m.start()) + 1 for m in OPENS.finditer(plain)]
    found += [keep.count("\n", 0, m.start()) + 1 for m in STATEMENT.finditer(keep)]
    return sorted(found)


def closures(plain: str) -> list[tuple[int, int]]:
    """The first and last line of the arguments of each call of the helper."""
    spans = []
    for match in CALL.finditer(plain):
        depth, at = 1, match.end()
        while at < len(plain) and depth:
            depth += {"(": 1, ")": -1}.get(plain[at], 0)
            at += 1
        spans.append((plain.count("\n", 0, match.start()) + 1, plain.count("\n", 0, at) + 1))
    return spans


def held_sites(plain: str) -> list[tuple[int, str]]:
    """Each timer, bus or HTTP path the code names, and each bus value's
    call, with its line."""
    found = [(line, path) for line, path in paths(plain)
             if any(path == h or (h.endswith("::") and path.startswith(h)) for h in HELD)]
    found += [(plain.count("\n", 0, m.start()) + 1, m.group(0).rstrip("(").replace(" ", ""))
              for m in BUS_VALUE.finditer(plain)]
    return sorted(found)


def transaction_counts(root: Path, cfg: dict) -> dict[str, int]:
    helper = cfg["transaction_helper"]
    found = {path: len(opened(*code)) for path, code in shipped_code(root).items() if path != helper}
    return {path: n for path, n in found.items() if n}


def check_transactions(root: Path, cfg: dict, write: bool = False) -> list[str]:
    helper = cfg["transaction_helper"]
    at = root / cfg["transactions_baseline"]
    if not (root / helper).is_file():
        return [f"S6: transaction_helper names {helper}, which is not a file here"]
    found = transaction_counts(root, cfg)
    if write:
        held = read_rows(at.read_text(encoding="utf-8")) if at.exists() else None
        rows = found if held is None else {p: min(n, held[p]) for p, n in found.items() if p in held}
        at.write_text(HEADER + "".join(f"{p}\t{n}\n" for p, n in sorted(rows.items())), encoding="utf-8")
        return []
    held = read_rows(at.read_text(encoding="utf-8")) if at.exists() else {}
    failures = []
    for path, n in sorted(found.items()):
        if n > held.get(path, 0):
            failures.append(f"S6: {path} opens or ends {n} transactions itself, above its {held.get(path, 0)} "
                            f"in {cfg['transactions_baseline']}: open them through {helper} "
                            "(`transaction::write` or `transaction::read`)")
    for path, n in sorted(held.items()):
        if found.get(path, 0) < n:
            failures.append(f"S6: {path} opens {found.get(path, 0)} transactions itself, below its {n}: lower "
                            f"{cfg['transactions_baseline']} (`python3 tools/code_structure.py transactions "
                            "--write`) with a `Baseline-Change:` trailer")
    failures += check_clippy(root, helper)
    files = shipped_code(root)
    code = files.get(helper, ("", ""))[1]
    named = sorted(set(bindings(code)[0].values()))
    for line, path in held_sites(code) + [(0, p) for p in named
                                          if any(p == h or p.startswith(h) or p + "::" == h for h in HELD)]:
        failures.append(f"S6: {helper}{f':{line}' if line else ''} uses {path}: the helper holds a connection, "
                        "and may not wait on a timer, the bus or HTTP while it does")
    for path, (_, code) in sorted(files.items()):
        spans = closures(code)
        for line, site in held_sites(code):
            if any(first <= line <= last for first, last in spans):
                failures.append(f"S6: {path}:{line} uses {site} inside a transaction: a connection is held "
                                "only while its own statements run; wait, sleep or call the bus before or after")
    return failures


def check_clippy(root: Path, helper: str) -> list[str]:
    """Rule 1's clippy half: the helper's crate's `clippy.toml` (beside its
    manifest, the file clippy reads for that crate) disallows each of
    `RULE_1`."""
    at = Path(helper.split("/src/")[0]) / "clippy.toml"
    if not (root / at).is_file():
        return [f"S6: {at} is not a file here: the helper's crate holds clippy's disallowed-methods to rule 1 "
                f"({', '.join(RULE_1)})"]
    try:
        named = tomllib.loads((root / at).read_text(encoding="utf-8")).get("disallowed-methods", [])
    except tomllib.TOMLDecodeError as failed:
        return [f"S6: {at} does not parse: {failed}"]
    held = {entry if isinstance(entry, str) else entry.get("path") for entry in named}
    return [f"S6: {at} does not disallow {path}: a held connection waits on nothing but its own statements (rule 1)"
            for path in RULE_1 if path not in held]
