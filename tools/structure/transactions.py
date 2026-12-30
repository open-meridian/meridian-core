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

# A method call, or the same named as a path (`Client::transaction(&mut c)`).
OPENS = re.compile(r"\.\s*(?:build_transaction|transaction)\s*\(\s*\)|\.\s*savepoint\s*\("
                   r"|::\s*(?:build_transaction|transaction|savepoint)\s*\(")
# A statement that opens or ends a transaction, in any case, wherever a
# statement of a literal's text begins: its start, or after a `;`.
STATEMENT = re.compile(r"(?i)\b(BEGIN|START\s+TRANSACTION|COMMIT|END|ABORT|ROLLBACK|SAVEPOINT)\b")
# A word not in capitals is a statement where the text is plainly SQL: a
# statement of its own after a `;`, SQL's own words after it, or the
# literal handed straight to a statement call. A lone "commit" or "end" elsewhere is a
# word (a JSON key, a label).
STATEMENT_TAIL = re.compile(r"(?i)(?:TRANSACTION|WORK|ISOLATION|READ|NOT|DEFERRABLE|AND|TO|PREPARED)\b.*", re.S)
SQL_CALL = re.compile(r"\b(?:batch_execute|execute|query|query_one|query_opt|query_raw|simple_query|prepare)"
                      r"\s*\(\s*(?:&\s*)?(?:r#*)?$")
# A dollar-quoted body ($$ .. $$, $f$ .. $f$): PL/pgSQL, whose BEGIN and END
# bound a block, not a transaction.
DOLLAR = re.compile(r"\$\w*\$")
# What may not run while a transaction holds its connection: a timer, the
# bus, an HTTP client, by the path the code names.
HELD = ("std::thread::sleep", "meridian_clock::wait_on_own_thread", "tokio::time::", "meridian_bus::", "async_nats::",
        "reqwest::", "hyper::")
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


def statements(keep: str, plain: str) -> list[int]:
    """The lines where a literal's text holds a statement that opens or ends
    a transaction: the word inside a literal, first in its statement."""
    found = []
    for m in STATEMENT.finditer(keep):
        if plain[m.start()] != " ":
            continue
        before = keep[:m.start()].rstrip()
        at = len(before) - 1
        first = at >= 0 and before[-1] == '"' and plain[at] == '"'
        after_another = at >= 0 and before[-1] == ";" and plain[at] == " "
        if not (first or after_another):
            continue
        opened_at = at
        while opened_at > 0 and not (plain[opened_at] == '"' and keep[opened_at] == '"'):
            opened_at -= 1
        if len(DOLLAR.findall(keep[opened_at:m.start()])) % 2:
            continue
        end = m.end()
        while end < len(keep) and keep[end] != ";" and not (plain[end] == '"' and keep[end] == '"'):
            end += 1
        tail = keep[m.end():end].strip()
        word = m.group(1)
        if (word.isupper() or (after_another and not tail) or STATEMENT_TAIL.fullmatch(tail)
                or SQL_CALL.search(plain[:opened_at].rstrip("r#"))):
            found.append(keep.count("\n", 0, m.start()) + 1)
    return found


def opened(keep: str, plain: str) -> list[int]:
    """The lines where the code opens or ends a transaction itself."""
    found = [plain.count("\n", 0, m.start()) + 1 for m in OPENS.finditer(plain)]
    found += statements(keep, plain)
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
    for site in unnamed_captured_writes(root, files):
        failures.append(f"S6: {site.replace(' ', ' writes ', 1)}, a table its store's change log captures, outside "
                        "write_named: it commits with no writer's epoch or time, so a deposed writer's is kept "
                        "(review A1 F1); write it in the store's `write_named`, or in a function handed that "
                        "transaction")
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


# A captured store (one whose shipped code declares a `captured::Spec`): a
# write to a table its log captures names the writer's epoch and the
# deployment's time in its own transaction, so it sits in a `write_named`
# closure (review A1 F1), or in a function handed the transaction, every
# caller of which does. A migration's writes carry no writer and are its
# Job's, so what only the store's own `migrate` (or `migrate_within`) or a
# migration hook reaches, by its callers, is not held to it -- never a
# function for its name or its file alone (re-review R4; review A1c N2, N3):
# a migrations.rs function that serving code calls is held to it like any
# other, a hook named only as a value (`then: Some(backfill)`) is the
# migration's, and `migrate` on a type other than the store (the one whose
# impl defines `write_named`) is a name like any other. A table a `format!`
# names is held to it too: its name is not read, so any table it may be. A
# write is INSERT INTO, UPDATE, DELETE FROM, MERGE INTO or TRUNCATE (each
# table it lists), read past ONLY, a schema and quotes (N3).
SPEC_TABLES = re.compile(r"captured\s*::\s*Spec\s*=\s*[\w:]*\s*\{.*?\btables\s*:\s*&\s*\[(.*?)\]", re.S)
QUOTE = r'(?:\\?")?'
NAME = rf"{QUOTE}(?:[A-Za-z_]\w*|\{{[^}}\s]*\}}){QUOTE}"
TABLE = rf"(?:ONLY\s+)?(?:{NAME}\s*\.\s*)?{NAME}"
WRITE_SQL = re.compile(rf"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|MERGE\s+INTO|TRUNCATE(?:\s+TABLE)?)\s+"
                       rf"({TABLE}(?:\s*,\s*{TABLE})*)", re.I)
# Each table a write lists, its own name: past ONLY, its schema and quotes.
LISTED = re.compile(rf"(?:ONLY\s+)?(?:{NAME}\s*\.\s*)?({NAME})", re.I)
MIGRATE = ("migrate", "migrate_within")
# An impl block, as an item: at a line's start (`impl FnOnce(..)` in a
# signature is a type).
IMPL = re.compile(r"^[ \t]*(?:unsafe\s+)?impl\b(?:\s*<[^{;]*?>)?\s+([^{;]*?)\s*\{", re.M)
NAMED = re.compile(r"\bwrite_named\s*\(")
FN = re.compile(r"(\bpub\b[^\n;{}]*?)?\bfn\s+(\w+)\s*(?:<[^{(]*>)?\s*\(")
TAKES_TX = re.compile(r"\bTransaction\s*<|\bTx\s*<|\bGenericClient\b")


def written(listed: str) -> list[str]:
    """The tables a write lists, each by its own name, lowered."""
    return [name.replace("\\", "").strip('"').lower() for name in LISTED.findall(listed)]


def impls(plain: str) -> list[tuple[str, int, int]]:
    """Each impl block's type (`impl X for T` is T's), its first and last
    line."""
    found = []
    for match in IMPL.finditer(plain):
        header = match.group(1).split(" for ")[-1].strip()
        name = re.match(r"(?:[\w]+::)*(\w+)", header)
        if name:
            found.append((name.group(1), plain.count("\n", 0, match.start()) + 1,
                          plain.count("\n", 0, matched(plain, match.end() - 1, "{", "}")) + 1))
    return found


def captured_tables(code: dict[str, tuple[str, str]], crate: str) -> set[str]:
    return {table for path, (keep, _) in code.items() if path.startswith(crate)
            for match in SPEC_TABLES.finditer(keep) for table in re.findall(r'"(\w+)"', match.group(1))}


def matched(plain: str, at: int, opening: str, closing: str) -> int:
    """The offset just past the bracket that closes the one at `at`."""
    depth, at = 1, at + 1
    while at < len(plain) and depth:
        depth += {opening: 1, closing: -1}.get(plain[at], 0)
        at += 1
    return at


def functions(plain: str) -> list[tuple[str, int, int, bool, bool]]:
    """Each function's name, its body's first and last line, whether a
    parameter is a transaction (or a client it may be), and whether it is
    `pub` (reached from the crate's other files)."""
    found = []
    for match in FN.finditer(plain):
        end = matched(plain, match.end() - 1, "(", ")")
        body = plain.find("{", end)
        semi = plain.find(";", end)
        if body == -1 or (semi != -1 and semi < body):
            continue
        last = matched(plain, body, "{", "}")
        found.append((match.group(2), plain.count("\n", 0, match.start(2)) + 1, plain.count("\n", 0, last) + 1,
                      bool(TAKES_TX.search(plain[match.end():end])), bool(match.group(1))))
    return found


def unnamed_captured_writes(root: Path, code: dict[str, tuple[str, str]] | None = None) -> list[str]:
    """Each write to a captured table that commits without its writer's
    name: `path:line table`."""
    code = shipped_code(root) if code is None else code
    found = []
    crates = sorted({"/".join(path.split("/")[:3]) + "/" for path, (keep, _) in code.items()
                     if SPEC_TABLES.search(keep)})
    for crate in crates:
        tables = captured_tables(code, crate)
        files = {path: texts for path, texts in code.items() if path.startswith(crate)}
        spans = {path: (closures_of(plain, NAMED), closures_of(plain, CALL)) for path, (_, plain) in files.items()}
        fns = {path: functions(plain) for path, (_, plain) in files.items()}

        def enclosing(path: str, line: int):
            held = [f for f in fns[path] if f[1] <= line <= f[2]]
            return min(held, key=lambda f: f[2] - f[1]) if held else None

        # The store: the type whose impl defines `write_named`.
        blocks = {path: impls(plain) for path, (_, plain) in files.items()}
        stores = {name for path in files for name, first, last in blocks[path]
                  if any(f[0] == "write_named" and first <= f[1] <= last for f in fns[path])}

        def the_stores(path: str, f) -> bool:
            held = [b for b in blocks[path] if b[1] <= f[1] <= b[2]]
            return bool(held) and min(held, key=lambda b: b[2] - b[1])[0] in stores

        def callers(f, path: str) -> list[tuple[str, int]]:
            """Where `f` is called: in its own file, or in the crate's where
            it is `pub`."""
            call = re.compile(rf"(?<!fn )\b{re.escape(f[0])}\s*\(")
            return [(other, plain.count("\n", 0, m.start()) + 1) for other, (_, plain) in files.items()
                    if f[4] or other == path
                    for m in call.finditer(plain) if (other, plain.count("\n", 0, m.start()) + 1) != (path, f[1])]

        def migrating(path: str, f, seen: frozenset) -> bool:
            if f is None:
                # The migration list's own text, outside any function.
                return path.endswith("/migrations.rs")
            if f[0] in MIGRATE and the_stores(path, f):
                return True
            if (path, f[0]) in seen:
                return False
            sites = callers(f, path)
            walked = all(migrating(p, enclosing(p, line), seen | {(path, f[0])}) for p, line in sites)
            # A migrations.rs function no code calls is a hook named as a
            # value: the migration's.
            return walked and (bool(sites) or path.endswith("/migrations.rs"))

        def named(path: str, line: int, seen: frozenset) -> bool:
            if any(a <= line <= b for a, b in spans[path][0]):
                return True
            f = enclosing(path, line)
            if f is None:
                return migrating(path, f, frozenset())
            if (path, f[0]) in seen:
                return False
            if migrating(path, f, frozenset()):
                return True
            if not f[3]:
                return False
            sites = callers(f, path)
            return bool(sites) and all(named(p, at, seen | {(path, f[0])}) for p, at in sites)

        for path, (keep, plain) in sorted(files.items()):
            for match in WRITE_SQL.finditer(keep):
                if plain[match.start()] != " ":
                    continue
                line = keep.count("\n", 0, match.start()) + 1
                for table in written(match.group(1)):
                    if (table in tables or table.startswith("{")) and not named(path, line, frozenset()):
                        found.append(f"{path}:{line} {table}")
    return found


def closures_of(plain: str, call: re.Pattern) -> list[tuple[int, int]]:
    """The first and last line of the arguments of each call `call` finds."""
    return [(plain.count("\n", 0, m.start()) + 1, plain.count("\n", 0, matched(plain, m.end() - 1, "(", ")")) + 1)
            for m in call.finditer(plain)]
