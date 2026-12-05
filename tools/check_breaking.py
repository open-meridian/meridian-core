#!/usr/bin/env python3
"""proto/ breaks the wire only where proto/expected-breaks.txt says it does.

`make check-breaking` builds proto/ at HEAD beside meridian-schema's protos
at the pin, with the buf the descriptors stage runs, and runs
`buf breaking --error-format json` under proto/buf.yaml against the base's
deploy/contract/descriptors.binpb, the base being the merge base of HEAD and
origin/main; meridian-schema's files are left out (--exclude-imports). It also
renumbers one field in a copy of HEAD's proto/ and runs it against HEAD, so a
buf that stops reporting that is caught. This reads what those steps left in a
directory, each step's exit code beside its output, and fails when:

  - HEAD and origin/main have no merge base or more than one, or the base has
    no deploy/contract/descriptors.binpb, or no single CONTRACT_CURRENT in
    crates/bus/src/constants.rs (in crates/sidecar/src/contract.rs at a base
    from before the contract's constants were generated);
  - a build failed, or a comparison's exit code disagrees with its output:
    findings with 0, none with 100, or any other code;
  - a finding is not a JSON object with a rule and a message, its message's
    double quotes don't pair, or two findings have one line;
  - proto/buf.yaml is anything but version v2 and the five rules RULES
    names under breaking.use;
  - the renumbered field is not reported;
  - proto/expected-breaks.txt is missing, or, not empty, does not start with
    `contract <n>`, has a blank or repeated line, or names a contract more than
    one above the base's;
  - buf reports a break the file does not list, or the file lists one buf did
    not report.

A finding's line is its rule, its file (`-` when buf names none) and the
double-quoted strings of its message in order, each quoted, separated by one
space, the three parts separated by tabs. Line numbers and the words outside
the quotes are not compared. The check prints the line for each break the file
does not list, to be copied in.

The file holds the breaks of the next contract only: it is honoured while its
contract is above the base's. Once the base declares that contract, the file
counts as empty, and a change touching proto/ must empty it; a change that
doesn't gets a notice.

Known gap: buf names a nested message or enum by its short name, so two nested
types of one name in one file give one line.

Usage:  python3 tools/check_breaking.py --resolve [--main origin/main]
        python3 tools/check_breaking.py --base SHA --results DIR
        python3 tools/check_breaking.py --self-test
Exit:   0 as listed, 1 a break not as listed, or a step that cannot be trusted
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import subprocess
import sys

EXPECTED = "proto/expected-breaks.txt"
CONFIG = "proto/buf.yaml"
PROTO = "proto/"
HEADER = re.compile(r"contract (0|[1-9][0-9]*)")
# proto/buf.yaml, line for line, comments and blank lines aside.
RULES = ("WIRE_JSON", "RPC_NO_DELETE", "PACKAGE_MESSAGE_NO_DELETE", "PACKAGE_ENUM_NO_DELETE",
         "PACKAGE_SERVICE_NO_DELETE")
CONFIG_LINES = ["version: v2", "breaking:", "  use:", *(f"    - {rule}" for rule in RULES)]
# What the renumbered field must give.
CONTROL_RULE = "FIELD_NO_DELETE_UNLESS_NUMBER_RESERVED"
# The steps make check-breaking runs, each leaving <step>.exit and <step>.err:
# two builds (the base is main's descriptor set, built already), and two
# comparisons, each leaving <step>.json too.
BUILDS = ("head", "planted")
BREAKING, CONTROL = "breaking", "control"
FINDINGS = pathlib.Path(__file__).with_name("check_breaking_findings.jsonl")

# ── This repository's: where the base declares its contract, and its image ───
DECLARED = "crates/bus/src/constants.rs"
# Where a base from before the contract's constants were generated declares it.
DECLARED_BY_HAND = "crates/sidecar/src/contract.rs"
DECLARED_LINE = re.compile(r"^pub const CONTRACT_CURRENT: u32 = (\d+);$", re.M)
BASE_IMAGE = "deploy/contract/descriptors.binpb"


def declared(text: str | None, path: str = DECLARED) -> int | str:
    """The contract the base declares in `path`, or why it can't be read."""
    if text is None:
        return f"the base has no {path}"
    numbers = DECLARED_LINE.findall(text)
    if len(numbers) != 1:
        return f"{path} at the base has no single CONTRACT_CURRENT"
    return int(numbers[0])


def base_holds(text: str | None, image: bool, path: str = DECLARED) -> int | str:
    """The base's contract, read from `path`, or why the base can't be
    compared with."""
    if not image:
        return f"the base has no {BASE_IMAGE}"
    return declared(text, path)


def base_contract(read, image: bool) -> int | str:
    """The base's contract, read from constants.rs, or from the sidecar's
    contract.rs at a base from before the contract's constants were
    generated; or why the base can't be compared with. `read` gives a
    file's text at the base, or None."""
    path = DECLARED
    text = read(path)
    if text is None:
        path = DECLARED_BY_HAND
        text = read(path)
    return base_holds(text, image, path)
# ─────────────────────────────────────────────────────────────────────────────


def pick_base(merge_bases: str, main: str) -> str:
    """The one merge base, or a problem (raised)."""
    bases = merge_bases.split()
    if not bases:
        raise ValueError(f"HEAD and {main} have no merge base; fetch origin")
    if len(bases) > 1:
        raise ValueError(f"HEAD and {main} have {len(bases)} merge bases; merge {main} into the branch")
    return bases[0]


def line(finding: dict) -> str:
    """A finding's line, or a problem (raised)."""
    message = finding["message"]
    if message.count('"') % 2:
        raise ValueError(f"its message's double quotes don't pair: {message}")
    quoted = " ".join(f'"{s}"' for s in re.findall(r'"([^"]*)"', message))
    return f"{finding['type']}\t{finding.get('path') or '-'}\t{quoted}"


def findings(results: dict[str, str], step: str) -> tuple[list[str], list[str]]:
    """A comparison's lines, and its problems."""
    try:
        code = int(results.get(f"{step}.exit", "").strip())
    except ValueError:
        return [], [f"buf breaking ({step}) left no exit code"]
    lines, found = [], []
    for raw in results.get(f"{step}.json", "").splitlines():
        if not raw.strip():
            continue
        try:
            finding = json.loads(raw)
            if not (isinstance(finding, dict) and isinstance(finding.get("type"), str)
                    and isinstance(finding.get("message"), str)
                    and isinstance(finding.get("path", ""), str)):
                raise ValueError("not an object with a rule and a message")
            lines.append(line(finding))
        except (ValueError, KeyError) as error:
            found.append(f"buf breaking ({step}) gave a finding that can't be read, {error}: {raw}")
    if code not in (0, 100):
        found.append(f"buf breaking ({step}) failed (exit {code}): "
                     f"{results.get(f'{step}.err', '').strip()}")
    elif code == 0 and (lines or found):
        found.append(f"buf breaking ({step}) exited 0 with findings")
    elif code == 100 and not (lines or found):
        found.append(f"buf breaking ({step}) exited 100 with no finding")
    for repeated in sorted({entry for entry in lines if lines.count(entry) > 1}):
        found.append(f"buf breaking ({step}) gave two findings with one line, which one line can't "
                     f"list: {repeated}")
    return lines, found


def parse_expected(text: str | None, base: int) -> tuple[int | None, list[str], list[str]]:
    """The file's contract (None when empty), its lines, and its problems."""
    if text is None:
        return None, [], [f"{EXPECTED} is missing; it is empty when no break is intended"]
    if text == "":
        return None, [], []
    rows = text.split("\n")
    if rows[-1] == "":
        rows.pop()
    found = []
    header = HEADER.fullmatch(rows[0])
    if not header:
        return None, [], [f"{EXPECTED}: the first line is not 'contract <n>': {rows[0]!r}"]
    number, listed = int(header.group(1)), rows[1:]
    if "" in listed:
        found.append(f"{EXPECTED} has a blank line")
    for repeated in sorted({entry for entry in listed if entry and listed.count(entry) > 1}):
        found.append(f"{EXPECTED} lists a line twice: {repeated}")
    if number > base + 1:
        found.append(f"{EXPECTED} names contract {number}, more than one above the base's {base}")
    return number, [entry for entry in listed if entry], found


def config_problems(text: str | None) -> list[str]:
    if text is None:
        return [f"{CONFIG} is missing"]
    lines = [raw.rstrip() for raw in text.splitlines() if raw.strip() and not raw.lstrip().startswith("#")]
    if lines != CONFIG_LINES:
        return [f"{CONFIG} is not the rules check-breaking holds it to, and nothing else:\n"
                + "".join(f"      {entry}\n" for entry in CONFIG_LINES).rstrip()]
    return []


def verdict(base: int, expected: str | None, config: str | None, results: dict[str, str],
            touched: bool) -> tuple[list[str], list[str]]:
    """The problems and the notices."""
    found, notices = [], []
    found += config_problems(config)
    for step in BUILDS:
        if results.get(f"{step}.exit", "").strip() != "0":
            found.append(f"buf build ({step}) failed: {results.get(f'{step}.err', '').strip() or 'no exit code'}")
    control, control_problems = findings(results, CONTROL)
    found += control_problems
    if not any(entry.startswith(CONTROL_RULE + "\t") for entry in control):
        found.append(f"the renumbered field was not reported as {CONTROL_RULE}")
    reported, reported_problems = findings(results, BREAKING)
    found += reported_problems
    number, listed, file_problems = parse_expected(expected, base)
    found += file_problems
    if number is not None and number <= base:
        listed = []
        stale = (f"{EXPECTED} names contract {number}, which the base already declares, so it counts "
                 "as empty")
        if touched:
            found.append(f"{stale}; this change touches {PROTO}, so empty it here")
        else:
            notices.append(f"{stale}; the next change to {PROTO} empties it")
    missing = [entry for entry in listed if entry not in reported]
    extra = [entry for entry in reported if entry not in listed]
    for entry in missing:
        found.append(f"{EXPECTED} lists a break buf did not report: {entry}")
    if extra:
        honoured = number is not None and number > base
        found.append(f"buf reports {len(extra)} break(s) {EXPECTED} does not list. If each is intended, "
                     f"add its line" + ("" if honoured else f", under a first line 'contract {base + 1}'")
                     + ":\n" + "".join(f"      {entry}\n" for entry in extra).rstrip())
    return found, notices


# ── git, for the base ────────────────────────────────────────────────────────

def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], capture_output=True, text=True)


def at_base(base: str, path: str) -> str | None:
    shown = git("show", f"{base}:{path}")
    return shown.stdout if shown.returncode == 0 else None


def base_number(base: str) -> int | str:
    image = git("cat-file", "-e", f"{base}:{BASE_IMAGE}").returncode == 0
    return base_contract(lambda path: at_base(base, path), image)


def resolve(main: str) -> str:
    if git("rev-parse", "--verify", "--quiet", f"{main}^{{commit}}").returncode != 0:
        raise ValueError(f"{main} does not resolve; fetch origin")
    base = pick_base(git("merge-base", "--all", "HEAD", main).stdout, main)
    number = base_number(base)
    if isinstance(number, str):
        raise ValueError(number)
    return base


def read(path: pathlib.Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None


# ── The self-test ────────────────────────────────────────────────────────────
# tools/check_breaking_findings.jsonl is buf 1.75.0's output, unedited, for a
# fixture package whose head renumbers a field, deletes an enum value, a
# message, a file, an RPC and a field of each of two nested messages of one
# name, and changes a JSON name that held a double quote.

def _recorded() -> list[str]:
    return FINDINGS.read_text(encoding="utf-8").splitlines(keepends=True)


def _pick(*words: str) -> list[str]:
    """The recorded findings whose rule and message hold each word."""
    def text(raw: str) -> str:
        finding = json.loads(raw)
        return f"{finding['type']} {finding['message']}"
    return [raw for raw in _recorded() if all(word in text(raw) for word in words)]


def _results(reported: list[str], code: int | None = None, **changes: str) -> dict[str, str]:
    results = {f"{step}.exit": "0\n" for step in BUILDS}
    results.update({
        f"{BREAKING}.json": "".join(reported),
        f"{BREAKING}.exit": f"{(100 if reported else 0) if code is None else code}\n",
        f"{CONTROL}.json": "".join(_pick('"enrolled"')),
        f"{CONTROL}.exit": "100\n",
    })
    results.update(changes)
    return results


def _lines(reported: list[str]) -> str:
    return "".join(line(json.loads(raw)) + "\n" for raw in reported)


def _config(*extra: str) -> str:
    return "# The rules.\n" + "\n".join([*CONFIG_LINES, *extra]) + "\n"


def self_test() -> int:
    recorded = _recorded()
    renumber = _pick('"enrolled"')
    enum = _pick('"Kind"')
    removed = _pick('"Removed"')
    nested = _pick('"Options"', "NUMBER_RESERVED")
    quotes = _pick("FIELD_SAME_JSON_NAME")
    rpc = _pick("RPC_NO_DELETE")
    clean = []
    failures = []
    if len(recorded) != 10 or not all(len(group) == n for group, n in (
            (renumber, 2), (enum, 2), (removed, 1), (nested, 1), (quotes, 1), (rpc, 1))):
        failures.append(f"{FINDINGS.name} is not the recorded fixture")
    if not removed or '"path"' in removed[0]:
        failures.append("the deleted file's finding names a path")
    base = 30
    honoured = f"contract {base + 1}\n"
    stale = f"contract {base}\n"
    config = _config()

    # Each planted case, and words its refusal must carry.
    planted = [
        ("a break the empty file does not list", "under a first line 'contract 31'", "", config,
         _results(renumber), False),
        ("a break the honoured file does not list", "does not list", honoured + _lines(renumber[:1]), config,
         _results(renumber), False),
        ("a listed break buf did not report", "did not report", honoured + _lines(renumber + rpc), config,
         _results(renumber), False),
        ("a stale file whose break happened", "does not list", stale + _lines(renumber), config,
         _results(renumber), False),
        ("a stale file in a change touching proto/", "so empty it here", stale + _lines(renumber), config,
         _results(clean), True),
        ("a file with no contract line", "the first line is not", _lines(renumber), config, _results(renumber),
         False),
        ("a file whose contract is two above the base's", "more than one above", f"contract {base + 2}\n"
         + _lines(renumber), config, _results(renumber), False),
        ("a file listing a line twice", "lists a line twice", honoured + _lines(renumber + renumber[:1]), config,
         _results(renumber), False),
        ("a file with a blank line", "blank line", honoured + "\n" + _lines(renumber), config, _results(renumber),
         False),
        ("a missing file", "is missing", None, config, _results(clean), False),
        ("a message whose quotes don't pair", "don't pair", honoured + _lines(renumber), config,
         _results(renumber + quotes), False),
        ("two findings with one line", "two findings with one line", honoured + _lines(nested), config,
         _results(nested + nested), False),
        ("a finding that is not JSON", "can't be read", "", config, _results(["not json\n"]), False),
        ("a finding with no rule", "can't be read", "", config, _results(['{"message": "x"}\n']), False),
        ("a finding that is not an object", "can't be read", "", config, _results(['["x"]\n']), False),
        ("exit 0 with findings", "exited 0 with findings", honoured + _lines(renumber), config,
         _results(renumber, code=0), False),
        ("exit 100 with no finding", "exited 100 with no finding", "", config, _results(clean, code=100), False),
        ("buf breaking failing", "failed (exit 1)", "", config, _results(clean, code=1), False),
        ("no exit code", "left no exit code", "", config, {**_results(clean), f"{BREAKING}.exit": ""}, False),
        ("HEAD failing to build", "buf build (head) failed", "", config, _results(clean, **{"head.exit": "1\n"}),
         False),
        ("the renumbered copy failing to build", "buf build (planted) failed", "", config,
         _results(clean, **{"planted.exit": "1\n"}), False),
        ("the renumbered field not reported", "renumbered field was not reported", "", config,
         _results(clean, **{f"{CONTROL}.json": "", f"{CONTROL}.exit": "0\n"}), False),
        ("the renumbered field reported as another rule", "renumbered field was not reported", "", config,
         _results(clean, **{f"{CONTROL}.json": "".join(rpc), f"{CONTROL}.exit": "100\n"}), False),
        ("a buf.yaml with an ignore", "is not the rules", "", _config("  ignore:", "    - meridian/v1/x.proto"),
         _results(clean), False),
        ("a buf.yaml with a rule removed", "is not the rules", "", _config().replace("    - RPC_NO_DELETE\n", ""),
         _results(clean), False),
        ("a missing buf.yaml", f"{CONFIG} is missing", "", None, _results(clean), False),
    ]
    accepted = [
        ("an empty file and no break", 30, "", config, _results(clean), False),
        ("an honoured file equal to the breaks, the deleted file's included", 30,
         honoured + _lines(renumber + enum + removed + rpc), config, _results(renumber + enum + removed + rpc),
         True),
        ("an honoured file with no break yet", 30, honoured, config, _results(clean), True),
        ("a stale file in a change not touching proto/", 30, stale + _lines(renumber), config,
         _results(clean), False),
        ("the recorded findings, the unpaired quote aside, all listed", 30,
         honoured + _lines([raw for raw in recorded if raw not in quotes]), config,
         _results([raw for raw in recorded if raw not in quotes]), False),
    ]
    for what, words, expected, cfg, results, touched in planted:
        try:
            found = verdict(base, expected, cfg, results, touched)[0]
        except Exception as error:  # a refusal is a message, never a crash
            failures.append(f"{what} crashes the check: {error!r}")
            continue
        if not any(words in problem for problem in found):
            failures.append(f"{what} is not refused as {words!r}: {found}")
    for what, number, expected, cfg, results, touched in accepted:
        found, _ = verdict(number, expected, cfg, results, touched)
        if found:
            failures.append(f"{what} is refused: {found}")
    if not verdict(30, stale, config, _results(clean), False)[1]:
        failures.append("a stale file in a change not touching proto/ gives no notice")
    for what, bases in (("no merge base", ""), ("two merge bases", "a1\nb2\n")):
        try:
            pick_base(bases, "origin/main")
            failures.append(f"{what} is not refused")
        except ValueError:
            pass
    if pick_base("a1\n", "origin/main") != "a1":
        failures.append("one merge base is not taken")
    line_30 = "pub const CONTRACT_CURRENT: u32 = 30;\n"
    for what, text, image, words in (
            ("a base with no constants.rs", None, True, DECLARED),
            ("a constants.rs with no CONTRACT_CURRENT", "pub const CONTRACT_FLOOR: u32 = 20;\n", True, DECLARED),
            ("a constants.rs declaring two", line_30 + line_30, True, DECLARED),
            ("a contract that is not whole", "pub const CONTRACT_CURRENT: u32 = 30.5;\n", True, DECLARED),
            ("a base with no descriptor set", line_30, False, BASE_IMAGE)):
        refusal = base_holds(text, image)
        if not (isinstance(refusal, str) and words in refusal):
            failures.append(f"{what} is not refused")
    if base_holds("/// The current.\n" + line_30, True) != 30:
        failures.append("the base's contract is not read")
    # A base from before the contract's constants were generated: the
    # sidecar's contract.rs read, and named where it can't be.
    line_29 = "pub const CONTRACT_CURRENT: u32 = 29;\n"
    re_exported = "pub use meridian_bus::constants::CONTRACT_CURRENT;\n"
    if base_contract({DECLARED: line_30, DECLARED_BY_HAND: line_29}.get, True) != 30:
        failures.append("constants.rs is not read before the sidecar's contract.rs")
    if base_contract({DECLARED_BY_HAND: line_29}.get, True) != 29:
        failures.append("a base from before constants.rs is not read from the sidecar's contract.rs")
    for what, files, named, unnamed in (
            ("a contract.rs with no CONTRACT_CURRENT", {DECLARED_BY_HAND: re_exported},
             DECLARED_BY_HAND, DECLARED),
            ("a base with neither file", {}, DECLARED_BY_HAND, None)):
        refusal = base_contract(files.get, True)
        if not (isinstance(refusal, str) and named in refusal
                and (unnamed is None or unnamed not in refusal)):
            failures.append(f"{what} is not refused naming the file read: {refusal!r}")
    if failures:
        print(f"check-breaking self-test FAILED: {len(failures)}")
        for failure in failures:
            print(f"  {failure}")
        return 1
    print(f"check-breaking self-test OK: {len(planted) + 9} refusals, {len(accepted) + 5} acceptances")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--resolve", action="store_true", help="print the base, or fail")
    parser.add_argument("--main", default="origin/main")
    parser.add_argument("--base")
    parser.add_argument("--results")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    if args.resolve:
        try:
            print(resolve(args.main))
        except ValueError as error:
            print(f"check-breaking FAILED: {error}", file=sys.stderr)
            return 1
        return 0
    if not args.base or not args.results:
        parser.error("--base and --results, or --resolve, or --self-test")
    number = base_number(args.base)
    if isinstance(number, str):
        print(f"check-breaking FAILED: {number}")
        return 1
    directory = pathlib.Path(args.results)
    results = {path.name: path.read_text(encoding="utf-8", errors="replace")
               for path in sorted(directory.iterdir()) if path.suffix in (".exit", ".err", ".json")}
    touched = bool(git("diff", "--name-only", args.base, "HEAD", "--", PROTO).stdout.strip())
    found, notices = verdict(number, read(pathlib.Path(EXPECTED)), read(pathlib.Path(CONFIG)), results,
                             touched)
    for notice in notices:
        print(f"check-breaking notice: {notice}")
    if found:
        print(f"check-breaking FAILED: {len(found)}")
        for problem in found:
            print(f"  {problem}")
        return 1
    reported = findings(results, BREAKING)[0]
    print(f"check-breaking OK: {len(reported)} break(s) against {args.base[:12]}, as {EXPECTED} lists")
    return 0


if __name__ == "__main__":
    sys.exit(main())
