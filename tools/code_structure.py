#!/usr/bin/env python3
"""The code-structure rules' checks (standing rules adopted 2026-11-20; each
repository's CLAUDE.md states them). Core's are in tools/structure/, one
module per rule; this file runs them. The SDK and the CLI each hold a
tools/code_structure.py of their own, and the copies are not the same file:
a check two copies share is the same in both, function for function, kept so
by hand. Standard library only.

    python3 tools/code_structure.py interims [--write]
    python3 tools/code_structure.py pins
    python3 tools/code_structure.py shellouts
    python3 tools/code_structure.py size --base <ref>
    python3 tools/code_structure.py licences
    python3 tools/code_structure.py baselines --base <ref>
    python3 tools/code_structure.py blocking [--write]
    python3 tools/code_structure.py transactions [--write]
    python3 tools/code_structure.py conformance
    python3 tools/code_structure.py failing-first --base <ref> [--branch <name>]
    python3 tools/code_structure.py queue-branch <queue ref>
    python3 tools/code_structure.py quarantine
    python3 tools/code_structure.py write-paths
    python3 tools/code_structure.py hand-on
    python3 tools/code_structure.py --self-test

Each reads its settings from tools/code-structure.toml:

    roadmap_version   the version this repository is building (S4), e.g. "v31a"
    interims_register the register S4 writes from the markers
    interims_register_lines  false: a marker's place there is its file alone
    pins_allowlist    S5's listed exceptions, each with its INTERIM marker
    pins_refs         S5: a workflow ref taken from an expression, and the
                      file holding the pin it gives
    shellouts         S9: the source globs read, and the kinds file
    size_baseline     S2: the files over the limit today, with their lines
    size_exempt       S2: generated and vendored globs
    size_interim      S2: a file held over the limit until a stop-gap ends:
                      its path, its lines and `why`, its INTERIM(vNN): reason
    licence_scan      S10: the globs that ship under Apache-2.0
    notice            S10: true where NOTICE must ship beside LICENSE
    notices           S10: each image (a Dockerfile's stage) and the licence
                      and notice files it ships, a bundled component's too,
                      and its third-party notices generated in its build
                      (`generated`, STAGE:PATH)
    notices_published S10: the publish workflow, every image it names listed
    notices_generators S10: the scripts a `generated` file's stage runs
    notices_extra     S10: files the Rust notices add, each at a crate
                      version Cargo.lock holds
    notices_chart     S10: the chart, carrying LICENSE and NOTICE as copies
    licence_lists     S10: FILE:key lists of licences that are one list
    clock_baseline    S12: each file's count of time sites, a ratchet
                      (tools/check_one_clock.py)
    store_crates      S13: the store crates, by package name
    blocking_baseline S13: each store crate file's blocking calls, a ratchet
    transaction_helper S6: the one module a transaction is opened in
    transactions_baseline S6: each file's transactions opened outside it, a
                      ratchet while the stores move onto it
    quarantine        S7: the tests held out of the runs, a row each (test,
                      since, owner, reason, ends)
    ignored_run_by    S7: the make targets whose recipes run ignored tests
    write_paths       S11: the modules that are write paths (globs)
    write_path_exceptions  S11: what a write path's site carries that nothing
                      re-sends: its topic, subscriber and `why`, an
                      INTERIM(vNN): reason

S4  INTERIM(vNN): reason. A marker is `INTERIM(` then a version (v31a, v32),
    `):` and a reason. A marker whose version is the roadmap version or
    earlier fails: its stop-gap was due. A marker naming no reason is said,
    held in the register with none, and their number only goes down. The
    register is generated from the markers and a stale one fails, as a
    generated file does (S3). Moving a
    marker to a later version needs the product owner's word and a
    `Baseline-Change:` trailer naming the marker (`baselines` reads the
    register at the base: a marker of the same file and reason at a later
    version now has moved).
S5  A dependency on another repository is an immutable reference: a released
    version or a full commit SHA, never a branch or a sibling checkout. Read
    in Cargo.toml (git rev, no branch or tag, no path outside the repo),
    pyproject.toml (git+ URLs at a full SHA) and .github/workflows (`uses:`
    at a version or a full SHA; a checkout of another repository at a full
    SHA or a version; a ref from an expression is read from the pin file
    pins_refs names). A path inside the repository is a workspace member.
    An exception is listed with its INTERIM marker.
S9  Each kubectl and helm call in the CLI's source names its kind (tool, verb
    and, for a verb that takes one, the resource) in an `// S9:` comment,
    and each kind is listed with its reason. A helper that passes its
    caller's arguments on is followed to its calls. A kind called and not
    listed fails, and so does one listed and not called. A new kind needs
    its reason and a `Baseline-Change:` trailer naming it; the number listed
    with no reason only goes down.
S2  A hand-written file over 1,500 lines, per change against the merge base
    with <ref>: a listed one grows only where a line `Size-Exception: <path>:
    <reason>` in the change's commits names it; a new one, or one crossing
    the limit, fails with no trailer route. A row names a file over the limit
    when the rule was adopted, at its figure then or its lowest since; it is
    the list a `Size-Exception:` may name, and is never raised. A file
    size_interim holds stays at its lines, trailer or not, until its
    stop-gap ends; a change to size_exempt or size_interim needs a
    `Baseline-Change:` line naming what it adds.
S10 What ships under Apache-2.0 (licence_scan) carries no GPL or AGPL
    licence text; where notice is set, NOTICE ships beside LICENSE. A crate
    whose licence is not GPL or AGPL holds no such text and depends on no
    GPL or AGPL crate of the repository. Each image `notices` names ships
    the licence and notice files listed for it; every image the publish
    workflow names is listed, and one built on anything but scratch ships
    third-party notices a generator wrote in its build, never a file kept
    in the repository. The notices' extra files name crate versions the
    lock holds, the chart's LICENSE and NOTICE are the repository's, and
    the licence allow-list and the generator's accepted list agree.
S7  A fix names the test that failed first: every `Failing-First: <file>::
    <test name>` line in the change's commits names a file at the head whose
    code defines the name (a comment or a string that says it does not) and
    that the change touches; a branch named `fix-...` carries one. A named
    file gone from the head holds only where this same change made it and
    moved the test since: the commit that carries the line defines the test in
    that file, the change's base has no such file, and the files the change
    touches define the test, as a test, exactly once. So does a file still
    there that says where its test went. A test this same change reversed
    holds only where the commit that carries the line defined it, a later
    commit took the definition out and names the test in its message, and that
    commit carries a line of its own naming a test it defines. The branch is
    the one --branch gives (a merge queue's run passes its pull request's head
    ref, which its event does not carry), else CI's head ref, else the local
    branch; queue-branch reads that pull request's branch from the queue's
    ref, with `gh api`.
    A test held out of the runs (an `#[ignore]`, a per-test retry override
    in .config/nextest.toml, a pytest skip or xfail) is run elsewhere, its
    reason naming a make target in ignored_run_by whose recipe runs ignored
    tests selecting it, or it has a row in the quarantine file with its
    owner, a crate's directory, and its end, a version (S4's due rule; a
    reason's INTERIM(vNN) is its end). A row whose test is gone, or run,
    fails.
S13 A store crate's shipped code (store_crates) blocks no async worker: each
    call of `std::thread::sleep` (a bare `sleep` brought by `use` from
    std::thread included; tokio's `sleep` is not one) and of tokio's
    `block_in_place` is counted per file against blocking_baseline. A file
    not listed may have none, and no row rises; a crate leaves store_crates
    only with a `Baseline-Change:` line naming it.
S11 In a module write_paths lists, a non-blocking send or acquire in shipped
    code (try_send, try_reserve, try_acquire(_owned), try_lock) carries
    `// S11: counted <where>; re-sent by <who>` on its line or in the comment
    over its statement. What such a site carries that nothing re-sends is a
    write_path_exceptions entry whose `why` is an INTERIM(vNN): reason. A
    module leaves write_paths, and an exception is added or changed, only
    with a `Baseline-Change:` line naming it.
T5  No member of a store hands a request on (M5 section 9): the names that
    did are absent from shipped code, and those the lake's write of rows
    still uses are in the files structure/hand_on.py lists alone, each with
    an INTERIM(vNN): reason saying what ends it.
T20 The register holds no row of the interims M5 section 9 ended, the sender
    read from a reply inbox and the stores' shared inboxes, and holds the
    login `runtime`'s while that login is kept.
    Baselines and allowlists change only in a commit with a
    `Baseline-Change:` trailer saying why, and a ratchet's baseline only goes
    down.

Exit: 0 holds, 1 broken (each finding said), 2 asked wrongly.
"""

from __future__ import annotations

import sys
import tomllib
from pathlib import Path

from structure.baselines import check_baselines
from structure.conformance import check_conformance
from structure.blocking import check_blocking
from structure.failing_first import branch_of, check_failing_first, queue_branch
from structure.hand_on import check_hand_on, check_sender_rows
from structure.interims import check_interims
from structure.licences import check_licences
from structure.pins import check_pins
from structure.quarantine import check_quarantine
from structure.selftest import self_test
from structure.shellouts import check_shellouts
from structure.size import check_size
from structure.transactions import check_transactions
from structure.write_paths import check_write_paths


def main(argv: list[str]) -> int:
    if argv[:1] == ["--self-test"]:
        return self_test()
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    root = Path(__file__).resolve().parent.parent
    cfg = tomllib.loads((root / "tools" / "code-structure.toml").read_text(encoding="utf-8"))
    command = argv[0]
    if command == "interims":
        warnings: list[str] = []
        found = check_interims(root, cfg, write="--write" in argv, warnings=warnings)
        for warning in warnings:
            print(f"warning: {warning}", file=sys.stderr)
    elif command == "pins":
        found = check_pins(root, cfg)
    elif command == "shellouts":
        found = check_shellouts(root, cfg)
    elif command == "size":
        if "--base" not in argv:
            return 2
        found, notes = check_size(root, cfg, argv[argv.index("--base") + 1])
        for note in notes:
            print(note)
    elif command == "licences":
        found = check_licences(root, cfg)
    elif command == "blocking":
        found = check_blocking(root, cfg, write="--write" in argv)
        if "--write" in argv:
            print(f"check-blocking: {cfg['blocking_baseline']} written")
            return 0
    elif command == "transactions":
        found = check_transactions(root, cfg, write="--write" in argv)
        if "--write" in argv:
            print(f"check-transactions: {cfg['transactions_baseline']} written")
            return 0
    elif command == "conformance":
        found = check_conformance(root, cfg)
    elif command == "failing-first":
        if "--base" not in argv:
            return 2
        given = argv[argv.index("--branch") + 1] if "--branch" in argv else None
        notes: list[str] = []
        found = check_failing_first(root, argv[argv.index("--base") + 1], branch_of(root, given), notes)
        for note in notes:
            print(note)
    elif command == "queue-branch":
        if len(argv) != 2:
            return 2
        branch, said = queue_branch(cfg["repository"], argv[1])
        if branch is None:
            print(f"S7: {said}", file=sys.stderr)
            return 1
        print(branch)
        return 0
    elif command == "quarantine":
        found = check_quarantine(root, cfg)
    elif command == "write-paths":
        found = check_write_paths(root, cfg)
    elif command == "hand-on":
        found = check_hand_on(root) + check_sender_rows(root, cfg)
    elif command == "baselines":
        if "--base" not in argv:
            return 2
        found = check_baselines(root, cfg, argv[argv.index("--base") + 1])
    else:
        print(f"code-structure: no check {command!r}", file=sys.stderr)
        return 2
    for finding in found:
        print(finding, file=sys.stderr)
    if found:
        print(f"check-{command} FAILED: {len(found)} finding(s)", file=sys.stderr)
        return 1
    print(f"check-{command} OK")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
