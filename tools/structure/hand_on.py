"""The hand-on stays out (M5 section 9; its test T5): no member of a store
passes a request on to its owner. It answers "not the owner", and the asker
asks there. What passed one on may not come back into shipped code. What the
lake's write of rows still uses is held to the files that hold it today, each
with an `INTERIM(vNN)` marker saying what ends it, and a file that no longer
holds a name leaves its row here.

A name another thing also has is matched by its call or its path: the group
commits' and the sidecar's own `hand_on` are not the bus's. `crates/sim` ships
nothing and models designs not taken, so it is not read. Neither is the grants
table, generated from the contract: a retired topic's row leaves it with the
contract's. Nor is the list of what 32.0's shared login held, kept until v33:
grants, which pass nothing on."""

from __future__ import annotations

import re
from pathlib import Path
from typing import NamedTuple

from .common import MARKER, text_of
from .rust import shipped_files

NOT_READ = ("crates/sim/", "crates/grants/src/broker_tables.rs", "crates/member/src/broker/runtime_32_0.rs")
BUS, LAKE = "crates/bus/src/", "crates/lake/src/"


class Name(NamedTuple):
    """A name or a group of them, the files that may hold it, and the words
    a marker in each says it ends by."""
    said: str
    found: re.Pattern
    held: tuple[str, ...] = ()
    ends: str = ""
    under: str = "crates/"


NAMES = (
    Name("the bus's `hand_on`", re.compile(r"\bbus(?:\(\))?\s*(?:\.|::)\s*hand_on\b", re.I)),
    Name("the bus's `hand_on`", re.compile(r"\bfn\s+hand_on\b"), under=BUS),
    Name("`named_by_the_record`", re.compile(r"\bnamed_by_the_record\b")),
    Name("a mover's open handed on", re.compile(r"\b(?:opens_handed_on|handing_opens|serve_opens)\b")),
    Name("the lake's `read-from-writer` topic", re.compile(r"\bread-from-writer\b")),
    Name("a store's hand-on mark (`owners::hand_to`, `hand_to_named`, `answered_here`, `handed`)",
         re.compile(r"\bhand_to(?:_named)?\b|\bNOT_THIS_GROUPS\b"
                    r"|\bowners::(?:\{[^}]*\b)?(?:answered_here|handed)\b"),
         (BUS + "owners.rs", BUS + "router.rs", LAKE + "memory.rs", LAKE + "postgres.rs",
          LAKE + "postgres/placing.rs", LAKE + "service.rs"), "A2"),
    Name("the writer group's header (`request_to_group`, `serve_group`)",
         re.compile(r"\bWRITER_GROUP_HEADER\b|\bMeridian-Writer-Group\b|\brequest_to_group\b|\bserve_group\b"),
         (BUS + "owners.rs", BUS + "backend.rs", BUS + "nats.rs", BUS + "router.rs"), "A2"),
    Name("the pre-route and the pass (`hand_writes_on`, `route_writes_by`, `hand_to_owner`)",
         re.compile(r"\bhand_writes_on\b|\broute_writes_by\b|\bhand_to_owner\b|\bhand_unless_refusing\b"),
         (BUS + "router.rs", "crates/lake-bin/src/main.rs", LAKE + "service.rs"), "A2"),
    Name("a stopped writer's hand-on (`stop_writing_here`, `refuse_from_here`, `refused_once_fenced`)",
         re.compile(r"\bstop_writing_here\b|\brefuse_from_here\b|\brefused_once_fenced\b|\bNO_LONGER_WRITES\b"),
         (BUS + "router.rs", BUS + "router/asking.rs", "crates/member/src/member/stopping.rs"), "A2"),
    Name("the lake's `platform.lake.internal.record` topic",
         re.compile(r"\bINTERNAL_RECORD\b|\bplatform\.lake\.internal\.record\b"),
         (BUS + "owners.rs", BUS + "router.rs", BUS + "sender.rs", LAKE + "service.rs"), "A2"),
    Name("the book's `platform.book.internal.command` topic",
         re.compile(r"\bINTERNAL_COMMAND\b|\bplatform\.book\.internal\.command\b")),
)


def ends_said(text: str, ends: str) -> bool:
    """Whether a marker of the file speaks of a hand-on, and of what ends it."""
    reasons = [m.group(2) or "" for m in MARKER.finditer(text)]
    return any(re.search(rf"\b{re.escape(ends)}\b", said) and "hand" in said for said in reasons)


def check_hand_on(root: Path, names: tuple[Name, ...] = NAMES) -> list[str]:
    failures, unmarked = [], {}
    files = {path: code for path, code in shipped_files(root, ["crates"]).items()
             if not path.startswith(NOT_READ)}
    for name in names:
        for path, code in sorted(files.items()):
            at = name.found.search(code) if path.startswith(name.under) else None
            if at and path not in name.held:
                line = code.count("\n", 0, at.start()) + 1
                failures.append(f"hand-on: {path}:{line}: {name.said}: no member hands a request on; it answers "
                                "\"not the owner\", and the asker asks there (M5 5.3)")
            elif at and not ends_said(text_of(root, path) or "", name.ends):
                unmarked[(path, name.ends)] = name.said
        for path in name.held:
            if path not in files or not name.found.search(files[path]):
                failures.append(f"hand-on: {path} no longer holds {name.said}: take it out of its row in "
                                "tools/structure/hand_on.py")
    for (path, ends), said in sorted(unmarked.items()):
        failures.append(f"hand-on: {path} holds {said}, with no `INTERIM(vNN): <the hand-on, until {ends}>` in it")
    return failures


# T20: the sender a reply inbox told, ended by the verified sender (M5 3.4),
# and the four stores on one login, ended by a login each (3.2): no row of the
# register is of either again. The shared login's own row stays while it does.
SENDER_FILES = ("crates/bus/src/inbox.rs", "crates/bus/tests/nats.rs", "crates/config/src/tests.rs",
                "crates/lake/src/tests/shards.rs")
SENDER_SAID = re.compile(r"\breply-inbox\b|_INBOX\.runtime\b")
SHARED_LOGIN = "crates/member/src/broker/runtime_32_0.rs"


def check_sender_rows(root: Path, cfg: dict) -> list[str]:
    register = cfg["interims_register"]
    rows = [line.split("\t", 2) for line in (text_of(root, register) or "").splitlines() if line.count("\t") >= 2]
    failures = [f"T20: {register} holds {place}'s \"{said[:80]}\": who sent a request is read from the subject the "
                "broker delivered, and each store has its own login (M5 3.2, 3.4)" for _, place, said in rows
                if place.rsplit(":", 1)[0] in SENDER_FILES or SENDER_SAID.search(said)]
    if not any(place.rsplit(":", 1)[0] == SHARED_LOGIN and "`runtime`" in said for _, place, said in rows):
        failures.append(f"T20: {register} holds no row for {SHARED_LOGIN}: where the login `runtime` has gone, this "
                        "check's half of it goes too")
    return failures
