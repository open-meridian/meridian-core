#!/usr/bin/env python3
"""A seat holder with no Lease never surges, over the chart's renders.

A writer with no Lease takes its seat in the ownership record at every
start, and one that sees a later take steps down and exits. Where its
Deployment surges, a roll starts the new pod beside the old one: the new
pod takes the seat, the old one steps down, its kubelet starts it again,
it takes the seat back, and the new pod is the one that steps down and
restarts. So in every render chart-check feeds this:

  - every Deployment whose pod runs a seat holder's container (SEAT_HOLDERS,
    by the container's name; each writer group's copy is its own
    Deployment), not as a reader (MERIDIAN_MEMBER_MODE=reader) and told no
    Lease (MERIDIAN_LEASE_NAME), has a rollout that makes no pod before the
    old one is told to stop: `Recreate`, or a rolling update with
    `maxSurge: 0`. No strategy at all is Kubernetes' default, which surges;
  - each of the five seat holders is found as a writer, so a render where
    the rule reaches nothing is not a pass.

A writer told a Lease may surge: its new pod waits as a standby. A reader
takes no seat. With --group-copy, some render must also show a writer
group's copy held to the rule (a Deployment named `...-group-<n>` with no
Lease), so the copies are never passed unread.

Usage:  { helm template ...; printf '%s\\n' '---' '# chart-check: a render ends'; ... } \\
            | python3 tools/chart_no_surge.py [--group-copy]
        python3 tools/chart_no_surge.py --self-test
Exit:   0 holds, 1 broken (each finding said), 2 asked wrongly
Standard library only.
"""

from __future__ import annotations

import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from chart_restricted import RENDER_ENDS, load  # noqa: E402
from check_kubernetes_rights import LEASE_VAR, SEAT_HOLDERS  # noqa: E402

MODE_VAR = "MERIDIAN_MEMBER_MODE"
GROUP_COPY = re.compile(r"-group-[0-9]+$")


def surges(strategy) -> str | None:
    """Why a Deployment's strategy may make a pod beside the old one, or None."""
    if not strategy:
        return "it names no strategy, and Kubernetes' default surges (maxSurge 25%)"
    kind = strategy.get("type", "RollingUpdate")
    if kind == "Recreate":
        return None
    if kind != "RollingUpdate":
        return f"its strategy is {kind}, which this does not know"
    rolling = strategy.get("rollingUpdate") or {}
    if "maxSurge" not in rolling:
        return "its rolling update names no maxSurge, and Kubernetes' default is 25%"
    if str(rolling["maxSurge"]) not in ("0", "0%"):
        return f"its rolling update's maxSurge is {rolling['maxSurge']}"
    return None


def judge(docs: list) -> tuple[list[str], set[str], int]:
    """One render: what breaks the rule, the seat holders found as writers,
    and how many writer groups' copies with no Lease were held to it."""
    problems, writers, copies = [], set(), 0
    for doc in docs:
        if not isinstance(doc, dict) or doc.get("kind") != "Deployment":
            continue
        name = (doc.get("metadata") or {}).get("name", "?")
        spec = doc.get("spec") or {}
        pod = (spec.get("template") or {}).get("spec") or {}
        for container in pod.get("containers") or []:
            holder = container.get("name")
            if holder not in SEAT_HOLDERS:
                continue
            env = {e.get("name"): e.get("value") for e in container.get("env") or [] if isinstance(e, dict)}
            if env.get(MODE_VAR) == "reader":
                continue
            writers.add(holder)
            if LEASE_VAR in env:
                continue
            copies += bool(GROUP_COPY.search(name))
            why = surges(spec.get("strategy"))
            if why:
                problems.append(f"Deployment {name} runs the {holder} writer with no Lease ({LEASE_VAR} unset) and "
                                f"{why}: a roll would start a second writer beside the first, and each takes "
                                f"the seat from the other in turn")
    return problems, writers, copies


def check(text: str, group_copy: bool = False) -> list[str]:
    renders = [part for part in RENDER_ENDS.split(text) if part.strip()]
    if not renders:
        return ["no render was given, so this proves nothing"]
    problems, copies = [], 0
    for at, part in enumerate(renders, 1):
        found, writers, held = judge(load(part))
        copies += held
        problems += [f"render {at}: {each}" for each in found]
        missing = sorted(set(SEAT_HOLDERS) - writers)
        if missing:
            problems.append(f"render {at}: found no writer Deployment for {', '.join(missing)}, so the rule was "
                            f"held to less than the five seat holders")
    if group_copy and not copies:
        problems.append("no render shows a writer group's copy with no Lease (a Deployment named ...-group-<n>), "
                        "so the copies were not held to the rule")
    return problems


NO_SURGE = "  strategy:\n    type: RollingUpdate\n    rollingUpdate:\n      maxSurge: 0\n      maxUnavailable: 1\n"
SURGE = "  strategy:\n    type: RollingUpdate\n    rollingUpdate:\n      maxSurge: 1\n      maxUnavailable: 0\n"
RECREATE = "  strategy:\n    type: Recreate\n"
END = "---\n# chart-check: a render ends\n"


def deployment(holder: str, strategy: str = NO_SURGE, *, lease: bool = False, reader: bool = False,
               name: str | None = None, kind: str = "Deployment") -> str:
    """A seat holder's workload as the chart writes it."""
    env = "            - name: MERIDIAN_CONTROL_DATABASE_URL\n              valueFrom:\n" \
          "                secretKeyRef:\n                  name: d\n                  key: url\n"
    if reader:
        env = f"            - name: {MODE_VAR}\n              value: reader\n" + env
    if lease:
        env += f"            - name: {LEASE_VAR}\n              value: \"check-meridian-runtime-{holder}\"\n"
    return (f"---\n# Source: meridian-runtime/templates/{holder}.yaml\napiVersion: apps/v1\nkind: {kind}\n"
            f"metadata:\n  name: {name or 'check-meridian-runtime-' + holder}\nspec:\n  replicas: 1\n{strategy}"
            f"  template:\n    spec:\n      containers:\n        - name: {holder}\n          image: \"x\"\n"
            f"          env:\n{env}")


def render(more: str = "", **changed: str) -> str:
    """All five seat holders, none surging; `changed` replaces one's Deployment, `more` follows them."""
    return "".join(changed.get(holder, deployment(holder)) for holder in SEAT_HOLDERS) + more + END


def self_test() -> int:
    wrong = []
    clean = {
        "no seat holder surges": render(),
        "the conductor is Recreate": render(conductor=deployment("conductor", RECREATE)),
        "a writer told a Lease surges": render(street=deployment("street", SURGE, lease=True)),
        "a reader beside its writer names no strategy": render(deployment(
            "instrument", "", reader=True, name="check-meridian-runtime-instrument-reader")),
        "a Job runs a container of a seat holder's name": render(deployment("street", "", kind="Job")),
        "maxSurge is 0%": render(bor=deployment("bor", NO_SURGE.replace("maxSurge: 0", 'maxSurge: "0%"'))),
        "two renders": render() + render(conductor=deployment("conductor", RECREATE)),
    }
    planted = {
        "the street store with no strategy": (render(street=deployment("street", "")), "check-meridian-runtime-street "),
        "the instrument store surging by one": (render(instrument=deployment("instrument", SURGE)), "instrument "),
        "a rolling update naming no maxSurge": (render(lake=deployment(
            "lake", "  strategy:\n    type: RollingUpdate\n")), "names no maxSurge"),
        "a surge of 25%": (render(bor=deployment("bor", NO_SURGE.replace("maxSurge: 0", "maxSurge: 25%"))), "25%"),
        "a writer group's copy with no strategy": (render(deployment(
            "bor", "", name="check-meridian-runtime-bor-group-1")), "bor-group-1 "),
        "a second render that surges": (render() + render(street=deployment("street", "")), "render 2: "),
        "a render with no street store": (render(street=""), "no writer Deployment for street"),
        "a render whose only instrument store is a reader": (render(instrument=deployment(
            "instrument", reader=True)), "no writer Deployment for instrument"),
        "a seat holder that is a StatefulSet": (render(lake=deployment("lake", kind="StatefulSet")),
                                                "no writer Deployment for lake"),
        "nothing": ("", "no render was given"),
    }
    for what, text in clean.items():
        if check(text):
            wrong.append(f"{what}, and it failed: {check(text)}")
    for what, (text, said) in planted.items():
        found = check(text)
        if not found:
            wrong.append(f"planted {what}, and it passed")
        elif not any(said in each for each in found):
            wrong.append(f"planted {what}, and it failed without saying '{said}': {found}")
    copy = render(deployment("bor", name="check-meridian-runtime-bor-group-1"))
    leased = render(deployment("bor", SURGE, lease=True, name="check-meridian-runtime-bor-group-1"))
    if check(copy, group_copy=True):
        wrong.append(f"a writer group's copy that does not surge failed: {check(copy, group_copy=True)}")
    for what, text in (("no writer group's copy", render()), ("only a copy told a Lease", leased)):
        if not check(text, group_copy=True):
            wrong.append(f"asked for a writer group's copy, given {what}, and it passed")
    for each in wrong:
        print(f"chart_no_surge self-test FAILED: {each}", file=sys.stderr)
    if not wrong:
        print(f"chart_no_surge: self-test OK ({len(clean)} clean renders pass, {len(planted) + 2} planted each fail)")
    return 1 if wrong else 0


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        return self_test()
    if argv not in ([], ["--group-copy"]):
        print(__doc__, file=sys.stderr)
        return 2
    problems = check(sys.stdin.read(), group_copy=bool(argv))
    for problem in problems:
        print(f"chart_no_surge FAILED: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
