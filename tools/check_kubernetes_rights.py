#!/usr/bin/env python3
"""The chart's Roles and bindings, rendered, are the contract's Kubernetes rights.

This is core's own check of its chart (T-K, the registry's table L): it reads
a `helm template` render, joins each Role to the ServiceAccounts its
RoleBindings name, and compares what each account may do with
deploy/chart/files/kubernetes-roles.json, which meridian-schema's
codegen/kubernetes_rights.py generates from the contract bundle. Until v32.8
the templates do not range over that file (the registry spec's section 5:
"until then T-K compares ... with a file"), so this keeps the two in step.

Both are normalised to cells: (account, API group, resource, resource name or
`*`, verb), with the release's fullname written `{fullname}` as the file
writes it. The render and the file must hold the same cells, both ways: a
verb a rendered Role holds that the table lacks fails, and so does a verb the
table gives that no Role renders. So does anything this cannot read as a
cell: a ClusterRole or ClusterRoleBinding, a Role no binding names, a binding
to anything but a ServiceAccount, a rule in a shape it does not know.
And every container that takes a seat (the control database's URL and a
lease) is told the generation floor's ConfigMap and the deployment's ID, its
account a subject of the floor's RoleBinding (FLOOR_VAR, below).

  default   the chart's defaults (the two values the runbook gives): the
            render equals the file;
  ha        the ha profile: the render equals the file plus HA_CELLS, the
            cells table L does not carry yet, pinned one by one, so a new
            ha rule fails as a default one does.

Usage:  helm template ... | python3 tools/check_kubernetes_rights.py default|ha [--fullname NAME]
        python3 tools/check_kubernetes_rights.py --self-test
Exit:   0 the render is the table, 1 it is not (naming each cell), 2 usage
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
TABLE = "deploy/chart/files/kubernetes-roles.json"
FULLNAME = "check-meridian-runtime"
ANY_NAME = "*"

# INTERIM(v32): the ha profile's Role cells table L does not carry; v32.8's L carries them and this list goes.
# Table L describes the chart's defaults, and what renders only off them (the
# database's and the members' Roles, the conductor's second binding, the
# launcher's ha rules) is one known gap until v32.8; so the ha render is the
# table plus exactly these cells, and a new ha rule fails as a default one does.
HA_CELLS = sorted(
    [("{fullname}-database", "", "configmaps", ANY_NAME, verb)
     for verb in ("get", "list", "watch", "create", "update", "patch", "delete")]
    + [("{fullname}-database", "", "pods", ANY_NAME, verb)
       for verb in ("get", "list", "watch", "patch")]
    + [("{fullname}-member", "coordination.k8s.io", "leases", ANY_NAME, verb)
       for verb in ("get", "create", "update")]
    # The conductor's second binding, to the members' Role.
    + [("{fullname}-conductor", "coordination.k8s.io", "leases", ANY_NAME, verb)
       for verb in ("create", "update")]
    + [("{fullname}-launcher", "", "serviceaccounts", ANY_NAME, verb)
       for verb in ("create", "get", "update", "delete")]
    + [("{fullname}-launcher", "rbac.authorization.k8s.io", resource, ANY_NAME, verb)
       for resource in ("roles", "rolebindings") for verb in ("create", "get", "update", "delete")]
    + [("{fullname}-launcher", "", "pods", ANY_NAME, verb)
       for verb in ("list", "create", "get", "delete")]
    + [("{fullname}-launcher", "coordination.k8s.io", "leases", ANY_NAME, verb)
       for verb in ("get", "create", "update")]
    # The generation floor's Role, bound to the members' account where it renders.
    + [("{fullname}-member", "", "configmaps", "{fullname}-generation-floor", verb)
       for verb in ("get", "update")]
)

# INTERIM(v32): the generation floor's cells (the restore orchestrator 5.2), in
# every profile, until table L carries its rows (design matrix/kubernetes-rights.tsv).
FLOOR_CELLS = sorted(
    (account, "", "configmaps", "{fullname}-generation-floor", verb)
    for account in ("{fullname}-conductor", "{fullname}-launcher")
    for verb in ("get", "update")
)

# The floor's wiring (the restore orchestrator 5.2; M2 6.4; the coordinator and
# the CTO, 2026-12-13): a container that takes a seat -- it carries the
# control database's URL and a lease, the pair that makes a member take its
# seat (`record::Seats::from_env`) -- looks at the control database's
# timeline before any take, and raises through the floor. So it is told the
# floor's ConfigMap by name, as rendered, and the deployment's ID (empty
# before registration), and its pod's account is a subject of the floor's
# RoleBinding. A migrate container carries the URL and no lease: it takes
# no seat, and the rule does not reach it.
SEAT_PAIR = ("MERIDIAN_CONTROL_DATABASE_URL", "MERIDIAN_LEASE_NAME")
# The components that take a seat in the ownership record (M2 2.1), each
# with a lease in the ha profile: the containers the ha render must show.
SEAT_HOLDERS = ("bor", "conductor", "instrument", "lake", "street")
FLOOR_VAR = "MERIDIAN_GENERATION_FLOOR_CONFIG_MAP"
DEPLOYMENT_VAR = "MERIDIAN_DEPLOYMENT_ID"
POD_KINDS = ("Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob")
CONTAINER = re.compile(r"^(\s+)- name: (\S+)\n\1  image:", re.M)
ENV_ITEM = re.compile(r"^\s+- name: (\w+)\n\s+(value|valueFrom):[ \t]*(.*)$", re.M)

RULE_KEYS = ("apiGroups", "resources", "resourceNames", "verbs")
FLOW_LIST = re.compile(r"^\[.*\]$")


class Unreadable(Exception):
    """A render this cannot read as cells."""


def documents(render: str) -> list[str]:
    return [doc for doc in re.split(r"^---\s*$", render, flags=re.M) if doc.strip()]


def top(doc: str, key: str) -> str | None:
    found = re.search(rf"^{key}:[ \t]*(\S.*)?$", doc, re.M)
    return None if found is None else (found.group(1) or "").strip()


def block(doc: str, key: str) -> list[str]:
    """The lines under a top-level `key:`, up to the next top-level key."""
    lines, inside = [], False
    for line in doc.splitlines():
        if re.match(rf"^{key}:\s*$", line):
            inside = True
            continue
        if inside and line and not line.startswith((" ", "#")):
            break
        if inside and line.strip() and not line.lstrip().startswith("#"):
            lines.append(line)
    return lines


def name_of(doc: str) -> str:
    for line in block(doc, "metadata"):
        found = re.match(r"^  name:\s*(\S+)\s*$", line)
        if found:
            return found.group(1).strip("\"'")
    raise Unreadable("a document with no metadata.name")


def items(lines: list[str], what: str) -> list[dict[str, str]]:
    """`  - key: value` items at two spaces, each a flat mapping."""
    out: list[dict[str, str]] = []
    for line in lines:
        found = re.match(r"^  (- |  )(\w+):\s*(.*)$", line)
        if not found:
            raise Unreadable(f"{what}: a line this does not read: {line.strip()!r}")
        start, key, value = found.groups()
        if start == "- ":
            out.append({})
        if not out:
            raise Unreadable(f"{what}: {key} before any item")
        if key in out[-1]:
            raise Unreadable(f"{what}: {key} twice in one item")
        out[-1][key] = value.strip()
    return out


def flow(value: str, what: str) -> list[str]:
    if not FLOW_LIST.match(value):
        raise Unreadable(f"{what}: {value!r} is not a list written [\"a\", \"b\"]")
    try:
        listed = json.loads(value)
    except json.JSONDecodeError as failed:
        raise Unreadable(f"{what}: {value!r}: {failed}") from None
    if not all(isinstance(entry, str) for entry in listed):
        raise Unreadable(f"{what}: {value!r} holds something other than strings")
    return listed


def normal(name: str, fullname: str) -> str:
    return "{fullname}" + name[len(fullname):] if name.startswith(fullname) else name


def rendered_cells(render: str, fullname: str) -> set[tuple[str, str, str, str, str]]:
    roles: dict[str, list[dict[str, list[str]]]] = {}
    bindings: list[tuple[str, str, str]] = []
    for doc in documents(render):
        kind = top(doc, "kind")
        if kind in ("ClusterRole", "ClusterRoleBinding"):
            raise Unreadable(f"a {kind}, {name_of(doc)}: table L holds namespaced Roles alone")
        if kind == "Role":
            name = name_of(doc)
            rules = []
            for rule in items(block(doc, "rules"), f"Role {name}"):
                unknown = set(rule) - set(RULE_KEYS)
                if unknown or not {"apiGroups", "resources", "verbs"} <= set(rule):
                    raise Unreadable(f"Role {name}: a rule with keys {sorted(rule)}")
                rules.append({key: flow(rule[key], f"Role {name}") for key in rule})
            if not rules:
                raise Unreadable(f"Role {name}: no rules read")
            roles[name] = rules
        elif kind == "RoleBinding":
            name = name_of(doc)
            ref = {}
            for line in block(doc, "roleRef"):
                found = re.match(r"^  (\w+):\s*(\S+)\s*$", line)
                if not found:
                    raise Unreadable(f"RoleBinding {name}: roleRef line {line.strip()!r}")
                ref[found.group(1)] = found.group(2)
            if ref.get("kind") != "Role" or "name" not in ref:
                raise Unreadable(f"RoleBinding {name}: roleRef {ref} is not a Role by name")
            subjects = items(block(doc, "subjects"), f"RoleBinding {name}")
            if not subjects:
                raise Unreadable(f"RoleBinding {name}: no subjects read")
            for subject in subjects:
                if subject.get("kind") != "ServiceAccount" or "name" not in subject:
                    raise Unreadable(f"RoleBinding {name}: a subject that is not a ServiceAccount: {subject}")
                bindings.append((name, subject["name"], ref["name"]))
    bound = {role for _, _, role in bindings}
    for role in sorted(set(roles) - bound):
        raise Unreadable(f"Role {role} is bound to no account")
    cells = set()
    for binding, account, role in bindings:
        if role not in roles:
            raise Unreadable(f"RoleBinding {binding} names Role {role}, which is not rendered")
        for rule in roles[role]:
            for group in rule["apiGroups"]:
                for resource in rule["resources"]:
                    for named in rule.get("resourceNames") or [ANY_NAME]:
                        for verb in rule["verbs"]:
                            cells.add((normal(account, fullname), group, resource,
                                       normal(named, fullname), verb))
    return cells


def table_cells(table: dict) -> set[tuple[str, str, str, str, str]]:
    cells = set()
    for role in table["roles"]:
        for rule in role["rules"]:
            for group in rule["apiGroups"]:
                for resource in rule["resources"]:
                    for named in rule.get("resourceNames") or [ANY_NAME]:
                        for verb in rule["verbs"]:
                            cells.add((role["kubernetes_service_account"], group, resource, named, verb))
    return cells


def differences(render: str, table: dict, profile: str, fullname: str) -> list[str]:
    try:
        got = rendered_cells(render, fullname)
    except Unreadable as unreadable:
        return [f"the render is not read as cells: {unreadable}"]
    want = table_cells(table) | set(FLOOR_CELLS) | (set(HA_CELLS) if profile == "ha" else set())

    def said(cell: tuple[str, str, str, str, str]) -> str:
        return f"{cell[0]}: {cell[1] or 'core'}/{cell[2]} {cell[3]} {cell[4]}"

    return ([f"rendered and not in the table: {said(cell)}" for cell in sorted(got - want)]
            + [f"in the table and not rendered: {said(cell)}" for cell in sorted(want - got)])


def floor_wiring(render: str, fullname: str, profile: str = "default") -> list[str]:
    """Each seat-taking container told the floor and the deployment, its account bound to the floor.

    In the ha profile every seat holder has a lease, so each of SEAT_HOLDERS is found among them:
    a render where the rule reaches no container, or not all five, is not a pass."""
    floor = f"{fullname}-generation-floor"
    maps, subjects, problems = set(), None, []
    found: set[str] = set()
    pods: list[tuple[str, str]] = []
    for doc in documents(render):
        kind = top(doc, "kind")
        if kind == "ConfigMap" and name_of(doc) == floor:
            maps.add(floor)
        elif kind == "RoleBinding" and name_of(doc) == floor:
            subjects = {s.get("name", "").strip("\"'") for s in items(block(doc, "subjects"), f"RoleBinding {floor}")
                        if s.get("kind") == "ServiceAccount"}
        elif kind in POD_KINDS:
            pods.append((f"{kind} {name_of(doc)}", doc))
    for pod, doc in pods:
        account = re.search(r"^\s+serviceAccountName:\s*(\S+)\s*$", doc, re.M)
        account = account.group(1).strip("\"'") if account else "default"
        starts = list(CONTAINER.finditer(doc))
        for at, container in enumerate(starts):
            chunk = doc[container.start():starts[at + 1].start() if at + 1 < len(starts) else len(doc)]
            env = {found.group(1): (found.group(2), found.group(3).strip().strip("\"'"))
                   for found in ENV_ITEM.finditer(chunk)}
            if not all(var in env for var in SEAT_PAIR):
                continue
            found.add(container.group(2))
            said = f"{pod}, container {container.group(2)}"
            if env.get(FLOOR_VAR) != ("value", floor):
                problems.append(f"{said} takes a seat and is not told the floor: {FLOOR_VAR} is "
                                f"{env[FLOOR_VAR][1] if FLOOR_VAR in env else 'unset'}, not {floor}")
            if DEPLOYMENT_VAR not in env:
                problems.append(f"{said} takes a seat and is not told the deployment: {DEPLOYMENT_VAR} unset")
            if floor not in maps:
                problems.append(f"{said} takes a seat and no ConfigMap {floor} is rendered")
            if subjects is None or account not in subjects:
                problems.append(f"{said} takes a seat under account {account}, which is not a subject "
                                f"of the RoleBinding {floor}")
    if profile == "ha" and not set(SEAT_HOLDERS) <= found:
        problems.append(f"the ha render shows no seat-taking container ({' and '.join(SEAT_PAIR)}) named "
                        f"{', '.join(sorted(set(SEAT_HOLDERS) - found))}: found {', '.join(sorted(found)) or 'none'}, "
                        f"so the floor's wiring was held to less than the five seat holders")
    return problems


def wired(fullname: str, *, floor: str | None = "{floor}", deployment: bool = True,
          account: str = "{fullname}-member", bound: tuple[str, ...] = ("{fullname}-member",),
          lease: bool = True, holders: tuple[str, ...] = ("bor",)) -> str:
    """A render of each seat holder's pod in `holders`, the floor and its binding, as the chart writes them."""
    named = lambda text: text.replace("{floor}", "{fullname}-generation-floor").replace("{fullname}", fullname)
    env = [("MERIDIAN_CONTROL_DATABASE_URL", None), ("MERIDIAN_DEPLOYMENT_ID", "DEP-check")]
    env = [pair for pair in env if deployment or pair[0] != DEPLOYMENT_VAR]
    if lease:
        env.append(("MERIDIAN_LEASE_NAME", named("{fullname}-{holder}")))
    if floor is not None:
        env.append((FLOOR_VAR, named(floor)))
    said = "".join(f"            - name: {name}\n" + (f"              value: \"{value}\"\n" if value is not None else
                   "              valueFrom:\n                secretKeyRef:\n                  name: x\n                  key: url\n")
                   for name, value in env)
    subjects = "".join(f"  - kind: ServiceAccount\n    name: {named(each)}\n    namespace: default\n" for each in bound)
    return (f"---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {named('{floor}')}\n"
            f"---\napiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nmetadata:\n  name: {named('{floor}')}\n"
            f"subjects:\n{subjects}roleRef:\n  kind: Role\n  name: {named('{floor}')}\n"
            + "".join(
                f"---\napiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: {named('{fullname}-' + holder)}\n"
                f"spec:\n  template:\n    spec:\n      serviceAccountName: {named(account)}\n      containers:\n"
                f"        - name: {holder}\n          image: \"x\"\n          env:\n"
                f"{said.replace('{holder}', holder)}" for holder in holders))


def synthetic(cells: set[tuple[str, str, str, str, str]], fullname: str) -> str:
    """A render of `cells`, one Role and one binding per account, as the chart writes them."""
    out = []
    by_account: dict[str, list] = {}
    for cell in sorted(cells):
        by_account.setdefault(cell[0], []).append(cell)
    for account, held in by_account.items():
        name = account.replace("{fullname}", fullname)
        rules = []
        for _, group, resource, named, verb in held:
            rule = f'  - apiGroups: ["{group}"]\n    resources: ["{resource}"]\n'
            if named != ANY_NAME:
                rule += f'    resourceNames: ["{named.replace("{fullname}", fullname)}"]\n'
            rules.append(rule + f'    verbs: ["{verb}"]\n')
        out.append(f"apiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: {name}\n"
                   f"  labels:\n    app.kubernetes.io/name: meridian-runtime\nrules:\n{''.join(rules)}")
        out.append(f"apiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nmetadata:\n  name: {name}\n"
                   f"subjects:\n  - kind: ServiceAccount\n    name: {name}\n    namespace: default\n"
                   f"roleRef:\n  kind: Role\n  name: {name}\n  apiGroup: rbac.authorization.k8s.io\n")
    return "---\n" + "---\n".join(out)


def self_test() -> int:
    table = json.loads((ROOT / TABLE).read_text())
    clean = table_cells(table) | set(FLOOR_CELLS)
    plain = synthetic(clean, FULLNAME)
    ha = synthetic(clean | set(HA_CELLS), FULLNAME)
    first = sorted(clean)[0]
    conductor_pods = next(c for c in sorted(clean) if c[0] == "{fullname}-conductor" and c[2] == "pods")
    planted = {
        # F15: a rendered Role with a verb the table lacks.
        "a verb the table lacks": synthetic(clean | {conductor_pods[:4] + ("delete",)}, FULLNAME),
        "a verb the table gives, not rendered": synthetic(clean - {first}, FULLNAME),
        "an ha cell at the defaults": synthetic(clean | {HA_CELLS[0]}, FULLNAME),
        "a ClusterRole": plain + "---\nkind: ClusterRole\nmetadata:\n  name: x\nrules:\n"
                         '  - apiGroups: [""]\n    resources: ["nodes"]\n    verbs: ["get"]\n',
        "a Role bound to nothing": plain + "---\nkind: Role\nmetadata:\n  name: loose\nrules:\n"
                                   '  - apiGroups: [""]\n    resources: ["pods"]\n    verbs: ["get"]\n',
        "a binding to a user": plain.replace("  - kind: ServiceAccount\n", "  - kind: User\n", 1),
        "a rule in block form": plain.replace('    verbs: ["', '    verbs:\n    - "', 1),
    }
    problems = []
    for profile, render in (("default", plain), ("ha", ha)):
        if differences(render, table, profile, FULLNAME):
            problems.append(f"the clean {profile} render failed: {differences(render, table, profile, FULLNAME)}")
    for what, render in planted.items():
        if not differences(render, table, "default", FULLNAME):
            problems.append(f"planted {what}, and it passed")
    if not differences(synthetic(clean | set(HA_CELLS[1:]), FULLNAME), table, "ha", FULLNAME):
        problems.append("planted an ha render missing a pinned cell, and it passed")
    if not differences(synthetic(clean | set(HA_CELLS) | {conductor_pods[:4] + ("delete",)}, FULLNAME),
                       table, "ha", FULLNAME):
        problems.append("planted an ha render with a verb neither the table nor the pins hold, and it passed")
    if len(HA_CELLS) != len(set(HA_CELLS)) or set(HA_CELLS) & clean:
        problems.append("HA_CELLS repeats a cell or holds one the table already gives")
    if set(FLOOR_CELLS) & table_cells(table):
        problems.append("FLOOR_CELLS holds a cell the table already gives: the pin goes")
    if not differences(synthetic(clean - {FLOOR_CELLS[0]}, FULLNAME), table, "default", FULLNAME):
        problems.append("planted a default render missing a floor cell, and it passed")
    if floor_wiring(wired(FULLNAME), FULLNAME):
        problems.append(f"the clean floor wiring failed: {floor_wiring(wired(FULLNAME), FULLNAME)}")
    if floor_wiring(wired(FULLNAME, floor=None, lease=False), FULLNAME):
        problems.append("a container with the URL and no lease (a migrate) was held to the floor's wiring")
    for what, render in {
        "a seat holder not told the floor": wired(FULLNAME, floor=None),
        "a seat holder told another ConfigMap": wired(FULLNAME, floor="{fullname}-other"),
        "a seat holder not told the deployment": wired(FULLNAME, deployment=False),
        "a seat holder under an account the floor does not bind": wired(FULLNAME, bound=("{fullname}-conductor",)),
    }.items():
        if not floor_wiring(render, FULLNAME):
            problems.append(f"planted {what}, and it passed")
    # review-b1-pr2-r2-b L1: the ha render's five seat holders are found, so
    # the wiring is never passed with nothing held to it.
    if floor_wiring(wired(FULLNAME, holders=SEAT_HOLDERS), FULLNAME, "ha"):
        problems.append(f"the clean ha floor wiring failed: "
                        f"{floor_wiring(wired(FULLNAME, holders=SEAT_HOLDERS), FULLNAME, 'ha')}")
    for what, render in {
        "an ha render where no container takes a seat": wired(FULLNAME, lease=False, holders=SEAT_HOLDERS),
        "an ha render with one seat holder not found": wired(FULLNAME, holders=SEAT_HOLDERS[1:]),
        "an ha render whose seat holders go by other variable names": wired(
            FULLNAME, holders=SEAT_HOLDERS).replace(SEAT_PAIR[0], "MERIDIAN_RECORD_DATABASE_URL"),
    }.items():
        if not floor_wiring(render, FULLNAME, "ha"):
            problems.append(f"planted {what}, and it passed")
    if floor_wiring(wired(FULLNAME, floor=None, lease=False), FULLNAME, "default"):
        problems.append("the defaults, where no member holds a lease, were held to ha's seat holders")
    if problems:
        print("check-kubernetes-rights self-test FAILED:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 1
    print(f"check-kubernetes-rights self-test OK: the clean renders pass, {len(planted) + 2} planted "
          f"renders each fail, the floor's wiring 4, ha's seat holders 3 ({len(clean)} cells in the table, "
          f"{len(HA_CELLS)} pinned for ha)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("profile", nargs="?", choices=["default", "ha"])
    parser.add_argument("--fullname", default=FULLNAME)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    if args.profile is None:
        parser.print_usage(sys.stderr)
        return 2
    table = json.loads((ROOT / TABLE).read_text())
    render = sys.stdin.read()
    found = differences(render, table, args.profile, args.fullname)
    try:
        found += floor_wiring(render, args.fullname, args.profile)
    except Unreadable as unreadable:
        found.append(f"the render's floor wiring is not read: {unreadable}")
    if found:
        print(f"check-kubernetes-rights FAILED ({args.profile}): the chart's Roles are not {TABLE}"
              + (" with the pinned ha cells" if args.profile == "ha" else "") + ":\n  " + "\n  ".join(found),
              file=sys.stderr)
        return 1
    print(f"check-kubernetes-rights OK ({args.profile}): the rendered Roles and bindings are {TABLE}"
          + (f" and the {len(HA_CELLS)} pinned ha cells" if args.profile == "ha" else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
