#!/usr/bin/env python3
"""A start-up Job's rights are there whenever its Job is, over the chart's renders.

Three Jobs (JOBS, by their container) hold rights through a RoleBinding that
is a Helm hook, and delete it when their work is done (decisions/016). Each
Job is named by its release's revision, so an install, an upgrade and a
rollback each make it; the hook that makes its grant must run at each. In CI
run 51541545223 it ran at no rollback: the rolled-back Jobs restarted on a
403, and the next upgrade's found the grant taken by those. So in every
render chart-check feeds this, for each of the three:

  - its account is the subject of one hook RoleBinding, whose hooks are
    HOOKS and which is replaced each time (before-hook-creation);
  - that hook comes after every hook Job of the render, by its weight: a
    preflight that refuses an upgrade leaves no rights bound;
  - the grant carries the release's revision (REVISION), and the Job is told
    the same one, and is named by it;
  - the Job is told the grant by its name, and the former name, which is
    another's and which nothing renders: a Job of chart 0.1.988 deletes that
    one whatever its revision;
  - its Role names both, `get` and `delete` on the grant and `delete` on the
    former name, and no other RoleBinding.

And each of the three is found in some render, and in some render a hook Job
at an upgrade (the preflight), or the rule was held to nothing.

Usage:  { helm template ...; printf '%s\\n' '---' '# chart-check: a render ends'; ... } \\
            | python3 tools/chart_job_grants.py
        python3 tools/chart_job_grants.py --self-test
Exit:   0 holds, 1 broken (each finding said), 2 asked wrongly
Standard library only.
"""

from __future__ import annotations

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from chart_restricted import RENDER_ENDS, load  # noqa: E402

JOBS = {"first-run": "MERIDIAN_FIRST_RUN", "settings-key": "MERIDIAN_SETTINGS_KEY",
        "dashboard-key": "MERIDIAN_DASHBOARD_KEY"}
HOOKS = {"pre-install", "pre-upgrade", "pre-rollback"}
HOOK, WEIGHT, POLICY = "helm.sh/hook", "helm.sh/hook-weight", "helm.sh/hook-delete-policy"
REVISION = "meridian.dev/release-revision"


def meta(doc: dict) -> dict:
    return doc.get("metadata") or {}


def notes(doc: dict) -> dict:
    return meta(doc).get("annotations") or {}


def hooks(doc: dict) -> set[str]:
    return {each.strip() for each in str(notes(doc).get(HOOK) or "").split(",") if each.strip()}


def weight(doc: dict) -> int:
    return int(str(notes(doc).get(WEIGHT) or 0))


def bindings_allowed(role: dict) -> set[tuple[str, str]]:
    """Each RoleBinding a Role names, with each verb: `*` where it names none."""
    return {(name, verb) for rule in role.get("rules") or [] if "rolebindings" in (rule.get("resources") or [])
            for name in rule.get("resourceNames") or ["*"] for verb in rule.get("verbs") or []}


def judge(docs: list) -> tuple[list[str], set[str], bool]:
    """One render: what breaks the rule, the Jobs found, and whether it holds
    a hook Job at an upgrade."""
    docs = [doc for doc in docs if isinstance(doc, dict)]
    of = lambda kind: [doc for doc in docs if doc.get("kind") == kind]  # noqa: E731
    before = [doc for doc in of("Job") if hooks(doc)]
    roles = {meta(role).get("name"): role for role in of("Role")}
    rendered = {meta(binding).get("name") for binding in of("RoleBinding")}
    problems, found = [], set()
    for job in of("Job"):
        pod = ((job.get("spec") or {}).get("template") or {}).get("spec") or {}
        for container in pod.get("containers") or []:
            which = container.get("name")
            if which not in JOBS or hooks(job):
                continue
            found.add(which)
            name, says = meta(job).get("name", "?"), problems.append
            env = {e.get("name"): str(e.get("value")) for e in container.get("env") or [] if isinstance(e, dict)}
            told = {what: env.get(f"{JOBS[which]}_{what}") for what in ("BINDING", "REVISION", "FORMER_BINDING")}
            account = pod.get("serviceAccountName")
            grants = [b for b in of("RoleBinding") if hooks(b)
                      and any(s.get("name") == account for s in b.get("subjects") or [])]
            if len(grants) != 1:
                says(f"Job {name}: {len(grants)} hook RoleBindings bind its account {account}, not one")
                continue
            grant = grants[0]
            mine = meta(grant).get("name")
            if hooks(grant) != HOOKS:
                says(f"RoleBinding {mine} is made at {', '.join(sorted(hooks(grant)))}, and its Job {name} at every "
                     f"install, upgrade and rollback: without {', '.join(sorted(HOOKS - hooks(grant))) or 'more'} "
                     f"the Job starts with no rights")
            if notes(grant).get(POLICY) != "before-hook-creation":
                says(f"RoleBinding {mine} is not replaced each time ({POLICY}: {notes(grant).get(POLICY)})")
            late = [each for each in before if weight(each) >= weight(grant)]
            if late:
                says(f"RoleBinding {mine}, at weight {weight(grant)}, is made before the hook Job "
                     f"{', '.join(meta(each).get('name', '?') for each in late)} has passed")
            revision = notes(grant).get(REVISION)
            if revision is None or str(revision) != told["REVISION"] or not name.endswith(f"-{revision}"):
                says(f"RoleBinding {mine} carries revision {revision} ({REVISION}), and its Job {name} is told "
                     f"{told['REVISION']}")
            if told["BINDING"] != mine:
                says(f"Job {name} is told its grant is {told['BINDING']}, and it is {mine}")
            former = told["FORMER_BINDING"]
            if not former or former in rendered:
                says(f"Job {name}'s former grant is {former}: a name nothing renders is wanted, since a Job of chart "
                     f"0.1.988 deletes the one by that name")
            role = (grant.get("roleRef") or {}).get("name")
            want = {(mine, "get"), (mine, "delete"), (former, "delete")}
            if bindings_allowed(roles.get(role) or {}) != want:
                says(f"Role {role} may {sorted(bindings_allowed(roles.get(role) or {}))} of RoleBindings, not "
                     f"{sorted(want, key=str)}")
    return problems, found, any("pre-upgrade" in hooks(doc) for doc in before)


def check(text: str) -> list[str]:
    renders = [part for part in RENDER_ENDS.split(text) if part.strip()]
    if not renders:
        return ["no render was given, so this proves nothing"]
    problems, seen, preflight = [], set(), False
    for at, part in enumerate(renders, 1):
        broken, found, held = judge(load(part))
        preflight = preflight or held
        problems += [f"render {at}: {each}" for each in broken]
        seen |= found
    if set(JOBS) - seen:
        problems.append(f"found no Job running {', '.join(sorted(set(JOBS) - seen))}, so the rule was held to less "
                        f"than the three")
    if not preflight:
        problems.append("no render holds a hook Job at an upgrade, so the grants' order was held to nothing")
    return problems


END = "---\n# chart-check: a render ends\n"
PREFLIGHT = ("---\napiVersion: batch/v1\nkind: Job\nmetadata:\n  name: check-preflight\n  annotations:\n"
             '    "helm.sh/hook": pre-upgrade\n    "helm.sh/hook-weight": "10"\n'
             "spec:\n  template:\n    spec:\n      containers:\n        - name: preflight\n          image: \"x\"\n")


def one(which: str) -> str:
    """A start-up Job, its grant and its Role, as the chart writes them."""
    name, env = f"check-{which}", JOBS[which]
    return (f"---\nkind: Role\nmetadata:\n  name: {name}\nrules:\n"
            f'  - apiGroups: [""]\n    resources: ["secrets"]\n    resourceNames: ["{name}"]\n    verbs: ["get"]\n'
            f'  - apiGroups: ["rbac.authorization.k8s.io"]\n    resources: ["rolebindings"]\n'
            f'    resourceNames: ["{name}-rights"]\n    verbs: ["get", "delete"]\n'
            f'  - apiGroups: ["rbac.authorization.k8s.io"]\n    resources: ["rolebindings"]\n'
            f'    resourceNames: ["{name}-grant"]\n    verbs: ["delete"]\n'
            f"---\nkind: RoleBinding\nmetadata:\n  name: {name}-rights\n  annotations:\n"
            f'    "helm.sh/hook": pre-install,pre-upgrade,pre-rollback\n    "helm.sh/hook-weight": "20"\n'
            f'    "helm.sh/hook-delete-policy": before-hook-creation\n    {REVISION}: "1"\n'
            f"subjects:\n  - kind: ServiceAccount\n    name: {name}\nroleRef:\n  kind: Role\n  name: {name}\n"
            f"---\nkind: Job\nmetadata:\n  name: {name}-1\nspec:\n  template:\n    spec:\n"
            f"      serviceAccountName: {name}\n      containers:\n        - name: {which}\n          image: \"x\"\n"
            f"          env:\n            - name: {env}_BINDING\n              value: \"{name}-rights\"\n"
            f"            - name: {env}_REVISION\n              value: \"1\"\n"
            f"            - name: {env}_FORMER_BINDING\n              value: \"{name}-grant\"\n")


def render(old: str = "", new: str = "") -> str:
    """The three and the preflight; `old` put as `new` in the first of them."""
    first = one("first-run")
    if old and old not in first:
        raise SystemExit(f"chart_job_grants self-test: the planted text is not in the render: {old!r}")
    return first.replace(old, new) + one("settings-key") + one("dashboard-key") + PREFLIGHT + END


PLANTED = {
    "a grant not made at a rollback": (",pre-rollback", "", "without pre-rollback"),
    "a grant kept from the roll before": ("before-hook-creation", "hook-failed", "is not replaced each time"),
    "a grant with no weight": ('    "helm.sh/hook-weight": "20"\n', "", "is made before the hook Job check-preflight"),
    "a grant at the preflight's weight": ('"20"', '"10"', "is made before the hook Job check-preflight"),
    "a grant naming no revision": (f'    {REVISION}: "1"\n', "", "carries revision None"),
    "a Job told another revision": ('_REVISION\n              value: "1"', '_REVISION\n              value: "2"', "is told 2"),
    "a grant under the name 0.1.988's Job deletes": ("first-run-rights", "first-run-grant", "former grant is"),
    "a Job told another grant": ('_BINDING\n              value: "check-first-run-rights"',
                                 '_BINDING\n              value: "check-x"', "is told its grant is check-x"),
    "a Role that may not read its grant": ('["get", "delete"]', '["delete"]', "Role check-first-run may"),
    "a Role that may delete any binding": ('    resourceNames: ["check-first-run-rights"]\n', "", "Role check-first-run may"),
    "a grant that is no hook": ('    "helm.sh/hook": pre-install,pre-upgrade,pre-rollback\n', "", "0 hook RoleBindings"),
    "no first-run Job": ("- name: first-run\n", "- name: other\n", "found no Job running first-run"),
}


def self_test() -> int:
    wrong = [f"the clean render failed: {found}" for found in [check(render())] if found]
    renders = {what: (render(old, new), said) for what, (old, new, said) in PLANTED.items()}
    renders["no preflight"] = (render().replace(PREFLIGHT, ""), "order was held to nothing")
    renders["a second render"] = (render() + render(",pre-rollback", ""), "render 2: ")
    renders["nothing"] = ("", "no render was given")
    for what, (text, said) in renders.items():
        found = check(text)
        if not any(said in each for each in found):
            wrong.append(f"planted {what}, and it did not say '{said}': {found or 'it passed'}")
    for each in wrong:
        print(f"chart_job_grants self-test FAILED: {each}", file=sys.stderr)
    if not wrong:
        print(f"chart_job_grants: self-test OK (a clean render passes, {len(renders)} planted each fail)")
    return 1 if wrong else 0


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        return self_test()
    if argv:
        print(__doc__, file=sys.stderr)
        return 2
    problems = check(sys.stdin.read())
    for problem in problems:
        print(f"chart_job_grants FAILED: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
