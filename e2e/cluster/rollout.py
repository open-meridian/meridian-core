"""Whether a release's workloads have finished rolling out, judged from their
objects as `meridian upgrade-deployment` judges it before it says an upgrade
is done (meridian-cli, upgrade_deployment.rs): each template seen by its
controller, every replica on it and ready, and nothing old left -- a
StatefulSet's current revision its update's.

`kubectl wait --for=condition=Available` is not that. A Deployment is
Available while no more of its pods are unavailable than its strategy
allows, so one that replaces a pod at a time (the dashboard's maxSurge 0,
maxUnavailable 1, with two copies) is Available all through its rollout,
an old pod still to be replaced: PR CI 44604574060 (failover, ha) port-
forwarded to the dashboard's last old pod there, and the rollout ended it
under the Move dialog's post ("Remote end closed connection without
response").

And what the upgrade runs read without a cluster's help, from PR CI
48178530238: which Jobs are the harness's own (`harness_made`), a base backup
expired in place of the one before (`expired_in_place`), how Helm last
applied a release (`applied_on_server`), and one step before another in a
run's order (`first_before`).

Shared by e2e/cluster/run.py and e2e/failover/run.py, which ask the API for
the objects. `rollout.py --self-test` holds the judgment to cases, no
cluster.
"""

import json
import sys


def unfinished(deployments, statefulsets):
    """Each of the Deployments and StatefulSets given (as the API answers
    them) whose rollout is not finished, and why; none when every one is."""
    left = []
    for kind, items in (("deployments", deployments), ("statefulsets", statefulsets)):
        for item in items:
            name, spec, status = item["metadata"]["name"], item.get("spec", {}), item.get("status", {})
            wanted = spec.get("replicas", 1)
            if item["metadata"].get("generation", 0) > status.get("observedGeneration", 0):
                left.append(f"{name}: its new template not yet seen")
            elif status.get("updatedReplicas", 0) < wanted:
                left.append(f"{name}: {status.get('updatedReplicas', 0)} of {wanted} on the new template")
            elif status.get("readyReplicas", 0) < wanted:
                left.append(f"{name}: {status.get('readyReplicas', 0)} of {wanted} ready")
            elif kind == "deployments" and (status.get("replicas", 0) > wanted
                                            or status.get("availableReplicas", 0) < wanted):
                left.append(f"{name}: old pods still being replaced")
            elif kind == "statefulsets" and spec.get("updateStrategy", {}).get("type") != "OnDelete" \
                    and status.get("currentRevision") != status.get("updateRevision"):
                left.append(f"{name}: its update not finished")
    return left


def harness_made(jobs):
    """Those of the Jobs named that the cluster harness made itself, in
    its own names (`e2e-...`): never the release's, which carry its name."""
    return [name for name in jobs if name.startswith("e2e-")]


def expired_in_place(before, now):
    """Whether the archive's base backups `now` (by label) are one taken
    since `before`, in place of those: what backup.keep 1 leaves, being
    also how many base backups the archive keeps."""
    return bool(before) and len(now) == 1 and not set(now) & set(before)


def applied_on_server(metadata):
    """Whether Helm applied a release's newest revision on the server,
    from `helm get metadata -o json` as it printed it, read as `meridian
    upgrade-deployment` reads it: its applyMethod "ssa". A Helm 3 records
    none. ValueError where it is not Helm's answer."""
    try:
        said = json.loads(metadata)
    except ValueError:
        raise ValueError("`helm get metadata` did not answer in its JSON") from None
    if not isinstance(said, dict) or not isinstance(said.get("applyMethod"), (str, type(None))):
        raise ValueError("`helm get metadata` did not answer in its JSON")
    return said.get("applyMethod") == "ssa"


def first_before(steps, earlier, later):
    """Whether, in `steps` (a run's lines in order), the first holding
    `earlier` comes before the first holding `later`, both there."""
    at = {what: next((n for n, step in enumerate(steps) if what in step), None) for what in (earlier, later)}
    return None not in at.values() and at[earlier] < at[later]


def deployment(name, replicas, updated, ready, available=None, total=None, generation=1, observed=1):
    """A Deployment as the API answers one, its Available condition True:
    for the self-tests here and the harness's (e2e/failover/self_test.py)."""
    available = ready if available is None else available
    return {
        "metadata": {"name": name, "generation": generation},
        "spec": {"replicas": replicas},
        "status": {"observedGeneration": observed, "replicas": replicas if total is None else total,
                   "updatedReplicas": updated, "readyReplicas": ready, "availableReplicas": available,
                   "conditions": [{"type": "Available", "status": "True"}]},
    }


def self_test():
    failed = []

    def case(said, want, what):
        if bool(said) != want:
            failed.append(f"{what}: {'unfinished' if want else 'finished'} was wanted, it said {said or 'finished'}")

    # The dashboard as PR CI 44604574060 met it: two copies, one replaced
    # and ready, one old still serving -- Available, and not rolled out.
    case(unfinished([deployment("dashboard", 2, 1, 1)], []), True,
         "two copies, one on the new template")
    case(unfinished([deployment("dashboard", 2, 2, 1)], []), True,
         "both on the new template, one not yet ready")
    case(unfinished([deployment("dashboard", 2, 2, 2, total=3)], []), True,
         "an old pod left beside two new ones")
    case(unfinished([deployment("dashboard", 2, 2, 2, generation=2, observed=1)], []), True,
         "a new template its controller has not seen")
    case(unfinished([deployment("dashboard", 2, 2, 2)], []), False,
         "both copies on the new template and ready")
    set_rolling = {"metadata": {"name": "database", "generation": 3},
                   "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
                   "status": {"observedGeneration": 3, "replicas": 3, "updatedReplicas": 3, "readyReplicas": 3,
                              "currentRevision": "a", "updateRevision": "b"}}
    case(unfinished([], [set_rolling]), True, "a StatefulSet whose update is not finished")
    on_delete = {**set_rolling, "spec": {"replicas": 3, "updateStrategy": {"type": "OnDelete"}}}
    case(unfinished([], [on_delete]), False, "an OnDelete StatefulSet, which rolls only as its pods are deleted")
    case(unfinished([], [{**set_rolling, "status": {**set_rolling["status"], "currentRevision": "b"}}]), False,
         "a StatefulSet rolled out")

    def holds(said, want, what):
        if bool(said) != want:
            failed.append(f"{what}: {want} was wanted, it said {said!r}")

    # PR CI 48178530238's plain upgrade and host paths.
    # A Job the harness made from the release's CronJob, left, is a Job
    # from before the revision; the harness's own are the ones it sweeps.
    holds(harness_made(["e2e-backup-before", "trial-meridian-runtime-migrate-4", "e2e-push-after", "e2e-upload",
                        "trial-meridian-runtime-backup-29417280"]),
          True, "the harness's own Jobs are named")
    holds(harness_made(["e2e-backup-before", "trial-meridian-runtime-migrate-4", "e2e-push-after"])
          == ["e2e-backup-before", "e2e-push-after"], True, "and only those")
    holds(harness_made(["trial-meridian-runtime-migrate-4", "trial-meridian-runtime-backup-29417280"]), False,
          "none of the release's is the harness's")
    # backup.keep 1 is also how many base backups the archive keeps: the
    # one taken now is there in place of the one taken before.
    holds(expired_in_place(["20261208-230258F"], ["20261208-230604F"]), True, "the new base backup in place of the old")
    holds(expired_in_place(["20261208-230258F"], ["20261208-230258F", "20261208-230604F"]), False,
          "the one taken before still listed: not expired")
    holds(expired_in_place(["20261208-230258F"], ["20261208-230258F"]), False, "no new base backup")
    holds(expired_in_place([], ["20261208-230604F"]), False, "none taken before")
    holds(expired_in_place(["20261208-230258F"], []), False, "none now")
    holds(expired_in_place([], []), False, "none at all, as before first run")
    # Helm 4 applies a release as it last applied it, and refuses
    # --force-conflicts over a revision a Helm 3 made ("forceConflicts
    # enabled when serverSideApply disabled").
    holds(applied_on_server('{"name": "trial", "applyMethod": "ssa"}'), True, "a revision applied on the server")
    holds(applied_on_server('{"name": "trial", "applyMethod": "csa"}'), False, "a revision merged on the client")
    holds(applied_on_server('{"name": "trial"}'), False, "a revision a Helm 3 made, which records no method")
    for unread in ("", "not json", "[]", '{"applyMethod": 3}'):
        try:
            applied_on_server(unread)
            failed.append(f"helm's metadata {unread!r} was read as an answer")
        except ValueError:
            pass
    # An image the upgrade's checks read is pushed before the upgrade, by
    # the run's own order (e2e/cluster/run.py, the upgrade arm of main).
    arm = ["published_again(s)", "pushed_before(s)", "upgraded(s)", "registry_after_the_upgrade(s)"]
    holds(first_before(arm, "pushed_before(", "upgraded("), True, "the push comes before the upgrade")
    holds(first_before(["upgraded(s)", "registry_after_the_upgrade(s)"], "pushed_before(", "upgraded("), False,
          "no push before the upgrade, as PR CI 48178530238 ran it")
    holds(first_before(["upgraded(s)", "pushed_before(s)"], "pushed_before(", "upgraded("), False,
          "the push after the upgrade")
    import os
    harness = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.py")).read()

    def part(begins, ends):
        return harness.partition(begins)[2].partition(ends)[0]
    arm = part("    if UPGRADE_FROM:\n        # A plugin as the launcher leaves one", "return verdict(s)").splitlines()
    holds(first_before(arm, "pushed_before(", "upgraded("), True, "run.py pushes e2e/busybox:1 before its upgrade")
    holds("e2e/busybox:1" in part("def pushed_before(", "\ndef "), True,
          "and what it pushes there is the tag the upgrade's check reads")
    for line in failed:
        print(f"rollout self-test: {line}", file=sys.stderr)
    if not failed:
        print("rollout: self-test OK")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else "usage: rollout.py --self-test")
