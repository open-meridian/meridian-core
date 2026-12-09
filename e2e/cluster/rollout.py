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

And what two runs hold a set of pods to, judged from the same objects:
- an install through first run with every pod Ready (`every_pod_ready`) and
  each volume pod as its own user (`own_users`): PR CI 48154522731 waited
  for "every pod Ready" on an install no wizard had answered, whose
  database had no member and whose four readers of its address waited;
- a StatefulSet's rollout stopped at the one pod it replaced
  (`stopped_at`), the others the pods from before (`untouched`): the same
  run's ha rollback across the broker's change of user, which replaced
  server 2 alone and left servers 0 and 1 serving. The replaced server ran
  there and never turned Ready; in PR CI 48178530238 it stopped at each
  start instead (`between_starts`), and either is the rollout stopped.

And what the upgrade runs read without a cluster's help, from the same
run: which Jobs are the harness's own (`harness_made`), a base backup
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


def pod_ready(pod):
    return any(c.get("type") == "Ready" and c.get("status") == "True"
               for c in pod.get("status", {}).get("conditions", []))


def every_pod_ready(pods, components=()):
    """Whether the pods given (as the API answers them) are a release's with
    every pod Ready: one that has not ended (a Job's, Succeeded) is there,
    each of those is Ready, and each of `components` has a pod among them
    -- the database's member exists only once first run has started it."""
    serving = [p for p in pods if p.get("status", {}).get("phase") != "Succeeded"]
    there = {p["metadata"].get("labels", {}).get("meridian.dev/component") for p in serving}
    return bool(serving) and set(components) <= there and all(pod_ready(p) for p in serving)


def staying(pods):
    """Those of the pods given (as the API answers them) that are Running
    and not going: a pod being deleted is listed until it is gone, and
    asking in it finds nothing to answer."""
    return [p for p in pods if p.get("status", {}).get("phase") == "Running"
            and not p["metadata"].get("deletionTimestamp")]


def own_users(users, wanted):
    """Whether `users`, each pod's `id -u` by (component, pod), names a pod
    of every component in `wanted` and each as that component's user."""
    return {component for component, _ in users} == set(wanted) and all(
        got == wanted[component] for (component, _), got in users.items())


def restarted(pod):
    return sum(c.get("restartCount", 0) for c in pod.get("status", {}).get("containerStatuses", []))


def backing_off(pod, container):
    """Whether `container` of `pod` (as the API answers it; None where it
    is not there) is between two runs: started once and not running now,
    the kubelet waiting to start it again (CrashLoopBackOff) or it just
    ended. The pod's phase stays Running all through, and nothing can be
    asked in the container until it runs again."""
    for status in (pod or {}).get("status", {}).get("containerStatuses", []):
        if status.get("name") == container:
            return "running" not in status.get("state", {}) and bool(
                status.get("restartCount") or status.get("lastState") or "terminated" in status.get("state", {}))
    return False


def restarts_said(pod, container):
    """How often `container` of `pod` has been started again, and how its
    run before this one ended, as the API says it: for evidence."""
    for status in (pod or {}).get("status", {}).get("containerStatuses", []):
        if status.get("name") == container:
            return (f"restartCount {status.get('restartCount', 0)}; state {status.get('state') or {}}; "
                    f"lastState {status.get('lastState') or {}}")
    return "no status for the container"


def between_starts(pod, container, then=None):
    """Whether `container` of `pod` is stopped between two starts as a
    look ends: stopped now, having run at least once in this pod
    (backing_off), or started again since `then`, the same pod as the look
    first read it. No process ran through the look to be asked."""
    return backing_off(pod, container) or bool(pod and then and restarted(pod) != restarted(then))


def stopped_at(statefulset, pod, before, user, earlier="0", between=False):
    """Why a StatefulSet's rollout is not stopped at `pod`, the one pod it
    replaced, or "" where it is: one replica on the update revision, and
    `pod` (as the API answers it; None where it is not there) that one, made
    since `before` (each pod's UID by name, read before the rollout began),
    Running and not Ready, its container in one of two states: stopped
    between two starts (`between`: between_starts), where no user is asked,
    or running as `earlier` (`user`: its `id -u`)."""
    status = statefulset.get("status", {})
    if status.get("updatedReplicas") != 1:
        return f"{status.get('updatedReplicas')} replica(s) on the update revision, 1 wanted"
    if not pod:
        return "the replaced pod is not there"
    name, labels = pod["metadata"]["name"], pod["metadata"].get("labels", {})
    if labels.get("controller-revision-hash") != status.get("updateRevision"):
        return (f"{name} is on revision {labels.get('controller-revision-hash')}, not the update's "
                f"({status.get('updateRevision')})")
    if pod["metadata"].get("uid") == before.get(name):
        return f"{name} is the pod from before, not replaced"
    if pod.get("status", {}).get("phase") != "Running":
        return f"{name} is {pod.get('status', {}).get('phase')}, not Running"
    if pod_ready(pod):
        return f"{name} is Ready"
    if not between and user != earlier:
        return f"{name} runs as {user}, not {earlier}"
    return ""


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


def untouched(pods, before, users, own):
    """Why the pods given are not, each one, the pod `before` names (its
    UID by name, read before a rollout began) still running as `own`
    (`users`: each pod's `id -u` by name), Ready and never restarted; or ""
    where every pod `before` names is."""
    by_name = {p["metadata"]["name"]: p for p in pods}
    for name, uid in sorted(before.items()):
        pod = by_name.get(name)
        if not pod:
            return f"{name} is not there"
        if pod["metadata"].get("uid") != uid:
            return f"{name} was replaced"
        if users.get(name) != own:
            return f"{name} runs as {users.get(name)}, not {own}"
        if not pod_ready(pod):
            return f"{name} is not Ready"
        if restarted(pod):
            return f"{name} restarted {restarted(pod)} time(s)"
    return ""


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

    def pod(name, component, ready, uid="u", revision="a", phase="Running", restarts=0, state=None):
        return {"metadata": {"name": name, "uid": uid,
                             "labels": {"meridian.dev/component": component, "controller-revision-hash": revision}},
                "status": {"phase": phase, "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                           "containerStatuses": [{"name": component, "restartCount": restarts,
                                                  "state": state or {"running": {}}}]}}

    def holds(said, want, what):
        if bool(said) != want:
            failed.append(f"{what}: {want} was wanted, it said {said!r}")

    # The enforced install as PR CI 48154522731 met it, no wizard answered:
    # no database member, and bor, instrument, lake and street waiting on
    # its address. Not Ready; nor is one whose pods are all Ready with no
    # database member, which no first run has reached.
    before_first_run = ([pod(f"trial-{c}-x", c, False) for c in ("bor", "instrument", "lake", "street")]
                        + [pod(f"trial-{c}-x", c, True) for c in ("conductor", "dashboard", "broker")])
    holds(every_pod_ready(before_first_run, ("database",)), False, "four pods waiting on the database's address")
    holds(every_pod_ready([p for p in before_first_run if pod_ready(p)], ("database",)), False,
          "every pod Ready, and no member of the database")
    through = [pod(f"trial-{c}-x", c, True) for c in ("bor", "lake", "conductor", "database")]
    holds(every_pod_ready(through + [pod("trial-first-run-x", "first-run", False, phase="Succeeded")],
                          ("database",)), True, "through first run, its Job ended")
    holds(every_pod_ready(through + [pod("trial-migrate-x", "migrate", False, phase="Failed")], ("database",)),
          False, "a Job's pod that failed")
    wanted = {"conductor": "10001", "database": "70"}
    holds(own_users({("conductor", "c-1"): "10001", ("database", "d-0"): "70"}, wanted), True,
          "the conductor as 10001 and the database as 70")
    holds(own_users({("conductor", "c-1"): "10001", ("database", "d-0"): "0"}, wanted), False,
          "the database as root")
    holds(own_users({("conductor", "c-1"): "10001"}, wanted), False, "no member of the database to ask")
    # A conductor first run's rollout replaced, still listed while it goes:
    # asked, it reads "unread", and the install is not held to it.
    listed = [pod("c-1", "conductor", True), pod("c-0", "conductor", False),
              pod("c-9", "conductor", False, phase="Pending")]
    listed[1]["metadata"]["deletionTimestamp"] = "2026-12-08T21:00:00Z"
    said = {"c-1": "10001", "c-0": "unread", "c-9": "unread"}
    holds(own_users({("conductor", p["metadata"]["name"]): said[p["metadata"]["name"]] for p in listed}
                    | {("database", "d-0"): "70"}, wanted), False, "a going conductor asked with the one that stays")
    holds(own_users({("conductor", p["metadata"]["name"]): said[p["metadata"]["name"]] for p in staying(listed)}
                    | {("database", "d-0"): "70"}, wanted), True, "only the conductor that stays asked")
    holds(own_users({("conductor", "c-1"): "unread", ("database", "d-0"): "70"}, wanted), False,
          "a conductor that could not be asked")

    # The ha broker's set as the same run's rollback left it: server 2
    # replaced, on the update revision, root, Running and never Ready;
    # servers 0 and 1 the pods from before, as 10001, Ready.
    stuck = {"status": {"updatedReplicas": 1, "currentRevision": "a", "updateRevision": "b"}}
    was = {"broker-0": "u0", "broker-1": "u1", "broker-2": "u2"}
    two = pod("broker-2", "broker", False, uid="u2-again", revision="b")
    rest = [pod("broker-0", "broker", True, uid="u0"), pod("broker-1", "broker", True, uid="u1")]
    rest_was = {name: uid for name, uid in was.items() if name != "broker-2"}
    as_before = {"broker-0": "10001", "broker-1": "10001"}
    holds(stopped_at(stuck, two, was, "0"), False, "the rollout stopped at server 2")
    holds(untouched(rest, rest_was, as_before, "10001"), False, "servers 0 and 1 untouched")
    # What the run's first form took for granted: every server replaced.
    holds(stopped_at({"status": {"updatedReplicas": 3, "updateRevision": "b"}}, two, was, "0"), True,
          "every server on the update revision")
    holds(stopped_at(stuck, {**two, "status": {**two["status"], "conditions": [
        {"type": "Ready", "status": "True"}]}}, was, "0"), True, "the replaced server Ready")
    holds(stopped_at(stuck, two, was, "10001"), True, "the replaced server not as root")
    holds(stopped_at(stuck, pod("broker-2", "broker", False, uid="u2", revision="b"), was, "0"), True,
          "server 2 the pod from before")
    holds(stopped_at(stuck, pod("broker-2", "broker", False, uid="u2-again", revision="a"), was, "0"), True,
          "server 2 on the current revision")
    holds(stopped_at(stuck, None, was, "0"), True, "no server 2")
    # A container the kubelet waits to start again: the pod stays Running,
    # and an exec in it reads "unread". Unread alone is no look that passes;
    # it passes as stopped between two starts (below), read from the pod.
    again = pod("broker-2", "broker", False, uid="u2-again", revision="b", restarts=1,
                state={"waiting": {"reason": "CrashLoopBackOff"}})
    holds(backing_off(again, "broker"), True, "the replaced server between two runs")
    holds(stopped_at(stuck, again, was, "unread"), True, "unread, and not said to be between two starts")
    holds(backing_off(pod("broker-2", "broker", False, restarts=1), "broker"), False, "running again")
    holds(stopped_at(stuck, pod("broker-2", "broker", False, uid="u2-again", revision="b", restarts=1), was, "0"),
          False, "the rollout stopped at server 2, started again once")
    holds(backing_off(pod("broker-2", "broker", False, state={"waiting": {"reason": "PodInitializing"}}), "broker"),
          False, "a container not yet started once")
    holds(backing_off(None, "broker"), False, "no pod")
    holds("restartCount 1" in restarts_said(again, "broker") and "CrashLoopBackOff" in restarts_said(again, "broker"),
          True, "what the API says of a container started again")
    holds(untouched([rest[0], pod("broker-1", "broker", True, uid="u1-again")], rest_was, as_before, "10001"), True,
          "server 1 replaced")
    holds(untouched(rest, rest_was, {**as_before, "broker-1": "0"}, "10001"), True, "server 1 as root")
    holds(untouched([rest[0], pod("broker-1", "broker", False, uid="u1")], rest_was, as_before, "10001"), True,
          "server 1 not Ready")
    holds(untouched([rest[0], pod("broker-1", "broker", True, uid="u1", restarts=1)], rest_was, as_before, "10001"),
          True, "server 1 restarted")
    holds(untouched(rest[:1], rest_was, as_before, "10001"), True, "server 1 gone")

    # What PR CI 48178530238 (upgrade, ha) met: the replaced server stopped
    # within a second of each of eight starts ("Can't start JetStream:
    # storage directory not readable"), CrashLoopBackOff, never a container
    # to ask its user in. That is the rollout stopped there too.
    looping = pod("broker-2", "broker", False, uid="u2-again", revision="b", restarts=7,
                  state={"waiting": {"reason": "CrashLoopBackOff"}})
    holds(stopped_at(stuck, looping, was, "unread", between=between_starts(looping, "broker")), False,
          "the replaced server stopped between two starts, its user unread")
    ended = pod("broker-2", "broker", False, uid="u2-again", revision="b", state={"terminated": {"exitCode": 1}})
    holds(between_starts(ended, "broker"), True, "ended once, not yet counted as started again")
    # Started again under the look, never seen stopped: one start more
    # than at the look's first read.
    once_more = pod("broker-2", "broker", False, uid="u2-again", revision="b", restarts=8)
    holds(between_starts(once_more, "broker"), False, "running, with nothing to compare")
    holds(between_starts(once_more, "broker", looping), True, "started again since the look's first read")
    holds(between_starts(once_more, "broker", once_more), False, "running through the whole look")
    # Running through the whole look and unread is still not a look that passes.
    holds(stopped_at(stuck, once_more, was, "unread", between=False), True, "running through the look, unread")
    holds(stopped_at(stuck, once_more, was, "10001", between=False), True, "running through the look, not as root")
    holds(stopped_at(stuck, once_more, was, "0", between=False), False, "running through the look, as root")
    # Stopped between two starts never excuses the rest of the predicate.
    holds(stopped_at(stuck, {**looping, "status": {**looping["status"], "conditions": [
        {"type": "Ready", "status": "True"}]}}, was, "unread", between=True), True, "stopped and Ready")
    holds(stopped_at(stuck, pod("broker-2", "broker", False, uid="u2", revision="b", restarts=7,
                                state={"waiting": {"reason": "CrashLoopBackOff"}}), was, "unread", between=True),
          True, "stopped, the pod from before")
    holds(between_starts(pod("broker-2", "broker", False, state={"waiting": {"reason": "PodInitializing"}}),
                         "broker"), False, "a container not yet started once is not between two starts")

    # The same run's plain upgrade and host paths.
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
    # Host paths goes through first run by the wizard: no address the
    # platform is not at, and no member of the database scaled by hand.
    hostpath = part("def on_host_paths(", "\ndef rolled_back(s)")
    holds("http://127.0.0.1:9" in hostpath, False, "host paths installs with the platform's address")
    holds('"scale", "statefulset"' in hostpath, False, "host paths never scales the database by hand")
    holds("/first-run/apply" in hostpath, True, "host paths answers the wizard")
    for line in failed:
        print(f"rollout self-test: {line}", file=sys.stderr)
    if not failed:
        print("rollout: self-test OK")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else "usage: rollout.py --self-test")
