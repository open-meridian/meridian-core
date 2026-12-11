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

And what a run holds a set of pods to, judged from the same objects:
- an install through first run with every pod Ready (`every_pod_ready`) and
  each volume pod as its own user (`own_users`): PR CI 48154522731 waited
  for "every pod Ready" on an install no wizard had answered, whose
  database had no member and whose four readers of its address waited.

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
import subprocess
import sys
import time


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


# A rollback across a migration. Every store's start refuses a schema ahead
# of its binary and exits 1 (each store's verify()), so the release before
# does not serve a store the upgrade migrated; "after an expand migration, a
# rollback to N-1 serves" is v33 item 2's. Until then the rollback arms hold
# the dashboard's workload, and no other, to that refusal by name.
# INTERIM(v33): the rollback arms excuse the dashboard's workload when the checkout carries a dashboard migration
# Each ruled store, by its migration table's prefix, and the component whose
# Deployment runs its binary. A store not here fails its arm (not_ruled).
RULED_AHEAD = {"dashboard": "dashboard"}
# What a component says as it refuses a schema ahead of it.
SCHEMA_AHEAD = "newer than this binary understands"
# Each store's schema version, `store|version` a line: the newest row of
# every <store>_schema_migration table in the database's public schema.
SCHEMAS_SQL = (
    "select replace(c.relname, '_schema_migration', '') || '|' || (xpath('/row/v/text()', query_to_xml(format("
    "'select coalesce(max(version), 0) as v from public.%I', c.relname), false, true, '')))[1]::text "
    "from pg_class c where c.relnamespace = 'public'::regnamespace and c.relkind = 'r' "
    "and c.relname like '%\\_schema\\_migration' order by 1"
)


def schemas_read(said):
    """Each store's schema version, from SCHEMAS_SQL's answer; a line that
    is not `store|version` is not read."""
    read = {}
    for line in said.splitlines():
        store, _, at = line.partition("|")
        if store.strip() and at.strip().isdigit():
            read[store.strip()] = int(at)
    return read


def schemas_moved(before, after):
    """The stores whose schema an upgrade moved, from each store's version
    read before it and after: those read both times, now at a later one."""
    return sorted(store for store, at in after.items() if store in before and at > before[store])


def not_ruled(moved):
    """Those of the stores an upgrade moved whose rollback is not ruled."""
    return sorted(set(moved) - set(RULED_AHEAD))


def refused_as_ruled(moved, deployments, statefulsets, pods, ours, said):
    """Why a release rolled back across the migrations of `moved` (stores,
    each in RULED_AHEAD) is not in the state ruled for it; nothing when it
    is. From its Deployments, StatefulSets and pods as the API answers them,
    `ours` (this checkout's image, which the upgraded release's pods run)
    and `said` (by pod, what its container said before it last ended):

    - every workload but a moved store's rolled out (`unfinished`);
    - a moved store's Deployment with exactly one pod on the rolled-back
      release, not ready, restarted, ended with exit 1 and saying
      SCHEMA_AHEAD;
    - its other copies, all but that one, still the upgraded release's and
      ready: with two copies one serves, and with one the store's component
      does not serve.

    With nothing moved it is `unfinished`."""
    if not_ruled(moved):
        raise ValueError(f"a rollback across a migration of {', '.join(not_ruled(moved))} is not ruled")
    excused = {RULED_AHEAD[store] for store in moved}

    def component(item):
        return item["metadata"].get("labels", {}).get("meridian.dev/component")
    left = unfinished([d for d in deployments if component(d) not in excused], statefulsets)
    for workload in sorted(excused):
        own = [d for d in deployments if component(d) == workload]
        if len(own) != 1:
            left.append(f"{workload}: {len(own)} Deployments of it, one wanted")
            continue
        name, status = own[0]["metadata"]["name"], own[0].get("status", {})
        wanted = own[0].get("spec", {}).get("replicas", 1)
        if own[0]["metadata"].get("generation", 0) > status.get("observedGeneration", 0):
            left.append(f"{name}: its rolled-back template not yet seen")
            continue
        live = [p for p in pods if component(p) == workload and not p["metadata"].get("deletionTimestamp")
                and p.get("status", {}).get("phase") not in ("Succeeded", "Failed")]
        kept = [p for p in live if ours in [c.get("image") for c in p.get("spec", {}).get("containers", [])]]
        back = [p for p in live if p not in kept]
        if len(back) != 1 or len(kept) != wanted - 1:
            left.append(f"{name}: {len(back)} of its pods on the rolled-back release and {len(kept)} on the "
                        f"upgraded one; 1 and {wanted - 1} wanted")
            continue
        if status.get("readyReplicas", 0) != wanted - 1 or not all(pod_ready(p) for p in kept):
            left.append(f"{name}: {status.get('readyReplicas', 0)} ready; {wanted - 1} wanted, each copy still on "
                        f"the upgraded release and no other")
        pod = back[0]["metadata"]["name"]
        containers = back[0].get("status", {}).get("containerStatuses") or []
        ended = [c[state]["terminated"].get("exitCode") for c in containers for state in ("state", "lastState")
                 if "terminated" in (c.get(state) or {})]
        restarts = sum(c.get("restartCount", 0) for c in containers)
        if pod_ready(back[0]) or restarts < 1 or set(ended) != {1}:
            left.append(f"{pod}: not refused: {'ready' if pod_ready(back[0]) else 'not ready'}, restarted "
                        f"{restarts} times, ended with {ended or 'no exit'}; not ready and exit 1 after a restart "
                        f"wanted")
        elif SCHEMA_AHEAD not in said.get(pod, ""):
            left.append(f"{pod}: ended with exit 1, not saying its schema is \"{SCHEMA_AHEAD}\"")
    return left


def migrations_sql(store):
    """A store's migration rows, as one line that changes if a migration is
    applied or recorded again: how many, the newest, and when the last was."""
    return (f"select count(*) || ' rows, newest ' || coalesce(max(version), 0) || ', last applied at ' || "
            f"coalesce(max(applied_at_ns), 0) from {store}_schema_migration")


def excusing(statefulsets, excused):
    """The StatefulSets given, those named in `excused` left out: a set whose
    rollout a rollback is not held to (e2e/failover/run.py's ha arm, while
    rolled back across a broker version NATS does not downgrade across)."""
    return [item for item in statefulsets if item["metadata"]["name"] not in excused]


def rollback_read(namespace, release, moved, ours, excused=()):
    """A rolled-back release as its cluster holds it now: what of it has not
    rolled out (`unfinished`), why it is not refused as ruled across the
    migrations of `moved` (`refused_as_ruled`), and what each pod of a moved
    store's workload on the rolled-back release said, by pod, before it last
    ended and since. The StatefulSets named in `excused` are not read
    (`excusing`). RuntimeError where the cluster does not answer."""
    def asked(*args):
        done = subprocess.run(["kubectl", "--namespace", namespace, *args], capture_output=True, text=True,
                              errors="replace")
        if done.returncode != 0:
            raise RuntimeError(f"kubectl {' '.join(args[:3])}: {done.stderr.strip()[-200:]}")
        return done.stdout
    items = {kind: json.loads(asked("get", kind, "-l", f"app.kubernetes.io/instance={release}", "-o", "json"))["items"]
             for kind in ("deployments", "statefulsets", "pods")}
    excused = {RULED_AHEAD[store] for store in moved}
    said = {}
    for pod in items["pods"]:
        if (pod["metadata"].get("labels", {}).get("meridian.dev/component") in excused
                and ours not in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]):
            name = pod["metadata"]["name"]
            said[name] = "".join(subprocess.run(
                ["kubectl", "--namespace", namespace, "logs", name, "--all-containers", "--tail=40", *which],
                capture_output=True, text=True, errors="replace").stdout for which in (["--previous"], []))
    statefulsets = excusing(items["statefulsets"], excused)
    return (unfinished(items["deployments"], statefulsets),
            refused_as_ruled(moved, items["deployments"], statefulsets, items["pods"], ours, said), said)


def rollback_settled(namespace, release, moved, ours, seconds, every=5, read=rollback_read, sleep=time.sleep,
                     excused=()):
    """A rollback waited for, within `seconds`, until every workload of the
    release has rolled out or, across the migrations of `moved`, it is
    refused as ruled; read once where `seconds` is 0. The StatefulSets
    named in `excused` are not waited for. Answers which ("rolled out",
    "refused as ruled", or "" for neither), what was left at the last look,
    and what the refused pods said."""
    left, said = ["not read"], {}
    for look in range(max(1, seconds // every)):
        if look:
            sleep(every)
        try:
            whole, ruled, said = read(namespace, release, moved, ours, excused)
        except (RuntimeError, ValueError, KeyError) as failed:
            left = [str(failed)[:200]]
            continue
        if not whole:
            return "rolled out", [], said
        if moved and not ruled:
            return "refused as ruled", whole, said
        left = ruled if moved else whole
    return "", left, said


def refusal_said(said):
    """Each refused pod's line saying SCHEMA_AHEAD, `pod: line`, once."""
    return sorted({f"{pod}: {line.strip()[:300]}" for pod, lines in said.items() for line in lines.splitlines()
                   if SCHEMA_AHEAD in line})


def waited_only_for(told, names):
    """Whether `meridian rollback-deployment`, by what it printed as it gave
    up (`told`), was still waiting for the Deployments `names` and nothing
    else: each `- kind/name: why` line under its "still waiting for:"."""
    lines = told.splitlines()
    at = next((n for n, line in enumerate(lines) if line.rstrip().endswith("still waiting for:")), None)
    waited = []
    for line in lines[at + 1:] if at is not None else []:
        if not line.strip().startswith("- "):
            break
        waited.append(line.strip()[2:].split(":", 1)[0])
    return bool(waited) and set(waited) <= {f"deployment/{name}" for name in names}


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


def node_image(image):
    """An image as a node's containerd lists it, as e2e/cluster/image-load.sh
    names it: `name:tag`, a name with no tag being `:latest`; one by digest
    as given."""
    return image if "@" in image or ":" in image.rsplit("/", 1)[-1] else f"{image}:latest"


def images_lacking(listings, images):
    """Each (node, image) of `images` that a node does not hold, by its
    `crictl images` listing (`listings`, by node; None where the node could
    not be asked, which holds none): held under its registry's full name
    (docker.io/library/name:tag) or as given, as image-load.sh's `present`
    finds it."""
    def held(listing, image):
        want = node_image(image)
        rows = (line.split() for line in (listing or "").splitlines()[1:])
        return any(f"{row[0]}:{row[1]}" == want or f"{row[0]}:{row[1]}".endswith(f"/{want}")
                   for row in rows if len(row) >= 2)
    return [(node, image) for node, listing in listings.items() for image in images if not held(listing, image)]


def images_held(nodes, images, listed, load):
    """Every node holding every one of `images`, as an upgrade run proves it
    before each upgrade and rollback: each node's listing read (`listed(node)`,
    its `crictl images`, or None), the images any node lacks handed over again
    by `load(images)` (the harness's own import, image-load.sh) and every
    node read again. Answers (the (node, image) pairs lacking at first, those
    still lacking after); nothing is handed over where none lacked."""
    first = images_lacking({node: listed(node) for node in nodes}, images)
    if not first:
        return [], []
    load([image for image in images if any(lacked == image for _, lacked in first)])
    return first, images_lacking({node: listed(node) for node in nodes}, images)


def container_started(pod):
    """Whether any container of a pod (as the API answers it), an init
    container's too, has started: it runs, or ran and ended."""
    status = pod.get("status", {})
    return any("running" in (c.get("state") or {}) or "terminated" in (c.get("state") or {})
               or "terminated" in (c.get("lastState") or {})
               for c in (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or []))


def hook_never_ran(names, pods, events):
    """Why a hook Job's pod never ran, where none of its pods (as the API
    answers them) started a container: each pod's phase and node, why it was
    not scheduled, each container's waiting reason and message, then the
    events of the Job and its pods (`names`), oldest first, each once.
    Nothing where one started, or where there is nothing to say."""
    if any(container_started(pod) for pod in pods):
        return ""
    lines = []
    for pod in pods:
        status = pod.get("status", {})
        said = [f"pod {pod['metadata']['name']} {status.get('phase', '?')} on "
                f"{pod.get('spec', {}).get('nodeName') or 'no node'}"]
        said += [f"not scheduled: {c.get('reason')}: {c.get('message')}" for c in status.get("conditions") or []
                 if c.get("type") == "PodScheduled" and c.get("status") == "False"]
        for container in (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or []):
            waiting = (container.get("state") or {}).get("waiting")
            if waiting:
                said.append(f"{container.get('name')} waiting: {waiting.get('reason')}: {waiting.get('message', '')}")
        lines.append("; ".join(said))
    seen = set()
    for event in sorted(events, key=lambda e: e.get("lastTimestamp") or e.get("eventTime") or ""):
        about = event.get("involvedObject", {})
        told = (about.get("name"), event.get("reason"), event.get("message"))
        if about.get("name") in names and told not in seen:
            seen.add(told)
            lines.append(f"event {about.get('kind', '?')}/{told[0]} {told[1]}: {told[2]}"
                         + (f" ({event['count']} times)" if event.get("count", 1) > 1 else ""))
    return "\n".join(["its pod never ran a container:"] + lines) if lines else ""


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

    # The K2b second-server run (base 0.1.852): agent-0 held
    # meridian-runtime:local at the first upgrade and not at the second,
    # unused there while rolled back to the published images; the second
    # upgrade's preflight pod pulled it from Docker Hub, was refused, and its
    # Job met its deadline with nothing in its log.
    listing = ("IMAGE                                     TAG      IMAGE ID       SIZE\n"
               "docker.io/library/meridian-runtime        local    1a2b3c4d5e6f   120MB\n"
               "docker.io/library/meridian-analytics      local    2b3c4d5e6f7a   90MB\n"
               "ghcr.io/open-meridian/meridian-runtime    dff42a4  3c4d5e6f7a8b   118MB\n")
    collected = ("IMAGE                                     TAG      IMAGE ID       SIZE\n"
                 "docker.io/library/meridian-analytics      local    2b3c4d5e6f7a   90MB\n"
                 "ghcr.io/open-meridian/meridian-runtime    dff42a4  3c4d5e6f7a8b   118MB\n")
    ours = ["meridian-runtime:local", "meridian-analytics:local"]
    holds(images_lacking({"server-0": listing, "agent-0": collected}, ours)
          == [("agent-0", "meridian-runtime:local")], True, "agent-0 lacks the runtime's image and no other")
    holds(images_lacking({"server-0": listing, "agent-0": listing}, ours), False, "every node holds both")
    holds(images_lacking({"agent-1": None}, ours) == [("agent-1", i) for i in ours], True,
          "a node that could not be asked holds none")
    holds(images_lacking({"a": listing}, ["meridian-runtime"]), True, "no tag is :latest, which none holds")
    holds(images_lacking({"a": listing}, ["ghcr.io/open-meridian/meridian-runtime:dff42a4"]), False,
          "a registry's image held under its own name")
    holds(images_lacking({"a": listing.replace("meridian-runtime  ", "xmeridian-runtime")}, ours[:1]), True,
          "a name that only ends in the image's is not it")
    handed = []

    def listed_after(loaded):
        return lambda node: listing if node != "agent-0" or handed and loaded else collected
    first, still = images_held(["server-0", "agent-0"], ours, listed_after(True), handed.append)
    holds((first, still, handed) == ([("agent-0", "meridian-runtime:local")], [], [["meridian-runtime:local"]]),
          True, "the lacking image handed over again, once, and then held")
    handed.clear()
    first, still = images_held(["server-0", "agent-0"], ours, listed_after(False), handed.append)
    holds(still == [("agent-0", "meridian-runtime:local")] and handed == [["meridian-runtime:local"]], True,
          "handed over and still lacking: the node and the image named")
    handed.clear()
    holds(images_held(["server-0", "agent-0"], ours, lambda node: listing, handed.append) == ([], [])
          and not handed, True, "nothing handed over where every node holds both")

    job = "fo-meridian-runtime-preflight"
    pulling = {"metadata": {"name": f"{job}-lx6mx"},
               "spec": {"nodeName": "k3d-meridian-e2e-agent-0"},
               "status": {"phase": "Pending", "containerStatuses": [{
                   "name": "preflight", "restartCount": 0, "started": False,
                   "state": {"waiting": {"reason": "ImagePullBackOff",
                                         "message": 'Back-off pulling image "meridian-runtime:local"'}}}]}}
    events = [
        {"involvedObject": {"kind": "Job", "name": job}, "reason": "DeadlineExceeded",
         "message": "Job was active longer than specified deadline", "lastTimestamp": "2026-12-08T04:34:13Z"},
        {"involvedObject": {"kind": "Pod", "name": f"{job}-lx6mx"}, "reason": "Failed",
         "message": 'Failed to pull image "meridian-runtime:local": pull access denied',
         "lastTimestamp": "2026-12-08T04:29:15Z", "count": 3},
        {"involvedObject": {"kind": "Pod", "name": "fo-meridian-runtime-lake-0"}, "reason": "Started",
         "message": "Started container lake", "lastTimestamp": "2026-12-08T04:29:14Z"},
        {"involvedObject": {"kind": "Pod", "name": f"{job}-lx6mx"}, "reason": "Failed",
         "message": 'Failed to pull image "meridian-runtime:local": pull access denied',
         "lastTimestamp": "2026-12-08T04:29:15Z", "count": 3},
    ]
    names = {job, f"{job}-lx6mx"}
    why = hook_never_ran(names, [pulling], events)
    holds(all(said in why for said in ("ImagePullBackOff", "k3d-meridian-e2e-agent-0", "pull access denied",
                                       "DeadlineExceeded")), True, "a pod in ImagePullBackOff: its reason and events")
    holds(why.count("pull access denied") == 1 and "Started container lake" not in why, True,
          "each event once, and only the Job's and its pods'")
    holds(why.find("pull access denied") < why.find("DeadlineExceeded"), True, "the events oldest first")
    holds("DeadlineExceeded" in hook_never_ran(names, [], events), True,
          "the pod deleted at the deadline: the events still say why")
    unscheduled = {"metadata": {"name": f"{job}-q"}, "status": {"phase": "Pending", "conditions": [
        {"type": "PodScheduled", "status": "False", "reason": "Unschedulable",
         "message": "0/4 nodes are available"}]}}
    holds("0/4 nodes are available" in hook_never_ran({job}, [unscheduled], []), True, "a pod never placed")
    ran = {**pulling, "status": {"phase": "Failed", "containerStatuses": [{
        "name": "preflight", "state": {"terminated": {"exitCode": 1}}}]}}
    holds(hook_never_ran(names, [ran], events), False, "a pod that ran: its log says why, nothing more here")
    holds(container_started(pulling), False, "a container waiting has not started")
    holds(container_started({"status": {"initContainerStatuses": [{"state": {"running": {}}}],
                                        "containerStatuses": [{"state": {"waiting": {"reason": "PodInitializing"}}}]}}),
          True, "an init container running has")
    holds(hook_never_ran(names, [], []), False, "nothing to say")
    # Each upgrade and rollback of the plain upgrade and host paths runs is
    # preceded by the proof that every node holds this checkout's images.
    for arm in ("published_again", "co_owned", "upgraded", "rolled_back_to_published", "on_host_paths"):
        lines = part(f"def {arm}(", "\ndef ").splitlines()
        applied = [n for n, line in enumerate(lines) if any(said in line for said in (
            '"upgrade", RELEASE', 'helm("upgrade"', '"rollback", RELEASE', '"rollback-deployment"'))]
        holds(bool(applied), True, f"{arm} upgrades or rolls back")
        for before, n in zip([0] + applied, applied):
            holds(any("images_on_every_node(" in line for line in lines[before:n]), True,
                  f"{arm}: {lines[n].strip()[:80]} preceded by images_on_every_node")
    # A rollback across a migration, as PR CI 48633212230 met it in three
    # arms: the upgrade applied the dashboard's migration 18, and the
    # published release's dashboard, at 17, refuses the schema and exits 1.
    def ruled(want, what, moved=("dashboard",), **state):
        why = refused_as_ruled(list(moved), **{**refused, **state})
        if bool(why) == want:
            failed.append(f"a rollback across a migration, {what}: {'as ruled' if want else 'not as ruled'} was "
                          f"wanted, it said {why or 'as ruled'}")

    def labelled(item, component):
        item["metadata"]["labels"] = {"meridian.dev/component": component}
        return item

    def copy(name, image, ready, restarts=0, exits=(), waiting=True):
        state = {"waiting": {"reason": "CrashLoopBackOff"}} if waiting else {"running": {}}
        status = {"name": "dashboard", "restartCount": restarts, "state": state}
        if exits:
            status["lastState"] = {"terminated": {"exitCode": exits[-1]}}
        return {"metadata": {"name": name, "labels": {"meridian.dev/component": "dashboard"}},
                "spec": {"containers": [{"name": "dashboard", "image": image}]},
                "status": {"phase": "Running", "containerStatuses": [status],
                           "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}
    ours, theirs = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:46c1fbc"
    sentence = ("ERROR meridian_dashboard: the dashboard's tables are at schema version 18, which is newer than "
                "this binary understands (17). Run the release that migrated them, or restore a database at 17.")
    others = [labelled(deployment("conductor", 2, 2, 2), "conductor"), labelled(deployment("lake", 2, 2, 2), "lake")]
    one_of_two = labelled(deployment("dashboard", 2, 1, 1), "dashboard")
    crashed = copy("dashboard-old-wpsmt", theirs, False, restarts=3, exits=(1,))
    serving = copy("dashboard-new-qshcv", ours, True, waiting=False)
    refused = {"deployments": others + [one_of_two], "statefulsets": [], "pods": [crashed, serving], "ours": ours,
               "said": {"dashboard-old-wpsmt": sentence}}
    ruled(True, "two copies: one refused with exit 1 and the sentence, the other serving on the upgraded release")
    ruled(False, "a workload that is not the dashboard's unfinished",
          deployments=[labelled(deployment("conductor", 2, 1, 1), "conductor"), one_of_two])
    ruled(False, "a StatefulSet's update unfinished", statefulsets=[set_rolling])
    ruled(False, "the refused copy has not said the sentence",
          said={"dashboard-old-wpsmt": "the key could not be read"})
    ruled(False, "the refused copy's log not read", said={})
    ruled(False, "the copy on the rolled-back release ended with another exit",
          pods=[copy("dashboard-old-wpsmt", theirs, False, restarts=3, exits=(137,)), serving])
    ruled(False, "the copy on the rolled-back release has ended once and not started again",
          pods=[copy("dashboard-old-wpsmt", theirs, False, restarts=0, exits=(1,)), serving])
    ruled(False, "the copy on the rolled-back release still starting, never ended",
          pods=[copy("dashboard-old-wpsmt", theirs, False, waiting=False), serving])
    ruled(False, "the copy on the upgraded release not ready",
          pods=[crashed, copy("dashboard-new-qshcv", ours, False, waiting=False)])
    ruled(False, "the copy on the upgraded release gone", pods=[crashed],
          deployments=others + [labelled(deployment("dashboard", 2, 1, 0), "dashboard")])
    ruled(False, "both copies on the rolled-back release, refused",
          pods=[crashed, copy("dashboard-old-b", theirs, False, restarts=2, exits=(1,))],
          deployments=others + [labelled(deployment("dashboard", 2, 2, 0), "dashboard")],
          said={"dashboard-old-wpsmt": sentence, "dashboard-old-b": sentence})
    ruled(False, "the rolled-back template not yet seen by its controller",
          deployments=others + [labelled(deployment("dashboard", 2, 1, 1, generation=2, observed=1), "dashboard")])
    going = copy("dashboard-new-going", ours, True, waiting=False)
    going["metadata"]["deletionTimestamp"] = "2026-12-10T20:07:00Z"
    ruled(True, "a copy of the upgraded release still going beside them", pods=[crashed, serving, going])
    # One copy, as the plain arm and host paths run it (Recreate): the
    # dashboard does not serve, and everything else rolled out.
    alone = labelled(deployment("dashboard", 1, 1, 0), "dashboard")
    ruled(True, "one copy: refused with exit 1 and the sentence, the dashboard not serving",
          deployments=others + [alone], pods=[crashed])
    ruled(False, "one copy, and a copy of the upgraded release still there",
          deployments=others + [alone], pods=[crashed, serving])
    ruled(False, "one copy, ready on a schema ahead of it, its log a restart's",
          deployments=others + [labelled(deployment("dashboard", 1, 1, 1), "dashboard")],
          pods=[copy("dashboard-old-wpsmt", theirs, True, restarts=1, exits=(1,), waiting=False)])
    ruled(False, "no pod of the dashboard's at all", deployments=others + [alone], pods=[])
    # Only the dashboard's migration is ruled: no other store's workload is
    # excused, and a store that is not ruled is named.
    ruled(False, "nothing moved, the dashboard unfinished", moved=())
    ruled(True, "nothing moved, everything rolled out", moved=(),
          deployments=others + [labelled(deployment("dashboard", 2, 2, 2), "dashboard")], pods=[serving])
    holds(not_ruled(["dashboard"]), False, "the dashboard's migration is ruled")
    holds(not_ruled(["config", "dashboard", "lake"]) == ["config", "lake"], True,
          "the configuration store's and the lake's are not, and are named")
    try:
        refused_as_ruled(["lake"], **refused)
        failed.append("a rollback across the lake's migration was judged as if it were ruled")
    except ValueError:
        pass
    # Which stores an upgrade moved, from each store's schema version read
    # before and after it (SCHEMAS_SQL's answer, `store|version` a line).
    before = schemas_read("book|17\nconfig|35\ndashboard|17\nlake|32\nstreet|14")
    holds(before == {"book": 17, "config": 35, "dashboard": 17, "lake": 32, "street": 14}, True,
          "each store's version read")
    holds(schemas_moved(before, {**before, "dashboard": 18}) == ["dashboard"], True, "the dashboard moved, alone")
    holds(schemas_moved(before, before), False, "nothing moved")
    holds(schemas_moved(before, {**before, "config": 36, "dashboard": 18}) == ["config", "dashboard"], True,
          "two stores moved")
    holds(schemas_moved({}, before), False, "nothing read before the upgrade is nothing known to have moved")
    holds(schemas_moved(before, schemas_read("")), False, "nothing read after it, the same")
    holds(schemas_read("psql: error: connection refused\ndashboard|x\n|3"), False, "what is not a version is not read")
    # `meridian rollback-deployment`, as host paths ran it there: exit 1
    # after its limit, still waiting for the dashboard and nothing else.
    gave_up = ("  waiting: deployment/trial-hostpath-meridian-runtime-lake: 0 of 1 ready\n"
               "meridian rollback-deployment: after 10m, still waiting for:\n"
               "  - deployment/trial-hostpath-meridian-runtime-dashboard: 0 of 1 ready; "
               "pod/trial-hostpath-meridian-runtime-dashboard-6c8fb6cf48-j8kfk dashboard CrashLoopBackOff\n"
               "Revision 4 is applied. `meridian status -n meridian-e2e-hostpath` says where each component is.\n")
    dashboards = ["trial-hostpath-meridian-runtime-dashboard"]
    holds(waited_only_for(gave_up, dashboards), True, "the CLI gave up waiting for the dashboard alone")
    holds(waited_only_for(gave_up.replace(
        "Revision 4", "  - statefulset/trial-hostpath-meridian-runtime-broker: 0 of 1 ready\nRevision 4"), dashboards),
        False, "it was waiting for the broker too")
    holds(waited_only_for(gave_up.replace("-dashboard:", "-conductor:"), dashboards), False,
          "it was waiting for the conductor")
    holds(waited_only_for("Rolled back to revision 2.\n", dashboards), False, "it gave up on nothing")
    holds(waited_only_for(gave_up, []), False, "no workload is excused")
    # The wait: rolled out is rolled out; refused as ruled ends the wait
    # where a migration moved, and never where none did; neither, at the
    # limit, says what was left. No look sleeps before it, and none after
    # the limit.
    def waited(looks, moved, seconds=600):
        slept, reads = [], iter(looks)
        return rollback_settled("ns", "trial", moved, ours, seconds, read=lambda *_: next(reads),
                                sleep=slept.append) + (slept,)
    half = ["dashboard: 1 of 2 on the new template"]
    holds(waited([(half, ["not yet"], {}), ([], [], {})], ["dashboard"])[:2] == ("rolled out", []), True,
          "rolled out at the second look")
    state, left, told, slept = waited([(half, ["x: not refused"], {}), (half, [], {"x": sentence})], ["dashboard"])
    holds((state, left, slept) == ("refused as ruled", half, [5]), True, "refused as ruled at the second look")
    holds(refusal_said(told) == [f"x: {sentence}"], True, "and the pod's sentence is kept to be said")
    state, left, _, slept = waited([(half, half, {})] * 120, [])
    holds((state, left, len(slept)) == ("", half, 119), True, "nothing moved: never excused, 600 s and no longer")
    state, left, _, slept = waited([(half, ["x: ended with exit 1, not saying"], {})] * 120, ["dashboard"])
    holds(state == "" and left == ["x: ended with exit 1, not saying"] and len(slept) == 119, True,
          "a crash that is not the refusal is waited for to the limit and fails")
    holds(waited([(half, [], {})], ["dashboard"], seconds=0)[:2] + (waited([(half, half, {})], [], seconds=0)[3],)
          == ("refused as ruled", half, []), True, "read once, with no wait, where the limit is 0")
    # The ha arm's rollback across NATS's one-way step: the broker's
    # JetStream set is not waited for, every other set is, and nothing is
    # excused unless named.
    broker = {"metadata": {"name": "fo-meridian-runtime-broker-jetstream"},
              "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
              "status": {"replicas": 3, "updatedReplicas": 1, "readyReplicas": 2,
                         "currentRevision": "a", "updateRevision": "b"}}
    database = {**broker, "metadata": {"name": "fo-meridian-runtime-database"}}
    excused = ["fo-meridian-runtime-broker-jetstream"]
    holds(unfinished([], excusing([broker], excused)), False, "the broker's set excused: not waited for")
    holds(bool(unfinished([], excusing([broker, database], excused))), True, "the database's set still is")
    holds(bool(unfinished([], excusing([broker], ()))), True, "nothing excused: the broker's set is waited for")
    asked = []
    rollback_settled("ns", "trial", [], ours, 0, read=lambda *args: asked.append(args[4]) or ([], [], {}),
                     excused=excused)
    holds(asked == [excused], True, "the wait passes the excused sets to each read")
    for line in failed:
        print(f"rollout self-test: {line}", file=sys.stderr)
    if not failed:
        print("rollout: self-test OK")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else "usage: rollout.py --self-test")
