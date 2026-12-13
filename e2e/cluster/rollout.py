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
import os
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
# the workloads of the stores ruled here, and no other, to that refusal by
# name (Q58; decisions log 2026-12-12, "rollback across v32 migrations").
# INTERIM(v33): the rollback arms excuse the dashboard's workload when the checkout carries a dashboard migration
# INTERIM(v33): the rollback arms excuse the book's workload (bor, and its readers') when the checkout carries a book migration
# INTERIM(v33): the rollback arms excuse the conductor's workload, and the dashboard waiting on it, when the checkout carries a config migration
# INTERIM(v33): the rollback arms excuse the lake's workload (and its readers') when the checkout carries a lake migration
# INTERIM(v33): the rollback arms excuse the street store's workload when the checkout carries a street migration
# The config store's ruling is the PO's (Q70, yes on 2026-12-12); off, the
# map is without it. The lake's and the street store's are the PO's too
# (Q78, 2026-12-13). The instrument store keeps no migration table, so
# SCHEMAS_SQL reads no version for it and nothing here names it: its start
# checks its newest table and column alone, and a release before serves on
# a schema ahead of it.
CONFIG_RULED = True


def ruled_stores(config=CONFIG_RULED):
    """Each ruled store, by its migration table's prefix, and the component
    whose Deployment runs its binary; the config store's only where
    `config` (CONFIG_RULED). A store not here fails its arm (not_ruled)."""
    return {"dashboard": "dashboard", "book": "bor", "lake": "lake", "street": "street",
            **({"config": "conductor"} if config else {})}


RULED_AHEAD = ruled_stores()
# A ruled store's component may run again as readers (the chart's readers
# helper: the same Deployment in a reads-only mode, `<component>.readers`
# of them, labelled `<component>-reader`). A reader opens the same store
# with the same binary and verifies its schema before it picks its mode, so
# across that store's migration it is held to the same refusal, by its own
# Deployment's strategy. Nothing else is: another store's reader rolls out.
READER = "-reader"
# A workload that reads, at start, from a ruled store's component, and so
# is up but not ready while no copy of that component serves: Running, not
# ready, never restarted, not saying SCHEMA_AHEAD. The dashboard reads its
# access records from the conductor (PR CI 49017863672, the single-copy
# upgrade: "no handler is serving platform.config.query.read-access-records").
WAITS_ON = {"conductor": ("dashboard",)}
# What a component says as it refuses a schema ahead of it.
SCHEMA_AHEAD = "newer than this binary understands"
# The stores whose migration table carries no prefix, each with its table:
# the street store's (crates/street/src/migrations.rs). The one place that
# names it, for SCHEMAS_SQL and migrations_sql both.
UNPREFIXED = {"street": "schema_migration"}
assert len(UNPREFIXED) == 1, "SCHEMAS_SQL reads one table with no prefix"
(_STORE, _TABLE), = UNPREFIXED.items()
# Each store's schema version, `store|version` a line: the newest row of
# every <store>_schema_migration table in the database's public schema,
# and of `schema_migration`, the street store's, which carries no prefix.
SCHEMAS_SQL = (
    f"select case when c.relname = '{_TABLE}' then '{_STORE}' "
    "else replace(c.relname, '_schema_migration', '') end || '|' || (xpath('/row/v/text()', query_to_xml(format("
    "'select coalesce(max(version), 0) as v from public.%I', c.relname), false, true, '')))[1]::text "
    "from pg_class c where c.relnamespace = 'public'::regnamespace and c.relkind = 'r' "
    f"and (c.relname like '%\\_schema\\_migration' or c.relname = '{_TABLE}') order by 1"
)


def migration_table(store):
    """The table a store's migrations are recorded in: `<store>_schema_migration`,
    or the street store's `schema_migration` (UNPREFIXED)."""
    return UNPREFIXED.get(store, f"{store}_schema_migration")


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


def not_ruled(moved, ruled=None):
    """Those of the stores an upgrade moved whose rollback is not ruled."""
    return sorted(set(moved) - set(RULED_AHEAD if ruled is None else ruled))


def held_back(moved, ruled=None):
    """The workloads a rollback across the migrations of `moved` (each in
    the ruled map) is not held to rolling out: each moved store's, and those
    that wait on one of them (WAITS_ON)."""
    ruled = RULED_AHEAD if ruled is None else ruled
    excused = {ruled[store] for store in moved if store in ruled}
    return sorted(excused | {waits for workload in excused for waits in WAITS_ON.get(workload, ())})


def counted(value, wanted, up):
    """A rolling update's maxSurge (`up`, rounded up) or maxUnavailable
    (rounded down) as a count of pods, from a count or a percentage."""
    if isinstance(value, str) and value.endswith("%"):
        share = wanted * int(value[:-1])
        return -(-share // 100) if up else share // 100
    return int(value)


def left_by_a_stalled_rollout(item):
    """How many copies of a Deployment a rollout whose new pods never become
    ready leaves on the release it rolls from, all ready, and how many it
    makes on the one it rolls to, as the controller scales them (its
    strategy as the API answers it): Recreate keeps none and makes every
    copy; a rolling update keeps `wanted - maxUnavailable` and makes
    `maxSurge + maxUnavailable`, no more than `wanted`. So a member set with
    a standby (maxSurge 1, maxUnavailable 0) keeps `wanted` serving and
    makes one; one with none (maxSurge 0, maxUnavailable 1), and Recreate
    with one copy, keep `wanted - 1`."""
    spec = item.get("spec", {})
    wanted = spec.get("replicas", 1)
    strategy = spec.get("strategy") or {}
    if strategy.get("type") == "Recreate":
        return 0, wanted
    rolling = strategy.get("rollingUpdate") or {}
    surge = counted(rolling.get("maxSurge", "25%"), wanted, up=True)
    unavailable = counted(rolling.get("maxUnavailable", "25%"), wanted, up=False)
    if not surge and not unavailable:
        unavailable = 1
    return max(0, wanted - unavailable), min(wanted, surge + unavailable)


def none_serving(moved, deployments, ruled=None):
    """The moved stores' workloads (`moved`, each in the ruled map) that a
    rollback across their migrations leaves with no copy serving, their
    strategy keeping none (`left_by_a_stalled_rollout`): from the release's
    Deployments as the API answers them."""
    ruled = RULED_AHEAD if ruled is None else ruled
    workloads = {ruled[store] for store in moved if store in ruled}
    return sorted(d["metadata"].get("labels", {}).get("meridian.dev/component") for d in deployments
                  if d["metadata"].get("labels", {}).get("meridian.dev/component") in workloads
                  and not left_by_a_stalled_rollout(d)[0])


def refused_as_ruled(moved, deployments, statefulsets, pods, ours, said, ruled=None):
    """Why a release rolled back across the migrations of `moved` (stores,
    each in the ruled map, RULED_AHEAD unless `ruled`) is not in the state
    ruled for it; nothing when it is. From its Deployments, StatefulSets and
    pods as the API answers them, `ours` (this checkout's image, which the
    upgraded release's pods run) and `said` (by pod, what its container said
    before it last ended):

    - every workload but a moved store's, and those waiting on one that has
      no copy serving, rolled out (`unfinished`);
    - each moved store's Deployment, and its readers' where the release has
      one (READER), as its strategy leaves a rollout whose
      new pods never start (`left_by_a_stalled_rollout`): its copies still
      the upgraded release's, that many and ready, and the pods it made on
      the rolled-back release, that many, each not ready, restarted, ended
      with exit 1 and saying SCHEMA_AHEAD. With a standby every copy serves;
      with none and two copies one serves; with one copy the store's
      component does not serve;
    - a workload that waits on a moved store's component (WAITS_ON) that
      has no copy left serving: up but not ready, every pod Running and
      never restarted, none saying SCHEMA_AHEAD -- its own schema did not
      move, and it did not refuse.

    With nothing moved it is `unfinished`."""
    ruled = RULED_AHEAD if ruled is None else ruled
    if not_ruled(moved, ruled):
        raise ValueError(f"a rollback across a migration of {', '.join(not_ruled(moved, ruled))} is not ruled")
    excused = {ruled[store] for store in moved}

    def component(item):
        return item["metadata"].get("labels", {}).get("meridian.dev/component")

    def live(workload):
        return [p for p in pods if component(p) == workload and not p["metadata"].get("deletionTimestamp")
                and p.get("status", {}).get("phase") not in ("Succeeded", "Failed")]

    def on_ours(pod):
        return ours in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]

    def ended(pod):
        containers = pod.get("status", {}).get("containerStatuses") or []
        return ([c[state]["terminated"].get("exitCode") for c in containers for state in ("state", "lastState")
                 if "terminated" in (c.get(state) or {})], sum(c.get("restartCount", 0) for c in containers))
    left, waiting = [], set()
    readers = {workload + READER for workload in excused} & {component(d) for d in deployments}
    for workload in sorted(excused | readers):
        own = [d for d in deployments if component(d) == workload]
        if len(own) != 1:
            left.append(f"{workload}: {len(own)} Deployments of it, one wanted")
            continue
        name, status = own[0]["metadata"]["name"], own[0].get("status", {})
        kept_wanted, back_wanted = left_by_a_stalled_rollout(own[0])
        if not kept_wanted and workload in excused:
            waiting |= set(WAITS_ON.get(workload, ())) - excused
        if own[0]["metadata"].get("generation", 0) > status.get("observedGeneration", 0):
            left.append(f"{name}: its rolled-back template not yet seen")
            continue
        kept = [p for p in live(workload) if on_ours(p)]
        back = [p for p in live(workload) if not on_ours(p)]
        if len(back) != back_wanted or len(kept) != kept_wanted:
            left.append(f"{name}: {len(back)} of its pods on the rolled-back release and {len(kept)} on the "
                        f"upgraded one; {back_wanted} and {kept_wanted} wanted, as its strategy leaves them")
            continue
        if status.get("readyReplicas", 0) != kept_wanted or not all(pod_ready(p) for p in kept):
            left.append(f"{name}: {status.get('readyReplicas', 0)} ready; {kept_wanted} wanted, each copy still on "
                        f"the upgraded release and no other")
        for refused in back:
            pod = refused["metadata"]["name"]
            exits, restarts = ended(refused)
            if pod_ready(refused) or restarts < 1 or set(exits) != {1}:
                left.append(f"{pod}: not refused: {'ready' if pod_ready(refused) else 'not ready'}, restarted "
                            f"{restarts} times, ended with {exits or 'no exit'}; not ready and exit 1 after a "
                            f"restart wanted")
            elif SCHEMA_AHEAD not in said.get(pod, ""):
                left.append(f"{pod}: ended with exit 1, not saying its schema is \"{SCHEMA_AHEAD}\"")
    left[:0] = unfinished([d for d in deployments if component(d) not in excused | readers | waiting], statefulsets)
    for workload in sorted(waiting):
        own = [d for d in deployments if component(d) == workload]
        if len(own) != 1:
            left.append(f"{workload}: {len(own)} Deployments of it, one wanted")
            continue
        name = own[0]["metadata"]["name"]
        if own[0]["metadata"].get("generation", 0) > own[0].get("status", {}).get("observedGeneration", 0):
            left.append(f"{name}: its rolled-back template not yet seen")
            continue
        up = [p for p in live(workload) if p.get("status", {}).get("phase") == "Running"]
        if not up or len(up) != len(live(workload)):
            left.append(f"{name}: {len(up)} of {len(live(workload))} pods Running; each up, waiting on the "
                        f"{', '.join(sorted(w for w in excused if workload in WAITS_ON.get(w, ())))}, wanted")
        for pod in up:
            exits, restarts = ended(pod)
            who = pod["metadata"]["name"]
            if pod_ready(pod) or restarts or exits:
                left.append(f"{who}: {'ready' if pod_ready(pod) else 'not ready'}, restarted {restarts} times, "
                            f"ended with {exits or 'no exit'}; up, not ready and never restarted wanted while what "
                            f"it waits on does not serve")
            elif SCHEMA_AHEAD in said.get(who, ""):
                left.append(f"{who}: says its own schema is \"{SCHEMA_AHEAD}\", and its store did not move")
    return left


# What a writer's takeover record says where it raised its epoch on a new
# database timeline (crates/changes/src/timeline.rs, DATABASE_TIMELINE).
ON_A_NEW_TIMELINE = "the writer's database is on a new timeline"


def lease_kept(before, now, raised):
    """Why a store's lease, across a rollback its workload keeps a copy
    serving through, was not kept; nothing when it was. `before` and `now`
    are who held it and the epoch the store answered at, read before the
    rollback and after; `raised` is every takeover the store recorded above
    `before`'s epoch up to `now`'s, `{epoch: "member|why"}`.

    Kept: the same holder, no takeover of the store recorded since but that
    holder's on a new database timeline (ON_A_NEW_TIMELINE), and the epoch
    it answers at now, where it rose, one of them. A rollback rolls the
    database's set, a member is promoted, and the writer raises its epoch
    before it commits on the new timeline (the resilience spec's section
    3): the lease does not change hands. A takeover recorded with any other
    cause (a lapse, a release) or by any other member, or an epoch answered
    at that no takeover recorded, is not kept.

    Not asked, as it was until PR CI 49106160552 ("epoch 104 raised by no
    member recorded"): a takeover at every epoch between the two. The
    ownership record's one sequence mints every store's epochs, and gaps
    are allowed (ownership-is-one-record 2.3): an epoch between that this
    store recorded nothing at was another store's, or never minted, and
    this store's heads were never raised to it."""
    (was, at), (holder, epoch) = before, now
    if not was:
        return ["no holder before the rollback"]
    if holder != was:
        return [f"held by {holder or 'no holder'}, not by {was}"]
    if epoch < at:
        return [f"answered at epoch {epoch}, below {at}"]
    left = []
    if epoch > at and epoch not in raised:
        left.append(f"answers at epoch {epoch}, which no takeover recorded; by {was}, {ON_A_NEW_TIMELINE}, wanted")
    for each in sorted(raised):
        member, _, why = (raised[each] or "").partition("|")
        if member != was or why != ON_A_NEW_TIMELINE:
            left.append(f"epoch {each} raised by {member or 'no member recorded'}, {why or 'no cause recorded'}; "
                        f"by {was}, {ON_A_NEW_TIMELINE}, wanted")
    return left


def migrations_sql(store):
    """A store's migration rows, as one line that changes if a migration is
    applied or recorded again: how many, the newest, and when the last was."""
    return (f"select count(*) || ' rows, newest ' || coalesce(max(version), 0) || ', last applied at ' || "
            f"coalesce(max(applied_at_ns), 0) from {migration_table(store)}")


def excusing(statefulsets, excused):
    """The StatefulSets given, those named in `excused` left out: a set whose
    rollout a rollback is not held to (e2e/failover/run.py's ha arm, while
    rolled back across a broker version NATS does not downgrade across)."""
    return [item for item in statefulsets if item["metadata"]["name"] not in excused]


def rollback_read(namespace, release, moved, ours, excused=(), run=subprocess.run):
    """A rolled-back release as its cluster holds it now: what of it has not
    rolled out (`unfinished`), why it is not refused as ruled across the
    migrations of `moved` (`refused_as_ruled`), and what each pod of a moved
    store's workload, its readers' too, on the rolled-back release said, by pod, before it last
    ended and since. The StatefulSets named in `excused` are not read
    (`excusing`): the names given, never the moved stores' workloads (until
    2026-12-12 these replaced them, and the ha arm's broker set was waited
    for across NATS's one-way step). RuntimeError where the cluster does not
    answer; `run` is how kubectl is run."""
    def asked(*args):
        done = run(["kubectl", "--namespace", namespace, *args], capture_output=True, text=True,
                              errors="replace")
        if done.returncode != 0:
            raise RuntimeError(f"kubectl {' '.join(args[:3])}: {done.stderr.strip()[-200:]}")
        return done.stdout
    items = {kind: json.loads(asked("get", kind, "-l", f"app.kubernetes.io/instance={release}", "-o", "json"))["items"]
             for kind in ("deployments", "statefulsets", "pods")}
    workloads = {RULED_AHEAD[store] for store in moved if store in RULED_AHEAD}
    waiting = set(held_back(moved)) - workloads
    workloads |= {workload + READER for workload in workloads}
    said = {}
    for pod in items["pods"]:
        workload = pod["metadata"].get("labels", {}).get("meridian.dev/component")
        if (workload in workloads and ours not in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]
                or workload in waiting):
            name = pod["metadata"]["name"]
            said[name] = "".join(run(
                ["kubectl", "--namespace", namespace, "logs", name, "--all-containers", "--tail=40", *which],
                capture_output=True, text=True, errors="replace").stdout for which in (["--previous"], []))
    statefulsets = excusing(items["statefulsets"], excused)
    return (unfinished(items["deployments"], statefulsets),
            refused_as_ruled(moved, items["deployments"], statefulsets, items["pods"], ours, said), said)


# The generation floor (v32 item 1; the chart's generation-floor.yaml): a
# ConfigMap Helm keeps (resource-policy keep), rendered with no data, so an
# upgrade leaves a floor a raise wrote as it stands. A rollback to a chart
# without it is the first operation that takes its chart objects away
# (amendment 4 of 2026-12-12): where the checkout's chart carries it, the
# rollback arms write a floor after the upgrade and hold it, with its data,
# through the rollback and the second upgrade, which adopts it again. The
# values are the reconfigure arm's (1 is the record's first generation).
#
# Where a member with a lease started on this checkout's chart, it raised
# the generation for the control database's first identity before its first
# take (M2 6.4; the coordinator and the CTO, 2026-12-13): the floor holds
# what that raise wrote, 2 and one entry, and is not written over. Held
# through what follows, nothing it lists goes, it is never lowered, and any
# raise added is for a control timeline not answered before: a second start
# on an identity answered raises nothing.
#
# Held as ruled (condition 2c; review-b1-pr2-r2-b H1), against the config
# database's own identity, read as a member's look reads it (IDENTITY_SQL)
# before the upgrade and at every look at the floor:
# - after the first leased start, floor 2 with one entry, the first
#   identity's, where the database stayed at one identity; where it was
#   seen to move since (an ha upgrade rolls the database's set, and each
#   promotion is a new timeline), one entry more for each identity it was
#   at, none twice, the floor at the last;
# - a raise added later names an identity the database was at since the
#   floor was last held: the second upgrade, on an identity answered,
#   raises nothing;
# - where a member with a lease writes on this chart, the identity the
#   database is at now is one the floor lists.
FLOOR_TEMPLATE = os.path.join("templates", "generation-floor.yaml")
FLOOR_HELD = {"floor": "1", "deployment": "DEP-e2e-floor"}
FIRST_IDENTITY, NEW_TIMELINE = "control-first-identity", "control-timeline"
FLOOR_KEPT = 64  # the newest raises the floor lists (crates/member/src/floor.rs, RAISES_KEPT)
# The database's identity, `<system identifier>/<timeline>`, empty on a
# server in recovery: the statement a member's look reads it with
# (crates/changes/src/timeline.rs, database_identity).
IDENTITY_SQL = ("select case when pg_is_in_recovery() then '' else (select system_identifier from "
                "pg_control_system())::text || '/' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) end")


def identities_spanned(seen):
    """Every identity the database was at across the reads `seen`, oldest
    first: each one read and, between two reads of one system identifier,
    every timeline between theirs. A promotion's timeline is one past the
    one it left, so each between was the database's for a time though no
    read met it (PR CI 49121789549's ha upgrade crossed three in forty
    seconds), and a member's look may have. Nothing outside the reads."""
    spanned, last = [], None
    for identity in seen:
        system, _, timeline = (identity or "").partition("/")
        try:
            at = (system, int(timeline, 16))
        except ValueError:
            at = None
        if at and last and at[0] == last[0]:
            spanned += [f"{system}/{between:08X}" for between in range(last[1] + 1, at[1])]
        if identity:
            spanned.append(identity)
        last = at or last
    return list(dict.fromkeys(spanned))


def floor_data(said):
    """The floor's data and its release, from the API's JSON (`said`); None
    and why where it does not read."""
    try:
        item = json.loads(said)
    except ValueError:
        return None, None, f"the generation floor not read: {said.strip()[-160:] or 'nothing said'}"
    return (item.get("data") or {}, item.get("metadata", {}).get("annotations", {}).get(
        "meta.helm.sh/release-name"), "")


def floor_raises(data):
    """The raises the floor lists, oldest first; None where they do not read."""
    try:
        raises = json.loads(data.get("raises") or "[]")
    except ValueError:
        return None
    return raises if isinstance(raises, list) else None


def floor_first_raised(data, seen):
    """Why the floor a leased start wrote is not as ruled (condition 2c):
    floor 2 with one entry, the first identity's raise from 1, where the
    config database stayed at one identity across the reads `seen`, oldest
    first, from before the upgrade to now. Where it was seen to move, each
    entry after the first is a control timeline's, for an identity it was
    at (identities_spanned), none twice, each generation above the one
    before; the floor is the last entry's generation. Nothing when it is."""
    raises = floor_raises(data)
    if not raises:
        return [f"no raise listed: a member with a lease raises for the first identity before its first take "
                f"(held {data})"]
    at = identities_spanned(seen)
    if not at:
        return ["the config database's identity was not read: the floor's raises are held against it"]
    left = []
    first = raises[0]
    if (first.get("cause"), first.get("generation")) != (FIRST_IDENTITY, 2):
        left.append(f"the first raise listed is {first}, not the first identity's to generation 2")
    if len(at) == 1 and (str(data.get("floor")), len(raises)) != ("2", 1):
        left.append(f"floor {data.get('floor')} with {len(raises)} entries, and the config database stayed at "
                    f"{at[0]}: floor 2 with one entry wanted")
    listed, last = [], 0
    for index, raise_ in enumerate(raises):
        identity, generation = raise_.get("database_identity"), raise_.get("generation")
        if index and raise_.get("cause") != NEW_TIMELINE:
            left.append(f"a later raise listed with cause {raise_.get('cause')!r}, {NEW_TIMELINE!r} wanted: {raise_}")
        if not isinstance(generation, int) or generation <= last:
            left.append(f"a raise listed at generation {generation!r}, not above {last}, the one before: {raise_}")
        if identity not in at:
            left.append(f"a raise listed for {identity!r}, an identity the config database was not seen at "
                        f"({', '.join(at)}): {raise_}")
        if identity in listed:
            left.append(f"raised twice for one identity: {raise_}")
        listed.append(identity)
        last = generation if isinstance(generation, int) else last
    if str(data.get("floor")) != str(last):
        left.append(f"the generation floor is {data.get('floor')}, and the last raise it lists is to {last}")
    return left


def floor_carried(chart):
    """Whether the chart at `chart` renders the generation floor."""
    return os.path.exists(os.path.join(chart, FLOOR_TEMPLATE))


def floor_stands(said, release, held, seen, current=None):
    """Why the floor's ConfigMap, as the API answers it (`said`, its JSON),
    does not stand against `held`, its data when it was written (FLOOR_HELD
    where none): `release`'s by Helm's annotation; never lowered; every
    raise it listed still listed, first; any raise added for a control
    timeline not answered before -- the first identity's only where none was
    listed -- and nothing written where none was added. Nothing when it
    stands.

    `seen` is the config database's identity as read when `held` was and at
    each look since, oldest first: a raise added names an identity the
    database was at since (identities_spanned), so nothing is raised unless
    the control timeline moved (M2 6.4), and an identity not read is a
    fault. `current`, given where a member with a lease writes on this
    chart, is the identity the database is at now: the floor lists it."""
    data, owner, unread = floor_data(said)
    if data is None:
        return [unread]
    held = FLOOR_HELD if held is None else held
    left = [] if owner == release else [f"the generation floor is {owner or 'no'} release's, {release}'s wanted"]
    raises, before = floor_raises(data), floor_raises(held)
    if raises is None or before is None:
        return left + [f"the generation floor's raises do not read ({data.get('raises')!r})"]
    try:
        floor, was = int(data.get("floor", "")), int(held.get("floor", ""))
    except ValueError:
        return left + [f"the generation floor holds floor {data.get('floor')!r}, {held.get('floor')!r} written"]
    if floor < was:
        left.append(f"the generation floor lowered: {floor}, {was} written")
    if len(before) < FLOOR_KEPT and raises[:len(before)] != before:
        left.append(f"a raise the floor listed is gone: {before} held, {raises[:len(before)]} now")
    added = raises[len(before):]
    if not added:
        left += [f"the generation floor holds {key} {data.get(key)!r}, {value!r} written, and no raise added"
                 for key, value in held.items() if key != "raises" and data.get(key) != value]
    answered = [r.get("database_identity") for r in before if r.get("cause") in (FIRST_IDENTITY, NEW_TIMELINE)]
    for at, raise_ in enumerate(added):
        first = not answered and at == 0
        if raise_.get("cause") != (FIRST_IDENTITY if first else NEW_TIMELINE):
            left.append(f"a raise added with cause {raise_.get('cause')!r}, "
                        f"{FIRST_IDENTITY if first else NEW_TIMELINE!r} wanted: {raise_}")
        if raise_.get("database_identity") in answered:
            left.append(f"raised again for an identity answered already: {raise_}")
        answered.append(raise_.get("database_identity"))
    at = identities_spanned(seen)
    if not at:
        left.append("the config database's identity was not read: the floor's raises are held against it")
    left += [f"a raise added for {raise_.get('database_identity')!r}, an identity the config database was not seen "
             f"at since the floor was held ({', '.join(at)}): {raise_}"
             for raise_ in added if at and raise_.get("database_identity") not in at]
    if raises and floor < max(int(r.get("generation", 0)) for r in raises):
        left.append(f"the generation floor {floor} is below a raise it lists")
    if current is not None and current not in [r.get("database_identity") for r in raises
                                               if r.get("cause") in (FIRST_IDENTITY, NEW_TIMELINE)]:
        left.append(f"the floor lists no raise for {current or 'an identity not read'}, the identity the config "
                    f"database is at, where a member with a lease writes (listed: "
                    f"{', '.join(str(r.get('database_identity')) for r in raises) or 'none'})")
    return left


class FloorHeld:
    """A generation floor held through an arm: its data as the arm first
    held it, and the config database's identity (IDENTITY_SQL's answer) as
    read before that and at each look since."""

    def __init__(self):
        self.held, self.before, self.since = None, [], []

    def saw(self, identity):
        """An identity read between two looks at the floor: before the
        upgrade, most of all."""
        if identity:
            (self.before if self.held is None else self.since).append(identity)

    def faults(self, said, release, identity, written=False, leased=False):
        """Why the floor, as the API answers it now (`said`) with the config
        database at `identity`, does not stand (floor_stands). `written`: it
        is held from now, and, where members with a lease started on this
        chart (`leased`), is the first leased start's (floor_first_raised).
        `leased` at any look: the floor lists `identity`. An identity not
        read ("") is a fault."""
        left = []
        if written:
            self.held, self.since = floor_data(said)[0], []
        if identity:
            self.since.append(identity)
        if written and leased:
            left += floor_first_raised(self.held or {}, (self.before + self.since) if identity else [])
        return left + floor_stands(said, release, self.held, self.since if identity else [],
                                   identity if leased else None)


FLOOR_WRITES = 3  # how many times a write refused as a conflict is made again from a new read


def floor_asked(namespace, full, write=False, run=subprocess.run):
    """The floor's ConfigMap (`<full>-generation-floor`) as the API answers
    it, JSON; with `write`, FLOOR_HELD merged into its data first where no
    raise wrote it yet (no `floor` key: no member with a lease started on
    this chart). The write names the resourceVersion it read, so the API
    refuses it (409, Conflict) where a member's raise landed since: the
    floor is read again, and written only while it still holds no `floor`,
    never over a raise (the restore orchestrator 5.2: a floor is never
    lowered). What kubectl said instead, where it did not answer."""
    name = f"{full}-generation-floor"

    def got():
        done = run(["kubectl", "--namespace", namespace, "get", "configmap", name, "-o", "json"],
                   capture_output=True, text=True, errors="replace")
        return done.stdout if done.returncode == 0 else done.stderr
    said = got()
    for _ in range(FLOOR_WRITES if write else 0):
        data, _, _ = floor_data(said)
        if data is None or "floor" in data:
            break
        version = json.loads(said).get("metadata", {}).get("resourceVersion")
        if not version:
            return f"the generation floor answered no resourceVersion, and is not written without one: {said[-160:]}"
        done = run(["kubectl", "--namespace", namespace, "patch", "configmap", name, "--type", "merge", "-p",
                    json.dumps({"metadata": {"resourceVersion": version}, "data": FLOOR_HELD})],
                   capture_output=True, text=True, errors="replace")
        if done.returncode != 0 and "Conflict" not in done.stderr:
            return done.stderr
        said = got()
    return said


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


# The strategies the chart gives (conductor.yaml, dashboard.yaml and
# _helpers.tpl's memberStrategy), as the API answers them.
RECREATE = {"type": "Recreate"}
NO_SURGE = {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 1}}
SURGE = {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}}


def deployment(name, replicas, updated, ready, available=None, total=None, generation=1, observed=1, strategy=None):
    """A Deployment as the API answers one, its Available condition True:
    for the self-tests here and the harness's (e2e/failover/self_test.py)."""
    available = ready if available is None else available
    return {
        "metadata": {"name": name, "generation": generation},
        "spec": {"replicas": replicas, **({"strategy": strategy} if strategy else {})},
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

    # A store moved that is not ruled ends the arm before its rollback, every
    # moved store said first (amendment 5 of 2026-12-12; debug-236): each
    # harness's moved_by_the_upgrade, run on what the database answers.
    class Card:
        def __init__(self):
            self.notes, self.failed = [], []

        def note(self, line):
            self.notes.append(line)

        def check(self, ok, line):
            if not ok:
                self.failed.append(line)
    this = sys.modules[__name__]
    failover = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "failover", "run.py")).read()
    for name, text, ends in (("cluster", harness, "\ndef rolled_back_as_ruled("),
                             ("failover", failover, "\n# A page the dashboard gives")):
        for after, want, what in (
                ("book|17\nconfig|36\ndashboard|18\nlake|32\nsignal|4", None,
                 "a store with no ruling moved: the arm ends"),
                ("book|18\nconfig|36\ndashboard|18\nlake|33\nsignal|3", ["book", "config", "dashboard", "lake"],
                 "the book, config, the dashboard and the lake, ruled"),
                ("book|17\nconfig|35\ndashboard|17\nlake|32\nsignal|3", [], "nothing moved")):
            def ask(sql, now=after):
                return now if sql == SCHEMAS_SQL else "1 rows, newest 18"
            space = {"rollout": this, "psql": ask, "schemas_now": lambda ask=ask: schemas_read(ask(SCHEMAS_SQL))}
            exec("def moved_by_the_upgrade" + text.partition("\ndef moved_by_the_upgrade")[2].partition(ends)[0],
                 space)
            card = Card()
            answer = space["moved_by_the_upgrade"](card, {"book": 17, "config": 35, "dashboard": 17, "lake": 32,
                                                          "signal": 3})
            holds((sorted(answer) if answer is not None else None) == want, True,
                  f"{name}'s moved_by_the_upgrade, {what} ({answer})")
            holds(bool(card.failed) == (want is None), True, f"{name}: {what}, failed by name only where not ruled "
                  f"({card.failed})")
            if want != []:
                holds(any("the upgrade moved:" in line and "dashboard 17 to 18" in line for line in card.notes), True,
                      f"{name}: {what}, every moved store said ({card.notes})")
    for name, text, arm in (("cluster", harness, "def rolled_back_to_published("),
                            ("cluster", harness, "def on_host_paths("),
                            ("failover", failover, "def rolled_back_and_upgraded_again(")):
        body = text.partition(arm)[2].partition("\ndef ")[0]
        ended = body.find("if moved is None:\n")
        holds(0 < ended < min(at for at in (body.find('"rollback"'), body.find("rollback-deployment\","),
                                             body.find("rollback(installed)")) if at > 0), True,
              f"{name} {arm[4:-1]}: an unruled store ends it before its rollback")
    # Host paths across a config migration (amendment 3): H2 reads the key on
    # the node's host path and the rows through the database's pod, and does
    # not wait on a conductor that is refused.
    h2 = hostpath.partition('print("H2:')[2].partition('print("H3:')[0]
    holds("if down:\n            # No conductor serves" in h2 and "after = held_on_the_node()" in h2
          and "settled(conductor=not down)" in h2, True,
          "host paths H2: with no conductor serving, read on the node, no wait on the conductor")
    holds(h2.find("held_on_the_node()") < h2.find('wait_for("the conductor as root"'), True,
          "and the wait for the conductor as root only where one serves")
    holds("rollout.held_back(moved)" in h2, True, "the CLI's wait held to the workloads held back, and no other")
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

    def copy(name, image, ready, restarts=0, exits=(), waiting=True, component="dashboard"):
        state = {"waiting": {"reason": "CrashLoopBackOff"}} if waiting else {"running": {}}
        status = {"name": component, "restartCount": restarts, "state": state}
        if exits:
            status["lastState"] = {"terminated": {"exitCode": exits[-1]}}
        return {"metadata": {"name": name, "labels": {"meridian.dev/component": component}},
                "spec": {"containers": [{"name": component, "image": image}]},
                "status": {"phase": "Running", "containerStatuses": [status],
                           "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}
    ours, theirs = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:46c1fbc"
    sentence = ("ERROR meridian_dashboard: the dashboard's tables are at schema version 18, which is newer than "
                "this binary understands (17). Run the release that migrated them, or restore a database at 17.")
    others = [labelled(deployment("conductor", 2, 2, 2), "conductor"), labelled(deployment("lake", 2, 2, 2), "lake")]
    one_of_two = labelled(deployment("dashboard", 2, 1, 1, strategy=NO_SURGE), "dashboard")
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
          deployments=others + [labelled(deployment("dashboard", 2, 1, 0, strategy=NO_SURGE), "dashboard")])
    ruled(False, "both copies on the rolled-back release, refused",
          pods=[crashed, copy("dashboard-old-b", theirs, False, restarts=2, exits=(1,))],
          deployments=others + [labelled(deployment("dashboard", 2, 2, 0, strategy=NO_SURGE), "dashboard")],
          said={"dashboard-old-wpsmt": sentence, "dashboard-old-b": sentence})
    ruled(False, "the rolled-back template not yet seen by its controller",
          deployments=others + [labelled(deployment("dashboard", 2, 1, 1, generation=2, observed=1, strategy=NO_SURGE), "dashboard")])
    going = copy("dashboard-new-going", ours, True, waiting=False)
    going["metadata"]["deletionTimestamp"] = "2026-12-10T20:07:00Z"
    ruled(True, "a copy of the upgraded release still going beside them", pods=[crashed, serving, going])
    # One copy, as the plain arm and host paths run it (Recreate): the
    # dashboard does not serve, and everything else rolled out.
    alone = labelled(deployment("dashboard", 1, 1, 0, strategy=RECREATE), "dashboard")
    ruled(True, "one copy: refused with exit 1 and the sentence, the dashboard not serving",
          deployments=others + [alone], pods=[crashed])
    ruled(False, "one copy, and a copy of the upgraded release still there",
          deployments=others + [alone], pods=[crashed, serving])
    ruled(False, "one copy, ready on a schema ahead of it, its log a restart's",
          deployments=others + [labelled(deployment("dashboard", 1, 1, 1, strategy=RECREATE), "dashboard")],
          pods=[copy("dashboard-old-wpsmt", theirs, True, restarts=1, exits=(1,), waiting=False)])
    ruled(False, "no pod of the dashboard's at all", deployments=others + [alone], pods=[])
    # Only the dashboard's migration is ruled: no other store's workload is
    # excused, and a store that is not ruled is named.
    ruled(False, "nothing moved, the dashboard unfinished", moved=())
    ruled(True, "nothing moved, everything rolled out", moved=(),
          deployments=others + [labelled(deployment("dashboard", 2, 2, 2, strategy=NO_SURGE), "dashboard")], pods=[serving])
    holds(not_ruled(["dashboard"]), False, "the dashboard's migration is ruled")
    holds(not_ruled(["config", "dashboard", "lake", "street"]), False,
          "the configuration store's is ruled (Q70), and the lake's and the street store's (Q78)")
    holds(not_ruled(["config", "dashboard", "signal"]) == ["signal"], True,
          "a store with no ruling is not ruled, and is named")
    holds(not_ruled(["config", "dashboard", "signal"], ruled_stores(False)) == ["config", "signal"], True,
          "with the config switch off, the configuration store's is not ruled either")
    try:
        refused_as_ruled(["signal"], **refused)
        failed.append("a rollback across a migration of a store with no ruling was judged as if it were ruled")
    except ValueError:
        pass
    # What a rollout whose new pods never start leaves, by the strategy the
    # chart gives (amendment 1 of 2026-12-12): a member set with a standby
    # surges, every upgraded copy kept and one made; none keeps one fewer.
    for strategy, replicas, want, what in (
            (SURGE, 2, (2, 1), "a standby (maxSurge 1, maxUnavailable 0): both kept, one made"),
            (NO_SURGE, 2, (1, 1), "two copies, no surge: one kept, one made"),
            (NO_SURGE, 1, (0, 1), "one copy, no surge: none kept"),
            (RECREATE, 1, (0, 1), "Recreate, one copy: none kept"),
            (RECREATE, 2, (0, 2), "Recreate, two copies: none kept, both made"),
            (None, 2, (2, 1), "no strategy given: Kubernetes's 25% and 25%, one surged, none unavailable"),
            ({"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "50%", "maxUnavailable": "50%"}}, 3, (2, 3),
             "50% and 50% of three: two surged, one unavailable"),
            ({"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 0}}, 2, (1, 1),
             "both 0, which the API refuses: one unavailable")):
        holds(left_by_a_stalled_rollout(deployment("x", replicas, 0, 0, strategy=strategy)) == want, True, what)
    # The book (bor): ruled by consensus (2026-12-12). With a standby, both
    # upgraded copies serve and the one made on the rolled-back release is
    # refused; alone, the book does not serve.
    book_sentence = ("ERROR meridian_bor: the book's tables are at schema version 18, which is newer than this "
                     "binary understands (17). Run the release that migrated them, or restore a database at 17.")
    writer, standby = (copy(f"bor-new-{n}", ours, True, waiting=False, component="bor") for n in "ab")
    book_refused = copy("bor-old-x", theirs, False, restarts=2, exits=(1,), component="bor")
    rest = others + [labelled(deployment("dashboard", 2, 2, 2, strategy=NO_SURGE), "dashboard")]
    book = {"moved": ("book",), "pods": [writer, standby, book_refused], "said": {"bor-old-x": book_sentence},
            "deployments": rest + [labelled(deployment("bor", 2, 1, 2, total=3, strategy=SURGE), "bor")]}
    ruled(True, "the book with a standby: both upgraded copies serving, the one made refused", **book)
    ruled(False, "the book with a standby: one upgraded copy gone, as if it did not surge",
          **{**book, "pods": [writer, book_refused],
             "deployments": rest + [labelled(deployment("bor", 2, 1, 1, strategy=SURGE), "bor")]})
    ruled(False, "the book with a standby: a copy on the upgraded release not ready",
          **{**book, "pods": [writer, copy("bor-new-b", ours, False, waiting=False, component="bor"), book_refused],
             "deployments": rest + [labelled(deployment("bor", 2, 1, 1, total=3, strategy=SURGE), "bor")]})
    ruled(False, "the book's refused pod saying another thing", **{**book, "said": {"bor-old-x": "panicked"}})
    ruled(True, "the book alone: refused, the book not serving", moved=("book",), pods=[book_refused],
          said={"bor-old-x": book_sentence},
          deployments=rest + [labelled(deployment("bor", 1, 1, 0, strategy=NO_SURGE), "bor")])
    ruled(False, "a book migration, the dashboard's workload refused instead", moved=("book",))
    holds(not_ruled(["book", "dashboard"]), False, "the book's migration is ruled")
    holds(held_back(["book"]) == ["bor"], True, "across the book's, the bor workload alone is held back")
    # The book's reader (the ha profile's bor.readers; the chart's readers
    # helper): the bor Deployment again in a reads-only mode, labelled
    # bor-reader, on the same store and the same strategy. PR CI 49038635563
    # (ha, book 17 to 18): its copy on the upgraded release served and the
    # one made on the rolled-back release was refused, and the arm, holding
    # it to rolling out, said "bor-reader: old pods still being replaced".
    reader_new = copy("bor-reader-new-c", ours, True, waiting=False, component="bor-reader")
    reader_refused = copy("bor-reader-old-r", theirs, False, restarts=6, exits=(1,), component="bor-reader")
    reader_set = labelled(deployment("bor-reader", 1, 1, 1, total=2, strategy=SURGE), "bor-reader")
    read = {**book, "pods": book["pods"] + [reader_new, reader_refused],
            "said": {**book["said"], "bor-reader-old-r": book_sentence},
            "deployments": book["deployments"] + [reader_set]}
    ruled(True, "the book with a reader: the reader's upgraded copy serving, the one made refused", **read)
    ruled(False, "the book's reader refused, saying another thing",
          **{**read, "said": {**book["said"], "bor-reader-old-r": "panicked"}})
    ruled(False, "the book's reader: its upgraded copy gone",
          **{**read, "pods": book["pods"] + [reader_refused],
             "deployments": book["deployments"]
             + [labelled(deployment("bor-reader", 1, 1, 0, strategy=SURGE), "bor-reader")]})
    ruled(False, "the book's reader rolled out and ready on a schema ahead of it",
          **{**read, "pods": book["pods"] + [copy("bor-reader-old-r", theirs, True, waiting=False,
                                                  component="bor-reader")],
             "deployments": book["deployments"]
             + [labelled(deployment("bor-reader", 1, 1, 1, strategy=SURGE), "bor-reader")]})
    ruled(False, "the book's reader's copy on the rolled-back release never restarted",
          **{**read, "pods": book["pods"] + [reader_new, copy("bor-reader-old-r", theirs, False,
                                                              component="bor-reader")]})
    ruled(False, "a book migration, the lake's reader not rolled out: another store's reader is not the book's",
          **{**book, "deployments": book["deployments"]
             + [labelled(deployment("lake-reader", 1, 1, 1, total=2, strategy=SURGE), "lake-reader")]})
    ruled(False, "a dashboard migration, the book's reader not rolled out", pods=[crashed, serving],
          deployments=others + [one_of_two, reader_set])
    holds(held_back(["book"]) == ["bor"], True, "and the reader is not held back by name: its strategy's surge "
          "keeps it Available")

    class Answered:
        def __init__(self, stdout, returncode=0, stderr=""):
            self.returncode, self.stdout, self.stderr = returncode, stdout, stderr

    def reads(args, **_):
        kind = args[4] if args[3] == "get" else None
        listed = {"deployments": read["deployments"], "statefulsets": [], "pods": read["pods"]}
        return Answered(json.dumps({"items": listed[kind]}) if kind else book_sentence)
    whole, why, told = rollback_read("ns", "fo", ["book"], ours, run=reads)
    holds(not why and sorted(told) == ["bor-old-x", "bor-reader-old-r"], True,
          f"the rollback's read takes the reader's refused copy's log with the book's ({sorted(told)}; {why})")
    # A lease kept across a rollback (amendment 1 of 2026-12-12: no lease
    # changes hands because of the rollback). PR CI 49038371918 and
    # 49038635563 (ha): the rollback rolled the database's set, Patroni
    # promoted a member, and the same holder raised its epoch on the new
    # timeline (the resilience spec's section 3), recorded with that cause:
    # "at 6 before; at 7 now", the same copy. That is not a takeover.
    timeline = f"conductor-new-a|{ON_A_NEW_TIMELINE}"
    for before, now, raised, want, what in (
            (("conductor-new-a", 6), ("conductor-new-a", 6), {}, True, "the same copy at the same epoch"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: timeline}, True,
             "the same copy, its epoch raised once on a new database timeline, recorded as its own"),
            (("conductor-new-a", 4), ("conductor-new-a", 6), {5: timeline, 6: timeline}, True,
             "the same copy, raised on two new timelines"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: "conductor-new-a|the writer's lease lapsed"}, False,
             "the same copy took its own lease again after a lapse"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: "conductor-new-a|the writer released its lease"},
             False, "the same copy took a released lease"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: f"conductor-old-x|{ON_A_NEW_TIMELINE}"}, False,
             "the epoch raised by another copy, the refused one"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {}, False, "the epoch raised with no record of it"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: ""}, False, "the epoch raised, its record empty"),
            (("conductor-new-a", 5), ("conductor-new-a", 7),
             {6: timeline, 7: "conductor-new-a|the writer's lease lapsed"}, False,
             "raised twice, once on a timeline and once on a lapse"),
            # One sequence mints every store's epochs, with gaps
            # (ownership-is-one-record 2.3): an epoch between that this
            # store recorded nothing at was never its own.
            (("conductor-new-a", 5), ("conductor-new-a", 7), {7: timeline}, True,
             "raised once on a new timeline, the epoch between another store's"),
            (("conductor-new-a", 103), ("conductor-new-a", 169), {136: timeline, 169: timeline}, True,
             "raised on two new timelines, the sequence 33 on at each promotion"),
            (("conductor-new-a", 103), ("conductor-new-a", 169), {136: timeline}, False,
             "the epoch answered at now has no record"),
            (("conductor-new-a", 103), ("conductor-new-a", 169),
             {120: "conductor-old-x|the writer's lease lapsed", 169: timeline}, False,
             "another copy took over between, epochs apart"),
            (("conductor-new-a", 6), ("conductor-new-b", 7), {7: f"conductor-new-b|{ON_A_NEW_TIMELINE}"}, False,
             "the lease changed hands"),
            (("conductor-new-a", 6), ("conductor-new-b", 6), {}, False, "the lease changed hands at the same epoch"),
            (("conductor-new-a", 6), ("conductor-new-a", 5), {}, False, "the epoch went back"),
            (("conductor-new-a", 6), ("conductor-new-a", 0), {}, False, "the holder did not answer"),
            (("", 6), ("", 6), {}, False, "no holder before"),
            (("conductor-new-a", 6), ("", 6), {}, False, "no holder now")):
        why = lease_kept(before, now, raised)
        if bool(why) == want:
            failed.append(f"a lease across a rollback, {what}: {'kept' if want else 'not kept'} was wanted, it "
                          f"said {why or 'kept'}")
    # The config store (the conductor): the PO's word (Q70). Off, it is not
    # ruled and is named; on, the two shapes PR CI 49017863672 showed
    # (debug-236) and the one a standby gives are the state ruled.
    holds(CONFIG_RULED, True, "the config store's ruling is on: the PO's yes to Q70")
    holds(RULED_AHEAD == ruled_stores(True), True, "and RULED_AHEAD carries the config store")
    holds(not_ruled(["config", "book"], ruled_stores(False)) == ["config"], True,
          "off, a config migration is named, not ruled")
    on = ruled_stores(True)
    holds(on == {**ruled_stores(False), "config": "conductor"}, True,
          "switched on, the map gains config: conductor and nothing else")
    holds(ruled_stores(False) == {"dashboard": "dashboard", "book": "bor", "lake": "lake", "street": "street"}, True,
          "the map without it: the dashboard, the book, and the lake and the street store (Q78)")
    holds(held_back(["lake", "street"], on) == ["lake", "street"], True,
          "across the lake's and the street store's, their own workloads are held back and no other")
    holds(not_ruled(["config", "book", "dashboard"], on), False, "on, the config migration is ruled")
    holds(not_ruled(["config", "lake", "street"], on), False, "on, the lake's and the street store's are ruled too")
    holds(not_ruled(["config", "signal"], on) == ["signal"], True, "on, a store with no ruling is still not")
    holds(held_back(["config"], on) == ["conductor", "dashboard"], True,
          "across config's, the conductor and the dashboard that waits on it are held back")
    conductor_sentence = ("ERROR meridian_conductor: the configuration store's database is at schema version 36, "
                          "which is newer than this binary understands (35). Run the release that migrated it, or "
                          "restore a database at 35.")

    def configured(want, what, **state):
        why = refused_as_ruled(**{**config, **state}, ruled=on)
        if bool(why) == want:
            failed.append(f"a rollback across a config migration, {what}: {'as ruled' if want else 'not as ruled'} "
                          f"was wanted, it said {why or 'as ruled'}")
    conductor_refused = copy("conductor-old-x", theirs, False, restarts=7, exits=(1,), component="conductor")
    # The single-copy upgrade: the conductor alone (Recreate) refused, the
    # dashboard Running and not ready, never restarted, not refusing.
    up_not_ready = copy("dashboard-old-u", theirs, False, waiting=False)
    lake = labelled(deployment("lake", 1, 1, 1), "lake")
    config = {"moved": ["config"], "statefulsets": [], "ours": ours,
              "deployments": [lake, labelled(deployment("conductor", 1, 1, 0, strategy=RECREATE), "conductor"),
                              labelled(deployment("dashboard", 1, 1, 0, strategy=RECREATE), "dashboard")],
              "pods": [conductor_refused, up_not_ready],
              "said": {"conductor-old-x": conductor_sentence,
                       "dashboard-old-u": "WARN the access records could not be read: no handler is serving"}}
    configured(True, "one conductor refused; the dashboard up, not ready, never restarted, not refusing")
    try:
        refused_as_ruled(**config, ruled=ruled_stores(False))
        failed.append("a rollback across a config migration was judged as ruled with the switch off")
    except ValueError:
        pass
    holds(not refused_as_ruled(**config), True, "on, RULED_AHEAD judges the single-copy shape as ruled")
    configured(False, "the dashboard waiting on it restarted, exit 1",
               pods=[conductor_refused, copy("dashboard-old-u", theirs, False, restarts=1, exits=(1,))])
    configured(False, "the dashboard waiting on it says its own schema is ahead",
               said={**config["said"], "dashboard-old-u": sentence})
    configured(False, "the dashboard waiting on it has no pod", pods=[conductor_refused])
    configured(False, "the dashboard waiting on it still starting",
               pods=[conductor_refused, {**up_not_ready, "status": {**up_not_ready["status"], "phase": "Pending"}}])
    configured(False, "the lake not rolled out", deployments=[labelled(deployment("lake", 1, 0, 0), "lake")]
               + config["deployments"][1:])
    configured(False, "the conductor's copy ready on a schema ahead of it",
               pods=[copy("conductor-old-x", theirs, True, restarts=1, exits=(1,), waiting=False,
                          component="conductor"), up_not_ready])
    # Host paths (base 0.1.852): both stores moved, the conductor and the
    # dashboard each refused by name, exit 1.
    dashboard_refused = copy("dashboard-old-wpsmt", theirs, False, restarts=3, exits=(1,))
    configured(True, "host paths: the conductor and the dashboard each refused by name", moved=["config", "dashboard"],
               pods=[conductor_refused, dashboard_refused],
               said={"conductor-old-x": conductor_sentence, "dashboard-old-wpsmt": sentence})
    configured(False, "host paths: the dashboard refused, saying nothing of its schema", moved=["config", "dashboard"],
               pods=[conductor_refused, dashboard_refused], said={"conductor-old-x": conductor_sentence})
    # With a standby (a key in key.existingSecret): both upgraded
    # conductors serve, one made and refused, and the dashboard rolls back.
    serving_conductors = [copy(f"conductor-new-{n}", ours, True, waiting=False, component="conductor") for n in "ab"]
    standing = {"pods": serving_conductors + [conductor_refused, serving],
                "deployments": [lake, labelled(deployment("conductor", 2, 1, 2, total=3, strategy=SURGE), "conductor"),
                                labelled(deployment("dashboard", 1, 1, 1, strategy=RECREATE), "dashboard")]}
    configured(True, "a standby: both upgraded conductors serving, one refused, the dashboard rolled back", **standing)
    configured(False, "a standby: the dashboard not ready though a conductor serves",
               **{**standing, "pods": serving_conductors + [conductor_refused, up_not_ready],
                  "deployments": standing["deployments"][:2]
                  + [labelled(deployment("dashboard", 1, 1, 0, strategy=RECREATE), "dashboard")]})
    holds(none_serving(["config"], config["deployments"], on) == ["conductor"], True,
          "one conductor, Recreate: none serving while rolled back")
    holds(none_serving(["config"], standing["deployments"], on), False, "a standby: the conductor still serves")
    holds(none_serving(["config"], config["deployments"], ruled_stores(False)), False,
          "the switch off: nothing is ruled to stop")
    holds(none_serving(["dashboard"], config["deployments"]) == ["dashboard"], True, "one dashboard: none serving")
    # The rollback's read names the StatefulSets excused (the ha arm's broker
    # set across NATS's one-way step), never the moved stores' workloads in
    # their place.
    broker_set = {"metadata": {"name": "fo-broker-jetstream", "labels": {"meridian.dev/component": "broker"}},
                  "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
                  "status": {"replicas": 3, "updatedReplicas": 1, "readyReplicas": 2,
                             "currentRevision": "a", "updateRevision": "b"}}

    def cluster(args, **_):
        kind = args[4] if args[3] == "get" else None
        listed = {"deployments": others + [one_of_two], "statefulsets": [broker_set], "pods": [crashed, serving]}
        return Answered(json.dumps({"items": listed[kind]}) if kind else sentence)
    whole, why, told = rollback_read("ns", "fo", ["dashboard"], ours, excused=["fo-broker-jetstream"], run=cluster)
    holds(not why and not any("broker" in line for line in whole), True,
          f"the broker's set excused by name, read across a dashboard migration ({whole}; {why})")
    holds(bool(told.get("dashboard-old-wpsmt")), True, "and the refused copy's log read")
    # The generation floor, held through a rollback where the chart has it.
    import tempfile
    with tempfile.TemporaryDirectory() as chart:
        holds(floor_carried(chart), False, "a chart without generation-floor.yaml: the floor is not checked")
        os.makedirs(os.path.join(chart, "templates"))
        open(os.path.join(chart, FLOOR_TEMPLATE), "w").close()
        holds(floor_carried(chart), True, "a chart with it: the floor is checked")
    kept_floor = {"metadata": {"annotations": {"meta.helm.sh/release-name": "trial"}}, "data": dict(FLOOR_HELD)}
    at_one, at_two = "73/00000001", "73/00000002"
    holds(floor_stands(json.dumps(kept_floor), "trial", None, [at_one]), False,
          "the floor stands, its data and its release's")
    holds(bool(floor_stands(json.dumps(kept_floor), "trial", None, [])), True,
          "the config database's identity not read: the floor is not said to stand")
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": {}}), "trial", None, [at_one])), True,
          "the floor's data gone")
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": {**FLOOR_HELD, "floor": "0"}}), "trial", None,
                            [at_one])), True, "the floor lowered")
    holds(bool(floor_stands(json.dumps({**kept_floor, "metadata": {}}), "trial", None, [at_one])), True,
          "the floor no release's")
    holds(bool(floor_stands('Error from server (NotFound): configmaps "x" not found', "trial", None, [at_one])),
          True, "the floor gone")
    ran = []

    def asked(data):
        data = dict(data)

        def run(args, **_):
            ran.append(args[3])
            if args[3] == "patch":
                data.update(json.loads(args[args.index("-p") + 1])["data"])
            return Answered(json.dumps({**kept_floor, "data": data, "metadata": {
                **kept_floor["metadata"], "resourceVersion": "7"}}))
        return run
    holds(floor_stands(floor_asked("ns", "trial-meridian-runtime", write=True, run=asked({})), "trial", None,
                       [at_one]) == []
          and ran == ["get", "patch", "get"], True, f"an empty floor written once, then read, and standing ({ran})")
    holds("not written without one" in floor_asked("ns", "trial-meridian-runtime", write=True, run=lambda *a, **k:
          Answered(json.dumps({**kept_floor, "data": {}}))), True, "a floor read with no version is not written")
    # The write is conditional on what was read (review-b1-pr2-r2-b F3): a
    # member's first raise landing between the read and the write is never
    # merged over, and the floor it wrote is read again instead.
    one = {"generation": 2, "cause": FIRST_IDENTITY, "database_identity": "73/00000001", "by": "c", "at": "t"}
    leased = {"floor": "2", "deployment": "DEP-1", "raises": json.dumps([one])}
    raced, bodies = [], []

    def racing(args, **_):
        raced.append(args[3])
        if args[3] == "patch":
            bodies.append(json.loads(args[args.index("-p") + 1]))
            return Answered("", 1, 'Error from server (Conflict): Operation cannot be fulfilled on configmaps '
                            '"trial-meridian-runtime-generation-floor": the object has been modified')
        read = {**kept_floor, "data": {} if raced.count("get") == 1 else leased}
        return Answered(json.dumps({**read, "metadata": {**kept_floor["metadata"], "resourceVersion": "41"}}))
    said = floor_asked("ns", "trial-meridian-runtime", write=True, run=racing)
    holds(bodies and bodies[0].get("metadata", {}).get("resourceVersion") == "41", True,
          f"the floor's write names the version it read, so the API refuses it over a raise since ({bodies})")
    holds(raced == ["get", "patch", "get"] and floor_data(said)[0] == leased, True,
          f"a write refused as a conflict is not made again over the raise: the floor is read again ({raced})")
    raced.clear()
    floor_asked("ns", "trial-meridian-runtime", write=True, run=lambda args, **_: racing(
        ["", "", "", args[3], *args[4:]]) if args[3] == "patch" else (raced.append("get") or Answered(json.dumps(
            {**kept_floor, "data": {}, "metadata": {**kept_floor["metadata"], "resourceVersion": "41"}}))))
    holds(raced.count("patch") == FLOOR_WRITES and raced[-1] == "get", True,
          f"a floor still empty after a conflict is written again from a new read at most ({raced})")
    # The first leased start's raise (M2 6.4): 1 to 2, the floor not written over.
    ran.clear()
    said = floor_asked("ns", "trial-meridian-runtime", write=True, run=asked(leased))
    holds(ran == ["get"], True, "a floor a raise wrote is not written over")
    held = floor_data(said)[0]
    holds(floor_first_raised(held, [at_one]), False, "the first leased start raised for the first identity, 1 to 2")
    holds(bool(floor_first_raised({**held, "raises": "[]"}, [at_one])), True, "no raise at a leased start")
    holds(bool(floor_first_raised({**held, "raises": json.dumps([{**one, "cause": NEW_TIMELINE}])}, [at_one])), True,
          "the first raise said as a timeline's")
    holds(bool(floor_first_raised(held, [])), True, "the config database's identity not read at a leased start")
    # review-b1-pr2-r2-b H1: the ruling's own words, floor 2 with one entry,
    # held against the identity the config database is read at.
    again = {**one, "generation": 3, "cause": NEW_TIMELINE}
    twice = {"floor": "3", "deployment": "DEP-1", "raises": json.dumps([one, again])}
    holds(bool(floor_first_raised(twice, [at_one])), True,
          "floor 3 with two entries for one identity is not the first leased start's floor 2 with one entry")
    holds(bool(floor_first_raised(twice, [at_one, at_two])), True, "nor where the database moved: one identity twice")
    holds(bool(floor_first_raised(held, [at_two])), True,
          "floor 2 with one entry, for an identity the config database was not at")
    holds(bool(floor_first_raised({**held, "floor": "3"}, [at_one])), True, "one entry to 2 under a floor at 3")
    moved = {"floor": "3", "deployment": "DEP-1", "raises": json.dumps([one, {**again, "database_identity": at_two}])}
    holds(bool(floor_first_raised(moved, [at_one])), True,
          "two entries where the config database stayed at one identity")
    holds(floor_first_raised(moved, [at_one, at_two]), False,
          "the database's set rolled under the upgrade: the first identity's raise, then the new timeline's")
    holds(floor_first_raised({**moved, "floor": "4", "raises": json.dumps([{**one, "database_identity": at_two}, {
        **again, "database_identity": "73/00000003"}, {**again, "generation": 4, "database_identity":
                                                       "73/00000004"}])}, [at_one, "73/00000004"]), False,
          "a timeline between two reads, which no read met, is one the database was at (PR CI 49121789549)")
    holds(bool(floor_first_raised(moved, ["74/00000001", at_two])), True,
          "no timeline is spanned between two systems' identities")
    holds(bool(floor_first_raised({**moved, "raises": json.dumps([one, {**again, "generation": 2,
          "database_identity": at_two}])}, [at_one, at_two])), True, "a later raise not above the one before")
    holds(identities_spanned([at_one, "", "73/00000004", "73/00000004", "x"]) == [
        at_one, at_two, "73/00000003", "73/00000004", "x"], True, "the identities spanned by the reads, in order")
    holds(identities_spanned(["73/0000000A", "73/0000000C"])[1] == "73/0000000B", True,
          "a timeline is said as the database says it: eight hex digits, upper case")
    stray = {**leased, "floor": "3", "raises": json.dumps([one, {**again, "database_identity": "73/00000009"}])}
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": stray}), "trial", held, [at_one])), True,
          "a raise added for an identity the config database was never seen at")
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": stray}), "trial", held, [at_one, at_two])), True,
          "nor one past every identity it was seen at")

    def stands(data, seen=(at_one,), current=None):
        return floor_stands(json.dumps({**kept_floor, "data": data}), "trial", held, list(seen), current)
    holds(stands(leased), False, "the second upgrade on the identity answered raises nothing")
    newer = {**one, "generation": 3, "cause": NEW_TIMELINE, "database_identity": at_two}
    timeline = {**leased, "floor": "3", "raises": json.dumps([one, newer])}
    holds(stands(timeline, [at_one, at_two]), False, "a raise for a new control timeline seen since, added")
    holds(bool(stands(timeline)), True, "a raise added and the control timeline not seen to move: raises nothing")
    holds(bool(stands({**leased, "floor": "3", "raises": json.dumps([one, {**newer, "database_identity":
          at_one}])})), True, "raised again for the identity answered")
    holds(bool(stands({**leased, "floor": "3", "raises": json.dumps([one, {**newer, "cause": FIRST_IDENTITY}])},
                      [at_one, at_two])), True, "a second first identity")
    holds(bool(stands({**leased, "raises": json.dumps([newer])}, [at_one, at_two])), True, "the first raise gone")
    holds(bool(stands({**leased, "floor": "1"})), True, "lowered below a raise it lists")
    holds(bool(stands({**leased, "deployment": "DEP-2"})), True, "written with no raise added")
    holds(stands(leased, current=at_one), False, "a member with a lease writes: the identity now is one listed")
    holds(bool(stands(leased, [at_one, at_two], current=at_two)), True,
          "a member with a lease writes on a timeline the floor lists no raise for")
    holds(stands(timeline, [at_one, at_two], current=at_two), False, "and on one it does")
    holds(bool(stands(leased, [], current="")), True, "the identity now not read")
    holds(floor_stands(json.dumps({**kept_floor, "data": {**FLOOR_HELD, "floor": "2", "deployment": "DEP-1",
          "raises": json.dumps([one])}}), "trial", None, [at_one]), False,
          "the harness's floor, then a leased start's first raise, under the first identity")
    # An arm's floor, held with the identity read before it and at each look.
    arm = FloorHeld()
    arm.saw(at_one)
    after = json.dumps({**kept_floor, "data": timeline})
    holds(arm.faults(after, "trial", at_two, written=True, leased=True), False,
          "after an upgrade that rolled the database's set: both identities' raises, the one now listed")
    holds(arm.faults(after, "trial", at_two), False, "rolled back on the same timeline: nothing added")
    third = {**newer, "generation": 4, "database_identity": "73/00000003"}
    rolled = json.dumps({**kept_floor, "data": {**timeline, "floor": "4", "raises": json.dumps([one, newer, third])}})
    holds(bool(arm.faults(rolled, "trial", at_two)), True, "a raise added with the database still where it was")
    arm.since.pop()
    holds(arm.faults(rolled, "trial", "73/00000003", leased=True), False,
          "upgraded again after the rollback rolled the set: the new timeline's raise, listed")
    holds(bool(arm.faults(rolled, "trial", "73/00000004", leased=True)), True,
          "a member with a lease writes at an identity the floor does not list")
    holds(bool(arm.faults(rolled, "trial", "")), True, "an identity not read at a look")
    fresh = FloorHeld()
    holds(fresh.faults(json.dumps({**kept_floor, "data": leased}), "trial", at_one, written=True, leased=True), False,
          "the first leased start with the database at one identity throughout: floor 2 with one entry")
    holds(bool(FloorHeld().faults(after, "trial", at_two, written=True, leased=True)), True,
          "two entries, and the database read at one identity only")
    # Which stores an upgrade moved, from each store's schema version read
    # before and after it (SCHEMAS_SQL's answer, `store|version` a line).
    holds("= 'schema_migration' then 'street'" in SCHEMAS_SQL and "or c.relname = 'schema_migration'" in SCHEMAS_SQL,
          True, "the street store's migration table, which carries no prefix, is read as the street store's")
    holds(migrations_sql("street").endswith(" from schema_migration") and "street_schema_migration" not in
          migrations_sql("street"), True,
          "the street store's migration rows are read from schema_migration, which carries no prefix (PR CI "
          "49121789549: relation \"street_schema_migration\" does not exist)")
    holds(migrations_sql("book").endswith(" from book_schema_migration"), True,
          "every other store's from its own <store>_schema_migration")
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
