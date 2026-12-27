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

import calendar
import json
import os
import re
import subprocess
import sys
import time

import moved as ruled_moved
from broker_logins import by_its_own_login
from refusals import (DISCONNECTED, LOGIN_REFUSED, REFUSED_AT_THE_LOGIN, of_a_login, on_its_connection,
                      said_of_a_login)
from rolls import REFUSED_BY_THE_BROKER, SCHEMA_AHEAD, STEPPED_DOWN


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
# INTERIM(v33): rolled back to a release that has the ownership record and is from before contract 32, the broker holds the older release's permissions and refuses the copies left up six subscriptions: config's record-sign-in, record-external-accounts and record-venue-catalogue, the street store's record-sync-status and the lake's list-dataset-subjects, which answer UNIMPLEMENTED where they are heard, so a caller waits its limit in place of that answer; and access-changed, so an access change reaches the dashboard at its 30-second read, as its health says. A copy that starts to serve meanwhile is not ready until the upgrade is made again
# The config store's ruling is the PO's (Q70, yes on 2026-12-12); off, the
# map is without it. The lake's and the street store's are the PO's too
# (Q78, 2026-12-13). The instrument store is not ruled: its start and its
# migrate refuse a schema ahead of them too, from the release that keeps its
# version (INSTRUMENT_VERSION), so an upgrade that moves it ends its arm by
# name until a ruling adds it here. The upgrade that first keeps the version
# moves nothing read before it, and the release before that one checks none.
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
# What a member told no generation floor says while the ownership record
# names no raise for the control database's identity
# (crates/member/src/floor.rs, WAITS_FOR_THE_RAISE): it takes no seat, and
# is not ready, until the conductor raises.
WAITS_FOR_THE_RAISE = "this member is told no generation floor and raises nothing"
# The stores' workloads that wait so where the upgrade that applies config's
# 0044 (IDENTITY_NAMED) leaves no conductor to raise, each member with no
# lease. Each one's old writer stops before the new one starts (the chart's
# memberStrategy: a seat holder with no lease never surges, held by
# tools/chart_no_surge.py), so nothing serves them until the conductor
# raises: a stated cost. The street store's surged once, and its published
# pod went on writing beside the new one that waited; a surge with no lease
# also had the two pods take the seat from each other at every roll (CI run
# 51298530781), so it is held as the book is, by its Deployment's strategy
# (left_by_a_stalled_rollout).
WAITING = ("street", "bor", "lake")
# The stores whose migration table carries no prefix, each with its table:
# the street store's (crates/street/src/migrations.rs). The one place that
# names it, for SCHEMAS_SQL and migrations_sql both.
UNPREFIXED = {"street": "schema_migration"}
assert len(UNPREFIXED) == 1, "SCHEMAS_SQL reads one table with no prefix"
(_STORE, _TABLE), = UNPREFIXED.items()
# The instrument store keeps no migration table, but its version, one row
# (crates/instrument/src/postgres/schema_version.rs).
INSTRUMENT_VERSION = "instrument_schema_version"
# Each store's schema version, `store|version` a line: the newest row of
# every <store>_schema_migration table in the database's public schema,
# of `schema_migration`, the street store's, which carries no prefix, and
# of INSTRUMENT_VERSION.
SCHEMAS_SQL = (
    f"select case when c.relname = '{_TABLE}' then '{_STORE}' "
    f"when c.relname = '{INSTRUMENT_VERSION}' then 'instrument' "
    "else replace(c.relname, '_schema_migration', '') end || '|' || (xpath('/row/v/text()', query_to_xml(format("
    "'select coalesce(max(version), 0) as v from public.%I', c.relname), false, true, '')))[1]::text "
    "from pg_class c where c.relnamespace = 'public'::regnamespace and c.relkind = 'r' "
    f"and (c.relname like '%\\_schema\\_migration' or c.relname = '{_TABLE}' "
    f"or c.relname = '{INSTRUMENT_VERSION}') order by 1"
)


# A rollback across the bus's grammar change: v31 asks and serves a request
# on its topic's four tokens, v32 on six (the sender and the routed segment
# after them; M5 3.1), and neither is granted the other's (M5 7.5). So the
# rolled-back release's members and the upgraded copies a stalled rollout
# keeps do not hear each other, and a rolled-back member that subscribed
# while its broker server was still the upgraded release's was refused, and
# is subscribed again only on its next connection, at a server rolled back
# (crates/bus/src/nats/refused.rs): a race for each pod. Until v33
# item 3 the rollback arms assert, across this change and no other, that
# the rollback applies and nothing is lost, hold each pod that is not ready
# to one of two reasons by what it said, restart nothing, assert nothing
# served while rolled back, and assert the second upgrade whole (Q80, by
# consensus; decisions log 2026-12-18, the CTO's option 6).
# INTERIM(v33): across the bus's grammar change (four-token request subjects to six) the rollback arms hold each pod that is not ready to a schema ahead of it or to the upgraded broker having refused its subscriptions, by its log, restart nothing and assert nothing served while rolled back, until v33 item 3 has `meridian rollback-deployment` name or restart a member the broker refused
# What a member says, once for each, as the broker refuses a subscription
# of its (crates/bus/src/nats/refused.rs): it serves once a connection it
# makes after is at a server that holds them.
BROKER_REFUSED = "the broker refused a subscription"

def refused_on_its_connection(lines):
    """Whether a pod's log says BROKER_REFUSED on the connection it has now. One refused once, disconnected, connected
    again and then not ready for another cause is not held to the refusal."""
    return any(BROKER_REFUSED in line for line in on_its_connection(lines))


# How many lines of a kept copy's present connection are kept (rollback_read):
# a refused copy says its refusal within a second of each connection.
KEPT_LINES = 200
# The second reason, as the arms say it.
REFUSED_BY_THE_UPGRADED_BROKER = "refused by the upgraded broker before its server was rolled back"


def request_topics(contract):
    """Each topic the contract's topics.json (as read) gives the subject
    form `request`."""
    return sorted({row["topic"] for row in contract.get("rows", []) if row.get("subject_form") == "request"})


def granted_whole(permissions, topics):
    """Those of `topics` a broker's permissions (its configuration's text)
    name as a whole subject, nothing after the topic: the four-token
    grammar's grants. Not those of the login the stores shared until each had
    its own: a broker that has both keeps it for the release before."""
    if "{ user: bor," in permissions:
        permissions = "\n".join(line for line in permissions.splitlines() if "{ user: runtime," not in line)
    return [topic for topic in topics if f'"{topic}"' in permissions]


CHECKOUT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def rolls_back_across_the_grammar(published):
    """Whether a rollback from this checkout onto a release whose broker
    runs with `published` (a server's configuration, as it wrote it at its
    start) crosses the bus's grammar change, and what was read, counts
    alone: this checkout's request topics (deploy/contract/topics.json)
    against the published broker's permissions and this checkout's own
    (deploy/nats/permissions.conf, what its broker generates)."""
    with open(os.path.join(CHECKOUT, "deploy", "contract", "topics.json"), encoding="utf-8") as contract:
        topics = request_topics(json.load(contract))
    with open(os.path.join(CHECKOUT, "deploy", "nats", "permissions.conf"), encoding="utf-8") as generated:
        ours = generated.read()
    return crosses_the_grammar(published, ours, topics), (
        f"of {len(topics)} request topics the published broker grants {len(granted_whole(published, topics))} on "
        f"four tokens, this checkout's {len(granted_whole(ours, topics))}")


def crosses_the_grammar(published, ours, topics):
    """Whether a rollback from a release whose broker's permissions are
    `ours` onto one whose are `published` crosses the bus's grammar change:
    the published one grants a request topic whole and ours grants none so.
    Never where the published broker's were not read."""
    return bool(granted_whole(published, topics)) and not granted_whole(ours, topics)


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
    Deployments as the API answers them. Where one of them is not among
    those, the run stops and says so: it would pass for serving."""
    ruled = RULED_AHEAD if ruled is None else ruled
    workloads = {ruled[store] for store in moved if store in ruled}
    unread = workloads - {d["metadata"].get("labels", {}).get("meridian.dev/component") for d in deployments}
    if unread:
        raise SystemExit(f"not told whether a rollback leaves a copy of {', '.join(sorted(unread))} serving: "
                         f"no Deployment of it was read")
    return sorted(d["metadata"].get("labels", {}).get("meridian.dev/component") for d in deployments
                  if d["metadata"].get("labels", {}).get("meridian.dev/component") in workloads
                  and not left_by_a_stalled_rollout(d)[0])


def upgraded_pods(workload, pods, ours):
    """The pods of `workload` on this checkout's image (`ours`), not going."""
    return [p for p in pods if p["metadata"].get("labels", {}).get("meridian.dev/component") == workload
            and not p["metadata"].get("deletionTimestamp")
            and ours in [c.get("image") for c in p.get("spec", {}).get("containers", [])]]


def not_waiting(workload, pods, ours, said):
    """Why the upgraded pods of `workload` are not waiting, unready, for the
    conductor's raise and saying so (WAITS_FOR_THE_RAISE); nothing where each
    is. `pods` as the API answers them, `said` what each said, by name."""
    upgraded = upgraded_pods(workload, pods, ours)
    left = [] if upgraded else [f"{workload}: no pod of it on the upgraded release"]
    for pod in upgraded:
        name = pod["metadata"]["name"]
        if pod_ready(pod):
            left.append(f"{name}: ready; not ready wanted")
        if WAITS_FOR_THE_RAISE not in said.get(name, ""):
            left.append(f"{name}: not saying \"{WAITS_FOR_THE_RAISE}\"")
    return left


def waits_said(namespace, name, run=subprocess.run):
    """The last line in which the pod `name` says it waits for the raise."""
    lines = run(["kubectl", "--namespace", namespace, "logs", name, "--all-containers", "--tail=-1"],
                capture_output=True, text=True, errors="replace").stdout.splitlines()
    return next((line for line in reversed(lines) if WAITS_FOR_THE_RAISE in line), "")


def waiting_read(namespace, release, ours, run=subprocess.run):
    """Each of WAITING's workloads on the upgraded release as its cluster
    holds it now: `({workload: why it is not waiting for the raise}, {pod:
    its last line saying it is})` (not_waiting). RuntimeError where the
    cluster does not answer; `run` is how kubectl is run."""
    def asked(*args):
        return run(["kubectl", "--namespace", namespace, *args], capture_output=True, text=True, errors="replace")
    listed = asked("get", "pods", "-l", f"app.kubernetes.io/instance={release}", "-o", "json")
    if listed.returncode != 0:
        raise RuntimeError(f"kubectl get pods: {listed.stderr.strip()[-200:]}")
    pods, said = json.loads(listed.stdout)["items"], {}
    for pod in (p for workload in WAITING for p in upgraded_pods(workload, pods, ours)):
        said[pod["metadata"]["name"]] = waits_said(namespace, pod["metadata"]["name"], run)
    return {workload: not_waiting(workload, pods, ours, said) for workload in WAITING}, said


def stamp_s(at):
    """A time as the API says it (`2026-12-22T03:44:40Z`), in seconds."""
    return calendar.timegm(time.strptime(at, "%Y-%m-%dT%H:%M:%SZ"))


# The street store's head, its newest takeover and its commits, one line:
# the head's token; the takeover's, its member and how many records of it
# its log holds; the last sequence committed below the head's epoch; and the
# first at it, 0 where there is none.
STREET_TAKE_SQL = (
    "select h.generation || '|' || h.epoch || '|' || t.generation || '|' || t.epoch || '|' || t.member || '|' || "
    "(select count(*) from street_change c where c.partition = 'control' and c.kind = 'meridian.v1.WriterTookOver' "
    "and c.epoch = t.epoch and c.committed_at_ns = t.at_ns) || '|' || "
    "(select coalesce(max(sequence), 0) from street_change c where c.partition = h.partition and c.epoch < h.epoch) "
    "|| '|' || "
    "(select coalesce(min(sequence), 0) from street_change c where c.partition = h.partition and c.epoch >= h.epoch) "
    "from partition_head h, (select * from street_writer_took_over order by generation desc, epoch desc limit 1) t "
    "where h.partition = 'street'")


def street_below_sql(epoch):
    """The last sequence the street store holds committed below `epoch`."""
    return f"select coalesce(max(sequence), 0) from street_change where partition = 'street' and epoch < {epoch}"


def street_since_sql(epoch, after):
    """`read`, always, and then each sequence past `after` the street store
    holds committed below `epoch`, and whether it is stamped before the take
    of that epoch began.
    A take is stamped as it begins and raises the epoch after, so one
    stamped between the two may be the older pod's own to make; no row says
    which. Read where nothing writes a statement to the store, so none is
    made there at all."""
    return ("select l.line from (select 0 as sequence, 'read' as line union all "
            "select c.sequence, c.sequence || '|' || case when c.committed_at_ns < (select max(t.at_ns) "
            f"from street_writer_took_over t where t.epoch = {epoch}) then 'before' else 'after' end from street_change c "
            f"where c.partition = 'street' and c.epoch < {epoch} and c.sequence > {after}) l order by l.sequence")


def stale_commits(said):
    """`street_since_sql`'s answer, `said`: `(left, own)`, `left` the
    sequences stamped once the take began -- none but one made before its
    raise is the older pod's -- and `own` those stamped before it, the older
    pod's to make. `left` is "not read" where the answer does not begin as
    every one does: a read that failed says nothing, and never that there is
    none (the second review of 2026-12-22, 4)."""
    first, *lines = said.splitlines() or [""]
    if first != "read":
        return ["not read"], []
    return ([int(line.split("|")[0]) for line in lines if line.endswith("|after")],
            [int(line.split("|")[0]) for line in lines if line.endswith("|before")])


# The street store's head: its token, and its last commit's sequence.
STREET_HEAD_SQL = ("select h.generation || '|' || h.epoch || '|' || (select coalesce(max(sequence), 0) from street_change c "
                   "where c.partition = h.partition) from partition_head h where h.partition = 'street'")


def street_take(line):
    """STREET_TAKE_SQL's answer; None where it is not one."""
    parts = (line or "").split("|")
    if len(parts) != 8:
        return None
    return {"head": (int(parts[0]), int(parts[1])), "took": (int(parts[2]), int(parts[3])), "member": parts[4],
            "recorded": int(parts[5]), "last_below": int(parts[6]), "first_at": int(parts[7])}


def not_taken_over(wrote, now, upgraded):
    """Why the street store is not taken over from the published pod that
    wrote at the token `wrote`, by one of `upgraded` (its pods on the
    upgraded release, by name), from what it says `now` (street_take);
    nothing where its newest takeover is above that token, theirs, recorded
    in its log (WriterTookOver) and its head's, and no commit under an
    earlier token follows the first under it."""
    if not now:
        return ["its head and takeovers not read"]
    left = []
    if not wrote or now["took"] <= wrote:
        left.append(f"its newest takeover is at {now['took']}, not above {wrote or 'a token not read'}, the published "
                    f"pod's")
    if now["head"] != now["took"]:
        left.append(f"its head is at {now['head']}, its newest takeover at {now['took']}")
    if now["member"] not in upgraded:
        left.append(f"its newest takeover is {now['member'] or 'no member'}'s, not {' or '.join(upgraded) or 'any pod'}'s")
    if not now["recorded"]:
        left.append("its log holds no WriterTookOver of its newest takeover")
    if now["first_at"] and now["last_below"] > now["first_at"]:
        left.append(f"a commit at sequence {now['last_below']} under an earlier token follows {now['first_at']}, the "
                    f"first under it")
    return left


def refused_as_ruled(moved, deployments, statefulsets, pods, ours, said, ruled=None, across=False,
                     unraised=(), leased=()):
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
    - or, for a workload in `unraised` alone (those whose upgraded pods were
      shown waiting for the conductor's raise before the rollback,
      not_waiting), the copies kept are those same waiting ones: with no
      conductor to raise they are as they were, none ready, none restarted,
      each saying WAITS_FOR_THE_RAISE. One ready is a fault: nothing raised;
    - a workload that waits on a moved store's component (WAITS_ON) that
      has no copy left serving: up but not ready, every pod Running and
      never restarted, none saying SCHEMA_AHEAD -- its own schema did not
      move, and it did not refuse.

    With nothing moved it is `unfinished`.

    `across` the bus's grammar change (BROKER_REFUSED's note), every other
    Deployment is rolled out or held to why it is not, pod by pod: each of
    its pods that is not ready is the rolled-back release's, Running, and
    said BROKER_REFUSED in this run of its container. One that waits on a
    component (WAITS_ON) no rolled-back copy of which is ready is held as a
    waiting one is: Running, never restarted, not saying SCHEMA_AHEAD. A
    pod not ready for any other reason, or on the upgraded release, is
    named; so is a Deployment still rolling with no pod to say why. The
    moved stores' workloads and the StatefulSets are held as before.

    One pod of the upgraded release may be not ready beside them, one a
    Deployment: the writer its rollout kept, refused by the rolled-back
    broker on two connections, or at a login of its own, and stepped down
    (M2 4.1.2; the decisions log, 2026-12-23, "third round") -- Running,
    restarted exactly once, ended with STEPPED_DOWN and saying its cause
    before it did (REFUSED_BY_THE_BROKER, or REFUSED_AT_THE_LOGIN). It is a standby its server refuses until its Deployment removes
    it.

    `across`, a moved store whose component is in `leased` (those that
    hold a Lease) serves nothing (moved.py; the decisions log, 2026-12-25):
    its kept copies, its readers' and the kept copy of a workload that
    waits on it are held to the broker's refusal, each by its own words
    (`moved.kept_as_ruled`, `moved.refused_not_waiting`). Not `across`, and
    for a store that did not move, nothing here changes."""
    ruled = RULED_AHEAD if ruled is None else ruled
    if not_ruled(moved, ruled):
        raise ValueError(f"a rollback across a migration of {', '.join(not_ruled(moved, ruled))} is not ruled")
    excused = {ruled[store] for store in moved}
    silent = excused & set(leased) if across else set()

    def now_said(who, workload):
        lines = said.get(who, "").rpartition(ruled_moved.AGAIN)[2].splitlines()
        return said_of_a_login(lines, workload) if by_its_own_login(workload) else on_its_connection(lines)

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

    def held_to_a_reason(own, waits):
        # A kept copy that waits on a store serving nothing is held to its
        # own words, ready or not (moved.py).
        kept = [p for p in live(component(own)) if on_ours(p) and set(waits) & silent]
        faults, stepped = [why for p in kept for why in ruled_moved.refused_not_waiting(
            p["metadata"]["name"], p.get("status", {}).get("phase"), *ended(p)[::-1], now_said(p["metadata"]["name"], component(own)))], []
        cause = REFUSED_AT_THE_LOGIN if by_its_own_login(component(own)) else REFUSED_BY_THE_BROKER
        still = unfinished([own], [])
        unready = [p for p in live(component(own)) if not pod_ready(p) and p not in kept]
        if not still or not unready:
            return faults if kept else still
        for pod in unready:
            who, (exits, restarts) = pod["metadata"]["name"], ended(pod)
            if (on_ours(pod) and not waits and not stepped and pod.get("status", {}).get("phase") == "Running"
                    and restarts == 1 and set(exits) == {STEPPED_DOWN} and cause in said.get(who, "")):
                stepped.append(who)
            elif on_ours(pod) or pod.get("status", {}).get("phase") != "Running":
                faults.append(f"{who}: not ready, {pod.get('status', {}).get('phase')}, on the "
                              f"{'upgraded' if on_ours(pod) else 'rolled-back'} release, restarted {restarts} "
                              f"times, ended with {exits or 'no exit'}; only a Running pod of the rolled-back "
                              f"release is held to a reason, and one kept writer that stepped down")
            elif waits and (restarts or exits or SCHEMA_AHEAD in said.get(who, "")):
                faults.append(f"{who}: restarted {restarts} times, ended with {exits or 'no exit'}; up, not ready "
                              f"and never restarted wanted while no rolled-back copy of the {', '.join(waits)} "
                              f"is ready")
            elif not waits and not refused_on_its_connection(said.get(who, "").splitlines()):
                faults.append(f"{who}: not ready, and it has not said \"{BROKER_REFUSED}\" on the connection it "
                              f"has now: neither a schema "
                              f"ahead of it nor {REFUSED_BY_THE_UPGRADED_BROKER}")
        return faults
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
        if kept and workload in unraised:
            left += not_waiting(workload, pods, ours, said)
            left += [f"{p['metadata']['name']}: restarted {ended(p)[1]} times while it waits; never wanted"
                     for p in kept if ended(p)[1]]
            if status.get("readyReplicas", 0):
                left.append(f"{name}: {status['readyReplicas']} ready; none wanted while it waits for the raise")
        elif workload.removesuffix(READER) in silent:
            left += ruled_moved.kept_as_ruled(name, workload, [
                (p["metadata"]["name"], pod_ready(p), p.get("status", {}).get("phase"), ended(p)[1], ended(p)[0],
                 said.get(p["metadata"]["name"], "").rpartition(ruled_moved.AGAIN)[0], now_said(p["metadata"]["name"], workload))
                for p in kept], leased=workload in silent)
        elif status.get("readyReplicas", 0) != kept_wanted or not all(pod_ready(p) for p in kept):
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
    if across:
        waiting = {waits for workload, each in WAITS_ON.items() for waits in each
                   if not any(pod_ready(p) and not on_ours(p) for p in live(workload))} - excused
    others = [d for d in deployments if component(d) not in excused | readers | waiting]
    left[:0] = (unfinished([], statefulsets) + [why for own in others for why in held_to_a_reason(own, ())]
                if across else unfinished(others, statefulsets))
    for workload in sorted(waiting):
        own = [d for d in deployments if component(d) == workload]
        if len(own) != 1:
            left.append(f"{workload}: {len(own)} Deployments of it, one wanted")
            continue
        if across:
            left += held_to_a_reason(own[0], sorted(w for w, each in WAITS_ON.items() if workload in each))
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
# database timeline (moved.py; crates/changes/src/timeline.rs).
ON_A_NEW_TIMELINE = ruled_moved.ON_A_NEW_TIMELINE


def lease_kept(before, now, raised):
    """Why a store's lease, across a rollback its workload keeps a copy
    serving through, was not kept; nothing when it was. `before` and `now`
    are who held it and the epoch the store answered at, read before the
    rollback and after; `raised` is every takeover the store recorded above
    `before`'s epoch up to `now`'s, `{epoch: "member|why|at_ns"}`.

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
        member, why = ((raised[each] or "").split("|") + [""])[:2]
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


def rollback_read(namespace, release, moved, ours, excused=(), unraised=(), run=subprocess.run, across=False,
                  leased=()):
    """A rolled-back release as its cluster holds it now: what of it has not
    rolled out (`unfinished`), why it is not refused as ruled across the
    migrations of `moved` (`refused_as_ruled`), and what each pod of a moved
    store's workload, its readers' too, on the rolled-back release said, by pod, before it last
    ended and since. The StatefulSets named in `excused` are not read
    (`excusing`): the names given, never the moved stores' workloads (until
    2026-12-12 these replaced them, and the ha arm's broker set was waited
    for across NATS's one-way step). `unraised` is refused_as_ruled's, and
    each upgraded pod of a workload in it is read for its last line saying it
    waits for the raise.
    RuntimeError where the cluster does not answer; `run` is how kubectl is
    run.

    `across` the bus's grammar change, every other pod of the rolled-back
    release that is not ready is read too: what this run of its container
    said, whole, kept as its lines saying SCHEMA_AHEAD, or BROKER_REFUSED
    after its last DISCONNECTED (the first three), and its last forty."""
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
    silent = {w + suffix for w in workloads & set(leased) for suffix in ("", READER)} if across else set()
    refused = {waits for w in silent for waits in WAITS_ON.get(w, ())}
    workloads |= {workload + READER for workload in workloads}
    said = {}

    def logs(name, *which):
        return run(["kubectl", "--namespace", namespace, "logs", name, "--all-containers", *which],
                   capture_output=True, text=True, errors="replace").stdout
    for pod in items["pods"]:
        workload = pod["metadata"].get("labels", {}).get("meridian.dev/component")
        if (workload in silent | refused and not pod["metadata"].get("deletionTimestamp")
                and ours in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]):
            # A kept copy the rolled-back broker refuses: what it said before
            # it last ended, and this run of it from its last connection on
            # (of a login of its own, from its loss: `of_a_login`).
            name, lines = pod["metadata"]["name"], logs(pod["metadata"]["name"]).splitlines()
            since = max((at for at, line in enumerate(lines) if DISCONNECTED in line), default=-1)
            now = of_a_login(lines, workload) if by_its_own_login(workload) else lines[max(since, 0):]
            said[name] = "\n".join([logs(name, "--previous", "--tail=40"), ruled_moved.AGAIN, *now[:KEPT_LINES]])
        elif (workload in workloads and ours not in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]
                or workload in waiting):
            name = pod["metadata"]["name"]
            said[name] = "".join(run(
                ["kubectl", "--namespace", namespace, "logs", name, "--all-containers", "--tail=40", *which],
                capture_output=True, text=True, errors="replace").stdout for which in (["--previous"], []))
        elif across and workload and not pod_ready(pod) and not pod["metadata"].get("deletionTimestamp") \
                and ours not in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]:
            lines = run(["kubectl", "--namespace", namespace, "logs", pod["metadata"]["name"], "--all-containers"],
                        capture_output=True, text=True, errors="replace").stdout.splitlines()
            since = max((at for at, line in enumerate(lines) if DISCONNECTED in line), default=-1)
            named = [line for at, line in enumerate(lines[:-40])
                     if SCHEMA_AHEAD in line or BROKER_REFUSED in line and at > since][:3]
            said[pod["metadata"]["name"]] = "\n".join(named + lines[-40:])
        elif across and workload and not pod_ready(pod) and not pod["metadata"].get("deletionTimestamp"):
            # An upgraded pod not ready: what it said before it last ended.
            said[pod["metadata"]["name"]] = run(
                ["kubectl", "--namespace", namespace, "logs", pod["metadata"]["name"], "--all-containers",
                 "--previous", "--tail=40"], capture_output=True, text=True, errors="replace").stdout
    for pod in (p for workload in unraised for p in upgraded_pods(workload, items["pods"], ours)):
        said[pod["metadata"]["name"]] = waits_said(namespace, pod["metadata"]["name"], run)
    statefulsets = excusing(items["statefulsets"], excused)
    return (unfinished(items["deployments"], statefulsets),
            refused_as_ruled(moved, items["deployments"], statefulsets, items["pods"], ours, said, across=across,
                             unraised=unraised, leased=leased),
            said)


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
#
# One repeat is ruled (the decisions log, 2026-12-21: "P1's floor read is
# the record's own compare", condition 3, and "PR 253's first red round", 2,
# which supersedes floor 2 with one entry for that start only): an identity
# is answered where the floor lists it and the record names it, and config's
# 0044 gave the record the column that names it. So the upgrade that applies
# 0044 finds an identity the floor lists and the record does not name, and
# its first leased start raises for it once more (ruled_repeat). That raise
# missing is a fault where the database's identity did not move between the
# reads before the upgrade and after; where it moved, the new identity's
# raise stands in its place (ruled 2026-12-21, on condition 3's "otherwise
# it raises").
FLOOR_TEMPLATE = os.path.join("templates", "generation-floor.yaml")
FLOOR_HELD = {"floor": "1", "deployment": "DEP-e2e-floor"}
FIRST_IDENTITY, NEW_TIMELINE = "control-first-identity", "control-timeline"
IDENTITY_NAMED = 44  # config's migration that has the record name the identity answered (0044)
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


def ruled_repeat(raises, listed):
    """Which of `raises` is the one ruled repeat for an identity answered,
    its index, None where none is: the first raise after those `listed`
    before the upgrade that applied config's 0044, for the last identity
    they list, a control timeline's, one generation above it."""
    at = len(listed)
    if not listed or len(raises) <= at or raises[:at] != listed:
        return None
    last, again = listed[-1], raises[at]
    ruled = (again.get("cause") == NEW_TIMELINE and isinstance(last.get("generation"), int)
             and again.get("generation") == last["generation"] + 1
             and again.get("database_identity") == last.get("database_identity"))
    return at if ruled else None


def floor_first_raised(data, seen, listed=(), due=False):
    """Why the floor a leased start wrote is not as ruled (condition 2c):
    floor 2 with one entry, the first identity's raise from 1, where the
    config database stayed at one identity across the reads `seen`, oldest
    first, from before the upgrade to now. Where it was seen to move, each
    entry after the first is a control timeline's, for an identity it was
    at (identities_spanned), none twice, each generation above the one
    before; the floor is the last entry's generation. Nothing when it is.

    `listed`: the raises the floor listed before the upgrade, given only
    where that upgrade applied config's 0044. One raise may then repeat the
    last identity they list (ruled_repeat): floor 3 with two entries where
    the database stayed at one identity. `due`: what tells whether it must
    was all read, so where the database stayed at one identity the repeat
    missing is a fault."""
    raises = floor_raises(data)
    if not raises:
        return [f"no raise listed: a member with a lease raises for the first identity before its first take "
                f"(held {data})"]
    at = identities_spanned(seen)
    if not at:
        return ["the config database's identity was not read: the floor's raises are held against it"]
    left, repeat = [], ruled_repeat(raises, list(listed))
    first = raises[0]
    if (first.get("cause"), first.get("generation")) != (FIRST_IDENTITY, 2):
        left.append(f"the first raise listed is {first}, not the first identity's to generation 2")
    if due and listed and repeat is None and len(at) == 1:
        left.append(f"no raise repeats the last the floor listed before the upgrade ({listed[-1]}): the upgrade applied "
                    f"config's 0044, so the record named no identity answered, and the config database stayed at {at[0]}")
    wanted = ("2", 1) if repeat is None else ("3", 2)
    if len(at) == 1 and (str(data.get("floor")), len(raises)) != wanted:
        left.append(f"floor {data.get('floor')} with {len(raises)} entries, and the config database stayed at "
                    f"{at[0]}: floor {'2 with one entry' if repeat is None else '3 with two entries'} wanted")
    answered, last = [], 0
    for index, raise_ in enumerate(raises):
        identity, generation = raise_.get("database_identity"), raise_.get("generation")
        if index and raise_.get("cause") != NEW_TIMELINE:
            left.append(f"a later raise listed with cause {raise_.get('cause')!r}, {NEW_TIMELINE!r} wanted: {raise_}")
        if not isinstance(generation, int) or generation <= last:
            left.append(f"a raise listed at generation {generation!r}, not above {last}, the one before: {raise_}")
        if identity not in at:
            left.append(f"a raise listed for {identity!r}, an identity the config database was not seen at "
                        f"({', '.join(at)}): {raise_}")
        if identity in answered and index != repeat:
            left.append(f"raised twice for one identity: {raise_}")
        answered.append(identity)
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
    held it, the config database's identity (IDENTITY_SQL's answer) as read
    before that and at each look since, and, where the arm upgrades, the
    raises listed and the stores' schemas before it."""

    def __init__(self):
        self.held, self.before, self.since = None, [], []
        self.listed, self.schemas, self.floor_unread, self.unread = [], None, "", []
        # The floor before the upgrade, and why it could not be held to it.
        self.before_it, self.unheld = None, ""

    def saw(self, identity):
        """An identity read between two looks at the floor: before the
        upgrade, most of all."""
        if identity:
            (self.before if self.held is None else self.since).append(identity)

    def found(self, said, schemas):
        """The floor as the API answers it before an upgrade (`said`), and
        each store's schema version then (schemas_read). A floor that did
        not read lists nothing, so no repeat is ruled over it."""
        self.before_it, _, self.floor_unread = floor_data(said)
        self.listed, self.schemas = floor_raises(self.before_it or {}) or [], schemas

    def carried_on(self):
        """Why the floor as held after the upgrade does not carry on from the
        one before it: every raise listed then listed still, first, and the
        floor never lower, whether or not it says a member with a lease
        raised (the review of 2026-12-22, E: `raises` gone read as none
        ever raised, and passed). Nothing where the arm read none before
        it; what is held to nothing is said in `unheld`: a floor that did not
        read or is no number, and raises that did not or were as many as it
        keeps, whose oldest the next drops."""
        self.unheld = self.floor_unread
        if self.before_it is None:
            return []
        unheld = []
        if floor_raises(self.before_it) is None:
            unheld.append(f"the raises it listed before the upgrade do not read ({self.before_it.get('raises')!r})")
        if len(self.listed) >= FLOOR_KEPT:
            unheld.append(f"it listed {len(self.listed)} raises before the upgrade, the most it keeps")
        was, floor = (str((data or {}).get("floor", "")) for data in (self.before_it, self.held))
        if not was.isdigit():
            unheld.append(f"the floor before the upgrade is {was or 'none'}, no number")
        self.unheld = "; ".join(unheld)
        raises = floor_raises(self.held or {})
        if raises is None:
            return [f"the generation floor's raises do not read ({self.held.get('raises')!r})"]
        left = []
        if len(self.listed) < FLOOR_KEPT and raises[:len(self.listed)] != self.listed:
            left.append(f"a raise the floor listed before the upgrade is gone: {self.listed} before it, "
                        f"{raises[:len(self.listed)]} now")
        if was.isdigit() and not (floor.isdigit() and int(floor) >= int(was)):
            left.append(f"the generation floor is {floor or 'none'} after the upgrade, {was} before it")
        return left

    def repeat_asked(self, identity, now):
        """Whether the upgrade's first leased start may repeat the last raise
        listed before it, and whether it must (`(named, due)`), `now`
        config's schema version after it; `unread` names what was not read
        where that leaves the second untold."""
        was = (self.schemas or {}).get("config")
        named = was is not None and now is not None and was < IDENTITY_NAMED <= now
        self.unread = [what for what, missing in (
            ("config's schema before the upgrade", was is None), ("config's schema after the upgrade", now is None),
            (f"the floor before the upgrade ({self.floor_unread})", self.floor_unread),
            ("the config database's identity before the upgrade", not self.before),
            ("the config database's identity now", not identity)) if missing]
        if (self.schemas is None or was is not None and was >= IDENTITY_NAMED or now is not None
                and now < IDENTITY_NAMED or not self.floor_unread and not self.listed):
            self.unread = []  # no upgrade held here, or none that asks a repeat
        return named, named and not self.unread

    def faults(self, said, release, identity, written=False, leased=False, schemas=None):
        """Why the floor, as the API answers it now (`said`) with the config
        database at `identity`, does not stand (floor_stands). `written`: it
        is held from now, and, where members with a lease started on this
        chart (`leased`), is the first leased start's (floor_first_raised).
        `leased` at any look: the floor lists `identity`. An identity not
        read ("") is a fault. `schemas`: each store's schema version now,
        read with `written` after an upgrade; where config's went past 0044
        since `found`, that start's one repeat is ruled, and asked where the
        identity did not move (ruled_repeat, repeat_asked); a version not
        read rules none, and what was not read is in `unread`."""
        left = []
        if written:
            self.held, self.since = floor_data(said)[0], []
            left += self.carried_on()
        if identity:
            self.since.append(identity)
        if written and leased:
            named, due = self.repeat_asked(identity, (schemas or {}).get("config"))
            left += floor_first_raised(self.held or {}, (self.before + self.since) if identity else [],
                                       self.listed if named else [], due)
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


# What the chart tells a container the floor's ConfigMap by, and the
# components it tells in the ha profile, every one with a lease; with none,
# the conductor alone (tools/check_kubernetes_rights.py holds the render to it).
FLOOR_TOLD = "MERIDIAN_GENERATION_FLOOR_CONFIG_MAP"
FLOOR_READERS = ("bor", "conductor", "instrument", "lake", "street")


def floor_grant(namespace, full, release, due, adopted, run=subprocess.run, helm="helm"):
    """The right to the generation floor, kept with it: `(why it is not
    held, "component as account" of each pod asked for)`. The floor's Role
    and RoleBinding stand, `release`'s by Helm's annotation; and the API
    server says each account a pod told the floor runs under may get and
    update it (`kubectl auth can-i`: over every binding, so one naming the
    wrong account is not a pass), and that account is there: `can-i` answers
    of a name, whether or not an account has it. Each component of `due` has such a pod, so
    nothing found is no pass either. Where the release renders the floor
    (`adopted`; not after a rollback to a chart from before it), its manifest
    lists all three, and the Role's rules are the manifest's."""
    name, left = f"{full}-generation-floor", []

    def asked(*args, **given):
        return run(["kubectl", "--namespace", namespace, *args], capture_output=True, text=True, errors="replace", **given)

    def read(*args, **given):
        done = asked(*args, "-o", "json", **given)
        try:
            return json.loads(done.stdout) if done.returncode == 0 else None
        except ValueError:
            return None
    live = {kind: read("get", kind, name) for kind in ("role", "rolebinding")}
    for kind, item in live.items():
        owner = ((item or {}).get("metadata", {}).get("annotations") or {}).get("meta.helm.sh/release-name")
        if item is None:
            left.append(f"no {kind} {name} is read")
        elif owner != release:
            left.append(f"the {kind} {name} is {owner or 'no'} release's, {release}'s wanted")
    pods = read("get", "pods", "-l", f"app.kubernetes.io/instance={release}")
    if pods is None:
        left.append("the release's pods are not read")
    told = sorted({(p["metadata"].get("labels", {}).get("meridian.dev/component", "?"),
                    p["spec"].get("serviceAccountName") or "default")
                   for p in (pods or {}).get("items", []) if not p["metadata"].get("deletionTimestamp")
                   and any(e.get("name") == FLOOR_TOLD for c in p["spec"].get("containers", []) for e in c.get("env") or [])})
    left += [f"no pod of {component} is told the floor" for component in due if component not in {c for c, _ in told}]
    for account in sorted({account for _, account in told}):
        if read("get", "serviceaccount", account) is None:
            left.append(f"no serviceaccount {account} is read")
        for verb in ("get", "update"):
            may = asked("auth", "can-i", verb, f"configmaps/{name}", f"--as=system:serviceaccount:{namespace}:{account}")
            if may.stdout.strip() != "yes":
                left.append(f"{account} may not {verb} the floor: {(may.stdout + may.stderr).strip()[-160:] or 'nothing said'}")
    if adopted:
        done = run([helm, "get", "manifest", release, "--namespace", namespace],
                   capture_output=True, text=True, errors="replace")
        ours = {kind.group(1): doc for doc in re.split(r"^---\s*$", done.stdout, flags=re.M)
                if re.search(rf"^  name: \"?{re.escape(name)}\"?$", doc, re.M)
                and (kind := re.search(r"^kind: (\S+)$", doc, re.M))}
        left += [f"the release's manifest lists no {kind} {name}: not adopted"
                 + (f" ({done.stderr.strip()[-160:]})" if done.returncode != 0 else "")
                 for kind in ("ConfigMap", "Role", "RoleBinding") if kind not in ours]
        if "Role" in ours and live["role"]:
            wanted = read("create", "--dry-run=client", "-f", "-", input=ours["Role"])
            if wanted is None or live["role"].get("rules") != wanted.get("rules"):
                left.append(f"the role {name}'s rules are not the manifest's: {live['role'].get('rules')}, "
                            f"{(wanted or {}).get('rules')} wanted")
    return left, [f"{component} as {account}" for component, account in told]


def container_stops(pod):
    """What each container of `pod` waits for, and how it or the one before
    it ended, by the pod's status. An init container that ended well is not
    said: every pod past it has one."""
    said = []
    status = pod.get("status", {})
    for init, container in [(True, c) for c in status.get("initContainerStatuses") or []] + [
            (False, c) for c in status.get("containerStatuses") or []]:
        state, last = container.get("state") or {}, container.get("lastState") or {}
        if waiting := state.get("waiting"):
            why = f" ({waiting['message'].strip()[:200]})" if waiting.get("message") else ""
            said.append(f"{container['name']} waits: {waiting.get('reason', 'no reason said')}{why}")
        for words, ended in (("ended", state.get("terminated")), ("ended before", last.get("terminated"))):
            if ended and not (init and ended.get("exitCode") == 0):
                said.append(f"{container['name']} {words}: {ended.get('reason', 'no reason said')}, "
                            f"exit code {ended.get('exitCode')}")
    return said


def not_ready_said(namespace, release, run=subprocess.run):
    """Each pod of `release` that is not ready, for a wait that ended
    unsettled: the clause a wait stops at names one, and the cause may be in
    another. A line for what each of its containers waits for or ended with
    (`container_stops`), one for each container's last (`kubectl logs`), and
    what kubectl says where it could not read them all: it prints the ones
    it read first. A Job's finished pod is not one."""
    def asked(*args):
        return run(["kubectl", "--namespace", namespace, *args], capture_output=True, text=True, errors="replace")
    listed = asked("get", "pods", "-l", f"app.kubernetes.io/instance={release}", "-o", "json")
    if listed.returncode != 0:
        return [f"the release's pods not read: {listed.stderr.strip()[-200:]}"]
    said = []
    for pod in json.loads(listed.stdout)["items"]:
        phase = pod.get("status", {}).get("phase")
        if phase == "Succeeded" or pod_ready(pod):
            continue
        name = pod["metadata"]["name"]
        done = asked("logs", name, "--all-containers", "--prefix", "--tail=1")
        lines = [line for line in re.sub(r"\x1b\[[0-9;]*m", "", done.stdout).splitlines() if line.strip()]
        unread = done.stderr.strip()[-200:]
        if not lines:
            lines = [f"nothing read of it: {unread}"]
        elif done.returncode != 0:
            lines.append(f"its logs not all read: {unread}")
        said += [f"{name} ({phase}{', going' if pod['metadata'].get('deletionTimestamp') else ''}) not ready: {line[:500]}"
                 for line in container_stops(pod) + lines]
    return said


def rollback_settled(namespace, release, moved, ours, seconds, every=5, read=rollback_read, sleep=time.sleep,
                     excused=(), across=False, unraised=(), leased=()):
    """A rollback waited for, within `seconds`, until every workload of the
    release has rolled out or, across the migrations of `moved`, it is
    refused as ruled; read once where `seconds` is 0. The StatefulSets
    named in `excused` are not waited for; `unraised` is refused_as_ruled's. Answers which ("rolled out",
    "refused as ruled", or "" for neither), what was left at the last look,
    and what the refused pods said. `across` the bus's grammar change it is
    refused as ruled where each pod not ready is held to its reason, a
    migration moved or none."""
    left, said = ["not read"], {}
    for look in range(max(1, seconds // every)):
        if look:
            sleep(every)
        try:
            whole, ruled, said = read(namespace, release, moved, ours, excused, unraised,
                                      **({"across": True} if across else {}),
                                      **({"leased": list(leased)} if leased else {}))
        except (RuntimeError, ValueError, KeyError) as failed:
            left = [str(failed)[:200]]
            continue
        if not whole:
            return "rolled out", [], said
        if (moved or across) and not ruled:
            return "refused as ruled", whole, said
        left = ruled if moved or across else whole
    return "", left, said


def refusal_said(said):
    """Each refused pod's line saying SCHEMA_AHEAD, `pod: line`, once, and
    the first of each pod's saying BROKER_REFUSED, and LOGIN_REFUSED."""
    return sorted({f"{pod}: {line.strip()[:300]}" for pod, lines in said.items() for line in lines.splitlines()
                   if SCHEMA_AHEAD in line}
                  | {f"{pod}: {next(line for line in lines.splitlines() if words in line).strip()[:300]}"
                     for pod, lines in said.items() for words in (BROKER_REFUSED, LOGIN_REFUSED) if words in lines})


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


def ready_at(pod):
    """When a pod (as the API answers it) last turned Ready, in unix
    seconds, or None while it is not."""
    for c in pod.get("status", {}).get("conditions") or []:
        if c.get("type") == "Ready" and c.get("status") == "True" and c.get("lastTransitionTime"):
            return calendar.timegm(time.strptime(c["lastTransitionTime"], "%Y-%m-%dT%H:%M:%SZ"))
    return None


def longest_run(times_ms, apart_ms):
    """The longest run of `times_ms`, each within `apart_ms` of the one
    before: (when it began, when it ended, how many runs there are), or
    (None, None, 0) for no times."""
    best, runs, began, last = (None, None), 0, None, None
    for at in sorted(times_ms):
        if last is None or at - last > apart_ms:
            runs, began = runs + 1, at
        last = at
        if best[0] is None or at - began > best[1] - best[0]:
            best = (began, at)
    return best[0], best[1], runs


def rolled_forward(began, servers, members, unanswered, apart_ms=5000):
    """An upgrade as it went forward, for the job's log, each time counted
    in seconds from `began`, the upgrade's start (unix seconds): when the
    broker's last server turned ready, as the pods now there say (`servers`);
    when each member did (`members`: each component and its pods); and the
    stop for serving as callers met it (`unanswered`: each kind of write,
    the component serving it, and the unix ms of each write not answered
    since `began`), its longest run. PR 247: new members were ready only
    once the broker's servers were this release's too, so the stop ends at
    the first member ready and not at the first seat taken (M2 2.5).
    Returned as (the lines, the same as a figure)."""
    def since(at):
        return "not ready" if at is None else ("ready since before the upgrade began" if at < began
                                               else f"ready +{round(at - began)}s")

    def named(pods):
        return ", ".join(f"{p['metadata']['name']} {since(ready_at(p))}" for p in pods) or "no pod running"

    lines, measured = [], {}
    rolled = [ready_at(p) for p in servers]
    if servers and None not in rolled:
        measured["broker_last_server_ready_s"] = round(max(rolled) - began)
        last = f"its last server ready +{measured['broker_last_server_ready_s']}s after the upgrade began"
    else:
        last = "not every server is ready"
    lines.append(f"the broker: {last} ({named(servers)})")
    for component, pods in members:
        turned = [at for at in map(ready_at, pods) if at is not None and at >= began]
        if turned:
            measured[f"{component}_first_ready_s"] = round(min(turned) - began)
        lines.append(f"{component}: {named(pods)}")
    for kind, component, times_ms in unanswered:
        first, last, runs = longest_run(times_ms, apart_ms)
        if first is None:
            lines.append(f"the stop for serving, {kind} ({component}): every write was answered")
            measured[f"{component}_stop_s"] = 0
            continue
        measured[f"{component}_stop_s"] = round((last - first) / 1000, 1)
        lines.append(f"the stop for serving, {kind} ({component}): writes not answered from "
                     f"+{round(first / 1000 - began)}s to +{round(last / 1000 - began)}s, "
                     f"{measured[f'{component}_stop_s']}s, the longest of {runs} run(s) and "
                     f"{len(times_ms)} write(s) not answered")
    return lines, measured


def restarted(pods):
    """Each container of `pods`, as the API answers them, that restarted:
    `(pod, container, restarts)`, an init container too, sorted."""
    return sorted((pod["metadata"]["name"], status["name"], status["restartCount"]) for pod in pods
                  for status in pod["status"].get("initContainerStatuses", []) + pod["status"].get("containerStatuses", [])
                  if status.get("restartCount", 0))


def last_words(namespace, restarted, run=subprocess.run, lines=40):
    """What each of `restarted`'s containers said before it restarted, a
    line each under its name, read when the restart is found: a later
    rollout replaces the pod, and its words go with it (PR CI 51298530781,
    two stores' pods restarted in an upgrade and replaced by the rollback
    after). `run` is how kubectl is run."""
    said = []
    for pod, container, _ in restarted:
        done = run(["kubectl", "--namespace", namespace, "logs", pod, "-c", container, "--previous", "--timestamps",
                    f"--tail={lines}"], capture_output=True, text=True, errors="replace")
        kept = re.sub(r"\x1b\[[0-9;]*m", "", done.stdout).splitlines()
        said += [f"{pod}/{container}: {line}" for line in kept or [f"nothing read: {done.stderr.strip()[-200:]}"]]
    return said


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
    """The module's own tests, kept beside it (rollout_self_test.py)."""
    import rollout_self_test
    return rollout_self_test.self_test()


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else "usage: rollout.py --self-test")
