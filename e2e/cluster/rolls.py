"""A roll of a release watched while it runs: each pod's Ready transitions,
each Lease's holder, each container that restarted and how it ended, and
what a pod said last before its Deployment deleted it. A roll replaces the
pods, and their words and their history go with them: what stalled PR
254's ha rollback and second upgrade (run 51472980591) was read from twelve
lines a pod, and three questions stayed open for want of the rest.

And what a watched roll is held to (the decisions log, 2026-12-23, "A
leased component's roll across a grammar change"):

- an upgrade restarts no container, and no standby of this checkout's
  release turns not ready while a pod of the published one holds its Lease
  (`restarts_as_ruled`, `unready_beside_a_published_holder`) unless its
  log says why it could not take the seat: a standby is ready exactly when
  it could, answered or not (the third round of 2026-12-23);
- a rollback across the bus's grammar change restarts nothing either, but
  one thing. The writer of this checkout's release that a store's
  Deployment kept is refused its subscriptions by the rolled-back broker,
  makes its connection again after one lease duration and, refused there
  too, gives its Lease up and ends with exit 75 (STEPPED_DOWN), saying
  REFUSED_BY_THE_BROKER (M2 4.1.2). It may take its seat again on a server
  not rolled back yet and be refused again, so each step-down is judged,
  not counted to one (the decisions log, 2026-12-23, "PR 254's last
  points", 2; `restarts_as_ruled`): exit 75 saying the cause, after the
  watch saw that pod hold the Lease, its log showing the broker refusing
  it on both connections where the log reaches that far, and no more of
  them a store than the broker has servers. Any other restart is a fault;
- a Job's pod is no member, and is held on a line of its own: every Job of
  the roll's own revision, of those the release then has, succeeded with no
  restart (`jobs_as_ruled`);
- a pod of the published release restarts by a named allowance alone, which
  ends with the releases that need it (rolls_published.py);
- no member of this checkout's release takes a store's Lease once every
  server of the broker is rolled back (`taken_once_the_broker_rolled`):
  the loop the gate prevents;
- and at the end a pod of the published release holds the store's Lease
  (`seats_passed`) and no pod of this checkout's is left (`left_behind`).

And what must not pass by itself: a turn's reason counts only where it was
said within three probes and the kubelet's status before the turn with no "ready" between
(`not_ready_for`); a standby not ready, from its start or after a turn, is
held for the whole of that time to its own words and to how long each may
last (`slow_to_be_ready`), and one that gave no word is a fault; a word this
harness does not know is a fault that names it (`WORDS`); a roll whose first
look was not answered, or that finds a store's Lease held by nobody, is a
fault by name (`Rolls.begin`); and so is one that never saw every server of
the broker rolled, which the rules above begin at (`Rolls.end`).

Which pod a Deployment's roll deletes first is the ReplicaSet controller's
to pick, and the old writer kept is the case that stalled. So before each
roll the Lease's holder is given a pod deletion cost above its standby's
(`steered`; DELETION_COST). Kubernetes' documentation (Concepts, ReplicaSet,
"Pod deletion cost", read 2026-12-23): on a scale down pending pods go
first, then "the pod with the lower value will come first"; the implicit
value is 0; "this is honored on a best-effort basis, so it does not offer
any guarantees on pod deletion order". So it is a preference, and the log
says which pod went first (`went_first`).

Each restarted container's last lines (BEFORE of them), and those of each pod
that held its store's Lease in the roll, are kept in a file CI uploads
(KEPT_AT); the log has twelve.

Shared with e2e/failover/run.py, whose ha upgrade run watches each of its
three rolls (`Rolls`).
`rollout.py --self-test` holds the judgments to cases, no cluster
(rolls_self_test.py).
"""

import calendar
import json
import re
import subprocess
import threading
import time

from broker_logins import by_its_own_login
from ended_ahead import SCHEMA_AHEAD, UNRETRIEVABLE, ended_ahead, judged_in  # noqa: F401 (rollout.py reads SCHEMA_AHEAD here)
from refusals import AT_THE_LOGIN, NO_CONNECTION, REFUSED_AT_THE_LOGIN, at_its_first_connection, login_refused, placed_in_a_roll
from rolled_forward import taken_at
from rolls_published import Published

DELETION_COST = "controller.kubernetes.io/pod-deletion-cost"
# Above the implicit 0 of the standby beside it: the standby comes first.
KEPT_COST = "1000"
# How a member that stepped down ends (crates/member/src/member.rs,
# STEPPED_DOWN), and the cause a writer the broker refuses gives
# (crates/member/src/member/refused.rs, REFUSED_BY_THE_BROKER).
# INTERIM(v33): this checkout's lake stepping down where its plugin shards' epochs were not raised within one lease duration of its take is ruled (the decisions log, 2026-12-24, batch h point 2) and is red in a watched roll: with one database, as the ha upgrade run has, the step asks nothing, so an allowance here would be code nothing reaches; a run with several databases brings one, held to these terms: the lake only, exit 75, by one, saying the shards' step-down words; its why a cause of the connection's class (CUT's kind, rolls_published.py), never another SQLSTATE; the watch saw it hold the Lease and saw a database pod replaced in that roll, with no more step-downs than those; the next holder took the Lease sooner than a lapse; and the time from its Lease to its step-down is within the stated figure
STEPPED_DOWN = 75
REFUSED_BY_THE_BROKER = "the broker refuses this writer's subscriptions"
# What a writer stepping down says once its Lease is given up (crates/member/src/member.rs).
GIVEN_UP = "stepping down: the lease given up"
# The containers a roll is held to restarting none of: the runtime's, of
# either release (as e2e/cluster/run.py's upgrade holds them).
RUNTIME = "meridian-runtime"
# Every word a standby's log says of itself, after STANDBY, each with what
# it is to a roll, in this one list (crates/member/src/member/asked.rs and
# standing.rs; the self-test holds the list to their strings). A word not in
# it is a fault that names it (`unknown_words`), never a pass. What it is:
#   READY     it could take the seat: its pod is ready within the probe's time;
#   REFUSED   its broker server refuses it: until its server rolls, or it
#             moves to one that has (MOVES_WITHIN);
#   SETTLING  a connection being made, asked on and held to, or the
#             ownership record not having answered it yet: SETTLES_WITHIN;
#   COUNT     the ownership record answers a writer-group count that is not
#             its own: until the roll's migrate Job has written the count
#             (`counted_at`), and COUNT_WITHIN after;
#   STANDING  a word that is not of its readiness.
# A word of its readiness is said once each time the reason or the connection
# changes, its connection's number after. The first is said at once, at each
# start and on each connection made, before the first ask there returns:
# "nothing asked yet". A new word is a line here, with its kind; a new kind
# is a name here, its bound in `held_up` (BOUNDED, or by when it begins), and
# a place in REASONS where it says why a standby could not take the seat.
STANDBY = "a standby: "
READY, REFUSED, SETTLING, COUNT, STANDING = "ready", "refused", "settling", "count", "standing"
WORDS = {
    "ready, it could take the lease": READY,
    # The record not read: it stays ready and leaves a free Lease until a
    # lease duration after the record's last answer (asked.rs, the
    # registered interim).
    "ready, the ownership record was not read: a free lease is left until one lease duration after its last answer": READY,
    # The record holds no count for its store until the roll's migrate Job has
    # written it: ready meanwhile, or the roll that brings the count stops at
    # it. The Job has no deadline, so no time bounds the word; a pod made
    # once it is done never says it (`uncounted_once_written`).
    "ready, the ownership record holds no writer-group count for its store yet: it takes no lease until it does": READY,
    "not ready, the broker refused its ask on this connection": REFUSED,
    # A refused tail moves the connection as a refused ask does.
    "not ready, the broker refused its change log's tail on this connection": REFUSED,
    AT_THE_LOGIN: REFUSED,
    "not ready, nothing asked yet on this connection": SETTLING,
    NO_CONNECTION: SETTLING,
    # A tail not settled yet, and the instant between the ask's answer and
    # the tail's on each connection.
    "not ready, the broker does not hold its change log's tail yet": SETTLING,
    # The record has never answered it: its first look is out, or each look
    # has failed (standing.rs, `Answered`), said only where nothing else
    # keeps it from the Lease. The product bounds it by nothing: it lasts
    # until the record answers. Where the release migrates its store too,
    # that comes after the record's own migration and before it stands by,
    # so what is left is a database not answering. Held here with its
    # connection's settling: a record silent for longer is a fault.
    "not ready, the ownership record's writer-group count has not been read yet": SETTLING,
    "not ready, the ownership record's writer-group count is not this member's": COUNT,
    "following the writer until its lease lapses": STANDING,
    "not asking for the lease: the broker refuses this member on its connection": STANDING,
    "its lease names it, and the broker refuses this member on its connection: giving the lease up": STANDING,
    "its writer-group count is not the ownership record's, or the record was not read; the free lease is left to a "
    "member at the record's count": STANDING,
    "the ownership record answers this member's count, and nobody took the lease left free one lease duration; "
    "taking it": STANDING,
    "the ownership record has not been read for one lease duration; taking the free lease at this member's count":
        STANDING,
    # Its process then ends, with exit 0, and its pod's restart is the fault
    # (`restarts_as_ruled`).
    "a task of its standing-by ended by itself: not ready, and standing by no longer": STANDING,
}
# The kinds that say why a standby could not take the seat: a turn to not
# ready is held to one of them (`not_ready_for`).
REASONS = (REFUSED, SETTLING, COUNT)
# The runtime's readiness probe (deploy/chart/templates/_helpers.tpl,
# readyProbe): every 5 s, with Kubernetes' defaults of three failures and a
# second's wait for each. A pod turns not ready within three probes of its
# file's removal, and ready within one of its writing, and the API says so
# once the kubelet has written its status: 0.04 and 0.14 s at the median, and
# 5.48 s at the most, of the deployment's 64 pods that two ha upgrade runs
# timed (the kubelet's "Observed pod startup duration",
# watchObservedRunningTime less observedRunningTime: runs 51298530781 and
# 51472980591). Without it a correct turn could be held to 16 s and take
# 21; and in the second run a standby's Deployment made its next pod 9.3 to
# 10.3 s after it stood by, past the 6 s of one probe alone.
PROBE_EVERY, PROBE_FAILURES, PROBE_WAITS, STATUS_WITHIN = 5, 3, 1, 6
TURNS_WITHIN = PROBE_EVERY * PROBE_FAILURES + PROBE_WAITS + STATUS_WITHIN
# How long after it first stands by a standby says its first word of its
# readiness: its first ask returns within a second (member.rs, ASK_EVERY;
# 0.46 to 0.98 s in 19 standbys of those runs), and the broker settles its
# tail's subscription within two waits of 5 s (bus nats.rs,
# SUBSCRIBED_WITHIN) and 2 s for each of its two other servers
# (OTHER_SERVER_WITHIN); its readiness is said as each of the two ends
# (asked.rs, `verdict`), not at the next ask.
FIRST_WORD_WITHIN = 1 + 5 + 5 + 2 * 2
# A connection lost and made again: the client library waits at most 4 s
# between its tries, and one server may be tried first and not be there
# (2 s); then asked on and settled as a first one is. Its last second is
# from when a standby's readiness was said at the next ask: by this sum it
# would now be 21 s. Left at 22 until it is set again from measured runs.
SETTLES_WITHIN = 4 + 2 + FIRST_WORD_WITHIN + 1
# A standby its server refuses makes its connection again after a lease
# duration (member.rs, MERIDIAN_LEASE_DURATION_SECONDS: 6 s), at a look, one
# a second: once every server is rolled, none refuses it after that.
# A refused spell itself can last longer than this sum: the product counts
# the lease duration from its first look after the refusal, a second at
# most (crates/member/src/member/refused.rs, RefusedSince), and ends it at a
# look: up to 8.41 s in PR 259's kept run ci-259 (the book). No spell is held to
# this bound by its own length. The bound is counted only from when every
# server of the broker is there, ready, not going and on the roll's image
# (`brokers_rolled_at`, in `held_up`): no server of the other release is
# left then, and a refusal ends with its server's connection, so a copy
# refused for longer after that is refused by a rolled server, a fault. So
# it stays 7 (the decisions log, 2026-12-25, "Part 3a's harness: the third
# session's points", 1), and each roll prints its longest refused spell
# (`longest_refused`).
MOVES_WITHIN = 6 + 1
# A standby at a writer-group count the ownership record does not answer
# yet waits for the roll's migrate Job to write it: the Job has no deadline
# (migrate-job.yaml), so no time of the product's bounds that wait, and the
# run's own check holds the Job to succeeding. Once it is written the
# standby's look still defers for a lease duration from its last look that
# answered another count (standing.rs; 6 s), finds that over at a look, one a
# second, and its readiness is said at its verdict's next turn, one a second.
COUNT_WITHIN = 6 + 1 + 1
# The migrate Job's pods, by the label Kubernetes gives a Job's pods, after
# the release's full name.
JOB, MIGRATE = "job-name", "-migrate-"
# So a standby not ready once every server of the broker is rolled is ready
# within this: it moves, its connection settles, its pod turns.
RECOVERS_WITHIN = MOVES_WITHIN + SETTLES_WITHIN + TURNS_WITHIN
# The broker's pods, and what its bus says of a refusal, a member of one
# refused for a lease duration, and a refused writer of its second
# connection (crates/bus/src/nats/refused.rs; member/asked.rs, refused.rs).
BROKER = "broker"
BUS_REFUSED = ("the broker refused a subscription", "the broker refused a publish")
CONNECTING_AGAIN = "making its connection again"
# How many of a restarted container's last lines are read.
BEFORE = 400
# Where they are kept beside the run: CI uploads each .e2e-*.log of a failed job.
KEPT_AT = ".e2e-rolls-restarts.log"
# The database's pods, by the component the chart labels them.
DATABASE = "database"
# How long a roll's first look is tried for, once a second: one call's
# limit (Watch.asked).
FIRST_LOOK_WITHIN = 30


def turned_at(condition):
    """A condition's `lastTransitionTime` as the clock's seconds: whole
    seconds, as Kubernetes keeps it. None where it gives none."""
    try:
        return calendar.timegm(time.strptime(condition.get("lastTransitionTime") or "", "%Y-%m-%dT%H:%M:%SZ"))
    except ValueError:
        return None


def seen(pod):
    """What a roll keeps of a pod as the API answers it. `since` is when
    its Ready condition last turned, by the condition's own time."""
    meta, status = pod["metadata"], pod.get("status", {})
    spec = pod.get("spec", {}).get("initContainers", []) + pod.get("spec", {}).get("containers", [])
    statuses = (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or [])
    return {"uid": meta.get("uid", ""), "component": meta.get("labels", {}).get("meridian.dev/component", ""),
            "images": sorted({c.get("image", "") for c in spec}),
            "runtime": sorted(c["name"] for c in spec if RUNTIME in c.get("image", "")),
            "ready": any(c.get("type") == "Ready" and c.get("status") == "True"
                         for c in status.get("conditions") or []),
            "since": next((turned_at(c) for c in status.get("conditions") or [] if c.get("type") == "Ready"), None),
            "going": bool(meta.get("deletionTimestamp")),
            "began": {c["name"]: turned_at({"lastTransitionTime": ((c.get("state") or {}).get("running") or {}).get("startedAt")})
                      for c in statuses},
            "job": meta.get("labels", {}).get(JOB, ""), "done": status.get("phase") == "Succeeded",
            "runs": {c["name"]: (c.get("restartCount", 0),
                                 ((c.get("lastState") or {}).get("terminated") or {}).get("exitCode"))
                     for c in statuses},
            # When the container that last ended started and finished, as the status words them (ended_ahead.py).
            "ended": {c["name"]: [((c.get("lastState") or {}).get("terminated") or {}).get(at) for at in ("startedAt", "finishedAt")]
                      for c in statuses}}


def look(pods, leases, at):
    """One look at a release: its pods (`seen`) and who holds each Lease,
    by the Lease's name, from both as the API answers them. The holder is a
    process: its pod's name, then `_` and its start. `named` keeps that
    whole, and `rises` the Lease's own count of its takes
    (`leaseTransitions`: a take of a Lease naming nobody or another
    process adds one, a renewal and a release none; crates/member/src/lease.rs)."""
    specs = {item["metadata"]["name"]: item.get("spec") or {} for item in leases}
    return {"at": at, "pods": {p["metadata"]["name"]: seen(p) for p in pods},
            "named": {lease: spec.get("holderIdentity") or "" for lease, spec in specs.items()},
            "rises": {lease: spec.get("leaseTransitions") for lease, spec in specs.items()},
            "renewed": {lease: spec.get("renewTime") for lease, spec in specs.items()},
            "acquired": {lease: spec.get("acquireTime") for lease, spec in specs.items()},
            "lasts": {lease: spec.get("leaseDurationSeconds") for lease, spec in specs.items()},
            "holders": {lease: (spec.get("holderIdentity") or "").split("_", 1)[0] for lease, spec in specs.items()}}


def changed(before, now):
    """What changed between two looks, each a record: a pod made, ready or
    not ready, going (its deletion begun) or gone; a Job's pod done (every
    container of it ended with exit 0); a container restarted, by how many
    and how it last ended; a Lease's holder. A StatefulSet's pod
    made again under its name, between two looks, is one made. `after` is
    the look before. A pod's turn ready or not carries `since`, when its
    Ready condition says it turned (`ready_at`): the look only saw it."""
    at, events = now["at"], []
    for name, pod in sorted(now["pods"].items()):
        was = before["pods"].get(name)
        if was and was["uid"] != pod["uid"]:
            was = None
        if was is None:
            events.append({"at": at, "what": "made", "who": name, "images": pod["images"],
                           "after": before["at"]})
        elif was["images"] != pod["images"]:
            events.append({"at": at, "what": "image", "who": name, "images": pod["images"], "after": before["at"],
                           "since": pod.get("since")})
        if pod["ready"] != (was or {"ready": False})["ready"]:
            events.append({"at": at, "what": "ready" if pod["ready"] else "not ready", "who": name,
                           "going": pod["going"], "after": before["at"], "since": pod.get("since")})
        if pod["going"] and not (was or {}).get("going"):
            events.append({"at": at, "what": "going", "who": name})
        if pod.get("done") and not (was or {}).get("done"):
            events.append({"at": at, "what": "done", "who": name})
        for container, (count, ended) in sorted(pod["runs"].items()):
            by = count - (was or {"runs": {}})["runs"].get(container, (0, None))[0]
            if by > 0:
                events.append({"at": at, "what": "restarted", "who": name, "container": container, "by": by, "count": count,
                               "exit": ended, "runtime": container in pod["runtime"], "said": [], "after": before["at"],
                               "ran": pod.get("ended", {}).get(container)})
    events += [{"at": at, "what": "gone", "who": name, "after": before["at"]}
               for name in sorted(set(before["pods"]) - set(now["pods"]))]
    for lease in sorted(set(before["holders"]) | set(now["holders"])):
        # A pod's new process is a new holder: by the whole name where both looks kept it.
        was, named = before.get("named", before["holders"]).get(lease, ""), now.get("named", now["holders"]).get(lease, "")
        if before["holders"].get(lease, "") != now["holders"].get(lease, "") or was != named:
            events.append({"at": at, "what": "holder", "who": lease, "held": now["holders"].get(lease, ""),
                           "after": before["at"], "name": named, "acquired": now.get("acquired", {}).get(lease),
                           "was": (was, before.get("renewed", {}).get(lease), before.get("lasts", {}).get(lease))})
        rose = [look.get("rises", {}).get(lease) for look in (before, now)]
        if None not in rose and rose[1] > rose[0]:
            events.append({"at": at, "what": "rise", "who": lease, "by": rose[1] - rose[0], "after": before["at"]})
    return events


def holder_at(roll, lease, at):
    """Who held `lease` at `at`, as the roll saw it: its holder at the
    roll's first look, or at the last change seen at or before `at`."""
    held = roll["first"]["holders"].get(lease, "")
    for event in roll["events"]:
        if event["what"] == "holder" and event["who"] == lease and event["at"] <= at:
            held = event["held"]
    return held


def steered(holders, pods, leased, full):
    """Each leased store's pod to keep, `{component: pod}`: its Lease's
    holder, where that is a pod of the store now there and not going.
    `holders` and `pods` as `look` gives them."""
    kept = {}
    for component in leased:
        held = holders.get(f"{full}-{component}", "")
        pod = pods.get(held)
        if pod and not pod["going"] and pod["component"] == component:
            kept[component] = held
    return kept


def went_first(roll, component):
    """The first of a store's pods there at the roll's start whose deletion
    the roll saw begin: none where it saw none."""
    old = {name for name, pod in roll["first"]["pods"].items() if pod["component"] == component}
    return next((e["who"] for e in roll["events"] if e["what"] in ("going", "gone") and e["who"] in old), "")


def ready_at(event):
    """When a pod turned ready, of the event that saw it: its Ready
    condition's own time, whole seconds, where it gives one no later than
    the look; the look's own time where it gives none."""
    since = event.get("since")
    return event["at"] if since is None or since > event["at"] else since


def brokers_rolled(roll, ours, back=True):
    """`(at, seen, by_look)`: when every server of the broker was rolled,
    and the look that first saw it; None where none did. Rolled: as many of
    its pods there as at the first look, each ready, not going and off
    this checkout's image (`ours`), or on it for an upgrade (`back` false).
    Fewer are a roll not done: a server gone and not yet made again left
    the others to answer early (the review of the harness, 2026-12-25,
    finding 5). `at` is the latest of their Ready conditions' transitions,
    whole seconds, not when the watch looked; `by_look` names each server
    whose condition gave no time, taken at the look that saw it ready."""
    pods = {name: dict(pod) for name, pod in roll["first"]["pods"].items() if pod["component"] == BROKER}
    first, servers = roll["first"]["at"], len(pods)
    for pod in pods.values():
        pod["at"] = ready_at({"at": first, "since": pod.get("since")})
        pod["by_look"] = pod["at"] == first
    events = [e for e in roll["events"] if roll["pods"].get(e["who"], {}).get("component") == BROKER]
    for at in [first] + sorted({e["at"] for e in events}):
        for event in (e for e in events if e["at"] == at):
            pod = pods.setdefault(event["who"], {"images": [], "ready": False, "going": False})
            if event["what"] in ("made", "image"):
                # An image changed in place: ready from its condition's
                # time where that is since the look before, else this look.
                since = event.get("since") if event["what"] == "image" else None
                since = at if since is None or since <= event["after"] - 1 else ready_at(event)
                pod.update(images=event["images"], going=False, at=since, by_look=since == at,
                           **({"ready": False} if event["what"] == "made" else {}))
            elif event["what"] in ("ready", "not ready"):
                pod.update(ready=event["what"] == "ready", at=ready_at(event), by_look=ready_at(event) == event["at"])
            elif event["what"] == "going":
                pod["going"] = True
            elif event["what"] == "gone":
                del pods[event["who"]]
        if pods and len(pods) >= servers and all(
                pod["ready"] and not pod["going"] and (ours in pod["images"]) != back for pod in pods.values()):
            return (max(pod["at"] for pod in pods.values()), at,
                    sorted(name for name, pod in pods.items() if pod["by_look"]))
    return None


def brokers_rolled_at(roll, ours, back=True):
    """When every server of the broker was rolled (`brokers_rolled`): the
    latest Ready transition of its servers, a whole second. None where the
    roll never saw it."""
    rolled = brokers_rolled(roll, ours, back)
    return rolled and rolled[0]


def counted_at(roll, full):
    """When the roll first saw its migrate Job done: a pod of a Job named
    `<full>-migrate-<revision>`, not done at the roll's first look, every
    container of it ended with exit 0. The Job writes the ownership record's
    writer-group count (M2 4.3), and a standby that says the record answers
    another count is held from there. An earlier revision's Job is kept a
    day, done before the first look, and is not this roll's. None where the
    roll never saw one: it failed, is still running, or was not there."""
    return next((e["at"] for e in roll["events"] if e["what"] == "done"
                 and roll["pods"].get(e["who"], {}).get("job", "").startswith(f"{full}{MIGRATE}")), None)


def replaced(roll, component=DATABASE):
    """The pods of a component's set replaced in the roll: there at its
    first look, and made again under their names."""
    return sorted({e["who"] for e in roll["events"] if e["what"] == "made" and e["who"] in roll["first"]["pods"]
                   and roll["pods"][e["who"]]["component"] == component})


def away_when(roll, line, component=BROKER):
    """Whether the watch saw a pod of a component's set gone or not ready
    when a log line was said: at the look before it or the one after, by
    the time kubectl puts on the line. A pod replaced between those two
    looks was gone between them. Never of a line with no time."""
    at = said_at(line)
    if at is None:
        return False
    for name, pod in roll["first"]["pods"].items():
        if pod["component"] != component:
            continue
        ready = pod["ready"]
        for event in roll["events"]:
            if event["who"] != name or event["what"] not in ("made", "ready", "not ready", "gone"):
                continue
            if event["what"] != "ready" and event["after"] <= at < event["at"]:
                return True
            if event["at"] <= at:
                ready = event["what"] == "ready"
        if not ready:
            return True
    return False


def listed(answer):
    """The release's Jobs as the API answers them, `{name: succeeded}`: none
    (not an empty one) where it did not."""
    try:
        return {job["metadata"]["name"]: bool((job.get("status") or {}).get("succeeded"))
                for job in json.loads(answer)["items"]}
    except (TypeError, ValueError, KeyError):
        return None


def jobs_as_ruled(roll, there, ours, full, published, refusing=()):
    """`(revision, succeeded, faults)`: the revision the roll's own Jobs are
    named by, those that succeeded, and why the rest are not as ruled.

    The chart names each start-up Job by its release's revision, and a
    rollback runs the Jobs of the revision it goes back to: so this roll's
    are those of its migrate Job's, made in it. Every pod of each made in the
    roll succeeded with no restart. A Job of another revision, there from
    the roll before, is held only to not restarting. On the published image
    a restart, or a Job not done, is `published`'s to allow
    (rolls_published.py).

    `there` is the release's own Jobs after the roll (`listed`), which says
    how many there are: one of this revision that never made a pod, by a
    quota or a refused admission, is in no look, and is a fault on any image
    unless the API says it succeeded.

    Not judged: the published migrate Job where a rollback crosses a ruled
    migration (`refusing`): the schema is ahead of it as of its stores."""
    made = {e["who"] for e in roll["events"] if e["what"] == "made"}
    jobs = {who: pod for who, pod in sorted(roll["pods"].items()) if pod.get("job") and pod["runtime"]}
    revision = next((pod["job"].rpartition("-")[2] for who, pod in jobs.items()
                     if who in made and pod["job"].startswith(f"{full}{MIGRATE}")), "")
    succeeded, faults = [], [] if revision else ["the watch saw no migrate Job made, so this roll's Jobs are not known"]
    for who, pod in jobs.items():
        wrong = [f"{who}/{e['container']} restarted {e['by']} time(s), ended with exit {e['exit']}"
                 for e in roll["events"] if e["what"] == "restarted" and e["who"] == who]
        own = bool(revision) and who in made and pod["job"].endswith(f"-{revision}")
        if own and not pod["done"]:
            wrong.append(f"{who} has not succeeded")
        if own and not wrong:
            succeeded.append(pod["job"].removeprefix(f"{full}-"))
        if not wrong or (refusing and ours not in pod["images"] and pod["job"].startswith(f"{full}{MIGRATE}")):
            continue
        # Read in more than one call, so put back in the order said.
        said = sorted(roll["jobs"].get(who, []), key=lambda line: said_at(line) or 0)
        why = published.job(who, pod["component"], said) if ours not in pod["images"] else "of the upgraded release"
        if why:
            faults.append(f"{', '.join(wrong)} ({why}; it last said: {said[-1][:300] if said else 'nothing read'})")
    if there is None:
        return revision, succeeded, [*faults, "the release's Jobs were not read, so one that never made a pod is not known"]
    looked = {pod["job"] for who, pod in jobs.items() if who in made}
    for name, done in sorted(there.items()):
        if not revision or name in looked or not (name.startswith(f"{full}-") and name.endswith(f"-{revision}")):
            continue
        if done:
            succeeded.append(name.removeprefix(f"{full}-"))
        else:
            faults.append(f"the Job {name} has not succeeded, and the watch saw no pod of it made")
    return revision, succeeded, faults


NO_COUNT_YET = "ready, the ownership record holds no writer-group count for its store yet"


def uncounted_once_written(roll, leased, ours, full):
    """Each pod of a leased store on this checkout's image (`ours`) made
    after the roll saw its migrate Job done (`counted_at`) that said the
    record holds no count for its store yet. The Job has written the
    count of each store with such a look, the book's and the lake's, before
    it ends -- the seed of a seat writes it, and group 0 always has one, the
    `control` head the store's own first migration made (seed.rs,
    `epochs_in`; ownership_seed_seat) -- and nothing takes one away
    (ownership_shape). So no read such a pod makes answers none: its record
    is not the one the Job wrote, and it is ready and never takes its Lease.

    Not judged: a pod made before the Job was seen done that goes on saying
    it after. It should stop within a look and a turn of its verdict, and
    the look's own calls of the API server have no measured time here."""
    counted = counted_at(roll, full)
    if counted is None:
        return []
    made = {e["who"]: e["at"] for e in roll["events"] if e["what"] == "made" and e["at"] > counted}
    began = roll["first"]["at"]
    return [f"{who}, made +{round(made[who] - began)}s, said \"{NO_COUNT_YET}\" +{at - began:.1f}s, and the "
            f"migrate Job was done +{round(counted - began)}s"
            for who, pod in sorted(roll["pods"].items())
            if who in made and pod["component"] in leased and ours in pod["images"]
            for at, _, text, _ in [w for w in of_readiness(words(roll["standby"].get(who, [])))
                                   if w[2].startswith(NO_COUNT_YET)][:1]]


def taken_once_the_broker_rolled(roll, leased, ours, full):
    """`(faults, rolled)`: each time a pod on this checkout's image (`ours`)
    took a leased store's Lease after every server of the broker was
    rolled back (`rolled`, `brokers_rolled_at`: their Ready conditions'
    second). No server takes its ask then, so the gate holds it off: a take
    is the step-down loop, or a refusal read as taken (the register's late
    refusal). A take is seen at a look and made since the look before
    (`after`): it is after the roll where that look was past the roll's
    second, or was the one that saw the servers ready, or a later one."""
    rolled = brokers_rolled(roll, ours)
    if rolled is None:
        return [], None
    rolled, past = rolled[0], min(rolled[0] + 1, rolled[1])
    began = roll["first"]["at"]
    return [f"{e['held']}, on the upgraded release, took the {e['who'].removeprefix(full + '-')}'s Lease "
            f"+{round(e['at'] - began)}s, after every server of the broker was rolled back (+{round(rolled - began)}s)"
            for e in roll["events"] if e["what"] == "holder" and e.get("after", e["at"]) >= past
            and e["who"].removeprefix(f"{full}-") in leased
            and ours in roll["pods"].get(e["held"], {}).get("images", [])], rolled


# INTERIM(v33): a take of a leased store's Lease after the broker's last server was rolled back, made and given up between two looks, in a store not held to nobody while rolled back, is seen by its Lease's count alone, which cannot tell it from a published member's takes: the rise is printed, not judged (the review of the harness, 2026-12-25, third read, finding 4); until the published chart is on the six-token grammar, when a rollback crosses nothing
def rises_once_the_broker_rolled(roll, leased, ours, full):
    """A line for each rise of a leased store's count of its Lease's takes
    between two looks both past the broker's roll, with who a look saw
    hold it then: printed, never a fault here (a store held to nobody is
    moved.lease_free's to judge)."""
    rolled, began = brokers_rolled(roll, ours), roll["first"]["at"]
    past = rolled and min(rolled[0] + 1, rolled[1])
    return [f"the {e['who'].removeprefix(full + '-')}'s Lease: its count of takes rose by {e['by']} between "
            f"+{round(e['after'] - began)}s and +{round(e['at'] - began)}s, both past the broker's roll; seen holding "
            f"it then: " + (", ".join(h["held"] for h in roll["events"] if h["what"] == "holder" and h["held"]
                                      and (h["who"], h["at"]) == (e["who"], e["at"])) or "nobody")
            for e in roll["events"] if e["what"] == "rise" and rolled and e["after"] >= past
            and e["who"].removeprefix(f"{full}-") in leased]


def last_take(roll, leased, ours, full):
    """The last time the roll saw a pod on this checkout's image (`ours`)
    take a leased store's Lease, for the run's log."""
    takes = [e for e in roll["events"] if e["what"] == "holder" and e["who"].removeprefix(f"{full}-") in leased
             and ours in roll["pods"].get(e["held"], {}).get("images", [])]
    return (f"the last it took: {takes[-1]['held']}, +{round(takes[-1]['at'] - roll['first']['at'])}s" if takes
            else "it took none in this roll")


def left_behind(pods, leased, ours):
    """The pods of a leased store still on this checkout's image (`ours`)
    after a rollback across the grammar change: none where the roll ended.
    `pods` as `look` gives them."""
    return [f"{name}, on the upgraded release, is still there" + (", going" if pod["going"] else "")
            for name, pod in sorted(pods.items()) if pod["component"] in leased and ours in pod["images"]]


def refused_twice(said):
    """Whether a stepped-down writer's last lines show the broker refusing
    it on both its connections: the bus's line of a refusal before the
    member last made its connection again, and after. The last time: a
    refused standby makes its connection again too, in the same words, and
    its refusals are not the writer's (the review of c2c7e322..b925dfdd, 9).
    None where the lines do not reach back that far (BEFORE of them were
    read, and no more)."""
    again = [at for at, line in enumerate(said) if CONNECTING_AGAIN in line]
    refused = [at for at, line in enumerate(said) if any(word in line for word in BUS_REFUSED)]
    whole = len(said) < BEFORE
    if not again:
        return False if whole else None
    if not any(at > again[-1] for at in refused):
        return False
    if any(at < again[-1] and (len(again) == 1 or at > again[-2]) for at in refused):
        return True
    return False if whole or len(again) > 1 else None


def restarts_as_ruled(roll, leased, ours, full, across=False, refusing=(), published=None, ahead=()):
    """`(faults, allowed)`: why the runtime's containers that restarted in
    a watched roll are not as ruled, and the restarts allowed, a line each.

    No container restarts. `across`, a rollback across the bus's grammar
    change and nothing else, a leased store's writer (`leased`, by
    component) on this checkout's image (`ours`) may step down, and more
    than once: each of its exits is judged by itself. It is by one, ended
    with STEPPED_DOWN (two between two looks are a fault, its words giving
    the looks' gap), saying its cause before it ended, REFUSED_BY_THE_BROKER,
    or REFUSED_AT_THE_LOGIN of a store with a login of its own; the
    roll saw that pod hold its store's Lease since its exit before; its
    last lines show the broker refusing it on both connections
    (`refused_twice`), or its login (`login_refused`), or do not reach back that far, which is said; and a
    store has no more of them than the broker had servers at the roll's
    start. It held the Lease where a look saw it, or a takeover record of
    its is unspent since its exit before (`took`, kept of a held store by
    moved.lease_free: a take and its step-down fit between two looks), or
    its own last words say GIVEN_UP, which only a holder says. Another exit code, a pod that did not hold the Lease, a pod of
    the published release, a store with no Lease, a step-down on no
    refusal shown, one too many, and a restart whose last words were not
    read are each a fault. A roll never looked at is one too.

    A pod of the published release is `published`'s to allow, where given
    (rolls_published.py). A Job's pod is not judged here (`jobs_as_ruled`),
    nor are the pods off this checkout's image of the workloads
    `refusing`, and their readers', which a rollback across a ruled
    migration holds to ending with exit 1 on a schema ahead of them
    (rollout.refused_as_ruled). In the second upgrade after it those pods
    are read: one of a store in `ahead` may end so again, more than once,
    each counted (`ended_ahead`)."""
    if not roll["looks"]:
        return ["the roll was never looked at: no restart could have been seen"], []
    servers = sum(1 for pod in roll["first"]["pods"].values() if pod["component"] == BROKER)
    faults, allowed, stepped, last, spent = [], [], {}, {}, {}
    for event in (e for e in roll["events"] if e["what"] == "restarted" and e["runtime"]):
        who, pod = event["who"], roll["pods"].get(event["who"], {})
        component = pod.get("component", "")
        if pod.get("job") or ours not in pod.get("images", []) and component.removesuffix("-reader") in refusing:
            continue
        ended = f"{who}/{event['container']} restarted {event['by']} time(s), ended with exit {event['exit']}"
        # INTERIM(v33): in the second upgrade after a rollback across a moved store's migration, that store's published copy, crash-looping on the schema since the rollback, may end with exit 1 naming the schema again before the upgrade deletes it (PR CI 51739735267: seven times while rolled back, gone 56 s into the second upgrade), each counted and said; until v33 item 2, when the release before no longer meets a schema ahead of it
        way, unshown = ended_ahead(roll, event, pod, ahead) if ahead and ours not in pod.get("images", []) else ("", "")
        if way:
            shown = stepped.setdefault(who, {"last": 0, "kept": 0, "judged": 0})
            shown[way] += 1
            if way == "judged":
                was = roll["judged"][(pod["uid"], event["container"], event["count"] - 1)]
                allowed.append(f"{who}/{event['container']} restarted, exit 1, its last words not read: the end of its "
                               f"container of restart count {event['count'] - 1}, judged in the rollback (pod "
                               f"{pod['uid']}; exit {was['exit']}, saying \"{was['words'][0]}\"), not judged again; the "
                               f"{component}'s published copy, {sum(shown.values())} so far in this roll")
                continue
            allowed.append(f"{who}/{event['container']} restarted, exit 1, saying its schema is \"{SCHEMA_AHEAD}\": "
                           f"the {component}'s published copy, on a schema ahead of it since the rollback, "
                           f"{sum(shown.values())} so far in this roll ({shown['last']} by its last words, "
                           f"{shown['kept']} by words the watch read of that container, its by the kubelet's times)")
            continue
        if published and ours not in pod.get("images", []):
            why = published.restart(component, event)
            faults += [f"{ended}: {why}{unshown}"] if why else []
            continue
        lease, since = f"{full}-{component}", last.get(who)
        # Who held its Lease since its exit before: the holder at the look
        # that saw that exit, and each seen since. The first counts though
        # another followed: the writer may take its seat again between two
        # looks, and be seen restarted and holding at one (the review of
        # c2c7e322..b925dfdd, 3).
        held = {e["held"] for e in roll["events"] if e["what"] == "holder" and e["who"] == lease
                and (since is None or e["at"] > since) and e["at"] <= event["at"]}
        held.add(roll["first"]["holders"].get(lease, "") if since is None else holder_at(roll, lease, since))
        # INTERIM(v33): a step-down is shown by a takeover record only for a store held to nobody while rolled back, the one whose records the run reads (moved.lease_free): a copy of any other leased store that takes, is refused and steps down with its release failed, all between two looks, has no look, no record and no word that it gave its Lease up, and is a fault on a correct run; it needs a hold of about 7.5 s and the Lease's 6 s inside one gap (the review of the harness, 2026-12-25, third read, finding 3); until the published chart is on the six-token grammar, when no writer is refused by a rolled-back broker
        took = sorted(at for at, member in roll.get("took", {}).get(lease, [])
                      if member == who and spent.get(who, 0) < at <= event["at"])  # after its exit before, and unspent
        how = ("" if who in held else "by its takeover record, no look having seen it hold the Lease, " if took
               else "by its own words that it gave the Lease up, " if any(GIVEN_UP in line for line in event["said"]) else None)
        login = by_its_own_login(component)
        cause = REFUSED_AT_THE_LOGIN if login else REFUSED_BY_THE_BROKER
        shown = login_refused(event["said"], len(event["said"]) < BEFORE, component) if login else refused_twice(event["said"])
        why = None
        if not across:
            why = "no container restarts in this roll"
        elif component not in leased or ours not in pod.get("images", []):
            why = "only a leased store's writer on the upgraded release may step down"
        elif event["by"] != 1 or event["exit"] != STEPPED_DOWN:
            why = (f"one exit with {STEPPED_DOWN} wanted" + (f", {event['by']} seen between two looks "
                   f"{event['at'] - event.get('after', event['at']):.1f}s apart" if event["by"] != 1 else ""))
        elif not any(cause in line for line in event["said"]):
            why = f"it did not say \"{cause}\" before it ended"
        elif how is None:
            why = ("the roll did not see it hold its store's Lease" + (" since its step-down before" if since else "")
                   + f", no takeover record of its is left, and it did not say \"{GIVEN_UP}\"")
        elif shown is False:
            why = ("its log does not show the broker refusing its login where it is read (refusals.login_refused)" if login else
                   "its log, whole, does not show the broker refusing it before and after it made its connection again")
        elif stepped.get(component, 0) >= servers:
            why = f"{stepped.get(component, 0)} step-down(s) of the {component} already, and the broker has {servers} server(s)"
        if why:
            faults.append(f"{ended}: {why}{unshown}")
            continue
        stepped[component], last[who] = stepped.get(component, 0) + 1, event["at"]
        spent[who] = took[0] if who not in held and took else max(spent.get(who, 0), event.get("after", event["at"]))
        allowed.append(f"{ended}, saying \"{cause}\": the {component}'s writer, stepped down, "
                       f"step-down {stepped[component]} of at most {servers}, {how}"
                       + (f"the broker's refusal shown {'of its login' if login else 'on both its connections'}" if shown
                          else f"its last {BEFORE} lines not reaching back to the refusals"))
    return faults, allowed


def said_at(line):
    """When a log line was said, by the time kubectl puts before it
    (`--timestamps`), in seconds as the watch's clock counts them: None
    where it has none."""
    stamp = re.match(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(\.\d+)?Z ", line)
    if not stamp:
        return None
    return calendar.timegm(tuple(int(part) for part in stamp.groups()[:6])) + float(stamp.group(7) or 0)


def words(lines):
    """A standby's own words in its log, `(when, word)` in the order said:
    those of its readiness, and of its standing by. A line with no time is
    left out: it can be held to no window."""
    return sorted(((said_at(line), line.split(STANDBY, 1)[1]) for line in lines
                   if STANDBY in line and said_at(line) is not None), key=lambda said: said[0])


def meant(word):
    """What a standby's word is (WORDS): none for one not known."""
    return next((kind for text, kind in WORDS.items() if word.startswith(text)), None)


def of_readiness(said):
    """`(when, what it is, its text, its connection's number)` of each word
    of its readiness in `said` (`words`); one not known is what it calls
    itself, of no kind."""
    return [(at, meant(word), next((text for text in WORDS if word.startswith(text)), word.split(" connection=")[0]),
             word.rpartition(" connection=")[2] if " connection=" in word else "")
            for at, word in said if word.startswith(("ready", "not ready"))]


def longest_refused(roll, leased, ours):
    """`(longest, spells)`, a figure and no rule: the longest a copy of a
    leased store on this checkout's image (`ours`) said it was refused on
    one connection before it made another -- `(seconds, pod, when)`, from
    its first word of a refusal on a connection to its first word on the
    next -- and how many such spells ended in the lines the watch kept.
    None where none did. A spell that ended on its own connection, or that
    no later word ends, is not one, nor is a login refused (AT_THE_LOGIN)."""
    spells = []
    for who, lines in sorted(roll["standby"].items()):
        pod, since = roll["pods"].get(who, {}), None
        if pod.get("component") not in leased or ours not in pod.get("images", []):
            continue
        for at, kind, text, on in of_readiness(words(lines)):
            kind = SETTLING if text == AT_THE_LOGIN else kind
            if since and on != since[1]:
                spells.append((at - since[0], who, since[0]))
            if since is None and kind == REFUSED:
                since = (at, on)
            elif since and (on != since[1] or kind != REFUSED):
                since = (at, on) if kind == REFUSED else None
    return max(spells, default=None), len(spells)


def unknown_words(roll, ours):
    """Each word a standby on this checkout's image (`ours`) said of itself
    that WORDS does not know: its release says something of its seat this
    harness cannot judge."""
    return [f"{who} said \"{word[:200]}\"" for who, lines in sorted(roll["standby"].items())
            if ours in roll["pods"].get(who, {}).get("images", [])
            for word in dict.fromkeys(word for _, word in words(lines)) if meant(word) is None]


def not_ready_for(lines, after):
    """`(why, when)`, why a standby that turned not ready is so, by its own
    word: the reason its log, in order in `lines`, gave for this turn, and
    when; or nothing. `after` is the last look that saw it ready.

    A standby says why it is or is not ready once each time that changes
    (WORDS), and its pod is seen not ready within three probes of it and
    the kubelet's status (TURNS_WITHIN). So the reason
    is its last word of its readiness at the turn, said no longer than that
    before the pod was last seen ready, with no "ready" between: a "ready"
    said since it was last seen ready is the log read late, and is passed
    over. A reason said earlier and followed by "ready" is another turn's
    (the review of ebbdb1e5..c2c7e322, F2: by the last two words alone, a
    reason given at its start excused every turn after)."""
    for at, kind, text, _ in reversed(of_readiness(words(lines))):
        if kind == READY and at > after:
            continue
        return (text.removeprefix("not ready, "), at) if kind in REASONS and at >= after - TURNS_WITHIN \
            else None
    return None


# The kinds held to a time on one connection, whenever said. REFUSED and
# COUNT are held from when what they wait for was seen (`held_up`).
BOUNDED = {"": FIRST_WORD_WITHIN, SETTLING: SETTLES_WITHIN, READY: TURNS_WITHIN}


def held_up(said, start, end, rolled, turned=False, counted=None):
    """`(faults, told)`: why a standby not ready from `start` to `end` was
    so for longer than its reasons allow, by its words `said`
    (`of_readiness`), and each reason with how long it lasted. `rolled` is
    when every server of the broker was seen rolled, or nothing; `counted`
    when the roll's migrate Job was seen done (`counted_at`), or nothing.

    - Before its first word: FIRST_WORD_WITHIN. A pod that `turned` not
      ready is held to a word by `not_ready_for`.
    - A connection being made, asked on and held to, one such word after
      another on one connection: SETTLES_WITHIN. The broker's servers roll
      one after another, 5.8 and 15.6 s apart in run 51472980591, and each
      may end a connection still settling: the next begins again.
    - Refused by its server: until every server is rolled, and
      MOVES_WITHIN after.
    - Another writer-group count than the record's: until the migrate Job
      has written the count, and COUNT_WITHIN after. Where the roll never
      saw the Job done the word was held to no time, and is a fault.
    - "ready" said and its pod not: TURNS_WITHIN.
    - And, whatever it says, RECOVERS_WITHIN once every server is rolled:
      and, where it waited for the record's count, once that was written."""
    before = [word for word in said if word[0] <= start][-1:]
    spoken = [(max(at, start), *what) for at, *what in before + [w for w in said if start < w[0] < end]]
    if not turned and (not spoken or spoken[0][0] > start):
        spoken.insert(0, (start, "", "no word of its readiness", ""))
    lasted, runs = {}, []
    for (at, kind, text, on), until in zip(spoken, [word[0] for word in spoken[1:]] + [end]):
        lasted[text] = lasted.get(text, 0) + until - at
        if runs and runs[-1][0] == kind and runs[-1][4] == on:
            runs[-1][2] = until
        else:
            runs.append([kind, at, until, text, on])
    faults, waited_for_the_count = [], any(run[0] == COUNT for run in runs)
    for kind, at, until, text, _ in runs:
        for_, bound = until - at, BOUNDED.get(kind)
        if kind == REFUSED and rolled is not None:
            for_, bound = until - max(at, rolled), MOVES_WITHIN
        if kind == COUNT and counted is not None:
            for_, bound = until - max(at, counted), COUNT_WITHIN
        elif kind == COUNT:
            faults.append(f"\"{text}\" for {for_:.1f}s, and the roll saw no migrate Job of its own done: the word "
                          f"was held to no time")
        if bound is not None and for_ > bound:
            faults.append({"": f"its log gives no word of its readiness for {for_:.1f}s, past {bound}s",
                           READY: f"its log said ready {for_:.1f}s before, and its pod was not, past {bound}s",
                           REFUSED: f"refused {for_:.1f}s after every server of the broker was rolled, past {bound}s",
                           COUNT: f"at another writer-group count than the record's {for_:.1f}s after the migrate "
                                  f"Job was done, past {bound}s",
                           }.get(kind, f"\"{text}\" and what followed lasted {for_:.1f}s, past {bound}s"))
    # What it could not recover before: the broker's roll, and the count's
    # writing where it waited for that.
    since = max([start, rolled or start] + ([counted or start] if waited_for_the_count else []))
    if rolled is not None and end - since > RECOVERS_WITHIN:
        faults.append(f"not ready {end - since:.1f}s after every server of the broker was rolled"
                      + (" and the migrate Job done" if since == counted and since != rolled else "")
                      + f", past {RECOVERS_WITHIN}s")
    return faults, ", ".join(f"\"{text}\" {for_:.1f}s" for text, for_ in lasted.items()) or "nothing said"


def standing_from(readiness, began):
    """`(when, which)`: from when a copy there and not ready at a roll's
    first look (`began`) is timed, by its words of its readiness before it
    (`of_readiness`); that look where it said none by then. The first word of
    its last stretch not ready; or its last word, where that is "ready" and its pod is not.
    What it said before is the roll before's, judged there. Where no "ready" comes before the stretch in the
    lines read, its oldest word, and said so: the tail may not reach the stretch's start."""
    before = [said for said in readiness if said[0] <= began]
    if not before:
        return began, "the first look, with no word of its readiness by then"
    if before[-1][1] == READY:
        return before[-1][0], "its last word \"ready\" and its pod not"
    stretch = []
    for said in reversed(before):
        if said[1] == READY:
            return stretch[-1][0], "the first word of its last stretch not ready before the first look"
        stretch.append(said)
    return stretch[-1][0], "the oldest word its log's tail kept: the stretch may have begun before it"


def slow_to_be_ready(roll, leased, ours, full, asking=None, nobody=()):
    """`(faults, waited)`, from a watched upgrade: each time a pod of a
    leased store on this checkout's image (`ours`) was not ready, from when
    it first stood by or turned so -- one standing not ready at the first
    look, from its last stretch so (`standing_from`) -- to when it was ready, beside a Lease no
    member of this release held: judged whole, by each reason and how long
    it lasted (`held_up`). By its last word alone, a standby that stalled
    for 900 s and then said "ready" passed (the review of
    c2c7e322..b925dfdd, 4). The time ends where a member of this release
    takes the Lease (`taken_at`), itself or another: it follows no published writer then.

    One ready or never so by the roll's end with no word at all as a
    standby is a fault, and so is one still there and not ready at the end.
    `asking` are the components whose standby asks its writer and says its
    readiness: another's, the launcher's, is ready where it stands by. Of a
    store in `nobody` (allowed no holder at the roll's start) a turn beside
    nobody is timed too: no writer gave that Lease up in this roll."""
    # A bound that begins at the broker's roll begins at the end of its
    # Ready second, where the transition may be, or at the look that saw
    # it where that came sooner: never later than the look, as it was.
    faults, waited, rolled = [], [], brokers_rolled(roll, ours, back=False)
    rolled, counted = rolled and min(rolled[0] + 1, rolled[1]), counted_at(roll, full)
    began, last = roll["first"]["at"], roll["last"]
    for who, pod in sorted(roll["pods"].items()):
        if pod["component"] not in leased or ours not in pod["images"]:
            continue
        lease, mine = f"{full}-{pod['component']}", [e for e in roll["events"] if e["who"] == who]
        said = words(roll["standby"].get(who, []))
        readiness = placed_in_a_roll(of_readiness(said), roll.get("tried", began), SETTLING)
        if asking is not None and pod["component"] not in asking and said:
            readiness = [(said[0][0], READY, "standing by, which is its being ready", "")]
        there = roll["first"]["pods"].get(who)
        made = next((e["at"] for e in mine if e["what"] == "made"), began)
        stood = standing_from(readiness, began) if there and not there["ready"] else None
        if stood and stood[0] == began:
            log = [(said_at(line), line) for *_, line in roll["words"].get(who, ())]
            readiness = at_its_first_connection(readiness, log, roll.get("tried", began), REFUSED, SETTLING)
        spells = [] if there and there["ready"] else [(stood[0] if stood else said[0][0] if said else made, made, False)]
        for event in (e for e in mine if e["what"] == "not ready" and not e["going"]):
            # From the first word of the turn, said before the look saw it.
            turn = []
            for word in reversed([word for word in readiness if word[0] <= event["at"]]):
                if word[1] == READY:
                    break
                turn.append(word)
            spells.append((turn[-1][0] if turn else event["at"], event["at"], True))
        for start, seen_at, turned in spells:
            held = holder_at(roll, lease, max(start, began))
            if held and ours in roll["pods"].get(held, {}).get("images", [ours]):
                continue
            if turned and not ((held or pod["component"] in nobody) and said):
                # A writer that gave its Lease up, but of a store nobody
                # held when the roll began; and a turn with no word is the
                # other rule's (`unready_beside_a_published_holder`).
                continue
            # Ready from its condition's own time, not the look's (the
            # review of the harness, 2026-12-25, finding 2).
            ends = [(max(ready_at(e), start) if e["what"] == "ready" else e["at"], e["what"]) for e in mine
                    if e["what"] in ("ready", "going", "gone") and (e["at"] > seen_at or not turned)]
            ends += [(max(taken_at(e), start), "held") for e in roll["events"] if e["what"] == "holder" and e["who"] == lease
                     and e["at"] >= start and e["held"] and ours in roll["pods"].get(e["held"], {}).get("images", [])]
            # A Lease taken as it was seen ready ended the time.
            end, how = min(ends, key=lambda one: (one[0], one[1] != "held"), default=(last["at"], "end"))
            when = (f"{who} " + (f"turned not ready +{round(start - began)}s" if turned
                                 else f"was not ready from {round(start - began)}s, {stood[1]}," if stood
                                 else f"stood by +{round(start - began)}s" if said else f"was made +{round(made - began)}s")
                    + " and was " + {"ready": "ready again" if turned else "first ready", "end": "never ready",
                                     "held": "not ready when a member of its release took the Lease"}.get(
                                         how, "deleted not ready") + f" +{round(end - began)}s, "
                    f"{held or 'nobody'}, of the published release, holding the {pod['component']}'s Lease before")
            if not said:
                # INTERIM(v33): a copy of the upgraded release standing not ready at a roll's first look, or made in it, whose log gives no word of it as a standby is a fault only where it turns ready or the roll ends: where a member of its release takes the Lease first its time ends there and it passes unjudged (the review of the harness, 2026-12-25, finding 7); until the published chart is on the six-token grammar, when no copy stands refused at an upgrade's first look
                if how in ("ready", "end"):
                    faults.append(f"{when}: its log gives no word of it as a standby")
                continue
            why, told = held_up(readiness, start, end, rolled, turned, counted)
            if how == "end":
                why.append("still not ready at the roll's end")
            (faults if why else waited).append(f"{when}: {told}" + (f"; {'; '.join(why)}" if why else ""))
    return faults, waited


def unready_beside_a_published_holder(roll, leased, ours, full, nobody=()):
    """`(faults, refused)`, from a watched upgrade. A standby is ready
    exactly when it could take the seat: its last ask taken by its server
    on the connection it has now, answered or not (the decisions log,
    2026-12-23, "third round"). So each time a pod of a leased store on
    this checkout's image (`ours`) turned not ready, its deletion not
    begun, while a pod of another release held the store's Lease, is a
    fault unless its log, read as it turned, says why it could not
    (`not_ready_for`): the broker refused its ask or its tail, its server
    not rolled yet; its server rolled under it -- no connection now, nothing
    asked yet on the one made, the tail not held there yet; or the record
    answers a writer-group count that is not its own. The published writer
    never answers it, and the standby that was not ready beside one is what
    kept that writer for good (run 51472980591).

    One that said why is named in `refused`, and is a fault where it is
    still there and not ready at the roll's last look, every server
    rolled.

    A store in `nobody` -- allowed no holder at the roll's start, ruled to
    serve nothing while rolled back (moved.py) -- has no published holder
    to be beside: a copy of it that turned not ready while nobody held its
    Lease is held to its words the same way (the review of the harness,
    2026-12-25, finding 4). It was ready, so its server took its ask, and
    the Lease was free to take."""
    faults, refused = [], []
    for event in roll["events"]:
        who, pod = event["who"], roll["pods"].get(event["who"], {})
        if event["what"] != "not ready" or event.get("going") or pod.get("component") not in leased \
                or ours not in pod.get("images", []):
            continue
        held = holder_at(roll, f"{full}-{pod['component']}", event["at"])
        free = not held and pod["component"] in nobody
        if not free and (not held or held == who or ours in roll["pods"].get(held, {}).get("images", [ours])):
            continue
        when = (f"{who} turned not ready +{round(event['at'] - roll['first']['at'])}s while "
                + (f"nobody held the {pod['component']}'s Lease, a store allowed no holder at the roll's start"
                   if free else f"{held}, of the published release, held the {pod['component']}'s Lease"))
        now, after = roll["last"]["pods"].get(who), event.get("after", event["at"])
        given, spoken = not_ready_for(event.get("said", []), after), of_readiness(words(event.get("said", [])))
        if not given:
            faults.append(f"{when}, and its log does not say why it could not take the Lease ("
                          + (f"its last word \"{spoken[-1][2]}\", {event['at'] - spoken[-1][0]:.1f}s before"
                             if spoken else "no word of its readiness") + ")")
            continue
        why, at = given
        when = f"{when}, saying \"{why}\" {after - at:.1f}s before it was last seen ready"
        if now and not now["going"] and not now["ready"]:
            faults.append(f"{when}, and is still not ready at the roll's end")
        else:
            refused.append(f"{when}: ready again " + ("once the record answered its count"
                                                       if meant(f"not ready, {why}") == COUNT
                                                       else "once its server rolled"))
    return faults, refused


def seats_passed(holders, pods, leased, ours, full):
    """Why a leased store's seat has not passed to the published release,
    after a rollback across the grammar change; nothing where each store's
    Lease is held by a pod of it that is there, ready, not going and not on
    this checkout's image (`ours`). `holders` and `pods` as `look` gives
    them."""
    left = []
    for component in leased:
        held = holders.get(f"{full}-{component}", "")
        pod = pods.get(held)
        if not held:
            left.append(f"{component}: nobody holds its Lease")
        elif pod is None or pod["going"] or pod["component"] != component:
            left.append(f"{component}: its Lease names {held}, no pod of it now there")
        elif ours in pod["images"]:
            left.append(f"{component}: {held}, on the upgraded release, still holds its Lease")
        elif not pod["ready"]:
            left.append(f"{component}: {held}, of the published release, holds its Lease and is not ready")
    return left


def held_again(roll, stores, ours, full):
    """`(faults, measured)`: why a store nobody held when an upgrade began
    (`stores`: ruled to serve nothing while rolled back, moved.py) has no
    holder as ruled at the roll's last look, and when each took its Lease, a
    line each. Its Lease is held by a pod of it there, not going, on this
    checkout's image (`ours`) and ready.

    Each line says too how long the Lease stayed free once a copy of the
    store said it was ready, a figure and no rule yet: from the first
    "ready" a copy on this checkout's image said since the first look, by
    its log's time, to the first look that saw a holder (the review of the
    harness, 2026-12-25, finding 5: a bound is proposed from two runs'
    figures)."""
    faults, measured = [], []
    for component in stores:
        lease, last = f"{full}-{component}", roll["last"]
        held, began = last["holders"].get(lease, ""), roll["first"]["holders"].get(lease, "")
        pod = last["pods"].get(held)
        if not held:
            faults.append(f"{component}: nobody holds its Lease")
        elif pod is None or pod["going"] or pod["component"] != component:
            faults.append(f"{component}: its Lease names {held}, no pod of it now there")
        elif ours not in pod["images"]:
            faults.append(f"{component}: {held}, of the published release, holds its Lease")
        elif not pod["ready"]:
            faults.append(f"{component}: {held} holds its Lease and is not ready")
        took = [e["at"] for e in roll["events"] if e["what"] == "holder" and e["who"] == lease and e["held"] == held]
        first, at = [e["at"] for e in roll["events"] if e["what"] == "holder" and e["who"] == lease and e["held"]][:1], roll["first"]["at"]
        ready = min(((when, who) for who, copy in roll["pods"].items() if copy["component"] == component
                     and ours in copy["images"] for when, kind, _, _ in of_readiness(words(roll["standby"].get(who, [])))
                     if kind == READY and when >= at), default=None)
        measured.append(f"{component}: held at the first look by {began}" if began else f"{component}: "
                        + (f"{held} took its Lease +{round(took[-1] - at)}s" if held and took else "no take seen")
                        + ("" if not first else f", seen {first[0] - ready[0]:.1f}s after a copy of it first said it was "
                           f"ready ({ready[1]}, +{ready[0] - at:.1f}s)" if ready else
                           ", and no copy of it was read saying it was ready since the first look"))
    return faults, measured


def told(roll, last=12):
    """A watched roll for the job's log, a line each in the order seen,
    each time in seconds from its first look: every Ready transition, every
    Lease's change of holder, every pod made, going and gone, every restart
    with what the container said before it, and each deleted pod's last
    lines; and what a check said of the roll while it was watched (`notes`)."""
    began, lines = roll["first"]["at"], []
    lines.append(f"watched for {round(roll['last']['at'] - began)}s: {roll['looks']} look(s), {roll['missed']} not "
                 f"answered; at its start: " + "; ".join(
                     f"{lease} held by {held or 'nobody'}" for lease, held in sorted(roll["first"]["holders"].items())))
    for event in roll["events"]:
        when, who = f"+{round(event['at'] - began)}s", event["who"]
        if event["what"] == "holder":
            lines.append(f"{when} {who}: held by {event['held'] or 'nobody'}")
        elif event["what"] == "rise":
            lines.append(f"{when} {who}: its count of takes rose by {event['by']} since +{round(event['after'] - began)}s")
        elif event["what"] == "restarted":
            lines.append(f"{when} {who}/{event['container']}: restarted {event['by']} time(s), ended with exit "
                         f"{event['exit']}")
            lines += [f"    {who}/{event['container']}, before: {line[:300]}" for line in event["said"][-last:]]
        else:
            lines.append(f"{when} {who}: {event['what']}")
            if event["what"] == "gone":
                lines += [f"    {who}, last: {line[:300]}" for line in roll["said"].get(who, [])[-last:]]
    return lines


class Watch:
    """A release watched from `start` to `stop`: a look every `every`
    seconds on a thread of its own, each change kept (`changed`), a
    restarted container's last words read when its restart is seen, and a
    pod's last lines read at each look from when its deletion begins until
    it is gone. A look the cluster does not answer is counted, never the
    run's end. `run` is how kubectl is run."""

    def __init__(self, namespace, release, run=subprocess.run, every=1.0, clock=time.time):
        self.namespace, self.release, self.run, self.every, self.clock = namespace, release, run, every, clock
        self.roll = {"first": None, "last": None, "events": [], "pods": {}, "said": {}, "looks": 0, "missed": 0,
                     "standby": {}, "jobs": {}, "words": {}}
        self.read, self.counts = {}, {}
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.follow, daemon=True)

    def asked(self, *args):
        try:
            done = self.run(["kubectl", "--namespace", self.namespace, *args], capture_output=True, text=True,
                            errors="replace", timeout=30)
        except (OSError, subprocess.SubprocessError):
            return None
        return done.stdout if done.returncode == 0 else None

    def lines(self, *args):
        return re.sub(r"\x1b\[[0-9;]*m", "", self.asked("logs", *args, "--timestamps") or "").splitlines()

    def said(self, name, *args):
        """A pod's last lines, and of them each a standby said of itself
        kept for the roll: a later read may no longer reach it."""
        lines, kept = self.lines(name, *args), self.roll["standby"].setdefault(name, [])
        kept += [line for line in lines if STANDBY in line and line not in kept]
        if self.roll["pods"].get(name, {}).get("job"):
            self.job_said(name, lines)
        return lines

    def job_said(self, name, lines):
        """A Job's own lines, kept as they are read: the kubelet no longer
        had its last container's when its restart was seen (CI run
        51541545223: "unable to retrieve container logs", with exit 0)."""
        kept = self.roll["jobs"].setdefault(name, [])
        kept += [line for line in lines if line not in kept and not line.startswith("unable to retrieve")]

    def look(self):
        """One look, its changes kept: False where the cluster did not answer."""
        at = self.clock()
        self.roll.setdefault("tried", at)
        pods = self.asked("get", "pods", "-l", f"app.kubernetes.io/instance={self.release}", "-o", "json")
        leases = self.asked("get", "leases", "-o", "json")
        try:
            now = look(json.loads(pods)["items"], json.loads(leases)["items"], at)
        except (TypeError, ValueError, KeyError):
            self.roll["missed"] += 1
            return False
        roll = self.roll
        roll["looks"] += 1
        roll["pods"].update(now["pods"])
        if roll["first"] is None:
            roll["first"] = now
        for event in changed(roll["last"] or now, now):
            if event["what"] == "restarted":
                event["said"] = self.lines(event["who"], "-c", event["container"], "--previous", f"--tail={BEFORE}")
                if now["pods"][event["who"]]["job"]:
                    self.job_said(event["who"], event["said"])
            elif event["what"] in ("ready", "not ready") and not event["going"]:
                event["said"] = self.said(event["who"], "--all-containers", "--tail=400")
            roll["events"].append(event)
        for name, pod in now["pods"].items():
            if pod["going"]:
                roll["said"][name] = (self.said(name, "--all-containers", f"--tail={BEFORE}")
                                      or roll["said"].get(name, []))
            elif pod["runtime"] and not pod["ready"] and not pod["done"] and (
                    at - self.read.get(name, 0) >= PROBE_EVERY or self.counts.get(name) != (pod["uid"], pod["runs"])):
                # Not ready: its words so far, a probe apart, and once at
                # each new restart count, read by container; every line kept
                # by its pod and container, once, none replaced (`ended_ahead`).
                self.read[name], self.counts[name] = at, (pod["uid"], pod["runs"])
                kept = roll["words"].setdefault(name, [])
                read = [(pod["uid"], c, line) for c in pod["runtime"] for line in self.said(name, "-c", c, "--tail=400")]
                held = set(kept)
                kept += [w for w in dict.fromkeys(read) if w[2].strip() and w not in held]
        roll["last"] = now
        return True

    def follow(self):
        while not self.done.is_set():
            self.look()
            self.done.wait(self.every)

    def start(self, threaded=True):
        self.look()
        if threaded:
            self.thread.start()
        return self

    def stop(self):
        """The roll as watched, after one last look."""
        self.done.set()
        if self.thread.is_alive():
            self.thread.join(timeout=60)
        self.look()
        for name, pod in (self.roll["last"] or {"pods": {}})["pods"].items():
            if pod["job"] and pod["runtime"] and not pod["done"]:
                # Its last answer, which a read a probe ago may not have.
                self.said(name, "--all-containers", f"--tail={BEFORE}")
        if self.roll["first"] is None:
            self.roll["first"] = self.roll["last"] = {"at": self.clock(), "pods": {}, "holders": {}}
        return self.roll


class Rolls:
    """One release's rolls, each watched from `begin` to `end` and held to
    the rules above. `leased` are the components that hold a Lease, every
    one judged in every roll; `stepping` those of them whose writer the
    broker's refusal steps down (crates/member/src/member/refused.rs: a
    store's, never the launcher's). `ours` is this checkout's image. `s` is
    the run's checks (`check`, `note`); `say` prints a line of the run's
    log; `clock` and `wait` are the time. `published` answers the chart
    version the run came from, and `kept_at` is where restarted containers'
    logs go (none: nowhere)."""

    def __init__(self, namespace, release, full, ours, leased, stepping, run=subprocess.run, say=print,
                 threaded=True, clock=time.time, wait=time.sleep, published=lambda: "", kept_at=KEPT_AT):
        self.namespace, self.release, self.full, self.ours = namespace, release, full, ours
        self.leased, self.stepping, self.run, self.say, self.threaded = list(leased), stepping, run, say, threaded
        self.clock, self.wait = clock, wait
        self.published, self.kept_at, self.wrote = published, kept_at, False
        self.watch, self.kept, self.nobody, self.ahead, self.judged = None, {}, [], [], {}

    def begin(self, s, what, nobody=(), ahead=(), again=None):
        """Before a roll is applied: the watch started, and each leased
        store's writer steered to be the pod its Deployment keeps. A first
        look the cluster does not answer is tried again, once a second for
        FIRST_LOOK_WITHIN, and is then a fault; so is each leased store
        whose Lease nobody holds at it, by name: with neither, nothing of
        the roll was judged and every check passed (the review of
        ebbdb1e5..c2c7e322, F3). The stores named in `nobody` alone are
        allowed no holder: each a moved store rolled back across the grammar
        change, ruled to serve nothing until this upgrade (moved.py), and
        held by `end` to a holder again; and any holder of one at this look
        is a fault, by name: nobody takes once the broker is rolled back,
        and no watch ran since the rollback's (the decisions log,
        2026-12-25, "Part 3a's harness after its second red round", 3). `ahead` are the moved stores'
        workloads the rollback held, by name: in an upgrade, the published
        copy of one may end on the schema again (`ended_ahead`)."""
        self.nobody, self.ahead = [c for c in self.leased if c in nobody], list(ahead)
        self.watch = Watch(self.namespace, self.release, self.run, clock=self.clock)
        self.watch.roll["judged"] = self.judged  # what the rollback before this roll judged, if one was (`judged_in`)
        began = self.clock()
        while not self.watch.look() and self.clock() - began < FIRST_LOOK_WITHIN:
            self.wait(1)
        answered = self.watch.roll["first"] is not None
        if again:
            # A held store's takeover records, read once more after this look (moved.none_raised_since).
            again()
        if self.threaded:
            self.watch.thread.start()
        first = self.watch.roll["first"] or {"holders": {}, "pods": {}}
        nobody = [c for c in self.leased if not first["holders"].get(f"{self.full}-{c}") and c not in self.nobody]
        import moved
        taken = [f"{c} by {first['holders'][f'{self.full}-{c}']}" for c in self.nobody
                 if answered and moved.holds(first, f"{self.full}-{c}")]
        lapsed = [f"{c}: {why}" for c in self.nobody for why in [answered and moved.ended(first, f"{self.full}-{c}")] if why]
        if lapsed:
            s.note(f"{what}: counted as nobody's, a step-down whose release failed: {'; '.join(lapsed)}")
        s.check(answered and not nobody and not taken, f"{what}: the watch's first look was answered, and found a "
                f"holder of each leased store's Lease" + (f" but those ruled to serve nothing while rolled back, "
                                           f"held by nobody as ruled (allowed nobody: "
                                           f"{', '.join(self.nobody)})" if self.nobody else "")
                + (f" (ruled to serve nothing while rolled back and held all the same: {', '.join(taken)})"
                   if taken else "")
                + ("" if answered else f" (not answered within {FIRST_LOOK_WITHIN}s: no "
                                           f"store's first holder is known)")
                + (f" (held by nobody: {', '.join(nobody)})" if answered and nobody else ""))
        self.kept = steered(first["holders"], first["pods"], self.leased, self.full)
        told = [pod for _, pod in sorted(self.kept.items())
                if self.watch.asked("annotate", "pod", pod, f"{DELETION_COST}={KEPT_COST}", "--overwrite") is not None]
        s.note(f"{what}: watched from here; each leased store's writer steered to be the pod its Deployment keeps, "
               f"by {DELETION_COST}={KEPT_COST}, a preference ({', '.join(told) or 'none'}"
               + (f"; not annotated: {', '.join(sorted(set(self.kept.values()) - set(told)))}"
                  if set(self.kept.values()) - set(told) else "")
               + (f"; no holder there to keep: {', '.join(sorted(set(self.leased) - set(self.kept)))}"
                  if set(self.leased) - set(self.kept) else "") + ")")

    def seats(self, but=()):
        """Why, at the watch's last look, a leased store's seat has not
        passed to the published release (`seats_passed`); the workloads
        `but` are not asked."""
        now = self.watch.roll["last"] or {"holders": {}, "pods": {}}
        return seats_passed(now["holders"], now["pods"], [c for c in self.leased if c not in but], self.ours,
                            self.full)

    def holder(self, component):
        """Who holds a leased store's Lease, by the watch's last answered
        look: its pod's name, "" for nobody. None where no look of this
        roll was answered, or none is watched: no answer, never "nobody"."""
        last = self.watch.roll["last"] if self.watch else None
        import moved  # a Lease naming an ended process, unrenewed for its duration, is nobody's
        return None if last is None else moved.holds(last, f"{self.full}-{component}")

    def held(self, stores):
        """Why, by the watch's last answered look, each of `stores` (held
        to nobody while rolled back, moved.py) is not seen to be nobody's:
        its holder, or that no look was answered."""
        return [f"{component}: " + ("no look of the watch's was answered, so who holds its Lease is not known"
                                    if who is None else f"{who} still holds its Lease")
                for component in stores for who in [self.holder(component)] if who != ""]

    def jobs(self):
        """The release's Jobs now (`listed`), asked for once a second for
        FIRST_LOOK_WITHIN until the cluster answers."""
        began = self.clock()
        while True:
            there = listed(self.watch.asked("get", "jobs", "-l", f"app.kubernetes.io/instance={self.release}",
                                            "-o", "json"))
            if there is not None or self.clock() - began >= FIRST_LOOK_WITHIN:
                return there
            self.wait(1)

    def keep_restarts(self, roll, what):
        """Each restarted container of the runtime's last lines, and those
        of each pod that held its store's Lease in the roll -- as read while
        it went, or now -- in the file at `kept_at`, one for the run."""
        restarts = [e for e in roll["events"] if e["what"] == "restarted" and e["runtime"]]
        if not restarts or not self.kept_at:
            return
        parts, leases = [], []
        for event in restarts:
            parts += [f"== {what}: {event['who']}/{event['container']} restarted {event['by']} time(s), ended with exit "
                      f"{event['exit']}; its last lines before:", *event["said"]]
            leases.append(f"{self.full}-{roll['pods'][event['who']]['component']}")
        for lease in dict.fromkeys(leases):
            held = [roll["first"]["holders"].get(lease, "")] + [e["held"] for e in roll["events"]
                                                                if e["what"] == "holder" and e["who"] == lease]
            for who in dict.fromkeys(filter(None, held)):
                there = who in roll["last"]["pods"]
                parts += [f"== {what}: {who}, which held {lease}{'' if there else ', gone'}; its last lines:",
                          *self.last_said(self.watch, roll, who)]
        with open(self.kept_at, "a" if self.wrote else "w", encoding="utf-8") as kept:
            kept.write("\n".join(parts) + "\n")
        self.wrote = True
        self.say(f"    | {what}: the last {BEFORE} lines of each restarted container, and of each pod that held its "
                 f"store's Lease, are kept in {self.kept_at}")

    @staticmethod
    def last_said(watch, roll, who):
        """A pod's last lines: read now where the last look saw it, or as kept while it went."""
        there = who in roll["last"]["pods"]
        return (watch.lines(who, "--all-containers", f"--tail={BEFORE}") if there else []) or roll["said"].get(who, [])

    def end(self, s, what, across=False, upgrade=False, but=(), broker=True):
        """After a roll: the watch stopped, what it saw printed, and the
        roll held to its rules. An `upgrade` restarts nothing and keeps each
        standby the broker takes the ask of ready beside a published
        holder; a rollback restarts nothing, or `across` the grammar change
        one kept writer a store, stepped down, and each seat has then
        passed. The workloads `but` are held to another ruling: a schema
        ahead of the published release (rollout.refused_as_ruled). In both,
        the watch saw every server of the broker rolled and ready, or the
        rules that begin there judged nothing: a fault, but where the run
        does not wait for the broker's servers itself (`broker` false:
        NATS's one-way step)."""
        roll, watch = self.watch.stop(), self.watch
        self.judged = judged_in(roll, but, self.ours)
        for key, was in sorted(self.judged.items()):
            s.note(f"{what}: kept for the roll after it, the end of {was['who']}/{key[1]} (pod {key[0]}) at restart count "
                   f"{key[2]}: " + (was["verdict"] or f"as ruled, exit 1, saying \"{was['words'][0]}\""))
        self.keep_restarts(roll, what)
        there, self.watch = self.jobs(), None
        for line in told(roll) + roll.get("notes", []):
            self.say(f"    | {what}, watched: {line}")
        for component, pod in sorted(self.kept.items()):
            first = went_first(roll, component)
            s.note(f"{what}: the {component}'s writer {pod} was steered to be kept: "
                   + (f"{first} went first, the writer itself: the preference was not honoured" if first == pod
                      else f"{first} went first, as steered" if first else "the roll deleted no pod of it"))
        again = replaced(roll)
        s.note(f"{what}: pods of the database's set replaced in this roll: {len(again)} ({', '.join(again) or 'none'})")
        published = Published(self.published(), {DATABASE: again, BROKER: replaced(roll, BROKER)}, self.stepping,
                              lambda line: away_when(roll, line),
                              seen=(roll["pods"], lambda who: self.last_said(watch, roll, who),
                                    lambda component, at: holder_at(roll, f"{self.full}-{component}", at)))
        faults, allowed = restarts_as_ruled(roll, self.stepping if across else (), self.ours, self.full,
                                            across=across, refusing=but, published=published,
                                            ahead=self.ahead if upgrade else ())
        for line in () if across else allowed:
            s.note(f"{what}: allowed, in the second upgrade after a rollback across a migration alone: {line}")
        s.check(not faults, f"{what}: no container of the runtime restarted"
                + (f", but a writer the rolled-back broker refused, each time ended with {STEPPED_DOWN} saying "
                   f"\"{REFUSED_BY_THE_BROKER}\", or \"{REFUSED_AT_THE_LOGIN}\", after the watch saw it hold its Lease: {len(allowed)} step-down(s) "
                   f"({'; '.join(allowed) or 'none stepped down'})"
                   if across else "") + (f"; not as ruled: {'; '.join(faults)}" if faults else ""))
        revision, succeeded, failed = jobs_as_ruled(roll, there, self.ours, self.full, published,
                                                    refusing=but)
        s.check(not failed, f"{what}: every Job of this roll's revision {revision or '(not known)'} succeeded with no "
                f"restart ({', '.join(succeeded) or 'none'})" + (f"; not as ruled: {'; '.join(failed)}" if failed else ""))
        for line in published.allowed:
            s.note(f"{what}: allowed, for the published release alone (rolls_published.py): {line}")
        others = [f"{e['who']}/{e['container']} ({e['by']}, exit {e['exit']})" for e in roll["events"]
                  if e["what"] == "restarted" and not e["runtime"]]
        if others:
            s.note(f"{what}: containers not the runtime's restarted, not judged here: {'; '.join(others)}")
        if upgrade or across:
            rolled = brokers_rolled(roll, self.ours, back=across)
            seen_rolled = (f"{what}: the watch saw every server of the broker rolled and ready"
                           + (f" ({rolled[0] - roll['first']['at']:+.0f}s by the latest of their Ready conditions, whole "
                              f"seconds; seen {rolled[1] - roll['first']['at']:+.0f}s"
                              + (f"; by the look's own time, its condition giving none: {', '.join(rolled[2])}"
                                 if rolled[2] else "") + ")" if rolled is not None else
                              " (never: no take, refusal or wait was held to it)"))
            if broker or rolled is not None:
                s.check(rolled is not None, seen_rolled)
            else:
                s.note(f"{seen_rolled}; the run does not wait for them")
            unknown = unknown_words(roll, self.ours)
            s.check(not unknown, f"{what}: each word a standby of the upgraded release said of itself is one this "
                    f"harness knows (rolls.py, WORDS)" + (f"; not known: {'; '.join(unknown)}" if unknown else ""))
            spell, spells = longest_refused(roll, self.leased, self.ours)
            s.note(f"{what}: the longest a copy of the upgraded release said it was refused on one connection before "
                   f"it made another: " + (f"{spell[0]:.2f}s ({spell[1]}, from {spell[2] - roll['first']['at']:+.1f}s), "
                                           f"of {spells} such spell(s)" if spell else "no such spell ended in the lines read")
                   + f"; a refusal is held to {MOVES_WITHIN}s only from when every server of the broker was rolled")
        if upgrade:
            unready, refused = unready_beside_a_published_holder(roll, self.leased, self.ours, self.full, self.nobody)
            s.check(not unready, f"{what}: no standby of the upgraded release turned not ready while a pod of the "
                    f"published one held its Lease"
                    + (f", or nobody that of a store allowed no holder at the roll's start ({', '.join(self.nobody)}),"
                       if self.nobody else "") + f" but said why it could not take it, within {TURNS_WITHIN}s "
                    f"before, and was ready again once "
                    f"its server rolled ({'; '.join(unready + refused) or 'none turned not ready'})")
            slow, waited = slow_to_be_ready(roll, self.leased, self.ours, self.full, asking=self.stepping,
                                            nobody=self.nobody)
            s.check(not slow, f"{what}: no standby of the upgraded release was not ready beside a published holder for "
                    f"longer than each reason its log gives allows (a first word {FIRST_WORD_WITHIN}s, a connection "
                    f"settling {SETTLES_WITHIN}s, refused {MOVES_WITHIN}s past the broker's roll, another "
                    f"writer-group count {COUNT_WITHIN}s past the migrate Job, ready said "
                    f"{TURNS_WITHIN}s, and {RECOVERS_WITHIN}s in all past the broker's roll), as measured: "
                    f"{'; '.join(slow + waited) or 'none waited'}")
            if self.nobody:
                back, took = held_again(roll, self.nobody, self.ours, self.full)
                s.check(not back, f"{what}: each store allowed no holder at its start is held again at the roll's "
                        f"end, inside the bound the run waits for it to settle, by a pod of the upgraded release, "
                        f"ready ({'; '.join(back + took)})")
            uncounted = uncounted_once_written(roll, self.leased, self.ours, self.full)
            s.check(not uncounted, f"{what}: no standby made once the roll's migrate Job was done said the ownership "
                    f"record holds no writer-group count for its store"
                    + (f" ({'; '.join(uncounted)})" if uncounted else ""))
        if across:
            stepped = {line.split("/")[0] for line in allowed}
            for component, pod in sorted(self.kept.items()):
                if component in self.stepping and pod not in stepped:
                    s.note(f"{what}: the {component}'s kept writer {pod} did not step down: "
                           f"its seat went another way (the lines above say how)")
            last, judged = roll["last"], [c for c in self.leased if c not in but]
            # Asked of the stores held to another ruling too (`but`): a
            # kept copy of one takes nothing either once the broker is rolled.
            taken, rolled = taken_once_the_broker_rolled(roll, self.stepping, self.ours, self.full)
            s.check(not taken, f"{what}, across the bus's grammar change: no member of the upgraded release took a "
                    f"store's Lease once every server of the broker was rolled back"
                    + (f" ({'; '.join(taken)})" if taken else f" ({last_take(roll, self.stepping, self.ours, self.full)})"
                       ))
            for line in rises_once_the_broker_rolled(roll, self.stepping, self.ours, self.full):
                s.note(f"{what}: {line}; not judged")
            left = seats_passed(last["holders"], last["pods"], judged, self.ours, self.full)
            behind = left_behind(last["pods"], judged, self.ours)
            s.check(not left and not behind, f"{what}, across the bus's grammar change: each leased store's Lease is "
                    f"held by a pod of the published release, ready, and no pod of the upgraded release is left"
                    + (f" ({'; '.join(left + behind)})" if left or behind else ""))
        return roll
