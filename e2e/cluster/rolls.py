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
- no member of this checkout's release takes a store's Lease once every
  server of the broker is rolled back (`taken_once_the_broker_rolled`):
  the loop the gate prevents;
- and at the end a pod of the published release holds the store's Lease
  (`seats_passed`) and no pod of this checkout's is left (`left_behind`).

And what must not pass by itself: a turn's reason counts only where it was
said within three probes before the turn with no "ready" between
(`not_ready_for`); a standby not ready from its start is held to its own
word too (`slow_to_be_ready`); and a roll whose first look was not answered,
or that finds a store's Lease held by nobody, is a fault by name
(`Rolls.begin`).

Which pod a Deployment's roll deletes first is the ReplicaSet controller's
to pick, and the old writer kept is the case that stalled. So before each
roll the Lease's holder is given a pod deletion cost above its standby's
(`steered`; DELETION_COST). Kubernetes' documentation (Concepts, ReplicaSet,
"Pod deletion cost", read 2026-12-23): on a scale down pending pods go
first, then "the pod with the lower value will come first"; the implicit
value is 0; "this is honored on a best-effort basis, so it does not offer
any guarantees on pod deletion order". So it is a preference, and the log
says which pod went first (`went_first`).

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

DELETION_COST = "controller.kubernetes.io/pod-deletion-cost"
# Above the implicit 0 of the standby beside it: the standby comes first.
KEPT_COST = "1000"
# How a member that stepped down ends (crates/member/src/member.rs,
# STEPPED_DOWN), and the cause a writer the broker refuses gives
# (crates/member/src/member/refused.rs, REFUSED_BY_THE_BROKER).
STEPPED_DOWN = 75
REFUSED_BY_THE_BROKER = "the broker refuses this writer's subscriptions"
# The containers a roll is held to restarting none of: the runtime's, of
# either release (as e2e/cluster/run.py's upgrade holds them).
RUNTIME = "meridian-runtime"
# What a standby's log says of its readiness, after its level and target,
# and the reasons it gives for not being ready, each with its connection's
# number after (crates/member/src/member/asked.rs). Said once each time the
# reason or the connection changes; nothing is said before its first ask
# returns, when it has never been ready.
STANDBY = "a standby: "
NOT_READY = ("the broker refused its ask on this connection",
             "nothing asked yet on this connection",
             "it has no connection to the broker now",
             "the broker does not hold its change log's tail yet")
# The runtime's readiness probe (deploy/chart/templates/_helpers.tpl,
# readyProbe): every 5 s, with Kubernetes' defaults of three failures and a
# second's wait for each. A pod turns not ready within three probes of its
# file's removal, and ready within one of its writing.
PROBE_EVERY, PROBE_FAILURES, PROBE_WAITS = 5, 3, 1
TURNS_WITHIN = PROBE_EVERY * PROBE_FAILURES + PROBE_WAITS
READY_WITHIN = PROBE_EVERY + PROBE_WAITS
# How long after it first stands by a standby says its first word of its
# readiness: its first ask returns within a second (member.rs, ASK_EVERY),
# and the broker settles its tail's subscription within two waits of 5 s
# (bus nats.rs, SUBSCRIBED_WITHIN) and 2 s for each of its two other
# servers (OTHER_SERVER_WITHIN); its readiness is said at the next ask.
FIRST_WORD_WITHIN = 1 + 5 + 5 + 2 * 2 + 1
# The broker's pods, and what its bus says of a refusal, a member of one
# refused for a lease duration, and a refused writer of its second
# connection (crates/bus/src/nats/refused.rs; member/asked.rs, refused.rs).
BROKER = "broker"
BUS_REFUSED = ("the broker refused a subscription", "the broker refused a publish")
CONNECTING_AGAIN = "making its connection again"
# How many of a restarted container's last lines are read.
BEFORE = 400
# How long a roll's first look is tried for, once a second: one call's
# limit (Watch.asked).
FIRST_LOOK_WITHIN = 30


def seen(pod):
    """What a roll keeps of a pod as the API answers it."""
    meta, status = pod["metadata"], pod.get("status", {})
    spec = pod.get("spec", {}).get("initContainers", []) + pod.get("spec", {}).get("containers", [])
    statuses = (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or [])
    return {"component": meta.get("labels", {}).get("meridian.dev/component", ""),
            "images": sorted({c.get("image", "") for c in spec}),
            "runtime": sorted(c["name"] for c in spec if RUNTIME in c.get("image", "")),
            "ready": any(c.get("type") == "Ready" and c.get("status") == "True"
                         for c in status.get("conditions") or []),
            "going": bool(meta.get("deletionTimestamp")),
            "runs": {c["name"]: (c.get("restartCount", 0),
                                 ((c.get("lastState") or {}).get("terminated") or {}).get("exitCode"))
                     for c in statuses}}


def look(pods, leases, at):
    """One look at a release: its pods (`seen`) and who holds each Lease,
    by the Lease's name, from both as the API answers them. The holder is a
    process: its pod's name, then `_` and its start."""
    return {"at": at, "pods": {p["metadata"]["name"]: seen(p) for p in pods},
            "holders": {item["metadata"]["name"]: ((item.get("spec") or {}).get("holderIdentity") or "").split("_", 1)[0]
                        for item in leases}}


def changed(before, now):
    """What changed between two looks, each a record: a pod made, ready or
    not ready, going (its deletion begun) or gone; a container restarted,
    by how many and how it last ended; a Lease's holder."""
    at, events = now["at"], []
    for name, pod in sorted(now["pods"].items()):
        was = before["pods"].get(name)
        if was is None:
            events.append({"at": at, "what": "made", "who": name, "images": pod["images"]})
        elif was["images"] != pod["images"]:
            events.append({"at": at, "what": "image", "who": name, "images": pod["images"]})
        if pod["ready"] != (was or {"ready": False})["ready"]:
            events.append({"at": at, "what": "ready" if pod["ready"] else "not ready", "who": name,
                           "going": pod["going"], "after": before["at"]})
        if pod["going"] and not (was or {}).get("going"):
            events.append({"at": at, "what": "going", "who": name})
        for container, (count, ended) in sorted(pod["runs"].items()):
            by = count - (was or {"runs": {}})["runs"].get(container, (0, None))[0]
            if by > 0:
                events.append({"at": at, "what": "restarted", "who": name, "container": container, "by": by,
                               "exit": ended, "runtime": container in pod["runtime"], "said": []})
    events += [{"at": at, "what": "gone", "who": name} for name in sorted(set(before["pods"]) - set(now["pods"]))]
    for lease in sorted(set(before["holders"]) | set(now["holders"])):
        if before["holders"].get(lease, "") != now["holders"].get(lease, ""):
            events.append({"at": at, "what": "holder", "who": lease, "held": now["holders"].get(lease, "")})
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


def brokers_rolled_at(roll, ours):
    """When the roll first saw every server of the broker rolled back: each
    of its pods there off this checkout's image (`ours`), ready and not
    going. None where it never did."""
    pods = {name: dict(pod) for name, pod in roll["first"]["pods"].items() if pod["component"] == BROKER}
    events = [e for e in roll["events"] if roll["pods"].get(e["who"], {}).get("component") == BROKER]
    for at in [roll["first"]["at"]] + sorted({e["at"] for e in events}):
        for event in (e for e in events if e["at"] == at):
            pod = pods.setdefault(event["who"], {"images": [], "ready": False, "going": False})
            if event["what"] in ("made", "image"):
                pod.update(images=event["images"], going=False, **({"ready": False} if event["what"] == "made" else {}))
            elif event["what"] in ("ready", "not ready"):
                pod["ready"] = event["what"] == "ready"
            elif event["what"] == "going":
                pod["going"] = True
            elif event["what"] == "gone":
                del pods[event["who"]]
        if pods and all(pod["ready"] and not pod["going"] and ours not in pod["images"] for pod in pods.values()):
            return at
    return None


def taken_once_the_broker_rolled(roll, leased, ours, full):
    """`(faults, rolled)`: each time a pod on this checkout's image (`ours`)
    took a leased store's Lease after the roll saw every server of the
    broker rolled back (`rolled`, `brokers_rolled_at`). No server takes its
    ask then, so the gate holds it off: a take is the step-down loop, or a
    refusal read as taken (the register's late refusal)."""
    rolled = brokers_rolled_at(roll, ours)
    if rolled is None:
        return [], None
    began = roll["first"]["at"]
    return [f"{e['held']}, on the upgraded release, took the {e['who'].removeprefix(full + '-')}'s Lease "
            f"+{round(e['at'] - began)}s, after every server of the broker was rolled back (+{round(rolled - began)}s)"
            for e in roll["events"] if e["what"] == "holder" and e["at"] > rolled
            and e["who"].removeprefix(f"{full}-") in leased
            and ours in roll["pods"].get(e["held"], {}).get("images", [])], rolled


def left_behind(pods, leased, ours):
    """The pods of a leased store still on this checkout's image (`ours`)
    after a rollback across the grammar change: none where the roll ended.
    `pods` as `look` gives them."""
    return [f"{name}, on the upgraded release, is still there" + (", going" if pod["going"] else "")
            for name, pod in sorted(pods.items()) if pod["component"] in leased and ours in pod["images"]]


def refused_twice(said):
    """Whether a stepped-down writer's last lines show the broker refusing
    it on both its connections: the bus's line of a refusal before the
    member made its connection again, and after. None where the lines do
    not reach back that far (BEFORE of them were read, and no more)."""
    again = next((at for at, line in enumerate(said) if CONNECTING_AGAIN in line), None)
    refused = [at for at, line in enumerate(said) if any(word in line for word in BUS_REFUSED)]
    if again is not None and any(at < again for at in refused) and any(at > again for at in refused):
        return True
    return None if len(said) >= BEFORE else False


def restarts_as_ruled(roll, leased, ours, full, across=False, refusing=()):
    """`(faults, allowed)`: why the runtime's containers that restarted in
    a watched roll are not as ruled, and the restarts allowed, a line each.

    No container restarts. `across`, a rollback across the bus's grammar
    change and nothing else, a leased store's writer (`leased`, by
    component) on this checkout's image (`ours`) may step down, and more
    than once: each of its exits is judged by itself. It is by one, ended
    with STEPPED_DOWN, saying REFUSED_BY_THE_BROKER before it ended; the
    roll saw that pod hold its store's Lease since its exit before; its
    last lines show the broker refusing it on both connections
    (`refused_twice`), or do not reach back that far, which is said; and a
    store has no more of them than the broker had servers at the roll's
    start. Another exit code, a pod that did not hold the Lease, a pod of
    the published release, a store with no Lease, a step-down on no
    refusal shown, one too many, and a restart whose last words were not
    read are each a fault. A roll never looked at is one too.

    Not judged here: the pods off this checkout's image of the workloads
    `refusing`, and their readers', which a rollback across a ruled
    migration holds to ending with exit 1 on a schema ahead of them
    (rollout.refused_as_ruled)."""
    if not roll["looks"]:
        return ["the roll was never looked at: no restart could have been seen"], []
    servers = sum(1 for pod in roll["first"]["pods"].values() if pod["component"] == BROKER)
    faults, allowed, stepped, last = [], [], {}, {}
    for event in (e for e in roll["events"] if e["what"] == "restarted" and e["runtime"]):
        who, pod = event["who"], roll["pods"].get(event["who"], {})
        component = pod.get("component", "")
        if ours not in pod.get("images", []) and component.removesuffix("-reader") in refusing:
            continue
        ended = f"{who}/{event['container']} restarted {event['by']} time(s), ended with exit {event['exit']}"
        lease, since = f"{full}-{component}", last.get(who)
        # Who held its Lease since its exit before: each holder seen since,
        # or, with no change seen, the holder then (a release that failed).
        held = {e["held"] for e in roll["events"] if e["what"] == "holder" and e["who"] == lease
                and (since is None or e["at"] > since) and e["at"] <= event["at"]}
        held |= {roll["first"]["holders"].get(lease, "")} if since is None else (
            set() if held else {holder_at(roll, lease, since)})
        shown = refused_twice(event["said"])
        why = None
        if not across:
            why = "no container restarts in this roll"
        elif component not in leased or ours not in pod.get("images", []):
            why = "only a leased store's writer on the upgraded release may step down"
        elif event["by"] != 1 or event["exit"] != STEPPED_DOWN:
            why = f"one exit with {STEPPED_DOWN} wanted"
        elif not any(REFUSED_BY_THE_BROKER in line for line in event["said"]):
            why = f"it did not say \"{REFUSED_BY_THE_BROKER}\" before it ended"
        elif who not in held:
            why = "the roll did not see it hold its store's Lease" + (" since its step-down before" if since else "")
        elif shown is False:
            why = "its log, whole, does not show the broker refusing it before and after it made its connection again"
        elif stepped.get(component, 0) >= servers:
            why = f"{stepped.get(component, 0)} step-down(s) of the {component} already, and the broker has {servers} server(s)"
        if why:
            faults.append(f"{ended}: {why}")
            continue
        stepped[component], last[who] = stepped.get(component, 0) + 1, event["at"]
        allowed.append(f"{ended}, saying \"{REFUSED_BY_THE_BROKER}\": the {component}'s writer, stepped down, "
                       f"step-down {stepped[component]} of at most {servers}, "
                       + ("the broker's refusal shown on both its connections" if shown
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
    """A standby's own words in its log, `(when, word)` in order: those of
    its readiness, and of its standing by. A line with no time is left out:
    it can be held to no window."""
    return [(said_at(line), line.split(STANDBY, 1)[1]) for line in lines
            if STANDBY in line and said_at(line) is not None]


def not_ready_for(lines, after):
    """Why a standby that turned not ready is so, by its own word: the
    reason its log, in order in `lines`, gave for this turn, or nothing.
    `after` is the last look that saw it ready.

    A standby says why it is or is not ready once each time that changes
    (STANDBY, NOT_READY; crates/member/src/member/asked.rs), and its pod
    turns not ready within three probes of it (TURNS_WITHIN). So the reason
    is its last word of its readiness at the turn, said no longer than that
    before the pod was last seen ready, with no "ready" between: a "ready"
    said since it was last seen ready is the log read late, and is passed
    over. A reason said earlier and followed by "ready" is another turn's
    (the review of ebbdb1e5..c2c7e322, F2: by the last two words alone, a
    reason given at its start excused every turn after)."""
    for at, word in reversed([(at, word) for at, word in words(lines) if word.startswith(("ready", "not ready, "))]):
        if word.startswith("ready") and at > after:
            continue
        if word.startswith("ready") or at < after - TURNS_WITHIN:
            return None
        return next((why for why in NOT_READY if word.startswith(f"not ready, {why}")), None)
    return None


def slow_to_be_ready(roll, leased, ours, full):
    """`(faults, waited)`, from a watched upgrade: each pod of a leased
    store on this checkout's image (`ours`) that stood by not ready beside
    a holder of the published release for longer than its own times allow,
    its log not saying why (the review of ebbdb1e5..c2c7e322, F4: only a
    turn from ready was judged, and a standby never ready for minutes, the
    stall itself, made no event).

    From its first word as a standby (STANDBY) it says its readiness within
    FIRST_WORD_WITHIN, and its pod is ready within READY_WITHIN of saying
    "ready". So at the look that first saw it ready, or the roll's last: no
    word of its readiness FIRST_WORD_WITHIN after it stood by is a fault;
    "ready" said and the pod not ready TURNS_WITHIN later is one (the
    process and its log disagree); a reason is its excuse, named in
    `waited`, unless it is still not ready at the roll's end."""
    faults, waited = [], []
    last = roll["last"]
    for who, pod in sorted(roll["pods"].items()):
        if pod["component"] not in leased or ours not in pod["images"] \
                or roll["first"]["pods"].get(who, {}).get("ready"):
            continue
        became = next((e for e in roll["events"] if e["what"] == "ready" and e["who"] == who), None)
        if became is None and (who not in last["pods"] or last["pods"][who]["ready"] or last["pods"][who]["going"]):
            continue
        end = became["at"] if became else last["at"]
        held = holder_at(roll, f"{full}-{pod['component']}", end)
        if not held or held == who or ours in roll["pods"].get(held, {}).get("images", [ours]):
            continue
        said = words((became or {}).get("said") or roll["waiting"].get(who, []))
        if not said:
            continue
        stood, readiness = said[0][0], [(at, word) for at, word in said if word.startswith(("ready", "not ready, "))]
        readiness = [(at, word) for at, word in readiness if at <= end] or readiness[:1]
        when = (f"{who} stood by +{round(stood - roll['first']['at'])}s and was "
                + (f"first ready +{round(end - roll['first']['at'])}s" if became else "never ready")
                + f" while {held}, of the published release, held the {pod['component']}'s Lease")
        if not readiness or readiness[0][0] > end:
            if end - stood > FIRST_WORD_WITHIN + READY_WITHIN:
                faults.append(f"{when}, and its log gives no word of its readiness in that time")
            continue
        at, word = readiness[-1]
        why = next((why for why in NOT_READY if word.startswith(f"not ready, {why}")), None)
        if why and became:
            waited.append(f"{when}, saying \"{why}\"")
        elif why:
            faults.append(f"{when}, saying \"{why}\", and is still not ready at the roll's end")
        elif end - at > TURNS_WITHIN:
            faults.append(f"{when}: its log said ready {round(end - at)}s before, and its pod was not")
    return faults, waited


def unready_beside_a_published_holder(roll, leased, ours, full):
    """`(faults, refused)`, from a watched upgrade. A standby is ready
    exactly when it could take the seat: its last ask taken by its server
    on the connection it has now, answered or not (the decisions log,
    2026-12-23, "third round"). So each time a pod of a leased store on
    this checkout's image (`ours`) turned not ready, its deletion not
    begun, while a pod of another release held the store's Lease, is a
    fault unless its log, read as it turned, says why it could not
    (`not_ready_for`): the broker refused its ask, its server not rolled
    yet; or its server rolled under it -- no connection now, nothing asked
    yet on the one made, the tail not held there yet. The published writer
    never answers it, and the standby that was not ready beside one is what
    kept that writer for good (run 51472980591).

    One that said why is named in `refused`, and is a fault where it is
    still there and not ready at the roll's last look, every server
    rolled."""
    faults, refused = [], []
    for event in roll["events"]:
        who, pod = event["who"], roll["pods"].get(event["who"], {})
        if event["what"] != "not ready" or event.get("going") or pod.get("component") not in leased \
                or ours not in pod.get("images", []):
            continue
        held = holder_at(roll, f"{full}-{pod['component']}", event["at"])
        if not held or held == who or ours in roll["pods"].get(held, {}).get("images", [ours]):
            continue
        when = (f"{who} turned not ready +{round(event['at'] - roll['first']['at'])}s while {held}, of the "
                f"published release, held the {pod['component']}'s Lease")
        now = roll["last"]["pods"].get(who)
        why = not_ready_for(event.get("said", []), event.get("after", event["at"]))
        if not why:
            faults.append(f"{when}, and its log does not say why it could not take the Lease")
        elif now and not now["going"] and not now["ready"]:
            faults.append(f"{when}, saying \"{why}\", and is still not ready at the roll's end")
        else:
            refused.append(f"{when}, saying \"{why}\": ready again once its server rolled")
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


def told(roll, last=12):
    """A watched roll for the job's log, a line each in the order seen,
    each time in seconds from its first look: every Ready transition, every
    Lease's change of holder, every pod made, going and gone, every restart
    with what the container said before it, and each deleted pod's last
    lines."""
    began, lines = roll["first"]["at"], []
    lines.append(f"watched for {round(roll['last']['at'] - began)}s: {roll['looks']} look(s), {roll['missed']} not "
                 f"answered; at its start: " + "; ".join(
                     f"{lease} held by {held or 'nobody'}" for lease, held in sorted(roll["first"]["holders"].items())))
    for event in roll["events"]:
        when, who = f"+{round(event['at'] - began)}s", event["who"]
        if event["what"] == "holder":
            lines.append(f"{when} {who}: held by {event['held'] or 'nobody'}")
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
                     "waiting": {}}
        self.readied, self.read = set(), {}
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

    def look(self):
        """One look, its changes kept: False where the cluster did not answer."""
        at = self.clock()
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
            elif event["what"] == "not ready" and not event["going"]:
                event["said"] = self.lines(event["who"], "--all-containers", "--tail=400")
            elif event["what"] == "ready" and event["who"] not in self.readied:
                event["said"] = self.lines(event["who"], "--all-containers", "--tail=400")
            roll["events"].append(event)
        for name, pod in now["pods"].items():
            if pod["going"]:
                roll["said"][name] = self.lines(name, "--all-containers", "--tail=40") or roll["said"].get(name, [])
            elif pod["ready"]:
                self.readied.add(name)
            elif pod["runtime"] and name not in self.readied and at - self.read.get(name, 0) >= PROBE_EVERY:
                # Not ready yet, never ready: its words so far, a probe apart.
                self.read[name] = at
                roll["waiting"][name] = self.lines(name, "--all-containers", "--tail=400") or roll["waiting"].get(name, [])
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
    log; `clock` and `wait` are the time."""

    def __init__(self, namespace, release, full, ours, leased, stepping, run=subprocess.run, say=print,
                 threaded=True, clock=time.time, wait=time.sleep):
        self.namespace, self.release, self.full, self.ours = namespace, release, full, ours
        self.leased, self.stepping, self.run, self.say, self.threaded = list(leased), stepping, run, say, threaded
        self.clock, self.wait = clock, wait
        self.watch, self.kept = None, {}

    def begin(self, s, what):
        """Before a roll is applied: the watch started, and each leased
        store's writer steered to be the pod its Deployment keeps. A first
        look the cluster does not answer is tried again, once a second for
        FIRST_LOOK_WITHIN, and is then a fault; so is each leased store
        whose Lease nobody holds at it, by name: with neither, nothing of
        the roll was judged and every check passed (the review of
        ebbdb1e5..c2c7e322, F3)."""
        self.watch = Watch(self.namespace, self.release, self.run, clock=self.clock)
        began = self.clock()
        while not self.watch.look() and self.clock() - began < FIRST_LOOK_WITHIN:
            self.wait(1)
        answered = self.watch.roll["first"] is not None
        if self.threaded:
            self.watch.thread.start()
        first = self.watch.roll["first"] or {"holders": {}, "pods": {}}
        nobody = [c for c in self.leased if not first["holders"].get(f"{self.full}-{c}")]
        s.check(answered and not nobody, f"{what}: the watch's first look was answered, and found a holder of each "
                f"leased store's Lease" + ("" if answered else f" (not answered within {FIRST_LOOK_WITHIN}s: no "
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

    def end(self, s, what, across=False, upgrade=False, but=()):
        """After a roll: the watch stopped, what it saw printed, and the
        roll held to its rules. An `upgrade` restarts nothing and keeps each
        standby the broker takes the ask of ready beside a published
        holder; a rollback restarts nothing, or `across` the grammar change
        one kept writer a store, stepped down, and each seat has then
        passed. The workloads `but` are held to another ruling: a schema
        ahead of the published release (rollout.refused_as_ruled)."""
        roll, self.watch = self.watch.stop(), None
        for line in told(roll):
            self.say(f"    | {what}, watched: {line}")
        for component, pod in sorted(self.kept.items()):
            first = went_first(roll, component)
            s.note(f"{what}: the {component}'s writer {pod} was steered to be kept: "
                   + (f"{first} went first, the writer itself: the preference was not honoured" if first == pod
                      else f"{first} went first, as steered" if first else "the roll deleted no pod of it"))
        faults, allowed = restarts_as_ruled(roll, self.stepping if across else (), self.ours, self.full,
                                            across=across, refusing=but)
        s.check(not faults, f"{what}: no container of the runtime restarted"
                + (f", but a writer the rolled-back broker refused, each time ended with {STEPPED_DOWN} saying "
                   f"\"{REFUSED_BY_THE_BROKER}\" after the watch saw it hold its Lease: {len(allowed)} step-down(s) "
                   f"({'; '.join(allowed) or 'none stepped down'})"
                   if across else "") + (f"; not as ruled: {'; '.join(faults)}" if faults else ""))
        others = [f"{e['who']}/{e['container']} ({e['by']}, exit {e['exit']})" for e in roll["events"]
                  if e["what"] == "restarted" and not e["runtime"]]
        if others:
            s.note(f"{what}: containers not the runtime's restarted, not judged here: {'; '.join(others)}")
        if upgrade:
            unready, refused = unready_beside_a_published_holder(roll, self.leased, self.ours, self.full)
            s.check(not unready, f"{what}: no standby of the upgraded release turned not ready while a pod of the "
                    f"published one held its Lease but said why it could not take it, within {TURNS_WITHIN}s "
                    f"before, and was ready again once "
                    f"its server rolled ({'; '.join(unready + refused) or 'none turned not ready'})")
            slow, waited = slow_to_be_ready(roll, self.leased, self.ours, self.full)
            s.check(not slow, f"{what}: no standby of the upgraded release stood by not ready beside a holder of the "
                    f"published one past {FIRST_WORD_WITHIN + READY_WITHIN}s without its log saying why "
                    f"({'; '.join(slow + waited) or 'none waited'})")
        if across:
            stepped = {line.split("/")[0] for line in allowed}
            for component, pod in sorted(self.kept.items()):
                if component in self.stepping and pod not in stepped:
                    s.note(f"{what}: the {component}'s kept writer {pod} did not step down: "
                           f"its seat went another way (the lines above say how)")
            last, judged = roll["last"], [c for c in self.leased if c not in but]
            taken, rolled = taken_once_the_broker_rolled(roll, [c for c in self.stepping if c not in but],
                                                         self.ours, self.full)
            if rolled is None:
                s.note(f"{what}: the watch never saw every server of the broker rolled back and ready, so no take "
                       f"was judged against it")
            s.check(not taken, f"{what}, across the bus's grammar change: no member of the upgraded release took a "
                    f"store's Lease once every server of the broker was rolled back"
                    + (f" ({'; '.join(taken)})" if taken else ""))
            left = seats_passed(last["holders"], last["pods"], judged, self.ours, self.full)
            behind = left_behind(last["pods"], judged, self.ours)
            s.check(not left and not behind, f"{what}, across the bus's grammar change: each leased store's Lease is "
                    f"held by a pod of the published release, ready, and no pod of the upgraded release is left"
                    + (f" ({'; '.join(left + behind)})" if left or behind else ""))
        return roll
